(ns obs08-scenario
  "OBS-08: reproducible live end-to-end scenario for the observability pipeline.

  Run with:

    clojure -Sdeps '{:paths [\"src\" \"resources\" \"scripts\"]}' -M:dev -m obs08-scenario [out-dir]

  The scenario is deterministic and bounded.  It does NOT start or reset the
  local disposable infrastructure (Kafka 9094, Schema Registry 18081, Postgres
  15432) — it verifies it is reachable and fails clearly otherwise.

  Steps:

  1. Verify the local infra is reachable.
  2. Launch exactly ONE EXTERNAL observability application JVM (a real child
     process, not an in-process system) with a unique application id, state
     dir and consumer groups.  Every component is active: outbox publisher,
     Kafka Streams, fact consumer, rollup consumer, database, MCP and
     restricted nREPL.
  3. Gate readiness on the REAL MCP `get_observability_health` operation AND
     the REAL restricted nREPL `observability/op-list` call — never on
     component-presence assertions.
  4. Publish the golden fixtures (7 attempt events + 3 usage events) through
     the ACTUAL durable outbox and reconcile EXACT totals against the Avro
     topics and the Postgres rollups.
  5. Write a deliberately broker-ACKNOWLEDGED-but-not-yet-projected event,
     stop the external JVM by PID, and restart a NEW PID with the SAME
     application id / state dir / group ids.  Assert the acknowledged event
     survives and is projected exactly once, and that an explicit known-fact
     replay produces NO duplicate DB effects and NO rollup change.
  6. Create the final `user_id=local` run through the ACTUAL MCP
     initialize / tools/list / tools/call, retain the response plus run_id and
     out_dir, and verify user-run.json, its outbox event and the PG projection.
  7. Write a durable handoff document with the measured evidence.

  No paid model calls.  No DB seeding of expected facts.  No mocked Kafka.
  No sleep-only readiness.  No broad pkill."
  (:require [clojure.data.json :as json]
            [clojure.java.io :as io]
            [clojure.pprint]
            [clojure.string :as str]
            [next.jdbc :as jdbc]
            [next.jdbc.result-set :as rs]
            [observability.core :as core]
            [observability.db :as db]
            [observability.io :as obs-io]
            [observability.offset-store :as offset-store]
            [observability.schema-registry :as schema-registry]
            [observability.transport-test-support :as transport])
  (:import [java.time Instant]
           [java.util UUID]
           [org.apache.kafka.clients.admin AdminClient AdminClientConfig]
           [org.apache.kafka.clients.consumer KafkaConsumer ConsumerConfig]
           [org.apache.kafka.common.serialization StringDeserializer]
           [io.confluent.kafka.serializers KafkaAvroDeserializer]))

;; ---------------------------------------------------------------------------
;; Deterministic scenario constants
;; ---------------------------------------------------------------------------

(def ^:private scenario-run-id
  "A unique UUID run id for THIS scenario invocation.  The shared OutboxLine
  contract requires run-id to be a UUID.  A unique id keeps Kafka/Postgres
  verification isolated from other runs sharing the canonical topics, while
  the fixture event ids are derived from it so a replay within one invocation
  is byte-identical."
  (atom (str (UUID/randomUUID))))

(defn- run-id [] @scenario-run-id)

(def ^:private scenario-user-id "obs08-scenario-user")
(def ^:private scenario-node-a "obs08-node-a")
(def ^:private scenario-node-b "obs08-node-b")
(def ^:private scenario-node-c "obs08-node-c")
(def ^:private scenario-node-d "obs08-node-d")
(def ^:private scenario-hour "2026-11-13T10:00:00Z")

;; The golden fixture set: 7 attempt events + 3 usage events.  The expected
;; totals below are derived from the EXPLICIT domain semantics of those
;; events (per-attempt accepted head), never from an observed (possibly
;; broken) run.
;;
;;   node-a  att1 accepted (rev1) + usage-a (pointer att1)  → head=att1
;;   node-b  att2 failed (rev1) + usage-b (pointer att2), att3 accepted (rev1)
;;           → head=att3, usage-b points at a non-head attempt
;;   node-c  att4 accepted (rev1), att5 accepted (rev2) + usage-c (pointer att5)
;;           → head=att5 (later acceptance supersedes)
;;   node-d  att6 promoted (speculative), att7 rejected
;;           → head cleared (rejection of the current head)
;;
;; usage-a carries DISTINCT estimated (0.06) and actual (0.05) costs so the
;; estimated/actual separation is actually exercised.
(def ^:private expected
  {:node-a {:gross 0.05 :accepted 0.05 :estimated 0.06 :actual 0.05
            :execution 10.0 :wall 10.0}
   :node-b {:gross 0.03 :accepted 0.0 :estimated 0.03 :actual 0.03
            :execution 5.0 :wall 5.0}
   :node-c {:gross 0.02 :accepted 0.02 :estimated 0.02 :actual 0.02
            :execution 4.0 :wall 4.0}
   :node-d {:gross 0.0 :accepted 0.0 :estimated 0.0 :actual 0.0
            :execution 0.0 :wall 0.0}
   :run {:gross 0.10 :accepted 0.07 :estimated 0.11 :actual 0.10
         :execution 19.0 :wall 10.0}
   :user-hour {:gross 0.10 :accepted 0.07 :estimated 0.11 :actual 0.10
               :execution 19.0 :wall 10.0}})

(def ^:private attempt-event-count 7)
(def ^:private usage-event-count 3)
(def ^:private raw-event-count (+ attempt-event-count usage-event-count))

;; The pending event is a SINGLE extra accepted disposition on node-a
;; (`att8`, seq 11) written while the app is running, so the publisher
;; acknowledges it (broker-acked) and it must survive the restart and be
;; projected EXACTLY ONCE.  Because `att8` becomes node-a's new accepted head
;; and the node-a usage fact points at the now-superseded `att1`, node-a's
;; accepted spend drops to 0 — a non-trivial post-restart state that proves
;; the accepted-head fold actually re-ran after the restart (a quiet-time row
;; equality check would NOT catch a lost or duplicated pending event).
(def ^:private pending-attempt-event-count 1)
(def ^:private post-restart-raw-event-count (+ raw-event-count pending-attempt-event-count))
(def ^:private post-restart-attempt-fact-count (+ attempt-event-count pending-attempt-event-count))

(def ^:private expected-post-restart
  {:node-a {:gross 0.05 :accepted 0.0 :estimated 0.06 :actual 0.05
            :execution 10.0 :wall 10.0}
   :run {:gross 0.10 :accepted 0.02 :estimated 0.11 :actual 0.10
         :execution 19.0 :wall 10.0}
   :user-hour {:gross 0.10 :accepted 0.02 :estimated 0.11 :actual 0.10
               :execution 19.0 :wall 10.0}})

;; ---------------------------------------------------------------------------
;; Small utilities
;; ---------------------------------------------------------------------------

(defn- now-iso [] (.toString (Instant/now)))

(defn- uuid-str [] (str (UUID/randomUUID)))

(defn- mkdirs! [path] (.mkdirs (io/file path)) path)

(defn- write-line!
  "Append one JSON line to a file, creating parent directories."
  [path m]
  (let [f (io/file path)]
    (.mkdirs (.getParentFile f))
    (spit f (str (json/write-str m) "\n") :append true)))

(defn- read-lines
  "Read non-blank lines from a file, or [] when absent."
  [path]
  (let [f (io/file path)]
    (if (.exists f)
      (vec (remove str/blank? (str/split-lines (slurp f))))
      [])))

(defn- approx= [a b]
  (and (some? a) (some? b) (< (Math/abs (- (double a) (double b))) 1e-9)))

;; ---------------------------------------------------------------------------
;; Fixture events (deterministic, run-scoped)
;; ---------------------------------------------------------------------------

(defn- fixture-event-id
  "Deterministic UUID for fixture event `index` of THIS scenario invocation.

  Derived from the unique run-id so that (a) replaying the same invocation
  produces byte-identical event ids (idempotent dedupe) and (b) a fresh
  invocation never collides with a previous run's rows in observability_events
  (primary key event_id, ON CONFLICT DO NOTHING)."
  [index]
  (UUID/nameUUIDFromBytes
   (.getBytes (str "obs08-fixture|" (run-id) "|" index) "UTF-8")))

(defn- attempt-event
  "Build an outbox line for an attempt disposition event.

  `event-type` is `attempt:rev:<attempt-id>:<status>` (or `promote:`/`reject:`
  for the speculative transitions) so the Adapter derives the actual attempt
  identity, revision and status.  `attributes.attempt_id` is the explicit
  attempt pointer."
  [event-id event-type node-id status revision seq-no occurred-at attempt-id]
  {:schema-version 1
   :event-id event-id
   :fact-key (str event-type "|" (run-id) "|" node-id)
   :event-type event-type
   :run-id (run-id)
   :user-id scenario-user-id
   :occurred-at occurred-at
   :sequence-number seq-no
   :payload {"node_id" node-id
             "revision_id" revision
             "state" status
             "attempt_id" attempt-id}})

(defn- usage-event
  "Build an outbox line for a usage (stage-metric) event.

  `attempt-id` is the PRIMARY pointer (`usage.pricing[\"attempt_id\"]`).
  `estimated` and `actual` are separate so the estimated/actual separation is
  exercised; gross follows actual (the Adapter uses actual_cost_usd for gross)."
  [event-id node-id attempt-id estimated actual duration wall seq-no occurred-at]
  {:schema-version 1
   :event-id event-id
   :fact-key (str "stage-metric|" (run-id) "|" node-id)
   :event-type "stage-metric:execute"
   :run-id (run-id)
   :user-id scenario-user-id
   :occurred-at occurred-at
   :sequence-number seq-no
   :payload {"node_id" node-id
             "stage" "execute"
             "model" "obs08-test-model"
             "input_tokens" 100
             "output_tokens" 50
             "duration_seconds" duration
             "wall_seconds" wall
             "estimated_cost_usd" estimated
             "actual_cost_usd" actual
             "status" "done"
             "pricing" {"attempt_id" attempt-id}}})

(defn- fixture-events
  "The golden fixture event lines, in order (7 attempts + 3 usage).

  Deterministic event ids make a replay byte-identical and idempotent."
  []
  [(attempt-event (str (fixture-event-id 1))
                  "attempt:rev1:att1:accepted" scenario-node-a "accepted" "rev1" 1
                  "2026-11-13T10:00:00Z" "att1")
   (usage-event (str (fixture-event-id 11)) scenario-node-a "att1" 0.06 0.05 10.0 10.0 2
                "2026-11-13T10:00:01Z")
   (attempt-event (str (fixture-event-id 2))
                  "attempt:rev1:att2:failed" scenario-node-b "failed" "rev1" 3
                  "2026-11-13T10:00:02Z" "att2")
   (usage-event (str (fixture-event-id 12)) scenario-node-b "att2" 0.03 0.03 5.0 5.0 4
                "2026-11-13T10:00:03Z")
   (attempt-event (str (fixture-event-id 3))
                  "attempt:rev1:att3:accepted" scenario-node-b "accepted" "rev1" 5
                  "2026-11-13T10:00:04Z" "att3")
   (attempt-event (str (fixture-event-id 4))
                  "attempt:rev1:att4:accepted" scenario-node-c "accepted" "rev1" 6
                  "2026-11-13T10:00:05Z" "att4")
   (attempt-event (str (fixture-event-id 5))
                  "attempt:rev2:att5:accepted" scenario-node-c "accepted" "rev2" 7
                  "2026-11-13T10:00:06Z" "att5")
   (usage-event (str (fixture-event-id 13)) scenario-node-c "att5" 0.02 0.02 4.0 4.0 8
                "2026-11-13T10:00:07Z")
   (attempt-event (str (fixture-event-id 6))
                  "promote:att6:accepted" scenario-node-d "promoted" "" 9
                  "2026-11-13T10:00:08Z" "att6")
   (attempt-event (str (fixture-event-id 7))
                  "reject:att7:recorded" scenario-node-d "rejected" "" 10
                  "2026-11-13T10:00:09Z" "att7")])

(defn- pending-event
  "The deliberately broker-ACKNOWLEDGED-but-not-yet-projected event.

  A single extra attempt disposition on node-a with a deterministic event id
  derived from the run id (index 21, distinct from the golden fixtures).  It
  is written to the outbox while the app is running; once the publisher
  checkpoint covers it the broker has acknowledged it.  It must survive the
  restart and be projected exactly once."
  []
  (attempt-event (str (fixture-event-id 21))
                 "attempt:rev1:att8:accepted" scenario-node-a "accepted" "rev1" 11
                 "2026-11-13T10:00:10Z" "att8"))

(defn- fixture-outbox-path
  "The durable outbox path for THIS scenario's run.

  Returned as a CANONICAL ABSOLUTE path: the publisher keys its checkpoint
  offset by the absolute path it discovers (`discover-outbox-files` returns
  `.getAbsolutePath`), so the scenario MUST read the checkpoint with the same
  absolute string or `read-offset` returns nil and the checkpoint looks stuck
  at 0 even though every line was acknowledged."
  [config]
  (-> (io/file (:user-run/root config) (run-id) ".observability" "outbox.jsonl")
      (.getAbsolutePath)))

;; ---------------------------------------------------------------------------
;; Infra checks
;; ---------------------------------------------------------------------------

(defn- admin-client [bootstrap]
  (AdminClient/create
   (doto (java.util.Properties.)
     (.put AdminClientConfig/BOOTSTRAP_SERVERS_CONFIG bootstrap))))

(defn- check-infra!
  "Verify Kafka, Schema Registry and Postgres are reachable.  Throws with a
  clear message otherwise.  Does not start or reset anything."
  [config]
  (with-open [admin (admin-client (:kafka/bootstrap-servers config))]
    (-> admin (.describeCluster) (.nodes) (.get 10 java.util.concurrent.TimeUnit/SECONDS)))
  (let [registry (schema-registry/confluent-schema-registry (:schema-registry/url config))]
    (obs-io/register-schema! registry "obs08-probe-value"
                             "{\"type\":\"record\",\"name\":\"Probe\",\"fields\":[]}"))
  (let [ds (db/make-pool (:jdbc/url config) (:jdbc/user config) (:jdbc/password config))]
    (try
      (db/run-migrations! ds)
      (with-open [conn (.getConnection ds)]
        (when-not (.isValid conn 5)
          (throw (ex-info "Postgres connection not valid" {}))))
      (finally (.close ^java.lang.AutoCloseable ds)))))

;; ---------------------------------------------------------------------------
;; Kafka verification consumer
;; ---------------------------------------------------------------------------

(defn- kafka-consumer
  "A KafkaAvro consumer over the given topics with a unique group and an
  earliest reset, used only for verification reads.  Uses read_committed so
  it observes exactly the committed output the DB projection sees (the
  rollups topic is produced under exactly_once_v2)."
  [config topics]
  (let [props (doto (java.util.Properties.)
                (.put ConsumerConfig/BOOTSTRAP_SERVERS_CONFIG (:kafka/bootstrap-servers config))
                (.put ConsumerConfig/GROUP_ID_CONFIG (str "obs08-verify-" (uuid-str)))
                (.put ConsumerConfig/KEY_DESERIALIZER_CLASS_CONFIG StringDeserializer)
                (.put ConsumerConfig/VALUE_DESERIALIZER_CLASS_CONFIG KafkaAvroDeserializer)
                (.put "schema.registry.url" (:schema-registry/url config))
                (.put "specific.avro.reader" "false")
                (.put ConsumerConfig/AUTO_OFFSET_RESET_CONFIG "earliest")
                (.put ConsumerConfig/ENABLE_AUTO_COMMIT_CONFIG "false")
                (.put ConsumerConfig/ISOLATION_LEVEL_CONFIG "read_committed"))
        consumer (KafkaConsumer. props)]
    (.subscribe consumer topics)
    consumer))

(defn- drain-topic
  "Poll a consumer until `pred` is satisfied or `timeout-ms` elapses.
  Returns the accumulated records."
  [^KafkaConsumer consumer pred timeout-ms]
  (let [deadline (+ (System/currentTimeMillis) timeout-ms)
        acc (atom [])]
    (while (and (not (pred @acc)) (< (System/currentTimeMillis) deadline))
      (let [records (.poll consumer (java.time.Duration/ofMillis 500))]
        (doseq [r records] (swap! acc conj r))))
    @acc))

(defn- record-run-id
  "Extract the run_id string from an Avro ConsumerRecord value."
  [^org.apache.kafka.clients.consumer.ConsumerRecord r]
  (let [v (.value r)]
    (when (instance? org.apache.avro.generic.GenericRecord v)
      (let [rid (.get ^org.apache.avro.generic.GenericRecord v "run_id")]
        (when rid (str rid))))))

(defn- record-event-id
  "Extract the event_id string from an Avro ConsumerRecord value."
  [^org.apache.kafka.clients.consumer.ConsumerRecord r]
  (let [v (.value r)]
    (when (instance? org.apache.avro.generic.GenericRecord v)
      (let [eid (.get ^org.apache.avro.generic.GenericRecord v "event_id")]
        (when eid (str eid))))))

;; ---------------------------------------------------------------------------
;; Postgres reads
;; ---------------------------------------------------------------------------

(defn- pg-node-rollup [ds node-id]
  (jdbc/execute-one! ds
    ["SELECT * FROM node_rollups WHERE run_id = ? AND node_id = ?" (run-id) node-id]
    {:builder-fn rs/as-unqualified-lower-maps}))

(defn- pg-run-rollup [ds]
  (jdbc/execute-one! ds ["SELECT * FROM run_rollups WHERE run_id = ?" (run-id)]
                     {:builder-fn rs/as-unqualified-lower-maps}))

(defn- pg-user-rollup [ds]
  (jdbc/execute-one! ds
    ["SELECT * FROM user_rollups WHERE user_id = ? AND period_start = ?::timestamptz"
     scenario-user-id scenario-hour]
    {:builder-fn rs/as-unqualified-lower-maps}))

(defn- count-events [ds]
  (:cnt (jdbc/execute-one! ds
         ["SELECT COUNT(*) AS cnt FROM observability_events WHERE run_id = ?" (run-id)]
         {:builder-fn rs/as-unqualified-lower-maps})))

(defn- count-attempt-facts [ds]
  (:cnt (jdbc/execute-one! ds
         ["SELECT COUNT(*) AS cnt FROM attempt_facts WHERE run_id = ?" (run-id)]
         {:builder-fn rs/as-unqualified-lower-maps})))

(defn- count-event-by-id [ds event-id]
  (:cnt (jdbc/execute-one! ds
         ["SELECT COUNT(*) AS cnt FROM observability_events WHERE event_id = ?::uuid" event-id]
         {:builder-fn rs/as-unqualified-lower-maps})))

(defn- row->metrics [row]
  {:gross (:gross_spend_usd row)
   :accepted (:accepted_spend_usd row)
   :estimated (:estimated_spend_usd row)
   :actual (:actual_spend_usd row)
   :execution (:execution_seconds row)
   :wall (:wall_seconds row)})

;; ---------------------------------------------------------------------------
;; Assertions
;; ---------------------------------------------------------------------------

(def ^:private failures (atom []))

(defn- check!
  "Record a named assertion.  Returns the boolean result."
  [label ok? detail]
  (when-not ok? (swap! failures conj {:label label :detail detail}))
  (println (format "  [%s] %s%s"
                   (if ok? "PASS" "FAIL") label
                   (if ok? "" (str "  -- " (pr-str detail)))))
  (flush)
  ok?)

(defn- check-metrics!
  "Assert every metric of a rollup row against expected constants."
  [label actual expected-metrics]
  (check! (str label " gross") (approx= (:gross actual) (:gross expected-metrics))
          {:actual (:gross actual) :expected (:gross expected-metrics)})
  (check! (str label " accepted") (approx= (:accepted actual) (:accepted expected-metrics))
          {:actual (:accepted actual) :expected (:accepted expected-metrics)})
  (check! (str label " estimated") (approx= (:estimated actual) (:estimated expected-metrics))
          {:actual (:estimated actual) :expected (:estimated expected-metrics)})
  (check! (str label " actual") (approx= (:actual actual) (:actual expected-metrics))
          {:actual (:actual actual) :expected (:actual expected-metrics)})
  (check! (str label " execution") (approx= (:execution actual) (:execution expected-metrics))
          {:actual (:execution actual) :expected (:execution expected-metrics)})
  (check! (str label " wall") (approx= (:wall actual) (:wall expected-metrics))
          {:actual (:wall actual) :expected (:wall expected-metrics)}))

;; ---------------------------------------------------------------------------
;; MCP / nREPL calls (real endpoints)
;; ---------------------------------------------------------------------------

(defn- mcp-call
  "Call an MCP tool over the real Streamable HTTP endpoint, returning the
  structuredContent map."
  [port name args]
  (get-in (transport/request port (transport/call-tool name args))
          [:body "result" "structuredContent"]))

(defn- mcp-initialize
  "Perform the real MCP initialize handshake, returning the response body."
  [port]
  (get-in (transport/request port transport/initialize) [:body "result"]))

(defn- mcp-list-tools
  "Perform the real MCP tools/list call, returning the tool names."
  [port]
  (let [body (get-in (transport/request port transport/list-tools) [:body "result"])]
    (mapv #(get % "name") (get body "tools"))))

(defn- nrepl-op-list
  "Perform the REAL restricted nREPL `observability/op-list` call, returning
  the parsed result map (or nil on failure)."
  [port]
  (try
    (transport/nrepl-call port {:op "observability/op-list"})
    (catch Exception _ nil)))

;; ---------------------------------------------------------------------------
;; External application JVM control
;; ---------------------------------------------------------------------------

(defn- app-env
  "The environment for the external app JVM: unique application id, state
  dir, consumer groups and durable roots under the scenario output dir."
  [config]
  {"OBS_KAFKA_BOOTSTRAP_SERVERS" (:kafka/bootstrap-servers config)
   "OBS_SCHEMA_REGISTRY_URL" (:schema-registry/url config)
   "OBS_JDBC_URL" (:jdbc/url config)
   "OBS_JDBC_USER" (:jdbc/user config)
   "OBS_JDBC_PASSWORD" (:jdbc/password config)
   "OBS_OUTBOX_ROOT" (:outbox/path config)
   "OBS_USER_RUN_ROOT" (:user-run/root config)
   "OBS_STREAMS_APPLICATION_ID" (:streams/application-id config)
   "OBS_STREAMS_STATE_DIR" (:streams/state-dir config)
   "OBS_FACT_CONSUMER_GROUP" (:consumer/fact-group config)
   "OBS_ROLLUP_CONSUMER_GROUP" (:consumer/rollup-group config)
   "OBS_MCP_PORT" "0"
   "OBS_NREPL_PORT" "0"
   "OBS_READY_TIMEOUT_MS" "120000"})

(defn- launch-app!
  "Launch a NEW external observability application JVM as a child process.

  Returns {:process <Process> :pid <long> :log <path> :marker <string>}.
  The JVM carries a unique `-Dobs08.scenario.id=<marker>` system property so
  the scenario can count exactly the app JVMs belonging to THIS invocation
  (never a broad pkill)."
  [config out-dir tag]
  (let [marker (str (run-id) "-" tag)
        log (str out-dir "/app-" tag ".log")
        pb (ProcessBuilder. ["clojure" "-Sdeps"
                             "{:paths [\"src\" \"resources\" \"scripts\"]}"
                             (str "-J-Dobs08.scenario.id=" marker)
                             "-M:dev" "-m" "observability.core"])
        env (.environment pb)]
    (doseq [[k v] (app-env config)] (.put env k v))
    (.redirectErrorStream pb true)
    (.redirectOutput pb (io/file log))
    (let [process (.start pb)]
      {:process process :pid (.pid process) :log log :marker marker})))

(defn- app-pids
  "The PIDs of app JVMs carrying `marker` (via pgrep -f).  Returns a vector
  of longs.  Never uses a broad process-name kill."
  [marker]
  (let [{:keys [exit out]}
        (try
          (let [pb (ProcessBuilder. ["pgrep" "-f" (str "obs08.scenario.id=" marker)])
                p (.start pb)]
            {:exit (.waitFor p)
             :out (slurp (.getInputStream p))})
          (catch Exception _ {:exit 1 :out ""}))]
    (if (zero? exit)
      (vec (keep #(try (Long/parseLong (str/trim %)) (catch Exception _ nil))
                 (str/split-lines out)))
      [])))

(defn- wait-for-ports!
  "Poll the app log for the printed MCP and nREPL ports, or timeout.
  Returns {:mcp-port <int> :nrepl-port <int>} or nil."
  [log timeout-ms]
  (let [deadline (+ (System/currentTimeMillis) timeout-ms)]
    (loop []
      (let [text (if (.exists (io/file log)) (slurp (io/file log)) "")
            mcp (some-> (re-find #"obs-08 mcp-port: (\d+)" text) second Long/parseLong)
            nrepl (some-> (re-find #"obs-08 nrepl-port: (\d+)" text) second Long/parseLong)]
        (cond
          (and mcp nrepl) {:mcp-port (int mcp) :nrepl-port (int nrepl)}
          (>= (System/currentTimeMillis) deadline) nil
          :else (do (Thread/sleep 500) (recur)))))))

(defn- wait-for-ready!
  "Gate readiness on the REAL MCP get_observability_health AND the REAL
  restricted nREPL op-list call.  Returns {:ready? <bool> :health <map>
  :op-list <map>}."
  [mcp-port nrepl-port timeout-ms]
  (let [deadline (+ (System/currentTimeMillis) timeout-ms)]
    (loop []
      (let [health (try (mcp-call mcp-port "get_observability_health" {})
                        (catch Exception _ nil))
            op-list (nrepl-op-list nrepl-port)
            healthy? (and (true? (get health "ok?"))
                          (every? #(= "ok" (get-in health ["result" % "status"]))
                                  ["publisher" "streams" "fact-consumer"
                                   "rollup-consumer" "database"])
                          (true? (get op-list "ok?"))
                          (seq (get-in op-list ["result" "tools"])))]
        (cond
          healthy? {:ready? true :health health :op-list op-list}
          (>= (System/currentTimeMillis) deadline)
          {:ready? false :health health :op-list op-list}
          :else (do (Thread/sleep 1000) (recur)))))))

(defn- stop-app!
  "Stop an external app JVM by PID: destroy, wait bounded, then destroyForcibly.
  Returns true when the process is no longer alive."
  [^Process process timeout-ms]
  (when (.isAlive process)
    (.destroy process)
    (let [deadline (+ (System/currentTimeMillis) timeout-ms)]
      (while (and (.isAlive process) (< (System/currentTimeMillis) deadline))
        (Thread/sleep 200))
      (when (.isAlive process)
        (.destroyForcibly process)
        (.waitFor process 30 java.util.concurrent.TimeUnit/SECONDS))))
  (not (.isAlive process)))

(defn- assert-single-app!
  "Assert exactly ONE app JVM for THIS invocation is running, and that it is
  the launched PID.  Returns the PID vector."
  [marker launched-pid]
  (let [pids (app-pids marker)]
    (check! "exactly one app JVM for this invocation"
            (and (= 1 (count pids)) (= launched-pid (first pids)))
            {:pids pids :launched launched-pid})
    pids))

;; ---------------------------------------------------------------------------
;; Scenario config
;; ---------------------------------------------------------------------------

(defn- scenario-config
  "Build the scenario config: unique application id, consumer groups and
  Streams state dir, durable roots under the scenario output directory."
  [out-dir]
  (let [base (core/config-from-env {})
        suffix (subs (str (UUID/randomUUID)) 0 8)
        runs-root (str out-dir "/runs")]
    (assoc base
           ;; The outbox discovery root must contain the durable run dirs:
           ;; discover-outbox-files walks <root>/**/.observability/outbox.jsonl.
           :outbox/path runs-root
           :user-run/root runs-root
           :streams/application-id (str "obs08-scenario-" suffix)
           :streams/state-dir (str out-dir "/streams")
           :consumer/fact-group (str "obs08-fact-" suffix)
           :consumer/rollup-group (str "obs08-rollup-" suffix))))

;; ---------------------------------------------------------------------------
;; Outbox publishing
;; ---------------------------------------------------------------------------

(defn- outbox-checkpoint
  "Read the publisher checkpoint offset for the fixture outbox file."
  [config]
  (let [store (offset-store/file-offset-store (:outbox/path config))]
    (or (obs-io/read-offset store (fixture-outbox-path config)) 0)))

(defn- wait-for-checkpoint!
  "Wait until the publisher checkpoint covers `expected-bytes`, or timeout.
  Returns the observed offset."
  [config expected-bytes timeout-ms]
  (let [deadline (+ (System/currentTimeMillis) timeout-ms)]
    (loop []
      (let [offset (outbox-checkpoint config)]
        (if (or (>= offset expected-bytes) (>= (System/currentTimeMillis) deadline))
          offset
          (do (Thread/sleep 1000) (recur)))))))

(defn- publish-events!
  "Append `events` to the durable outbox and wait for the publisher to
  acknowledge every line.  Returns {:bytes <n> :offset <n> :acked? <bool>}."
  [config events]
  (let [path (fixture-outbox-path config)]
    (doseq [event events] (write-line! path event))
    (let [expected-bytes (.length (io/file path))
          offset (wait-for-checkpoint! config expected-bytes 90000)]
      (check! "outbox fully acknowledged" (>= offset expected-bytes)
              {:offset offset :bytes expected-bytes})
      {:bytes expected-bytes :offset offset :acked? (>= offset expected-bytes)})))

;; ---------------------------------------------------------------------------
;; Verification steps
;; ---------------------------------------------------------------------------

(defn- wait-for-projection!
  "Poll Postgres until the run rollup exists with the expected gross, or
  timeout.  Returns the row or nil."
  [ds timeout-ms]
  (let [deadline (+ (System/currentTimeMillis) timeout-ms)]
    (loop []
      (let [row (pg-run-rollup ds)]
        (if (or (and row (approx= (:gross_spend_usd row) (:gross (:run expected))))
                (>= (System/currentTimeMillis) deadline))
          row
          (do (Thread/sleep 1000) (recur)))))))

(defn- wait-for-post-restart-rollups!
  "Poll Postgres until the node-a, run and user-hour rollups all carry the
  expected post-restart accepted spend, or timeout.  The raw event row lands
  before the Streams -> rollups topic -> projection chain settles; on timeout
  the caller's checks still fail with their labelled detail."
  [ds timeout-ms]
  (let [deadline (+ (System/currentTimeMillis) timeout-ms)
        settled? (fn []
                   (let [node-a (pg-node-rollup ds scenario-node-a)
                         run-row (pg-run-rollup ds)
                         user-row (pg-user-rollup ds)]
                     (and node-a run-row user-row
                          (approx= (:accepted_spend_usd node-a)
                                   (get-in expected-post-restart [:node-a :accepted]))
                          (approx= (:accepted_spend_usd run-row)
                                   (get-in expected-post-restart [:run :accepted]))
                          (approx= (:accepted_spend_usd user-row)
                                   (get-in expected-post-restart [:user-hour :accepted])))))]
    (loop []
      (when-not (or (settled?) (>= (System/currentTimeMillis) deadline))
        (Thread/sleep 1000)
        (recur)))))

(defn- verify-kafka!
  "Read the attempts/usage/rollups topics and assert the exact fixture counts
  for THIS scenario's run id."
  [config]
  (let [consumer (kafka-consumer config ["attempts" "usage" "rollups"])
        rid (run-id)]
    (try
      (let [records (drain-topic consumer
                                 (fn [acc]
                                   (let [mine (filter #(= rid (record-run-id %)) acc)
                                         by-topic (group-by #(.topic %) mine)]
                                     (and (>= (count (get by-topic "attempts" [])) attempt-event-count)
                                          (>= (count (get by-topic "usage" [])) usage-event-count)
                                          (>= (count (get by-topic "rollups" [])) 1))))
                                 60000)
            mine (filter #(= rid (record-run-id %)) records)
            by-topic (group-by #(.topic %) mine)
            attempts (get by-topic "attempts" [])
            usage (get by-topic "usage" [])
            rollups (get by-topic "rollups" [])]
        (check! "kafka attempts count" (= attempt-event-count (count attempts))
                {:actual (count attempts) :expected attempt-event-count})
        (check! "kafka usage count" (= usage-event-count (count usage))
                {:actual (count usage) :expected usage-event-count})
        (check! "kafka rollups present" (pos? (count rollups))
                {:actual (count rollups)})
        {:attempts (count attempts) :usage (count usage) :rollups (count rollups)})
      (finally (.close consumer)))))

(defn- verify-postgres!
  "Assert the exact Postgres rollup totals and fact counts."
  [ds]
  (let [node-a (pg-node-rollup ds scenario-node-a)
        node-b (pg-node-rollup ds scenario-node-b)
        node-c (pg-node-rollup ds scenario-node-c)
        node-d (pg-node-rollup ds scenario-node-d)
        run-row (pg-run-rollup ds)
        user-row (pg-user-rollup ds)]
    (check! "postgres node-a rollup exists" (some? node-a) {})
    (check! "postgres node-b rollup exists" (some? node-b) {})
    (check! "postgres node-c rollup exists" (some? node-c) {})
    (check! "postgres node-d rollup exists" (some? node-d) {})
    (when node-a (check-metrics! "pg node-a" (row->metrics node-a) (:node-a expected)))
    (when node-b (check-metrics! "pg node-b" (row->metrics node-b) (:node-b expected)))
    (when node-c (check-metrics! "pg node-c" (row->metrics node-c) (:node-c expected)))
    (when node-d (check-metrics! "pg node-d" (row->metrics node-d) (:node-d expected)))
    (check! "postgres run rollup exists" (some? run-row) {})
    (when run-row (check-metrics! "pg run" (row->metrics run-row) (:run expected)))
    (check! "postgres user-hour rollup exists" (some? user-row) {})
    (when user-row (check-metrics! "pg user-hour" (row->metrics user-row) (:user-hour expected)))
    (let [events (count-events ds)
          facts (count-attempt-facts ds)]
      (check! "postgres raw event count" (= raw-event-count events)
              {:actual events :expected raw-event-count})
      (check! "postgres attempt fact count" (= attempt-event-count facts)
              {:actual facts :expected attempt-event-count}))
    {:node-a (when node-a (row->metrics node-a))
     :node-b (when node-b (row->metrics node-b))
     :node-c (when node-c (row->metrics node-c))
     :node-d (when node-d (row->metrics node-d))
     :run (when run-row (row->metrics run-row))
     :user-hour (when user-row (row->metrics user-row))
     :raw-events (count-events ds)
     :attempt-facts (count-attempt-facts ds)}))

;; ---------------------------------------------------------------------------
;; Full process restart + acknowledged-not-projected event + duplicate replay
;; ---------------------------------------------------------------------------

(defn- with-share-lock
  "Run `f` while holding `LOCK TABLE observability_events IN SHARE MODE` on a
  DEDICATED connection with autocommit disabled and `SET LOCAL
  lock_timeout='5s'`.

  SHARE mode blocks the fact consumer's `INSERT INTO observability_events`
  (so no projection can slip in) while still permitting SELECT (so the
  scenario can count).  The lock is local, test-only and non-destructive; it
  is ALWAYS released in a finally block (rollback), even on error, and the
  connection is always closed.  Returns whatever `f` returns."
  [ds f]
  (with-open [conn (.getConnection ds)]
    (try
      (.setAutoCommit conn false)
      (with-open [stmt (.createStatement conn)]
        (.execute stmt "SET LOCAL lock_timeout = '5s'")
        (.execute stmt "LOCK TABLE observability_events IN SHARE MODE"))
      (f)
      (finally
        (try (.rollback conn) (catch Exception _ nil))))))

(defn- verify-restart!
  "Stop the external app JVM by PID, restart a NEW PID with the SAME
  application id / state dir / group ids, and prove:

   - the deliberately broker-ACKNOWLEDGED-but-not-yet-projected event is
     projected exactly once after the restart (no loss),
   - an explicit known-fact replay produces NO duplicate DB effects and NO
     rollup change.

  `phase1` is the running phase-1 handle {:process :pid :marker :mcp-port
  :nrepl-port}.  Returns a map of measured evidence.

  The 'acknowledged-but-not-yet-projected' window is made DETERMINISTIC, not
  raced: a dedicated transaction connection holds `LOCK TABLE
  observability_events IN SHARE MODE` (autocommit off, `lock_timeout='5s'`)
  across the whole window.  SHARE mode blocks the fact consumer's INSERT but
  permits SELECT, so the scenario can assert that the pending event is NOT
  projected before the restart (count 0) while the broker has acknowledged it.
  The lock is released BEFORE phase-2 startup so the restarted consumer can
  project the event exactly once."
  [config out-dir phase1]
  (let [pending (pending-event)
        pending-id (:event-id pending)
        ds (db/make-pool (:jdbc/url config) (:jdbc/user config) (:jdbc/password config))]
    (try
      (let [path (fixture-outbox-path config)
            ;; Hold the share lock across the ENTIRE pending window: the
            ;; pre-append check, the broker ACK wait, the phase-1 stop and the
            ;; post-stop check.  It is released (rollback) before phase-2
            ;; startup so the restarted consumer can project the event.
            projected-before (with-share-lock
                     ds
                     (fn []
                       ;; --- pre-append: nothing projected yet --------------
                       (let [before-append (count-event-by-id ds pending-id)]
                         (check! "pending event not projected before append"
                                 (= 0 before-append)
                                 {:count before-append}))

                       ;; --- write the pending event while phase 1 runs -----
                       ;; Stop the JVM IMMEDIATELY after the publisher
                       ;; acknowledges the line.  The share lock guarantees the
                       ;; fact consumer cannot project it before the stop, so
                       ;; the acknowledged-but-not-yet-projected window is
                       ;; deterministic rather than a race.
                       (println "  -- writing the pending (acknowledged-but-not-yet-projected) event")
                       (write-line! path pending)
                       (let [expected-bytes (.length (io/file path))
                             offset (wait-for-checkpoint! config expected-bytes 60000)]
                         (check! "pending event acknowledged by the broker"
                                 (>= offset expected-bytes)
                                 {:offset offset :bytes expected-bytes}))

                       ;; --- stop phase 1 by PID ---------------------------
                       (println "  -- stopping phase-1 app JVM (pid" (:pid phase1) ")")
                       (let [stopped? (stop-app! (:process phase1) 30000)]
                         (check! "phase-1 app JVM stopped by PID" stopped? {:pid (:pid phase1)})
                         (check! "no app JVM remains for this invocation after stop"
                                 (empty? (app-pids (:marker phase1)))
                                 {:pids (app-pids (:marker phase1))}))

                       ;; --- post-stop, still under the lock ----------------
                       ;; The projection is provably blocked: the count MUST be
                       ;; 0 here even though the event is broker-acked.
                       (let [projected-before (count-event-by-id ds pending-id)]
                         (check! "pending event not projected before restart (share lock held)"
                                 (= 0 projected-before)
                                 {:count projected-before})
                         projected-before)))]
        ;; Lock released here (rollback in with-share-lock's finally) BEFORE
        ;; phase-2 startup.
        ;; The pending event must be in Kafka (broker-acked) even though
        ;; phase 1 is stopped.
        (let [in-kafka? (try
                            (let [consumer (kafka-consumer config ["attempts"])]
                              (try
                                (let [records (drain-topic consumer
                                                           (fn [acc]
                                                             (some #(= pending-id (record-event-id %)) acc))
                                                           30000)]
                                  (boolean (some #(= pending-id (record-event-id %)) records)))
                                (finally (.close consumer))))
                            (catch Exception _ false))]
            (check! "pending event present in Kafka after phase-1 stop" in-kafka?
                    {:event-id pending-id}))

          ;; --- restart a NEW PID with the SAME ids --------------------------
          (println "  -- restarting a NEW app JVM with the same ids")
          (let [phase2 (launch-app! config out-dir "phase2")]
            (try
              (check! "restart produced a NEW PID"
                      (not= (:pid phase1) (:pid phase2))
                      {:phase1 (:pid phase1) :phase2 (:pid phase2)})
              (let [ports (wait-for-ports! (:log phase2) 120000)]
                (check! "restarted app printed its ports" (some? ports) {:ports ports})
                (when ports
                  (let [ready (wait-for-ready! (:mcp-port ports) (:nrepl-port ports) 120000)]
                    (check! "restarted app is ready (MCP health + nREPL op-list)"
                            (:ready? ready) {:health (:health ready)})
                    (assert-single-app! (:marker phase2) (:pid phase2))
                    ;; The pending event must now be projected exactly once.
                    (let [deadline (+ (System/currentTimeMillis) 60000)]
                      (loop []
                        (when (and (< (count-event-by-id ds pending-id) 1)
                                   (< (System/currentTimeMillis) deadline))
                          (Thread/sleep 1000) (recur))))
                    (check! "pending event projected exactly once after restart"
                            (= 1 (count-event-by-id ds pending-id))
                            {:count (count-event-by-id ds pending-id)})
                    (let [projected-after (count-event-by-id ds pending-id)]
                      ;; Rollups settle asynchronously after the raw row lands.
                      (wait-for-post-restart-rollups! ds 60000)

                      ;; --- post-restart DB state equals the EXPECTED state ----
                  ;; Quiet-time row equality is insufficient: the pending
                  ;; event must have actually changed the accepted head, so
                  ;; node-a accepted drops to 0 and the run/user accepted
                  ;; drop to 0.02.  Assert the FULL expected state.
                  (let [node-a (pg-node-rollup ds scenario-node-a)
                        run-row (pg-run-rollup ds)
                        user-row (pg-user-rollup ds)]
                    (check! "post-restart node-a rollup exists" (some? node-a) {})
                    (when node-a
                      (check-metrics! "post-restart pg node-a"
                                      (row->metrics node-a)
                                      (:node-a expected-post-restart)))
                    (check! "post-restart run rollup exists" (some? run-row) {})
                    (when run-row
                      (check-metrics! "post-restart pg run"
                                      (row->metrics run-row)
                                      (:run expected-post-restart)))
                    (check! "post-restart user-hour rollup exists" (some? user-row) {})
                    (when user-row
                      (check-metrics! "post-restart pg user-hour"
                                      (row->metrics user-row)
                                      (:user-hour expected-post-restart)))
                    (check! "post-restart raw event count"
                            (= post-restart-raw-event-count (count-events ds))
                            {:actual (count-events ds)
                             :expected post-restart-raw-event-count})
                    (check! "post-restart attempt fact count"
                            (= post-restart-attempt-fact-count (count-attempt-facts ds))
                            {:actual (count-attempt-facts ds)
                             :expected post-restart-attempt-fact-count}))

                  ;; --- explicit known-fact replay -------------------------
                  (let [before-events (count-events ds)
                        before-facts (count-attempt-facts ds)
                        before-run (pg-run-rollup ds)
                        before-node-a (pg-node-rollup ds scenario-node-a)]
                    (println "  -- replaying the known golden fixtures")
                    (publish-events! config (fixture-events))
                    (Thread/sleep 5000)
                    (let [after-events (count-events ds)
                          after-facts (count-attempt-facts ds)
                          after-run (pg-run-rollup ds)
                          after-node-a (pg-node-rollup ds scenario-node-a)]
                      (check! "replay: no duplicate raw events"
                              (and (= before-events after-events)
                                   (= post-restart-raw-event-count after-events))
                              {:before before-events :after after-events
                               :expected post-restart-raw-event-count})
                      (check! "replay: no duplicate attempt facts"
                              (and (= before-facts after-facts)
                                   (= post-restart-attempt-fact-count after-facts))
                              {:before before-facts :after after-facts
                               :expected post-restart-attempt-fact-count})
                      (check! "replay: run rollup unchanged"
                              (and before-run after-run
                                   (approx= (:gross_spend_usd before-run) (:gross_spend_usd after-run))
                                   (approx= (:accepted_spend_usd before-run) (:accepted_spend_usd after-run))
                                   (approx= (:accepted_spend_usd after-run)
                                            (get-in expected-post-restart [:run :accepted])))
                              {:before (when before-run (row->metrics before-run))
                               :after (when after-run (row->metrics after-run))
                               :expected (:run expected-post-restart)})
                      (check! "replay: node-a rollup unchanged"
                              (and before-node-a after-node-a
                                   (approx= (:accepted_spend_usd before-node-a)
                                            (:accepted_spend_usd after-node-a))
                                   (approx= (:accepted_spend_usd after-node-a)
                                            (get-in expected-post-restart [:node-a :accepted])))
                              {:before (when before-node-a (row->metrics before-node-a))
                               :after (when after-node-a (row->metrics after-node-a))
                               :expected (:node-a expected-post-restart)}))
                    {:before {:events before-events :facts before-facts}
                     :after {:events (count-events ds) :facts (count-attempt-facts ds)}})
                  {:phase2 {:pid (:pid phase2) :mcp-port (:mcp-port ports)
                            :nrepl-port (:nrepl-port ports)}
                   :pending-event pending-id
                   :projected-before-stop projected-before
                   :projected-after-restart projected-after}))))
              (finally
                (println "  -- stopping phase-2 app JVM (pid" (:pid phase2) ")")
                (stop-app! (:process phase2) 30000)))))
      (finally (.close ^java.lang.AutoCloseable ds)))))

;; ---------------------------------------------------------------------------
;; Local user run via the real MCP endpoint
;; ---------------------------------------------------------------------------

(defn- verify-local-user-run!
  "Create the final `user_id=local` run through the ACTUAL MCP
  initialize / tools/list / tools/call, retain the response plus run_id and
  out_dir, and verify user-run.json, its outbox event and the PG projection."
  [config mcp-port]
  (let [init (mcp-initialize mcp-port)
        tools (mcp-list-tools mcp-port)
        request-id (str "obs08-local-" (uuid-str))
        response (mcp-call mcp-port "create_user_run"
                           {:user-id "local" :request-id request-id})
        run-id (get-in response ["result" "run" "run-id"])
        out-dir (get-in response ["result" "out-dir"])]
    (check! "MCP initialize succeeded" (some? init) {:init init})
    (check! "MCP tools/list includes create_user_run"
            (some #{"create_user_run"} tools) {:tools tools})
    (check! "create_user_run ok" (true? (get response "ok?")) response)
    (check! "create_user_run created" (true? (get-in response ["result" "created?"])) response)
    (check! "create_user_run out-dir present" (some? out-dir) {:out-dir out-dir})
    (when run-id
      (let [run-file (str out-dir "/user-run.json")
            outbox-file (str out-dir "/.observability/outbox.jsonl")]
        (check! "user-run.json exists" (.exists (io/file run-file)) {:path run-file})
        (check! "user-run outbox exists" (.exists (io/file outbox-file)) {:path outbox-file})
        (check! "user-run outbox has one event" (= 1 (count (read-lines outbox-file)))
                {:lines (count (read-lines outbox-file))})
        (let [found (mcp-call mcp-port "get_user_run" {:run-id run-id})]
          (check! "user run DB projection" (= "local" (get-in found ["result" "user-id"])) found))
        (let [ds (db/make-pool (:jdbc/url config) (:jdbc/user config) (:jdbc/password config))]
          (try
            (let [deadline (+ (System/currentTimeMillis) 60000)]
              (loop []
                (let [cnt (:cnt (jdbc/execute-one! ds
                                  ["SELECT COUNT(*) AS cnt FROM observability_events
                                    WHERE run_id = ? AND event_type = 'run:created'" run-id]
                                  {:builder-fn rs/as-unqualified-lower-maps}))]
                  (when (and (zero? (or cnt 0)) (< (System/currentTimeMillis) deadline))
                    (Thread/sleep 1000) (recur)))))
            (let [cnt (:cnt (jdbc/execute-one! ds
                              ["SELECT COUNT(*) AS cnt FROM observability_events
                                WHERE run_id = ? AND event_type = 'run:created'" run-id]
                              {:builder-fn rs/as-unqualified-lower-maps}))]
              (check! "user-run event projected to DB" (= 1 cnt) {:count cnt}))
            (finally (.close ^java.lang.AutoCloseable ds)))))
      {:request-id request-id :run-id run-id :out-dir out-dir :response response})))

;; ---------------------------------------------------------------------------
;; Handoff
;; ---------------------------------------------------------------------------

(defn- write-handoff!
  [path evidence]
  (let [f (io/file path)]
    (.mkdirs (.getParentFile f))
    (spit f (str "# OBS-08 live scenario handoff\n\n"
                 "Generated: " (now-iso) "\n\n"
                 "```clojure\n"
                 (with-out-str (clojure.pprint/pprint evidence))
                 "```\n"))))

;; ---------------------------------------------------------------------------
;; Main
;; ---------------------------------------------------------------------------

(defn -main [& args]
  (let [out-dir (or (first args)
                    (str (System/getProperty "java.io.tmpdir") "/obs-08-scenario"))
        ;; App-phase logs are redirected into out-dir before anything else
        ;; writes there, so it must exist up front.
        _ (mkdirs! out-dir)
        config (scenario-config out-dir)
        evidence (atom {})]
    (println "== OBS-08 scenario ==")
    (println "out-dir:" out-dir)
    (println "run-id:" (run-id))
    (println "config:" (pr-str (select-keys config
                                            [:kafka/bootstrap-servers :schema-registry/url
                                             :jdbc/url :outbox/path :user-run/root
                                             :streams/application-id :consumer/fact-group
                                             :consumer/rollup-group])))
    (reset! failures [])
    (try
      (println "\n-- step 1: verify infra")
      (check-infra! config)
      (check! "infra reachable" true {})

      (println "\n-- step 2: launch exactly one external app JVM")
      (let [phase1 (launch-app! config out-dir "phase1")]
        (try
          (let [ports (wait-for-ports! (:log phase1) 120000)]
            (check! "app JVM printed its ports" (some? ports) {:ports ports})
            (when-not ports
              (throw (ex-info "app JVM did not report its ports" {:log (:log phase1)})))
            (swap! evidence assoc :phase1 {:pid (:pid phase1) :ports ports})
            (let [ready (wait-for-ready! (:mcp-port ports) (:nrepl-port ports) 120000)]
              (swap! evidence assoc :health (:health ready))
              (swap! evidence assoc :op-list (:op-list ready))
              (check! "ready via real MCP health + nREPL op-list" (:ready? ready)
                      {:health (:health ready) :op-list (:op-list ready)})
              (assert-single-app! (:marker phase1) (:pid phase1)))

            (println "\n-- step 3: publish golden fixtures through the durable outbox")
            (publish-events! config (fixture-events))

            (println "\n-- step 4: reconcile exact totals")
            (let [ds (db/make-pool (:jdbc/url config) (:jdbc/user config) (:jdbc/password config))]
              (try
                (let [run-row (wait-for-projection! ds 90000)]
                  (check! "run rollup reached expected gross" (some? run-row) {})
                  (swap! evidence assoc :kafka (verify-kafka! config))
                  (swap! evidence assoc :postgres (verify-postgres! ds)))
                (finally (.close ^java.lang.AutoCloseable ds))))

            (println "\n-- step 5: full external-process restart + replay")
            (swap! evidence assoc :restart (verify-restart! config out-dir phase1))

            (println "\n-- step 6: create the local user run via the real MCP endpoint")
            (let [phase2 (launch-app! config out-dir "phase3")]
              (try
                (let [ports2 (wait-for-ports! (:log phase2) 120000)]
                  (check! "final app JVM printed its ports" (some? ports2) {:ports ports2})
                  (when ports2
                    (let [ready2 (wait-for-ready! (:mcp-port ports2) (:nrepl-port ports2) 120000)]
                      (check! "final app JVM ready" (:ready? ready2) {:health (:health ready2)})
                      (swap! evidence assoc :local-user-run
                             (verify-local-user-run! config (:mcp-port ports2))))))
                (finally
                  (println "  -- stopping final app JVM (pid" (:pid phase2) ")")
                  (stop-app! (:process phase2) 30000)))))
          (finally
            (println "  -- ensuring phase-1 app JVM is stopped (pid" (:pid phase1) ")")
            (stop-app! (:process phase1) 30000))))
      (catch Exception e
        (swap! failures conj {:label "scenario exception" :detail (.getMessage e)})
        (.printStackTrace e))
      (finally
        (let [failures @failures
              summary {:out-dir out-dir
                       :run-id (run-id)
                       :failures failures
                       :passed? (empty? failures)
                       :evidence @evidence}]
          (write-handoff! (str out-dir "/handoff.md") summary)
          (println "\n== scenario result ==")
          (println "passed?" (empty? failures))
          (println "failures:" (pr-str failures))
          (println "handoff:" (str out-dir "/handoff.md"))
          (flush)
          (System/exit (if (empty? failures) 0 1)))))))
