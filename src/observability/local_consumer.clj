(ns observability.local-consumer
  "P03/C02: local Postgres EventPublisher adapter (local DB intake).

  `local-event-publisher` returns an `observability.io/EventPublisher`
  consumed by `observability.outbox-publisher/publish-outbox!` — the local
  consumer is an adapter through the existing outbox publishing path, and its
  checkpoint is the outbox offset store the CALLER hands to `publish-outbox!`,
  so a local checkpoint namespace is independent of Kafka simply by using a
  distinct `observability.offset-store` instance.

  Each `publish!` persists ONE validated OutboxLine fact in a single
  serializable transaction, mirroring the Kafka consumer path:
    1. the raw event through the EventStore seam (idempotent by event_id);
    2. attempt attribution for :attempts-topic facts through the shared
       `observability.consumer/insert-attempt-facts-batch!` persistence, with
       the same attempt_type/revision/status derivation the Kafka
       producer/consumer path uses;
    3. UserRun projection settlement for UserRun events (any fact whose
       payload carries `request_id` — e.g. `run:created` and
       `run:<feature>:created`) through the UserRunRepository seam
       (conflict/freshness policy unchanged);
    4. P04/C02: local snapshot derivation through the pure
       `observability.accounting` folds — the same domain rules the Kafka
       Streams topology delegates to — writing REPLACEMENT snapshots through
       the RollupStore seam in the same transaction:
       - `:usage` / `:attempts` facts fold into a per-node Accounting state
         (keyed `run_id|node_id`, nil run id rendering as `|node`, mirroring
         the topology keying) and re-emit the node, run, and per-original-hour
         user snapshots;
       - `:run-lifecycle` facts fold into the run state (lifecycle timestamps
         make Elapsed run wall time authoritative when present) and re-emit
         the run snapshot.
       The Accounting state lives in instance atoms rebuilt by replaying the
       durable outbox from the beginning at construction (`:outbox-roots`):
       the outbox is the authority, at-least-once replay converges by event_id
       dedupe plus replacement semantics, and no state is stored in the DB.
       Kafka Streams is NOT reimplemented here; every domain decision stays in
       `observability.accounting`.
  The producer never writes consumer DB rows directly — it only emits outbox
  facts.

  The existing observability_events schema requires Kafka-style coordinates.
  Local intake maps kafka_topic to the classified topic, kafka_partition to 0,
  and kafka_offset to a deterministic content-derived value (the first 8
  bytes of the SHA-256 over the event_id bytes), so a replayed fact converges
  on the same row.  event_id remains the identity/idempotence key.

  Options (all store seams are factories of the active transaction, exactly
  like `observability.consumer/process-batch!`):
    :datasource                  javax.sql.DataSource of the existing local
                                 Postgres (required in production)
    :event-store-factory         fn of tx -> EventStore
    :user-run-repository-factory fn of tx -> UserRunRepository
    :attempt-facts-writer        fn of [tx attempt-facts] persisting attempt
                                 attribution (defaults to the shared
                                 consumer batch insert)
    :rollup-store-factory        fn of tx -> RollupStore (snapshot upserts)
    :outbox-roots                directories replayed at construction to
                                 rebuild the Accounting state"
  (:require [clojure.data.json :as json]
            [clojure.string :as str]
            [next.jdbc :as jdbc]
            [next.jdbc.date-time]
            [observability.accounting :as accounting]
            [observability.consumer :as consumer]
            [observability.db :as db]
            [observability.event-store :as event-store]
            [observability.events :as events]
            [observability.fact-interpretation :as interpretation
             :refer [->instant payload-field run-id-str user-id-str]]
            [observability.io :as io]
            [observability.offset-store :as offset-store]
            [observability.outbox-publisher :as outbox-publisher]
            [observability.outbox-reader :as reader]
            [observability.queries :as queries]
            [observability.rollup-store :as rollup-store])
  (:import [java.nio ByteBuffer]
           [java.security MessageDigest]
           [java.time Duration Instant]))

;; ---------------------------------------------------------------------------
;; Value coercion
;; ---------------------------------------------------------------------------

(defn- content-offset
  "Deterministic BIGINT coordinate for the existing observability_events
  (topic, partition, offset) uniqueness contract: the first 8 bytes of the
  SHA-256 over the event_id bytes.  Replays of the same event_id converge on
  the same coordinate."
  ^long [event-id]
  (let [digest (.digest (MessageDigest/getInstance "SHA-256")
                        (.getBytes (str event-id) java.nio.charset.StandardCharsets/UTF_8))
        buf (ByteBuffer/wrap digest)]
    (Math/abs (.getLong buf))))

;; ---------------------------------------------------------------------------
;; Attempt rows (derivation lives in observability.fact-interpretation)
;; ---------------------------------------------------------------------------

(defn attempt-fact-row
  "Build one attempt_facts row from a decoded OutboxLine, with the same
  derivation and attribute rules as the Kafka producer/consumer path: all
  payload entries except node_id/attributes become string attributes
  (revision_id and state stay, like the Kafka path)."
  [decoded]
  (let [event-type (:event-type decoded)
        payload (or (:payload decoded) {})]
    {:event_id (:event-id decoded)
     :run_id (run-id-str decoded)
     :attempt_type (interpretation/attempt-type event-type)
     :revision (interpretation/attempt-revision event-type payload)
     :node_id (payload-field payload "node_id")
     :status (interpretation/attempt-status event-type payload)
     :attributes (json/write-str (interpretation/attempt-attributes payload))
     :occurred_at (->instant (:occurred-at decoded))}))

;; ---------------------------------------------------------------------------
;; P04: Accounting-state snapshot derivation (domain rules live in
;; observability.accounting; this is the same Adapter role streams.clj plays)
;; ---------------------------------------------------------------------------

(defn- rollup-metrics
  "Map an accounting metrics map onto the existing RollupStore metric keys."
  [m]
  {:gross-spend-usd (double (:gross m))
   :accepted-spend-usd (double (:accepted m))
   :estimated-spend-usd (double (:estimated m))
   :actual-spend-usd (double (:actual m))
   :execution-seconds (double (:execution m))
   :wall-seconds (double (:wall m))})

(defn- run-node-key
  "Composite (run_id|node_id) state key, mirroring the Streams topology; a nil
  run id renders as `|node` exactly like `(str nil \"|\" node)`."
  [run-id node-id]
  (str run-id "|" node-id))

(defn- run-id-from-node-key
  "The run id prefix of a node key (substring before the first `|`), mirroring
  the topology's run-rollup re-keying."
  [node-key]
  (let [sep (.indexOf ^String node-key "|")]
    (if (neg? sep) node-key (subs node-key 0 sep))))

(defn- hour-end
  "The period_end for a `YYYY-MM-DDTHH:00:00Z` hour bucket: one hour later."
  [hour]
  (str (.plus (Instant/parse hour) (Duration/ofHours 1))))

(defn- project-event!
  "Fold one normalized domain event into the in-memory Accounting state and
  emit REPLACEMENT snapshots through `emit!` (a fn of the snapshot kind and
  payload).  With `emit!` as a no-op this replays facts into state only —
  the outbox-rebuild path."
  [state event emit!]
  (case (:kind event)
    ("usage" "attempt")
    (let [node-key (run-node-key (:run-id event) (:node-id event))
          state' (accounting/apply-event (or (get (:node-states state) node-key)
                                             (accounting/empty-state))
                                         event)
          metrics (accounting/node-metrics state')
          run-id (run-id-from-node-key node-key)
          run-state (-> (get (:run-states state) run-id (accounting/empty-run-state))
                        (accounting/apply-run-node (:node-id event) metrics))
          hour-map (accounting/hour-metrics state')
          user-id (:user-id state')
          user-nodes (cond-> (:user-node-hours state)
                       user-id (assoc-in [user-id node-key] hour-map))]
      (emit! :node {:run-id run-id :node-id (:node-id event) :metrics (rollup-metrics metrics)})
      (emit! :run {:run-id run-id :metrics (rollup-metrics (accounting/run-metrics run-state))})
      (when user-id
        (doseq [[hour hour-metrics] (accounting/user-hour-metrics (get user-nodes user-id))]
          (emit! :user-hour {:user-id user-id :hour hour
                             :period-end (hour-end hour)
                             :metrics (rollup-metrics hour-metrics)})))
      {:node-states (assoc (:node-states state) node-key state')
       :run-states (assoc (:run-states state) run-id run-state)
       :user-node-hours user-nodes})
    "lifecycle"
    (let [;; Null run ids key as "" exactly like the Kafka path (a null record
          ;; key stringifies to ""), keeping run_rollups.run_id NOT NULL honest.
          run-id (or (:run-id event) "")
          run-state (accounting/apply-lifecycle (get (:run-states state) run-id
                                                     (accounting/empty-run-state))
                                                event)]
      (emit! :run {:run-id run-id :metrics (rollup-metrics (accounting/run-metrics run-state))})
      {:node-states (:node-states state)
       :run-states (assoc (:run-states state) run-id run-state)
       :user-node-hours (:user-node-hours state)})
    state))

(defn- fold-outbox-facts!
  "Replay every complete valid OutboxLine under `outbox-roots` into `state`
  (no DB writes, no checkpoint changes): the Accounting state authority is
  the durable outbox itself."
  [state outbox-roots]
  (reduce
   (fn [state file]
     (let [[entries _] (reader/read-complete-lines-with-offsets file 0)]
       (reduce
        (fn [state {:keys [line]}]
          (let [parsed (try {:ok (json/read-str line :key-fn keyword)}
                            (catch Exception _ nil))
                validation (some-> parsed :ok events/validate-outbox-line)]
            (if (:ok? validation)
              (let [decoded (:value validation)
                    topic (events/classify-event-type (:event-type decoded))]
                (if-let [event (interpretation/interpret topic decoded)]
                  (project-event! state event (fn [_ _] nil))
                  state))
              state)))
        state
        entries)))
   state
   (reader/discover-outbox-files outbox-roots)))

;; ---------------------------------------------------------------------------
;; The adapter
;; ---------------------------------------------------------------------------

(defn local-event-publisher
  "Create a local DB `io/EventPublisher` (see the namespace docstring).

  Every `publish!` runs one serializable transaction; a failure throws so the
  outbox-publisher leaves the line unacknowledged and retries it (at-least-once
  delivery, exactly like the Kafka publisher).  When `:outbox-roots` is given,
  the Accounting state is rebuilt from the durable outbox at construction, so
  a fresh instance converges on the full prefix before serving new facts."
  [& {:keys [datasource event-store-factory user-run-repository-factory
             attempt-facts-writer rollup-store-factory outbox-roots]
      :or {event-store-factory event-store/jdbc-event-store
           user-run-repository-factory queries/jdbc-user-run-repository
           attempt-facts-writer consumer/insert-attempt-facts-batch!
           rollup-store-factory rollup-store/jdbc-rollup-store}}]
  (let [state-atom (atom (fold-outbox-facts! {:node-states {} :run-states {} :user-node-hours {}}
                                             (or outbox-roots [])))]
    (reify io/EventPublisher
      (publish! [_ topic decoded]
        (let [event {:event_id (:event-id decoded)
                     :kafka_topic (name topic)
                     :kafka_partition 0
                     :kafka_offset (content-offset (:event-id decoded))
                     :fact_key (:fact-key decoded)
                     :event_type (:event-type decoded)
                     :run_id (run-id-str decoded)
                     :user_id (user-id-str decoded)
                     :occurred_at (->instant (:occurred-at decoded))
                     :sequence_number (long (:sequence-number decoded))
                     :schema_version (int (:schema-version decoded))
                     :payload (:payload decoded)}]
          (jdbc/with-transaction [tx datasource {:isolation :serializable}]
            ;; 1. Raw event, idempotent by event_id
            (io/insert-event! (event-store-factory tx) event)
            ;; 2. Attempt attribution for :attempts facts
            (when (= :attempts topic)
              (attempt-facts-writer tx [(attempt-fact-row decoded)]))
            ;; 3. UserRun settlement for UserRun events (policy unchanged)
            (when-let [request-id (payload-field (:payload decoded) "request_id")]
              (io/settle-run-event! (user-run-repository-factory tx)
                                    {:request-id request-id
                                     :run-id (run-id-str decoded)
                                     :user-id (user-id-str decoded)
                                     :status (payload-field (:payload decoded) "status")
                                     :event-id (:event-id decoded)
                                     :occurred-at (->instant (:occurred-at decoded))}))
            ;; 4. P04: derive replacement snapshots through Accounting state
            (when-let [domain-event (interpretation/interpret topic decoded)]
              (let [rollups (rollup-store-factory tx)
                    state' (project-event! @state-atom domain-event
                                           (fn [kind payload]
                                             (case kind
                                               :node (io/upsert-node-rollup!
                                                      rollups (:run-id payload) (:node-id payload)
                                                      (:metrics payload))
                                               :run (io/upsert-run-rollup!
                                                     rollups (:run-id payload) (:metrics payload))
                                               :user-hour (io/upsert-user-rollup!
                                                           rollups (:user-id payload) (:hour payload)
                                                           (:period-end payload) (:metrics payload)))))]
                (reset! state-atom state'))))
nil)))))

;; ---------------------------------------------------------------------------
;; P06/C05: after-run local intake and periodic replay fallback
;; ---------------------------------------------------------------------------

(defn local-intake-configured?
  "True when the existing local Postgres datasource configuration is present.
  The CLI trigger is opt-in: the raw OBS_JDBC_URL env value must be set
  explicitly (no defaults), matching the observability configuration keys."
  [env]
  (not (str/blank? (get env "OBS_JDBC_URL"))))

(defn run-local-intake!
  "One local DB intake pass: publish every pending outbox fact under
  `outbox-roots` through the local EventPublisher adapter into local Postgres,
  with the caller's local checkpoint namespace rooted at `state-root` —
  independent of the Kafka-side outbox offset store.  Returns the
  outbox-publisher stats.  Throws on failure so periodic callers can back off
  and retry (at-least-once; the adapter is idempotent by event_id).

  Accepts the same store-seam overrides as `local-event-publisher` for
  fake-backed tests."
  [& {:keys [outbox-roots state-root]
      :as opts}]
  (outbox-publisher/publish-outbox! (vec outbox-roots)
                                    (offset-store/file-offset-store state-root)
                                    (apply local-event-publisher
                                           (mapcat identity
                                                   (select-keys opts
                                                                [:datasource
                                                                 :event-store-factory
                                                                 :user-run-repository-factory
                                                                 :attempt-facts-writer
                                                                 :rollup-store-factory
                                                                 :outbox-roots])))))

(defn run-configured-local-intake!
  "When `env` carries the explicit OBS_JDBC_URL configuration, run one intake
  pass over `outbox-roots` with a short-lived pool from the existing local
  Postgres configuration (migrations applied; no second DB stack).  Returns
  the stats map, or nil when not configured."
  [env outbox-roots state-root]
  (when (local-intake-configured? env)
    (let [ds (db/make-pool (get env "OBS_JDBC_URL")
                           (get env "OBS_JDBC_USER")
                           (get env "OBS_JDBC_PASSWORD"))]
      (try
        (db/run-migrations! ds)
        (run-local-intake! :outbox-roots outbox-roots
                           :datasource ds
                           :state-root state-root)
        (finally
          (db/close-pool! ds))))))

(defn after-run-local-intake!
  "The after-run trigger (P06/C05): telemetry-isolated local intake over the
  run's outbox locations (`out-dir` plus OBS_OUTBOX_DIR when set), with the
  local checkpoint namespace under `<out-dir>/.local-intake`.  Failures are
  logged and swallowed — they stay replayable through the periodic fallback.
  Never raises."
  [system out-dir]
  (try
    (let [env (:env system)
          roots (distinct (remove str/blank? [out-dir (get env "OBS_OUTBOX_DIR")]))]
      (run-configured-local-intake! env roots (str out-dir "/.local-intake")))
    (catch Exception e
      (binding [*out* *err*]
        (println "WARNING: after-run local intake failed:" (.getMessage e)))))
  nil)
