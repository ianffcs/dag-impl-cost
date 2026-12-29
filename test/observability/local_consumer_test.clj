(ns observability.local-consumer-test
  "P03/C02: the local Postgres EventPublisher adapter ingests outbox facts
  through the existing outbox-publisher seam: raw events through EventStore,
  attempt attribution through the shared consumer persistence, and UserRun
  settlement through UserRunRepository — with replay dedupe and checkpoints
  independent of Kafka."
  (:require [clojure.data.json :as json]
            [clojure.java.io]
            [clojure.string :as str]
            [clojure.test :refer [deftest is testing]]
            [next.jdbc :as jdbc]
            [observability.events :as events]
            [observability.fact-interpretation-test :as producer]
            [observability.fakes :as fakes]
            [observability.io :as io]
            [observability.local-consumer :as local-consumer]
            [observability.offset-store :as offset-store]
            [observability.outbox-publisher :as outbox-publisher])
  (:import [java.nio.file Files]
           [java.nio.file.attribute FileAttribute]
           [java.time Instant]
           [java.util UUID]))

(defn- temp-dir []
  (str (Files/createTempDirectory "local-consumer-test-" (make-array FileAttribute 0))))

(defn- real-fs []
  ((requiring-resolve 'observability.filesystem/real-filesystem)))

(defn- seed-outbox!
  "Emit one durable run-lifecycle, attempt, and UserRun fact through the real
  outbox emission path under <dir>/.observability.  Returns the run id."
  [fs dir]
  (let [outbox-dir (str dir "/.observability")
        run-id (UUID/randomUUID)]
    (events/emit-event fs outbox-dir "run:feat-x:started"
                       (str run-id) "user-1" "run:feat-x:started"
                       {:feature_id "feat-x" :status "running"} nil)
    (events/emit-event fs outbox-dir "attempt:rev-1:att-1:started"
                       (str run-id) "user-1" "attempt:rev-1:att-1:started"
                       {:revision_id "rev-1" :attempt_id "att-1" :node_id "n1" :model "m1"} nil)
    (events/emit-event fs outbox-dir "run:created"
                       (str run-id) "user-1" (str "user-run-created:" run-id)
                       {:run_id (str run-id) :user_id "user-1" :request_id "req-1"
                        :status "created"} nil)
    run-id))

(defn- fake-publisher
  "A local-event-publisher over fake stores; returns {:publisher .. :state ..}."
  [{:keys [events-store repo attempt-calls rollups outbox-roots]}]
  {:publisher (local-consumer/local-event-publisher
               :datasource :ignored
               :event-store-factory (fn [_] (:event-store events-store))
               :user-run-repository-factory (fn [_] repo)
               :attempt-facts-writer (fn [_tx facts] (swap! attempt-calls conj facts))
               :rollup-store-factory (fn [_] (:rollup-store rollups))
               :outbox-roots outbox-roots)
   :events-store events-store
   :repo repo
   :attempt-calls attempt-calls
   :rollups rollups})

;; ---------------------------------------------------------------------------
;; P04: Accounting-derived local snapshots
;; ---------------------------------------------------------------------------

(defn- at-clock [iso]
  (:clock (fakes/fake-clock (Instant/parse iso))))

(defn- emit-usage!
  "Emit one priced usage fact (stage-metric family) through the real outbox
  path: gross = actual||estimated, per-attempt pricing pointer, original
  occurred_at hour (the envelope timestamp comes from `iso`)."
  [fs dir run-id node-id event-id attempt-id iso cost exec-s wall-s]
  (events/emit-event
   fs (str dir "/.observability")
   (str "stage-metric:feat-golden:" node-id ":exec")
   run-id "user-1" (str "stage-metric:feat-golden:" node-id ":exec")
   {:node_id node-id :stage "exec" :model "m1"
    :input_tokens 10 :output_tokens 5
    :duration_seconds exec-s :wall_seconds wall-s
    :estimated_cost_usd cost :actual_cost_usd cost
    :status "success" :pricing {:attempt_id attempt-id}}
   (at-clock iso))
  event-id)

(defn- emit-attempt!
  "Emit one attempt disposition fact (accepted/promoted/passed/rejected...)."
  [fs dir run-id node-id event-id attempt-id iso _seq-n status]
  (events/emit-event
   fs (str dir "/.observability")
   (str "attempt:rev-golden:" attempt-id ":" status)
   run-id "user-1" (str "attempt:rev-golden:" attempt-id ":" status)
   {:revision_id "rev-golden" :attempt_id attempt-id :node_id node-id :model "m1"
    :state status}
   (at-clock iso))
  event-id)

(defn- emit-lifecycle!
  "Emit one run-lifecycle fact whose payload carries the lifecycle status."
  [fs dir run-id event-id iso status]
  (events/emit-event
   fs (str dir "/.observability")
   (str "run:feat-golden:" status)
   run-id "user-1" (str "run:feat-golden:" status)
   {:feature_id "feat-golden" :status status}
   (at-clock iso))
  event-id)

(defn- fresh-state
  "Fake-store bundle for one intake run."
  []
  {:events-store (fakes/fake-event-store)
   :repo (fakes/fake-repository)
   :attempt-calls (atom [])
   :rollups (fakes/fake-rollup-store)})

(deftest local-intake-replay-and-partial-prefixes-converge
  (testing "P04-B2: at-least-once replay after a rebuild converges without
            double-count, and a late disposition updates the ORIGINAL hour"
    (let [dir (temp-dir)
          fs (real-fs)
          run-id (str (UUID/randomUUID))
          _ (emit-lifecycle! fs dir run-id "lc-1" "2025-01-15T10:00:00Z" "started")
          _ (emit-attempt! fs dir run-id "node-a" "e-a" "att-a" "2025-01-15T10:00:00Z" 1 "accepted")
          _ (emit-attempt! fs dir run-id "node-b" "e-b" "att-b" "2025-01-15T10:00:00Z" 1 "accepted")
          _ (emit-usage! fs dir run-id "node-a" "u-a" "att-a" "2025-01-15T10:00:01Z" 0.05 10.0 10.0)
          _ (emit-usage! fs dir run-id "node-b" "u-b" "att-b" "2025-01-15T10:00:02Z" 0.03 5.0 5.0)
          _ (emit-lifecycle! fs dir run-id "lc-2" "2025-01-15T10:00:40Z" "completed")
          ;; a late rejection of att-a, AFTER completion (still within grace)
          _ (emit-attempt! fs dir run-id "node-a" "e-late" "att-a" "2025-01-15T10:05:00Z" 2 "rejected")
          publish-with (fn [state cp roots]
                         (with-redefs [jdbc/transact (fn [_ds f _opts] (f :fake-tx))]
                           (outbox-publisher/publish-outbox!
                            [dir] (offset-store/file-offset-store (str dir "/" cp))
                            (:publisher (fake-publisher (assoc state :outbox-roots roots))))))
          phase-1 (fresh-state)
          stats-1 (publish-with phase-1 "cp-1" nil)
          phase-2 (fresh-state)
          ;; a brand-new process: state rebuilt from the durable outbox, a fresh
          ;; checkpoint re-delivers the whole acknowledged prefix
          stats-2 (publish-with phase-2 "cp-2" [dir])]
      (is (= {:published 7 :quarantined 0 :errors 0} stats-1))
      (is (= {:published 7 :quarantined 0 :errors 0} stats-2)
          "the fresh checkpoint re-delivers the full prefix")
      (testing "the late rejection recomputed accepted under the ORIGINAL hour"
        (is (= 0.0 (get-in @(:state (:rollups phase-2))
                           [:node-rollups run-id "node-a" :accepted-spend-usd])))
        (is (= 0.03 (get-in @(:state (:rollups phase-2))
                            [:run-rollups run-id :accepted-spend-usd])))
        (is (= 0.03 (get-in @(:state (:rollups phase-2))
                            [:user-rollups ["user-1" "2025-01-15T10:00:00Z"]
                             :metrics :accepted-spend-usd]))
            "no cost moved to the arrival hour")
        (is (= 40.0 (get-in @(:state (:rollups phase-2))
                            [:run-rollups run-id :wall-seconds]))
            "Elapsed run wall time survives the replay"))
      (testing "replay never double-counts"
        (is (= 0.08 (get-in @(:state (:rollups phase-2))
                            [:run-rollups run-id :gross-spend-usd])))
        (is (= 7 (count (:events @(:state (:events-store phase-2))))))
        (is (= (get-in @(:state (:rollups phase-1)) [:run-rollups run-id])
               (get-in @(:state (:rollups phase-2)) [:run-rollups run-id]))
            "both phases converge on the identical run snapshot")))))

(deftest local-intake-failure-holds-checkpoint-and-retry-replays-prefix
  (testing "P04-B3: a snapshot write failure leaves the line unacknowledged and
            the retry replays the same prefix to convergence"
    (let [dir (temp-dir)
          fs (real-fs)
          run-id (str (UUID/randomUUID))
          _ (emit-attempt! fs dir run-id "node-a" "e-a" "att-a" "2025-01-15T10:00:00Z" 1 "accepted")
          _ (emit-usage! fs dir run-id "node-a" "u-a" "att-a" "2025-01-15T10:00:01Z" 0.05 10.0 10.0)
          offsets (offset-store/file-offset-store (str dir "/cp"))
          outbox-file (str dir "/.observability/outbox.jsonl")
          failing (assoc (fresh-state) :rollups (fakes/fake-rollup-store {:fail-on #{:run}}))
          stats-bad (with-redefs [jdbc/transact (fn [_ds f _opts] (f :fake-tx))]
                      (outbox-publisher/publish-outbox!
                       [dir] offsets (:publisher (fake-publisher failing))))]
      (is (= {:published 0 :quarantined 0 :errors 1} stats-bad)
          "the snapshot failure surfaces as an error, not an acknowledgement")
      (is (nil? (io/read-offset offsets outbox-file))
          "the checkpoint does not advance past the unacknowledged prefix")
      (let [healthy (fresh-state)
            stats-good (with-redefs [jdbc/transact (fn [_ds f _opts] (f :fake-tx))]
                         (outbox-publisher/publish-outbox!
                          [dir] offsets (:publisher (fake-publisher healthy))))]
        (is (= {:published 2 :quarantined 0 :errors 0} stats-good)
            "the retry replays the same acknowledged prefix")
        (is (= {:gross-spend-usd 0.05 :accepted-spend-usd 0.05
                :estimated-spend-usd 0.05 :actual-spend-usd 0.05
                :execution-seconds 10.0 :wall-seconds 10.0}
               (get-in @(:state (:rollups healthy)) [:node-rollups run-id "node-a"])))
        (is (= 2 (count (:events @(:state (:events-store healthy))))))
        (is (= 2 (count (:calls @(:state (:events-store healthy))))))
        (is (= (io/read-offset offsets outbox-file)
               (.length (java.io.File. outbox-file)))
            "the checkpoint advances only after full acknowledgement")))))
(deftest local-intake-snapshots-agree-with-accounting-golden
  (testing "P04-B1: the golden usage/disposition/lifecycle sequence derives the
            same node, run (Elapsed wall time), and User-hour snapshots as the
            Accounting folds the Kafka Streams topology delegates to"
    (let [dir (temp-dir)
          fs (real-fs)
          run-id (str (UUID/randomUUID))
          ;; Golden sequence (same values as observability.accounting-test and
          ;; the streams-test goldens): u-a 0.05 @10:00:01, u-b 0.03 @10:00:02,
          ;; both accepted, lifecycle started@10:00:00 completed@10:00:40.
          _ (emit-lifecycle! fs dir run-id "lc-1" "2025-01-15T10:00:00Z" "started")
          _ (emit-attempt! fs dir run-id "node-a" "e-a" "att-a" "2025-01-15T10:00:00Z" 1 "accepted")
          _ (emit-attempt! fs dir run-id "node-b" "e-b" "att-b" "2025-01-15T10:00:00Z" 1 "accepted")
          _ (emit-usage! fs dir run-id "node-a" "u-a" "att-a" "2025-01-15T10:00:01Z" 0.05 10.0 10.0)
          _ (emit-usage! fs dir run-id "node-b" "u-b" "att-b" "2025-01-15T10:00:02Z" 0.03 5.0 5.0)
          _ (emit-lifecycle! fs dir run-id "lc-2" "2025-01-15T10:00:40Z" "completed")
          state (fresh-state)
          stats (with-redefs [jdbc/transact (fn [_ds f _opts] (f :fake-tx))]
                  (outbox-publisher/publish-outbox!
                   [dir] (offset-store/file-offset-store (str dir "/cp"))
                   (:publisher (fake-publisher state))))]
      (is (= {:published 6 :quarantined 0 :errors 0} stats))
      (testing "node snapshots"
        (is (= {:gross-spend-usd 0.05 :accepted-spend-usd 0.05
                :estimated-spend-usd 0.05 :actual-spend-usd 0.05
                :execution-seconds 10.0 :wall-seconds 10.0}
               (get-in @(:state (:rollups state)) [:node-rollups run-id "node-a"])))
        (is (= {:gross-spend-usd 0.03 :accepted-spend-usd 0.03
                :estimated-spend-usd 0.03 :actual-spend-usd 0.03
                :execution-seconds 5.0 :wall-seconds 5.0}
               (get-in @(:state (:rollups state)) [:node-rollups run-id "node-b"]))))
      (testing "run snapshot with Elapsed run wall time (completion - start)"
        (is (= {:gross-spend-usd 0.08 :accepted-spend-usd 0.08
                :estimated-spend-usd 0.08 :actual-spend-usd 0.08
                :execution-seconds 15.0 :wall-seconds 40.0}
               (get-in @(:state (:rollups state)) [:run-rollups run-id]))))
      (testing "User-hour snapshot buckets under the ORIGINAL usage hour"
        (is (= {:gross-spend-usd 0.08 :accepted-spend-usd 0.08
                :estimated-spend-usd 0.08 :actual-spend-usd 0.08
                :execution-seconds 15.0 :wall-seconds 10.0}
               (get-in @(:state (:rollups state))
                       [:user-rollups ["user-1" "2025-01-15T10:00:00Z"] :metrics])))
        (is (= "2025-01-15T11:00:00Z"
               (get-in @(:state (:rollups state))
                       [:user-rollups ["user-1" "2025-01-15T10:00:00Z"] :period-end])))))))

(deftest local-publisher-ingests-outbox-facts-through-fake-stores
  (testing "P03-B1: raw event identity, attempt attribution, and UserRun
            settlement match the Kafka consumer path"
    (let [dir (temp-dir)
          fs (real-fs)
          run-id (seed-outbox! fs dir)
          {:keys [publisher events-store repo attempt-calls]}
          (fake-publisher {:events-store (fakes/fake-event-store)
                           :repo (fakes/fake-repository)
                           :attempt-calls (atom [])
                           :rollups (fakes/fake-rollup-store)})
          offsets (offset-store/file-offset-store (str dir "/checkpoints-local"))
          stats (with-redefs [jdbc/transact (fn [_ds f _opts] (f :fake-tx))]
                  (outbox-publisher/publish-outbox! [dir] offsets publisher))]
      (is (= {:published 3 :quarantined 0 :errors 0} stats))
      (testing "raw events persist with their outbox identity"
        (let [stored (vals (:events @(:state events-store)))]
          (is (= 3 (count stored)))
          (is (= #{"run:feat-x:started" "attempt:rev-1:att-1:started" "run:created"}
                 (into #{} (map :event_type) stored)))
          (is (every? #(= (events/deterministic-event-id (str "user-run-created:" run-id))
                          (:event_id %))
                      (filter #(= "run:created" (:event_type %)) stored))
              "raw event identity (uuid5 of the fact key) is preserved")
          (is (every? #(= "user-1" (:user_id %)) stored))
          (is (every? #(= (str run-id) (:run_id %)) stored))))
      (testing "attempt attribution matches the Kafka derivation"
        (is (= 1 (count @attempt-calls)))
        (let [fact (first (first @attempt-calls))]
          (is (= (events/deterministic-event-id "attempt:rev-1:att-1:started")
                 (:event_id fact)))
          (is (= (str run-id) (:run_id fact)))
          (is (= "attempt" (:attempt_type fact)))
          (is (= "rev-1" (:revision fact)))
          (is (= "n1" (:node_id fact)))
          (is (= "started" (:status fact)))
          (is (= {"attempt_id" "att-1" "revision_id" "rev-1" "model" "m1"}
                 (json/read-str (:attributes fact))))))
      (testing "UserRun settlement follows the repository policy"
        (let [row (io/find-run-by-request-id repo "req-1")]
          (is (= run-id (:run-id row)))
          (is (= "user-1" (:user-id row)))
          (is (= :created (:status row)))))
      (testing "the local checkpoint advances only after acknowledgement"
        (is (pos? (io/read-offset offsets (str dir "/.observability/outbox.jsonl"))))))))

(defn- emit-and-decode!
  "Emit one event through the real outbox path (in a throwaway directory that
  is removed afterwards) and return its decoded OutboxLine — the exact shape
  publish! receives from outbox-publisher.  `clock` (an io/Clock) controls
  occurred_at."
  ([fs event-type run-id user-id fact-key payload]
   (emit-and-decode! fs event-type run-id user-id fact-key payload nil))
  ([fs event-type run-id user-id fact-key payload clock]
   (let [dir (temp-dir)
         outbox-dir (str dir "/.observability")]
     (try
       (events/emit-event fs outbox-dir event-type run-id user-id fact-key payload clock)
       (let [line (last (str/split-lines (slurp (str outbox-dir "/outbox.jsonl"))))]
         (:value (events/validate-outbox-line (json/read-str line :key-fn keyword))))
       (finally
         (doseq [f (reverse (file-seq (clojure.java.io/file dir)))]
           (.delete ^java.io.File f)))))))

(deftest local-publisher-replay-dedupes-and-preserves-user-run-policy
  (testing "P03-B2: replayed deliveries and concurrent triggers never duplicate
            or regress local DB state"
    (let [dir (temp-dir)
          fs (real-fs)
          run-id (seed-outbox! fs dir)
          state {:events-store (fakes/fake-event-store)
                 :repo (fakes/fake-repository)
                 :attempt-calls (atom [])
                 :rollups (fakes/fake-rollup-store)}
          publish! (fn [offsets]
                     (with-redefs [jdbc/transact (fn [_ds f _opts] (f :fake-tx))]
                       (outbox-publisher/publish-outbox!
                        [dir] offsets (:publisher (fake-publisher state)))))]
      ;; first pass acknowledges and advances checkpoint A
      (publish! (offset-store/file-offset-store (str dir "/cp-a")))
      ;; crash before checkpoint: a fresh offset store re-delivers everything
      (let [stats (publish! (offset-store/file-offset-store (str dir "/cp-crash")))]
        (is (= {:published 3 :quarantined 0 :errors 0} stats)
            "the unacknowledged prefix is replayed in full"))
      (testing "event-id dedupe: one stored row per event"
        (is (= 3 (count (:events @(:state (:events-store state))))))
        (is (= 6 (count (:calls @(:state (:events-store state)))))
            "every delivery is offered; the EventStore dedupes by event_id"))
      (testing "attempt attribution is not duplicated or regressed"
        (is (= 2 (count @(:attempt-calls state))))
        (is (= (first @(:attempt-calls state)) (second @(:attempt-calls state)))))
      (testing "UserRun settlement policy survives replays"
        (let [row (io/find-run-by-request-id (:repo state) "req-1")]
          (is (= run-id (:run-id row)))
          (is (= :created (:status row)))))
      (testing "a newer conflicting identity is rejected without overwriting"
        (let [decoded (emit-and-decode! fs "run:created"
                                        (str (UUID/randomUUID)) "user-9"
                                        "user-run-created:conflict-1"
                                        {:run_id (str (UUID/randomUUID))
                                         :user_id "user-9" :request_id "req-1"
                                         :status "running"})
              _ (with-redefs [jdbc/transact (fn [_ds f _opts] (f :fake-tx))]
                  (io/publish! (:publisher (fake-publisher state)) :run-lifecycle decoded))
              row (io/find-run-by-request-id (:repo state) "req-1")]
          (is (= run-id (:run-id row)))
          (is (= "user-1" (:user-id row)))
          (is (= :created (:status row)))))
      (testing "an older event for the same identity is ignored"
        (let [past (:clock (fakes/fake-clock (Instant/parse "2026-01-01T00:00:00Z")))
              decoded (emit-and-decode! fs "run:created"
                                        (str run-id) "user-1"
                                        "user-run-created:old-1"
                                        {:run_id (str run-id) :user_id "user-1"
                                         :request_id "req-1" :status "failed"}
                                        past)
              _ (with-redefs [jdbc/transact (fn [_ds f _opts] (f :fake-tx))]
                  (io/publish! (:publisher (fake-publisher state)) :run-lifecycle decoded))]
          (is (= :created (:status (io/find-run-by-request-id (:repo state) "req-1")))
              "an older occurred_at never rolls status back"))))))

(deftest local-and-kafka-checkpoints-advance-independently
  (testing "P03-B3: two consumers on the same outbox deliver per their own
            checkpoint; one never advances the other's"
    (let [dir (temp-dir)
          fs (real-fs)
          _ (seed-outbox! fs dir)
          state {:events-store (fakes/fake-event-store)
                 :repo (fakes/fake-repository)
                 :attempt-calls (atom [])
                 :rollups (fakes/fake-rollup-store)}
          local-offsets (offset-store/file-offset-store (str dir "/cp-local"))
          kafka-offsets (offset-store/file-offset-store (str dir "/cp-kafka"))
          kafka-deliveries (atom [])
          kafka-publisher (reify io/EventPublisher
                            (publish! [_ topic decoded]
                              (swap! kafka-deliveries conj [topic (:event-type decoded)])
                              nil))
          outbox-file (str dir "/.observability/outbox.jsonl")]
      (with-redefs [jdbc/transact (fn [_ds f _opts] (f :fake-tx))]
        (is (= {:published 3 :quarantined 0 :errors 0}
               (outbox-publisher/publish-outbox! [dir] local-offsets
                                                 (:publisher (fake-publisher state)))))
        (is (= 3 (count (:events @(:state (:events-store state))))))
        ;; the Kafka-side consumer starts from its own checkpoint and still
        ;; receives everything, untouched by the local checkpoint
        (is (= {:published 3 :quarantined 0 :errors 0}
               (outbox-publisher/publish-outbox! [dir] kafka-offsets kafka-publisher)))
        (is (= 3 (count @kafka-deliveries)))
        (is (= [:run-lifecycle "run:feat-x:started"]
               (first @kafka-deliveries)))
        ;; neither checkpoint moved the other
        (is (= (io/read-offset local-offsets outbox-file)
               (io/read-offset kafka-offsets outbox-file))
            "both reached the end independently")
        ;; a further local run has nothing to deliver; the Kafka side too
        (is (= {:published 0 :quarantined 0 :errors 0}
               (outbox-publisher/publish-outbox! [dir] local-offsets
                                                 (:publisher (fake-publisher state)))))
        (is (= 3 (count (:events @(:state (:events-store state)))))
            "re-running against an advanced checkpoint duplicates nothing")))))

;; ---------------------------------------------------------------------------
;; P06/C05: after-run trigger, periodic fallback, and concurrency
;; ---------------------------------------------------------------------------

(deftest after-run-trigger-is-configured-gated-and-telemetry-isolated
  (testing "P06-B1: without explicit OBS_JDBC_URL the trigger is a no-op; with
            an unreachable one it stays telemetry-isolated (no throw)"
    (let [dir (temp-dir)]
      (is (nil? (local-consumer/after-run-local-intake! {:env {} :fs (real-fs)} dir))
          "not configured: nil, nothing attempted")
      (is (false? (local-consumer/local-intake-configured? {})))
      (is (true? (local-consumer/local-intake-configured?
                  {"OBS_JDBC_URL" "jdbc:postgresql://localhost:1/unreachable"})))
      (is (nil? (local-consumer/after-run-local-intake!
                 {:env {"OBS_JDBC_URL" "jdbc:postgresql://localhost:1/unreachable"
                        "OBS_JDBC_USER" "u" "OBS_JDBC_PASSWORD" "p"}
                  :fs (real-fs)}
                 dir))
          "unreachable DB: telemetry-isolated, no exception escapes"))))

(deftest periodic-fallback-replay-converges-without-a-new-run
  (testing "P06-B2: repeated periodic intake passes converge the durable
            facts and terminal reconciliation without a new run"
    (let [dir (temp-dir)
          fs (real-fs)
          run-id (str (UUID/randomUUID))
          _ (emit-lifecycle! fs dir run-id "lc-1" "2025-01-15T10:00:00Z" "started")
          _ (emit-attempt! fs dir run-id "node-a" "e-a" "att-a" "2025-01-15T10:00:00Z" 1 "accepted")
          _ (emit-usage! fs dir run-id "node-a" "u-a" "att-a" "2025-01-15T10:00:01Z" 0.05 10.0 10.0)
          _ (emit-lifecycle! fs dir run-id "lc-2" "2025-01-15T10:00:40Z" "completed")
          state (fresh-state)
          offsets (offset-store/file-offset-store (str dir "/local-checkpoints"))
          seams {:event-store-factory (fn [_] (:event-store (:events-store state)))
                 :user-run-repository-factory (fn [_] (:repo state))
                 :attempt-facts-writer (fn [_tx facts] (swap! (:attempt-calls state) conj facts))
                 :rollup-store-factory (fn [_] (:rollup-store (:rollups state)))}
          intake (fn [] (with-redefs [jdbc/transact (fn [_ds f _opts] (f :fake-tx))]
                          (apply local-consumer/run-local-intake!
                                 (mapcat identity
                                         (merge {:outbox-roots [dir]
                                                 :datasource :ignored
                                                 :state-root (str dir "/local-checkpoints")}
                                                seams)))))]
      ;; the after-run trigger never fired for this run: the periodic pass
      ;; picks the durable facts up (the fallback path)
      (is (= {:published 4 :quarantined 0 :errors 0} (intake)))
      (is (= {:published 0 :quarantined 0 :errors 0} (intake))
          "a further fallback tick is a no-op: converged")
      (is (= 4 (count (:events @(:state (:events-store state))))))
      (is (= 0.05 (get-in @(:state (:rollups state))
                          [:node-rollups run-id "node-a" :gross-spend-usd])))
      (is (= (io/read-offset offsets (str dir "/.observability/outbox.jsonl"))
             (.length (java.io.File. (str dir "/.observability/outbox.jsonl"))))))))

(deftest concurrent-after-run-and-fallback-triggers-stay-idempotent
  (testing "P06-B3: interleaved after-run and periodic triggers over
            independent checkpoints duplicate nothing in local Postgres"
    (let [dir (temp-dir)
          fs (real-fs)
          _ (seed-outbox! fs dir)
          state (fresh-state)
          after-run-roots [dir]
          fallback-roots [dir]
          seams {:event-store-factory (fn [_] (:event-store (:events-store state)))
                 :user-run-repository-factory (fn [_] (:repo state))
                 :attempt-facts-writer (fn [_tx facts] (swap! (:attempt-calls state) conj facts))
                 :rollup-store-factory (fn [_] (:rollup-store (:rollups state)))}
          run-intake (fn [roots state-root]
                       (with-redefs [jdbc/transact (fn [_ds f _opts] (f :fake-tx))]
                         (apply local-consumer/run-local-intake!
                                (mapcat identity
                                        (merge {:outbox-roots roots
                                                :datasource :ignored
                                                :state-root state-root}
                                               seams)))))
          after-run-intake (fn [] (run-intake after-run-roots (str dir "/.local-intake")))
          fallback-intake (fn [] (run-intake fallback-roots (str dir "/local-checkpoints")))
          outbox-file (str dir "/.observability/outbox.jsonl")
          offsets-after (offset-store/file-offset-store (str dir "/.local-intake"))
          offsets-fallback (offset-store/file-offset-store (str dir "/local-checkpoints"))
          a1 (after-run-intake) f1 (fallback-intake)
          a2 (after-run-intake) f2 (fallback-intake)]
      (is (= {:published 3 :quarantined 0 :errors 0} a1))
      (is (= {:published 3 :quarantined 0 :errors 0} f1)
          "the fallback consumer's independent checkpoint starts from zero")
      (is (= {:published 0 :quarantined 0 :errors 0} a2))
      (is (= {:published 0 :quarantined 0 :errors 0} f2))
      (is (= 3 (count (:events @(:state (:events-store state)))))
          "interleaved local deliveries dedupe to exactly-once DB rows")
      (is (= (.length (java.io.File. outbox-file))
             (io/read-offset offsets-after outbox-file)
             (io/read-offset offsets-fallback outbox-file))
          "both checkpoints reached the end independently, never regressing"))))

;; ---------------------------------------------------------------------------
;; DEEP-1: facts written by the real impl-dag producers
;; ---------------------------------------------------------------------------

(defn- publish-run!
  "Publish the run's outbox through a fresh adapter; returns its rollups."
  [run & {:keys [outbox-roots]}]
  (let [state (fresh-state)
        stats (with-redefs [jdbc/transact (fn [_ds f _opts] (f :fake-tx))]
                (outbox-publisher/publish-outbox!
                 [(:dir run)] (offset-store/file-offset-store (str (:dir run) "/" (random-uuid)))
                 (:publisher (fake-publisher (assoc state :outbox-roots outbox-roots)))))]
    (is (zero? (+ (:quarantined stats) (:errors stats))))
    @(:state (:rollups state))))

(defn- run-wall [rollups run]
  (get-in rollups [:run-rollups (:run-id run) :wall-seconds]))

(deftest published-run-gets-start-and-end-test
  (let [run (producer/new-run)]
    (producer/emit-run-status! run "2026-01-01T00:00:00Z" "running")
    (producer/emit-run-status! run "2026-01-01T00:01:00Z" "done")
    (is (= 60.0 (run-wall (publish-run! run) run)))))

(deftest pass-failure-does-not-end-the-run-test
  (let [run (producer/new-run)]
    (emit-lifecycle! (real-fs) (:dir run) (:run-id run) "lc-1" "2026-01-01T00:00:00Z" "started")
    (producer/emit-pass! run "2026-01-01T00:00:10Z" "failed")
    (is (= 0.0 (run-wall (publish-run! run) run)) "the run is still open")
    (producer/emit-run-status! run "2026-01-01T00:01:00Z" "done")
    (is (= 60.0 (run-wall (publish-run! run) run)))))

(deftest failed-attempt-cost-is-not-accepted-spend-test
  (let [run (producer/new-run)]
    (producer/emit-attempts! run)
    (let [node (get-in (publish-run! run) [:node-rollups (:run-id run) "n1"])]
      (is (= 0.05 (:accepted-spend-usd node)))
      (is (< 0.119 (:gross-spend-usd node) 0.121)))))

(deftest outbox-already-on-disk-folds-test
  (testing "the state rebuilt from disk already knows the run's start and end"
    (let [run (producer/new-run)]
      (producer/emit-run-status! run "2026-01-01T00:00:00Z" "running")
      (producer/emit-run-status! run "2026-01-01T00:01:00Z" "done")
      (is (= 60.0 (run-wall (publish-run! run :outbox-roots [(:dir run)]) run))))))
