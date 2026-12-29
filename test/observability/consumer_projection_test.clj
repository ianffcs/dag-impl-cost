(ns observability.consumer-projection-test
  "C02/P08: fake-backed projection tests for the rollup/offset persistence seam.

  process-rollup-batch! routes every rollup projection and consumer-offset
  write through RollupStore/ConsumerOffsetStore adapters.  These tests inject
  exhaustive in-memory fakes and assert each natural-key projection and every
  offset is written exactly once through the seam.  The real serializable
  transaction and JDBC upsert semantics stay characterized by
  observability.rollup-store-test (with-redefs) and
  test-integration/observability/persistence_test.clj (live Postgres)."
  (:require [clojure.test :refer [deftest is testing]]
            [next.jdbc :as jdbc]
            [observability.consumer :as consumer]
            [observability.consumer-offset-store :as offset-store]
            [observability.fakes :as fakes]
            [observability.io :as io])
  (:import [java.time Instant]
           [java.util UUID HashMap]
           [org.apache.avro Schema]
           [org.apache.avro.generic GenericData$Record]
           [org.apache.kafka.clients.consumer ConsumerRecord OffsetAndMetadata]
           [org.apache.kafka.common TopicPartition]))

;; ---------------------------------------------------------------------------
;; Helpers
;; ---------------------------------------------------------------------------

(def ^:private rollup-schema-str
  "Minimal Avro schema for rollup records (matching rollup.avsc)."
  "{
    \"type\": \"record\",
    \"name\": \"Rollup\",
    \"namespace\": \"observability.v1\",
    \"fields\": [
      {\"name\": \"schema_version\", \"type\": \"int\", \"default\": 1},
      {\"name\": \"event_id\", \"type\": \"string\"},
      {\"name\": \"fact_key\", \"type\": \"string\"},
      {\"name\": \"event_type\", \"type\": \"string\"},
      {\"name\": \"run_id\", \"type\": [\"null\", \"string\"], \"default\": null},
      {\"name\": \"user_id\", \"type\": [\"null\", \"string\"], \"default\": null},
      {\"name\": \"occurred_at\", \"type\": \"string\"},
      {\"name\": \"sequence_number\", \"type\": \"long\"},
      {\"name\": \"rollup_type\", \"type\": \"string\"},
      {\"name\": \"period_start\", \"type\": \"string\"},
      {\"name\": \"period_end\", \"type\": \"string\"},
      {\"name\": \"metrics\", \"type\": [\"null\", {\"type\": \"map\", \"values\": \"double\"}], \"default\": null}
    ]
  }")

(defn- make-rollup-record [& field-pairs]
  (let [schema (Schema/parse rollup-schema-str)
        record (GenericData$Record. schema)]
    (doseq [[k v] (partition 2 field-pairs)]
      (.put record (name k) v))
    record))

(defn- make-consumer-record [topic partition offset key value]
  (ConsumerRecord. topic partition offset (or key "") value))

(defn- metrics-map [m]
  (let [hm (HashMap.)]
    (doseq [[k v] m]
      (.put hm (name k) (double v)))
    hm))

(defn- node-record [run-id node-id gross]
  (make-rollup-record
   :schema_version 1
   :event_id (str (UUID/randomUUID))
   :fact_key (str "rollup|" run-id "|" node-id)
   :event_type "rollup:node"
   :run_id run-id
   :user_id nil
   :occurred_at (.toString (Instant/now))
   :sequence_number 0
   :rollup_type "node"
   :period_start ""
   :period_end ""
   :metrics (metrics-map {"gross_spend_usd" gross})))

(defn- run-record [run-id gross]
  (make-rollup-record
   :schema_version 1
   :event_id (str (UUID/randomUUID))
   :fact_key (str "rollup|" run-id)
   :event_type "rollup:run"
   :run_id run-id
   :user_id nil
   :occurred_at (.toString (Instant/now))
   :sequence_number 0
   :rollup_type "run"
   :period_start ""
   :period_end ""
   :metrics (metrics-map {"gross_spend_usd" gross})))

(defn- user-hour-record [user-id period-start period-end gross]
  (make-rollup-record
   :schema_version 1
   :event_id (str (UUID/randomUUID))
   :fact_key (str "rollup|" user-id "|" period-start)
   :event_type "rollup:user-hour"
   :run_id nil
   :user_id user-id
   :occurred_at (.toString (Instant/now))
   :sequence_number 0
   :rollup_type "user-hour"
   :period_start period-start
   :period_end period-end
   :metrics (metrics-map {"gross_spend_usd" gross})))

;; ---------------------------------------------------------------------------
;; P08-B1: every projection and offset is written exactly once through adapters
;; ---------------------------------------------------------------------------

(deftest process-rollup-batch-routes-every-write-through-fake-stores
  (testing "node, run, and user-hour projections plus offsets land in the fake adapters"
    (let [rollups (fakes/fake-rollup-store)
          offsets (fakes/fake-consumer-offset-store)
          node-cr (make-consumer-record "rollups" 0 100 "run-1|node-1"
                                        (node-record "run-1" "node-1" 1.0))
          run-cr (make-consumer-record "rollups" 0 101 "run-1"
                                       (run-record "run-1" 2.0))
          uh-cr (make-consumer-record "rollups" 0 102 "user-1|2025-01-15T10:00:00Z"
                                      (user-hour-record "user-1"
                                                        "2025-01-15T10:00:00Z"
                                                        "2025-01-15T11:00:00Z"
                                                        3.0))
          offset-map {(TopicPartition. "rollups" 0) (OffsetAndMetadata. 103)}]
      (with-redefs [jdbc/transact (fn [_ds f _opts] (f :fake-tx))]
        (let [result (consumer/process-rollup-batch!
                      :ignored-datasource [node-cr run-cr uh-cr] offset-map "test-group"
                      {:rollup-store-factory (fn [_] (:rollup-store rollups))
                       :offset-store-factory (fn [_] (:offset-store offsets))})]
          (is (= {:committed true :count 3} result))
          (testing "node rollup upserted once with parsed natural key"
            (is (= {:gross-spend-usd 1.0
                    :accepted-spend-usd 0.0
                    :estimated-spend-usd 0.0
                    :actual-spend-usd 0.0
                    :execution-seconds 0.0
                    :wall-seconds 0.0}
                   (get-in @(:state rollups) [:node-rollups "run-1" "node-1"]))))
          (testing "run rollup upserted once"
            (is (= 2.0 (get-in @(:state rollups) [:run-rollups "run-1" :gross-spend-usd]))))
          (testing "user-hour rollup upserted once keyed by (user, period_start) from the record"
            (is (= 3.0 (get-in @(:state rollups)
                               [:user-rollups ["user-1" "2025-01-15T10:00:00Z"] :metrics :gross-spend-usd])))
            (is (= "2025-01-15T11:00:00Z"
                   (get-in @(:state rollups)
                           [:user-rollups ["user-1" "2025-01-15T10:00:00Z"] :period-end]))))
          (testing "consumer offset written once for the batch"
            (is (= {["rollups" 0 "test-group"] 103}
                   (:offsets @(:state offsets)))))
          (testing "each adapter saw exactly the expected calls"
            (is (= 3 (count (:calls @(:state rollups)))))
            (is (= 1 (count (:calls @(:state offsets)))))))))))

;; ---------------------------------------------------------------------------
;; P08-B2 (seam half): a projection write failure surfaces the batch-failed error
;; ---------------------------------------------------------------------------

(deftest process-rollup-batch-projection-failure-surfaces-batch-failed
  (testing "a failing RollupStore aborts the batch with the existing ::batch-failed error"
    (let [rollups (fakes/fake-rollup-store {:fail-on #{:node}})
          offsets (fakes/fake-consumer-offset-store)
          node-cr (make-consumer-record "rollups" 0 100 "run-1|node-1"
                                        (node-record "run-1" "node-1" 1.0))
          offset-map {(TopicPartition. "rollups" 0) (OffsetAndMetadata. 101)}]
      (with-redefs [jdbc/transact (fn [_ds f _opts] (f :fake-tx))]
        (let [thrown (try
                       (consumer/process-rollup-batch!
                        :ignored-datasource [node-cr] offset-map "test-group"
                        {:rollup-store-factory (fn [_] (:rollup-store rollups))
                         :offset-store-factory (fn [_] (:offset-store offsets))})
                       nil
                       (catch clojure.lang.ExceptionInfo e e))]
          (is (some? thrown))
          (is (= "process-rollup-batch! failed" (ex-message thrown)))
          (is (= :observability.consumer/batch-failed (:type (ex-data thrown)))))))))

;; ---------------------------------------------------------------------------
;; P08 replay: natural-key re-upsert replaces (fake adapter semantics mirror JDBC)
;; ---------------------------------------------------------------------------

(deftest process-rollup-batch-replayed-natural-key-replaces-through-fake
  (testing "two node rollups with the same natural key leave one replaced entry"
    (let [rollups (fakes/fake-rollup-store)
          offsets (fakes/fake-consumer-offset-store)
          cr-1 (make-consumer-record "rollups" 0 100 "run-1|node-1"
                                     (node-record "run-1" "node-1" 1.0))
          cr-2 (make-consumer-record "rollups" 0 101 "run-1|node-1"
                                     (node-record "run-1" "node-1" 5.0))
          offset-map {(TopicPartition. "rollups" 0) (OffsetAndMetadata. 102)}]
      (with-redefs [jdbc/transact (fn [_ds f _opts] (f :fake-tx))]
        (let [result (consumer/process-rollup-batch!
                      :ignored-datasource [cr-1 cr-2] offset-map "test-group"
                      {:rollup-store-factory (fn [_] (:rollup-store rollups))
                       :offset-store-factory (fn [_] (:offset-store offsets))})]
          (is (= {:committed true :count 2} result))
          (is (= 5.0 (get-in @(:state rollups) [:node-rollups "run-1" "node-1" :gross-spend-usd]))
              "the replayed natural key replaces, never duplicates")
          (is (= 1 (count (get-in @(:state rollups) [:node-rollups "run-1"])))))))))

;; ---------------------------------------------------------------------------
;; P09: raw-event persistence and offset recovery through the store seams
;; ---------------------------------------------------------------------------

(def ^:private usage-schema-str
  "Minimal Avro schema for usage records (matching usage.avsc)."
  "{
    \"type\": \"record\",
    \"name\": \"Usage\",
    \"namespace\": \"observability.v1\",
    \"fields\": [
      {\"name\": \"schema_version\", \"type\": \"int\", \"default\": 1},
      {\"name\": \"event_id\", \"type\": \"string\"},
      {\"name\": \"fact_key\", \"type\": \"string\"},
      {\"name\": \"event_type\", \"type\": \"string\"},
      {\"name\": \"run_id\", \"type\": [\"null\", \"string\"], \"default\": null},
      {\"name\": \"user_id\", \"type\": [\"null\", \"string\"], \"default\": null},
      {\"name\": \"occurred_at\", \"type\": \"string\"},
      {\"name\": \"sequence_number\", \"type\": \"long\"},
      {\"name\": \"node_id\", \"type\": [\"null\", \"string\"], \"default\": null},
      {\"name\": \"stage\", \"type\": [\"null\", \"string\"], \"default\": null},
      {\"name\": \"model\", \"type\": [\"null\", \"string\"], \"default\": null},
      {\"name\": \"input_tokens\", \"type\": [\"null\", \"long\"], \"default\": null},
      {\"name\": \"output_tokens\", \"type\": [\"null\", \"long\"], \"default\": null},
      {\"name\": \"duration_seconds\", \"type\": [\"null\", \"double\"], \"default\": null},
      {\"name\": \"wall_seconds\", \"type\": [\"null\", \"double\"], \"default\": null},
      {\"name\": \"estimated_cost_usd\", \"type\": [\"null\", \"double\"], \"default\": null},
      {\"name\": \"actual_cost_usd\", \"type\": [\"null\", \"double\"], \"default\": null},
      {\"name\": \"status\", \"type\": [\"null\", \"string\"], \"default\": null},
      {\"name\": \"pricing\", \"type\": [\"null\", {\"type\": \"map\", \"values\": [\"null\", \"string\"]}], \"default\": null}
    ]
  }")

(def ^:private attempt-schema-str
  "Minimal Avro schema for attempt records (matching attempt.avsc)."
  "{
    \"type\": \"record\",
    \"name\": \"Attempt\",
    \"namespace\": \"observability.v1\",
    \"fields\": [
      {\"name\": \"schema_version\", \"type\": \"int\", \"default\": 1},
      {\"name\": \"event_id\", \"type\": \"string\"},
      {\"name\": \"fact_key\", \"type\": \"string\"},
      {\"name\": \"event_type\", \"type\": \"string\"},
      {\"name\": \"run_id\", \"type\": [\"null\", \"string\"], \"default\": null},
      {\"name\": \"user_id\", \"type\": [\"null\", \"string\"], \"default\": null},
      {\"name\": \"occurred_at\", \"type\": \"string\"},
      {\"name\": \"sequence_number\", \"type\": \"long\"},
      {\"name\": \"attempt_type\", \"type\": \"string\"},
      {\"name\": \"revision\", \"type\": [\"null\", \"string\"], \"default\": null},
      {\"name\": \"node_id\", \"type\": [\"null\", \"string\"], \"default\": null},
      {\"name\": \"status\", \"type\": \"string\"},
      {\"name\": \"attributes\", \"type\": [\"null\", {\"type\": \"map\", \"values\": [\"null\", \"string\"]}], \"default\": null}
    ]
  }")

(defn- make-record [schema-str & field-pairs]
  (let [schema (Schema/parse schema-str)
        record (GenericData$Record. schema)]
    (doseq [[k v] (partition 2 field-pairs)]
      (.put record (name k) v))
    record))

(defn- usage-event [event-id offset]
  (make-consumer-record
   "usage" 0 offset "key"
   (make-record usage-schema-str
                :schema_version 1
                :event_id event-id
                :fact_key "usage:test"
                :event_type "stage-metric:recorded"
                :run_id "run-1"
                :user_id "user-1"
                :occurred_at "2025-01-15T10:00:00Z"
                :sequence_number offset
                :node_id "node-1"
                :stage "exec"
                :model "test-model"
                :input_tokens 10
                :output_tokens 5
                :duration_seconds 1.0
                :wall_seconds 1.0
                :estimated_cost_usd 0.01
                :actual_cost_usd 0.01
                :status "done"
                :pricing nil)))

(defn- attempt-event [event-id offset]
  (make-consumer-record
   "attempts" 0 offset "key"
   (make-record attempt-schema-str
                :schema_version 1
                :event_id event-id
                :fact_key "attempt:rev1:att1"
                :event_type "attempt:rev:att:started"
                :run_id "run-1"
                :user_id "user-1"
                :occurred_at "2025-01-15T10:00:01Z"
                :sequence_number offset
                :attempt_type "attempt"
                :revision "rev-1"
                :node_id "node-1"
                :status "started"
                :attributes {"attempt_id" "att-1"})))

(def ^:private batch-topic-names
  {:run-lifecycle "run-lifecycle" :attempts "attempts" :usage "usage"
   :errors "errors" :user-runs "user-runs"})

(deftest process-batch-routes-events-and-offsets-through-fake-stores
  (testing "P09-B1: dedupe, attribution, and offsets keep existing behavior through the seams"
    (let [events (fakes/fake-event-store)
          offsets (fakes/fake-consumer-offset-store)
          id-1 (str (UUID/randomUUID))
          id-2 (str (UUID/randomUUID))
          ;; id-1 appears twice in the batch: a replayed delivery.
          records [(usage-event id-1 100) (usage-event id-2 101) (usage-event id-1 102)]
          commit-calls (atom [])]
      (with-redefs [jdbc/transact (fn [_ds f _opts] (f :fake-tx))]
        (let [result (consumer/process-batch!
                      :ignored-datasource records "test-group"
                      (fn [m] (swap! commit-calls conj m))
                      batch-topic-names
                      {:event-store-factory (fn [_] (:event-store events))
                       :offset-store-factory (fn [_] (:offset-store offsets))})]
          (is (= {:committed true :count 3} result))
          (testing "every event is offered to the EventStore once per delivery"
            (is (= 3 (count (:calls @(:state events))))))
          (testing "replayed event_id dedupes to one stored event"
            (is (= 2 (count (:events @(:state events)))))
            (is (= #{id-1 id-2} (into #{} (map str) (keys (:events @(:state events)))))))
          (testing "offsets commit through the adapter and Kafka commits after the DB"
            (is (= {["usage" 0 "test-group"] 103}
                   (:offsets @(:state offsets))))
            (is (= 1 (count @commit-calls)))
            (is (= 103 (.offset ^OffsetAndMetadata
                                (get (first @commit-calls)
                                     (TopicPartition. "usage" 0)))))))))))

(deftest process-batch-keeps-attempt-fact-attribution-with-fake-event-store
  (testing "P09-B1: :attempts records still stage attempt facts while events cross the EventStore seam"
    (let [events (fakes/fake-event-store)
          offsets (fakes/fake-consumer-offset-store)
          batch-calls (atom [])
          id-1 (str (UUID/randomUUID))
          id-2 (str (UUID/randomUUID))
          records [(usage-event id-1 200) (attempt-event id-2 201)]]
      (with-redefs [jdbc/transact (fn [_ds f _opts] (f :fake-tx))
                    jdbc/execute-batch! (fn [_ds sql params _opts]
                                          (swap! batch-calls conj [sql params])
                                          nil)]
        (let [result (consumer/process-batch!
                      :ignored-datasource records "test-group" nil batch-topic-names
                      {:event-store-factory (fn [_] (:event-store events))
                       :offset-store-factory (fn [_] (:offset-store offsets))})]
          (is (= {:committed true :count 2} result))
          (testing "attempt facts batch insert retains the attempt's event identity"
            (is (= 1 (count @batch-calls)))
            (let [[sql params] (first @batch-calls)]
              (is (re-find #"INSERT INTO attempt_facts" sql))
              (is (= [id-2] (mapv (comp str first) params)))))
          (testing "both raw events crossed the EventStore seam"
            (is (= 2 (count (:events @(:state events)))))))))))

(deftest rebalance-recovery-reads-offset-through-adapter
  (testing "P09-B2: assignment recovery reads the stored offset through the ConsumerOffsetStore adapter"
    (let [reads (atom [])
          fake (reify io/ConsumerOffsetStore
                 (read-consumer-offset [_ topic partition group-id]
                   (swap! reads conj [topic partition group-id])
                   nil)
                 (write-consumer-offset! [_ _ _ _ _] nil))
          listener (with-redefs [offset-store/jdbc-consumer-offset-store
                                 (fn [_datasource] fake)]
                     (#'consumer/rebalance-listener :ignored-datasource "test-group"))]
      (.onPartitionsAssigned listener
                             [(TopicPartition. "usage" 0)
                              (TopicPartition. "attempts" 1)])
      (is (= [["usage" 0 "test-group"] ["attempts" 1 "test-group"]] @reads)
          "each assigned partition asks the adapter for its stored offset"))))
;; ---------------------------------------------------------------------------
;; P10: one UserRun write policy (C04 — the intentional behavior correction)
;;
;; RED (recorded in evidence/P10.md before implementation): these assertions
;; drove the PRE-CHANGE consumer through a faithful in-memory simulation of
;; its inline user_rups upsert and failed behaviorally — a newer event with
;; conflicting run/user identity overwrote the stored run_id ("run-A" became
;; "run-B"), user_id, and status. The suite below drives the same assertions
;; through the UserRunRepository seam (fake adapter).
;; ---------------------------------------------------------------------------

(def ^:private user-run-schema-str
  "Minimal Avro schema for user-run records (matching user-run.avsc)."
  "{
    \"type\": \"record\",
    \"name\": \"UserRun\",
    \"namespace\": \"observability.v1\",
    \"fields\": [
      {\"name\": \"schema_version\", \"type\": \"int\", \"default\": 1},
      {\"name\": \"event_id\", \"type\": \"string\"},
      {\"name\": \"fact_key\", \"type\": \"string\"},
      {\"name\": \"event_type\", \"type\": \"string\"},
      {\"name\": \"run_id\", \"type\": [\"null\", \"string\"], \"default\": null},
      {\"name\": \"user_id\", \"type\": [\"null\", \"string\"], \"default\": null},
      {\"name\": \"occurred_at\", \"type\": \"string\"},
      {\"name\": \"sequence_number\", \"type\": \"long\"},
      {\"name\": \"request_id\", \"type\": \"string\"},
      {\"name\": \"status\", \"type\": \"string\"}
    ]
  }")

(defn- user-run-record
  [{:keys [event-id request-id run-id user-id status occurred-at]} offset]
  (make-consumer-record
   "user-runs" 0 offset "key"
   (make-record user-run-schema-str
                :schema_version 1
                :event_id event-id
                :fact_key (str "user-run|" request-id)
                :event_type "run:created"
                :run_id run-id
                :user_id user-id
                :occurred_at occurred-at
                :sequence_number offset
                :request_id request-id
                :status status)))

(defn- run-user-run-batch!
  "Process one user-runs-topic batch through the consumer with a fake
  UserRunRepository injected on the transaction seam."
  [repo record _offset]
  (with-redefs [jdbc/transact (fn [_ f _opts] (f :fake-tx))]
    (consumer/process-batch!
     :ignored-datasource [record] "g" (fn [_])
     batch-topic-names
     {:event-store-factory (fn [_] (:event-store (fakes/fake-event-store)))
      :offset-store-factory (fn [_] (:offset-store (fakes/fake-consumer-offset-store)))
      :user-run-repository-factory (fn [_] repo)})))

(defn- settled-run
  "The canonical run the repository holds for `request-id`, or nil."
  [repo request-id]
  (io/find-run-by-request-id repo request-id))

(deftest user-run-projection-rejects-conflicting-identity
  (testing "P10-B3: a newer event with conflicting run/user identity is rejected without overwriting"
    (let [repo (fakes/fake-repository)
          run-a (str (UUID/randomUUID))
          run-b (str (UUID/randomUUID))
          record-1 (user-run-record {:event-id (str (UUID/randomUUID))
                                     :request-id "req-1"
                                     :run-id run-a
                                     :user-id "user-1"
                                     :status "created"
                                     :occurred-at "2025-01-15T10:00:00Z"}
                                    100)
          record-2 (user-run-record {:event-id (str (UUID/randomUUID))
                                     :request-id "req-1"
                                     :run-id run-b
                                     :user-id "user-2"
                                     :status "running"
                                     :occurred-at "2025-01-15T10:05:00Z"}
                                    101)]
      (run-user-run-batch! repo record-1 100)
      (run-user-run-batch! repo record-2 101)
      (let [row (settled-run repo "req-1")]
        (is (= (UUID/fromString run-a) (:run-id row))
            "conflicting identity must not overwrite the stored run_id")
        (is (= "user-1" (:user-id row))
            "conflicting identity must not overwrite the stored user_id")
        (is (= :created (:status row))
            "a rejected conflict leaves the stored status unchanged")))))

(deftest user-run-projection-ignores-older-events
  (testing "P10-B3: an older event for the same identity is ignored"
    (let [repo (fakes/fake-repository)
          run-a (str (UUID/randomUUID))
          record-1 (user-run-record {:event-id (str (UUID/randomUUID))
                                     :request-id "req-2"
                                     :run-id run-a
                                     :user-id "user-1"
                                     :status "running"
                                     :occurred-at "2025-01-15T10:05:00Z"}
                                    100)
          record-2 (user-run-record {:event-id (str (UUID/randomUUID))
                                     :request-id "req-2"
                                     :run-id run-a
                                     :user-id "user-1"
                                     :status "created"
                                     :occurred-at "2025-01-15T10:00:00Z"}
                                    101)]
      (run-user-run-batch! repo record-1 100)
      (run-user-run-batch! repo record-2 101)
      (let [row (settled-run repo "req-2")]
        (is (= :running (:status row))
            "the older event must not roll status back")
        (is (= (java.time.Instant/parse "2025-01-15T10:05:00Z") (:created-at row)))))))

(deftest user-run-duplicate-creation-returns-existing-run
  (testing "P10-B1: a duplicate creation-flavoured event resolves the existing run and keeps identity"
    (let [repo (fakes/fake-repository)
          run-a (str (UUID/randomUUID))
          record-1 (user-run-record {:event-id (str (UUID/randomUUID))
                                     :request-id "req-3"
                                     :run-id run-a
                                     :user-id "user-1"
                                     :status "created"
                                     :occurred-at "2025-01-15T10:00:00Z"}
                                    100)
          ;; a same-timestamp retry proposing DIFFERENT identity: must be rejected
          record-2 (user-run-record {:event-id (str (UUID/randomUUID))
                                     :request-id "req-3"
                                     :run-id (str (UUID/randomUUID))
                                     :user-id "user-2"
                                     :status "created"
                                     :occurred-at "2025-01-15T10:00:00Z"}
                                    101)]
      (run-user-run-batch! repo record-1 100)
      (run-user-run-batch! repo record-2 101)
      (let [row (settled-run repo "req-3")]
        (is (= (UUID/fromString run-a) (:run-id row)))
        (is (= "user-1" (:user-id row))))
      (testing "the repository reports the rejection with the existing run"
        (let [result (io/settle-run-event! repo
                                           {:request-id "req-3"
                                            :run-id (UUID/randomUUID)
                                            :user-id "user-9"
                                            :status "failed"
                                            :event-id (UUID/randomUUID)
                                            :occurred-at (java.time.Instant/parse "2025-01-15T11:00:00Z")})]
          (is (= :rejected (:status result)))
          (is (= (UUID/fromString run-a) (:run-id (:run result)))))))))

(deftest user-run-newer-same-identity-event-advances-mutable-fields
  (testing "P10-B2: a newer event for the same run/user identity advances status only"
    (let [repo (fakes/fake-repository)
          run-a (str (UUID/randomUUID))
          record-1 (user-run-record {:event-id (str (UUID/randomUUID))
                                     :request-id "req-4"
                                     :run-id run-a
                                     :user-id "user-1"
                                     :status "created"
                                     :occurred-at "2025-01-15T10:00:00Z"}
                                    100)
          record-2 (user-run-record {:event-id (str (UUID/randomUUID))
                                     :request-id "req-4"
                                     :run-id run-a
                                     :user-id "user-1"
                                     :status "running"
                                     :occurred-at "2025-01-15T10:05:00Z"}
                                    101)]
      (run-user-run-batch! repo record-1 100)
      (run-user-run-batch! repo record-2 101)
      (let [row (settled-run repo "req-4")]
        (is (= :running (:status row)) "status advances on a newer event")
        (is (= (UUID/fromString run-a) (:run-id row))
            "run/user identity stays stable"))
      (testing "settle returns :updated with the settled run for the newer event"
        (let [result (io/settle-run-event! repo
                                           {:request-id "req-4"
                                            :run-id (UUID/fromString run-a)
                                            :user-id "user-1"
                                            :status "done"
                                            :event-id (UUID/randomUUID)
                                            :occurred-at (java.time.Instant/parse "2025-01-15T10:10:00Z")})]
          (is (= :updated (:status result)))
          (is (= :done (:status (:run result)))))))))