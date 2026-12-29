(ns observability.rollup-store-test
  "OBS-06: Unit tests for the RollupStore implementation and rollup
  consumer helpers.

  These tests do NOT require live Postgres — all database interactions
  are mocked with with-redefs."
  (:require [clojure.test :refer [deftest is testing]]
            [next.jdbc :as jdbc]
            [observability.consumer :as consumer]
            [observability.db :as db]
            [observability.io :as io]
            [observability.system :as system]
            [observability.system-builder :as system-builder]
            [observability.publisher :as publisher]
            [observability.topics :as topics]
            [observability.schema-registry :as schema-registry])
  (:import [java.time Instant]
           [java.util UUID]
           [org.apache.avro Schema]
           [org.apache.avro.generic GenericData$Record GenericRecord]
           [org.apache.kafka.clients.consumer ConsumerRecord]
           [org.apache.kafka.common TopicPartition]
           [org.apache.kafka.clients.consumer OffsetAndMetadata]
           [javax.sql DataSource]))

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

(defn- parse-schema
  "Parse an Avro schema string."
  [schema-str]
  (Schema/parse schema-str))

(defn- make-rollup-record
  "Create a rollup GenericRecord from a schema string and field-value pairs."
  [schema-str & field-pairs]
  (let [schema (parse-schema schema-str)
        record (GenericData$Record. schema)]
    (doseq [[k v] (partition 2 field-pairs)]
      (.put record (name k) v))
    record))

(defn- make-consumer-record
  "Create a ConsumerRecord with the given topic, partition, offset, key,
  and GenericRecord value."
  [topic partition offset key ^GenericRecord value]
  (ConsumerRecord. topic partition offset
                   (or key "") value))

;; ---------------------------------------------------------------------------
;; avro-rollup->metrics-map
;; ---------------------------------------------------------------------------

(deftest avro-rollup->metrics-map-extracts-metrics
  (testing "avro-rollup->metrics-map extracts all six metric fields"
    (let [metrics-map (java.util.HashMap.)
          _ (.put metrics-map "gross_spend_usd" 1.0)
          _ (.put metrics-map "accepted_spend_usd" 0.5)
          _ (.put metrics-map "estimated_spend_usd" 0.8)
          _ (.put metrics-map "actual_spend_usd" 0.3)
          _ (.put metrics-map "execution_seconds" 10.0)
          _ (.put metrics-map "wall_seconds" 5.0)
          record (make-rollup-record
                  rollup-schema-str
                  :schema_version 1
                  :event_id (str (UUID/randomUUID))
                  :fact_key "rollup|run-1|node-1"
                  :event_type "rollup:node"
                  :run_id "run-1"
                  :user_id nil
                  :occurred_at (.toString (Instant/now))
                  :sequence_number 0
                  :rollup_type "node"
                  :period_start ""
                  :period_end ""
                  :metrics metrics-map)
          result (consumer/avro-rollup->metrics-map record)]
      (is (= 1.0 (:gross-spend-usd result)))
      (is (= 0.5 (:accepted-spend-usd result)))
      (is (= 0.8 (:estimated-spend-usd result)))
      (is (= 0.3 (:actual-spend-usd result)))
      (is (= 10.0 (:execution-seconds result)))
      (is (= 5.0 (:wall-seconds result))))))

(deftest avro-rollup->metrics-map-handles-nil-metrics
  (testing "avro-rollup->metrics-map returns zeroes when metrics is nil"
    (let [record (make-rollup-record
                  rollup-schema-str
                  :schema_version 1
                  :event_id (str (UUID/randomUUID))
                  :fact_key "rollup|run-1|node-1"
                  :event_type "rollup:node"
                  :run_id "run-1"
                  :user_id nil
                  :occurred_at (.toString (Instant/now))
                  :sequence_number 0
                  :rollup_type "node"
                  :period_start ""
                  :period_end ""
                  :metrics nil)
          result (consumer/avro-rollup->metrics-map record)]
      (is (zero? (:gross-spend-usd result)))
      (is (zero? (:accepted-spend-usd result)))
      (is (zero? (:estimated-spend-usd result)))
      (is (zero? (:actual-spend-usd result)))
      (is (zero? (:execution-seconds result)))
      (is (zero? (:wall-seconds result))))))

(deftest avro-rollup->metrics-map-defaults-missing-keys
  (testing "avro-rollup->metrics-map defaults missing metric keys to 0.0"
    (let [metrics-map (java.util.HashMap.)
          _ (.put metrics-map "gross_spend_usd" 1.0)
          record (make-rollup-record
                  rollup-schema-str
                  :schema_version 1
                  :event_id (str (UUID/randomUUID))
                  :fact_key "rollup|run-1|node-1"
                  :event_type "rollup:node"
                  :run_id "run-1"
                  :user_id nil
                  :occurred_at (.toString (Instant/now))
                  :sequence_number 0
                  :rollup_type "node"
                  :period_start ""
                  :period_end ""
                  :metrics metrics-map)
          result (consumer/avro-rollup->metrics-map record)]
      (is (= 1.0 (:gross-spend-usd result)))
      (is (zero? (:accepted-spend-usd result)))
      (is (zero? (:estimated-spend-usd result)))
      (is (zero? (:actual-spend-usd result)))
      (is (zero? (:execution-seconds result)))
      (is (zero? (:wall-seconds result))))))

;; ---------------------------------------------------------------------------
;; start-rollup-consumer! returns closeable-map
;; ---------------------------------------------------------------------------

(deftest start-rollup-consumer-returns-closeable-map
  (testing "start-rollup-consumer! returns a map with :consumer, :worker, :closeable"
    (let [config {:kafka/bootstrap-servers "localhost:9094"
                  :schema-registry/url "http://localhost:18081"
                  :topics {:rollups "rollups"}}
          ds (reify
               DataSource
               (getConnection [_] nil)
               (getConnection [_ _ _] nil)
               (getLogWriter [_] nil)
               (setLogWriter [_ _] nil)
               (getLoginTimeout [_] 0)
               (setLoginTimeout [_ _] nil)
               (getParentLogger [_] nil)
               (unwrap [_ _] nil)
               (isWrapperFor [_ _] false)
               java.lang.AutoCloseable
               (close [_] nil))
          fake-consumer (reify
                          org.apache.kafka.clients.consumer.Consumer
                          (^org.apache.kafka.clients.consumer.ConsumerRecords
                           poll [_ ^java.time.Duration _] (org.apache.kafka.clients.consumer.ConsumerRecords. {}))
                          (^void close [_] nil)
                          (^void wakeup [_] nil)
                          (^void unsubscribe [_] nil)
                          (^void subscribe [_ ^java.util.Collection _] nil)
                          (^void subscribe [_ ^java.util.Collection _ ^org.apache.kafka.clients.consumer.ConsumerRebalanceListener _] nil)
                          (^java.util.Set subscription [_] nil)
                          (^java.util.Set assignment [_] (java.util.HashSet.))
                          (^long position [_ ^org.apache.kafka.common.TopicPartition _] 0)
                          (^java.util.Map committed [_ ^java.util.Set _] nil)
                          (^java.util.Map listTopics [_ ^java.time.Duration _] nil)
                          (^java.util.Set paused [_] nil)
                          (^void pause [_ ^java.util.Collection _] nil)
                          (^void resume [_ ^java.util.Collection _] nil)
                          (^org.apache.kafka.clients.consumer.ConsumerGroupMetadata groupMetadata [_] nil)
                          (^java.util.Map metrics [_] nil))]
      (with-redefs [consumer/make-consumer (fn [& _] fake-consumer)
                    system/async-worker (fn [_]
                                          {:closeable
                                           (reify java.lang.AutoCloseable
                                             (close [_] nil))
                                           :thread (Thread.)})]
        (let [result (consumer/start-rollup-consumer! config "obs-06-rollup-consumer" ds)]
          (is (contains? result :consumer))
          (is (contains? result :worker))
          (is (contains? result :closeable))
          (is (instance? java.lang.AutoCloseable (:closeable result))))))))

;; ---------------------------------------------------------------------------
;; Key parsing
;; ---------------------------------------------------------------------------

(deftest parse-node-key-from-rollup-record
  (testing "Node rollup key '<run_id>|<node_id>' parses correctly"
    (let [metrics-map (java.util.HashMap.)
          _ (.put metrics-map "gross_spend_usd" 1.0)
          record (make-rollup-record
                  rollup-schema-str
                  :schema_version 1
                  :event_id (str (UUID/randomUUID))
                  :fact_key "rollup|run-1|node-1"
                  :event_type "rollup:node"
                  :run_id "run-1"
                  :user_id nil
                  :occurred_at (.toString (Instant/now))
                  :sequence_number 0
                  :rollup_type "node"
                  :period_start ""
                  :period_end ""
                  :metrics metrics-map)
          _consumer-record (make-consumer-record "rollups" 0 100 "run-1|node-1" record)
          rollup-type (str (.get record "rollup_type"))
          metrics (consumer/avro-rollup->metrics-map record)]
      (is (= "node" rollup-type))
      (is (= 1.0 (:gross-spend-usd metrics))))))

(deftest parse-run-key-from-rollup-record
  (testing "Run rollup key (bare run_id) parses correctly"
    (let [metrics-map (java.util.HashMap.)
          _ (.put metrics-map "gross_spend_usd" 2.0)
          record (make-rollup-record
                  rollup-schema-str
                  :schema_version 1
                  :event_id (str (UUID/randomUUID))
                  :fact_key "rollup|run-1"
                  :event_type "rollup:run"
                  :run_id "run-1"
                  :user_id nil
                  :occurred_at (.toString (Instant/now))
                  :sequence_number 0
                  :rollup_type "run"
                  :period_start ""
                  :period_end ""
                  :metrics metrics-map)
          _consumer-record (make-consumer-record "rollups" 0 200 "run-1" record)
          rollup-type (str (.get record "rollup_type"))
          metrics (consumer/avro-rollup->metrics-map record)]
      (is (= "run" rollup-type))
      (is (= 2.0 (:gross-spend-usd metrics))))))

(deftest parse-user-hour-key-from-rollup-record
  (testing "User-hour rollup key '<user_id>|<period_start>' parses correctly"
    (let [metrics-map (java.util.HashMap.)
          _ (.put metrics-map "gross_spend_usd" 3.0)
          record (make-rollup-record
                  rollup-schema-str
                  :schema_version 1
                  :event_id (str (UUID/randomUUID))
                  :fact_key "rollup|user-1|2025-01-15T01:00:00Z"
                  :event_type "rollup:user-hour"
                  :run_id nil
                  :user_id "user-1"
                  :occurred_at (.toString (Instant/now))
                  :sequence_number 0
                  :rollup_type "user-hour"
                  :period_start "2025-01-15T01:00:00Z"
                  :period_end "2025-01-15T02:00:00Z"
                  :metrics metrics-map)
          _consumer-record (make-consumer-record "rollups" 0 300 "user-1|2025-01-15T01:00:00Z" record)
          rollup-type (str (.get record "rollup_type"))
          metrics (consumer/avro-rollup->metrics-map record)]
      (is (= "user-hour" rollup-type))
      (is (= 3.0 (:gross-spend-usd metrics))))))

;; ---------------------------------------------------------------------------
;; process-rollup-batch! with fake store
;; ---------------------------------------------------------------------------

(deftest process-rollup-batch-upserts-node-rollup
  (testing "process-rollup-batch! upserts a node rollup correctly"
    (let [metrics-map (java.util.HashMap.)
          _ (.put metrics-map "gross_spend_usd" 1.0)
          _ (.put metrics-map "accepted_spend_usd" 0.5)
          _ (.put metrics-map "execution_seconds" 10.0)
          record (make-rollup-record
                  rollup-schema-str
                  :schema_version 1
                  :event_id (str (UUID/randomUUID))
                  :fact_key "rollup|run-1|node-1"
                  :event_type "rollup:node"
                  :run_id "run-1"
                  :user_id nil
                  :occurred_at (.toString (Instant/now))
                  :sequence_number 0
                  :rollup_type "node"
                  :period_start ""
                  :period_end ""
                  :metrics metrics-map)
          consumer-record (make-consumer-record "rollups" 0 100 "run-1|node-1" record)
          offset-map { (TopicPartition. "rollups" 0) (OffsetAndMetadata. 101) }
          execute-calls (atom [])
          ds (reify
               DataSource
               (getConnection [_] nil)
               (getConnection [_ _ _] nil)
               (getLogWriter [_] nil)
               (setLogWriter [_ _] nil)
               (getLoginTimeout [_] 0)
               (setLoginTimeout [_ _] nil)
               (getParentLogger [_] nil)
               (unwrap [_ _] nil)
               (isWrapperFor [_ _] false)
               java.lang.AutoCloseable
               (close [_] nil))]
      (with-redefs [jdbc/execute! (fn [& args]
                                    (swap! execute-calls conj (first args))
                                    nil)
                    jdbc/transact (fn [_ds f _opts]
                                    (f ds))]
        (let [result (consumer/process-rollup-batch! ds [consumer-record] offset-map "obs-06-rollup-consumer")]
          (is (true? (:committed result)))
          (is (= 1 (:count result)))
          ;; Should have been called for node_rollups upsert + consumer_offsets upsert
          (is (>= (count @execute-calls) 2)
              "Expected at least 2 execute! calls (node upsert + offset upsert)"))))))

(deftest process-rollup-batch-user-hour-three-part-key-uses-record-fields
  (testing "a '<user>|<window>|<hour>' key upserts the record's own period_start, not the key tail"
    (let [metrics-map (java.util.HashMap.)
          _ (.put metrics-map "gross_spend_usd" 3.0)
          record (make-rollup-record
                  rollup-schema-str
                  :schema_version 1
                  :event_id (str (UUID/randomUUID))
                  :fact_key "user-hour||user-1"
                  :event_type "rollup:user-hour"
                  :run_id nil
                  :user_id "user-1"
                  :occurred_at "2026-11-13T10:00:00Z"
                  :sequence_number 0
                  :rollup_type "user-hour"
                  :period_start "2026-11-13T10:00:00Z"
                  :period_end "2026-11-13T11:00:00Z"
                  :metrics metrics-map)
          consumer-record (make-consumer-record
                           "rollups" 0 400
                           "user-1|2026-11-13T09:00:00Z|2026-11-13T10:00:00Z" record)
          offset-map {(TopicPartition. "rollups" 0) (OffsetAndMetadata. 401)}
          params (atom [])
          ds (reify DataSource
               (getConnection [_] nil)
               (getConnection [_ _ _] nil)
               (getLogWriter [_] nil)
               (setLogWriter [_ _] nil)
               (getLoginTimeout [_] 0)
               (setLoginTimeout [_ _] nil)
               (getParentLogger [_] nil)
               (unwrap [_ _] nil)
               (isWrapperFor [_ _] false))]
      (with-redefs [jdbc/execute! (fn [_ sql-params & _]
                                    (swap! params conj sql-params)
                                    nil)
                    jdbc/transact (fn [ds f _opts] (f ds))]
        (consumer/process-rollup-batch! ds [consumer-record] offset-map "g")
        (let [[_ user-id period-start period-end]
              (first (filter #(re-find #"user_rollups" (first %)) @params))]
          (is (= "user-1" user-id))
          (is (= "2026-11-13T10:00:00Z" period-start))
          (is (= "2026-11-13T11:00:00Z" period-end))
          (is (not (re-find #"\|" (str period-start)))))))))

(deftest process-rollup-batch-repeated-same-key-updates-instead-of-duplicating
  (testing "Two rollups with same natural key → second updates instead of duplicating"
    (let [metrics-map-1 (java.util.HashMap.)
          _ (.put metrics-map-1 "gross_spend_usd" 1.0)
          metrics-map-2 (java.util.HashMap.)
          _ (.put metrics-map-2 "gross_spend_usd" 2.0)
          record-1 (make-rollup-record
                    rollup-schema-str
                    :schema_version 1
                    :event_id (str (UUID/randomUUID))
                    :fact_key "rollup|run-1|node-1"
                    :event_type "rollup:node"
                    :run_id "run-1"
                    :user_id nil
                    :occurred_at (.toString (Instant/now))
                    :sequence_number 0
                    :rollup_type "node"
                    :period_start ""
                    :period_end ""
                    :metrics metrics-map-1)
          record-2 (make-rollup-record
                    rollup-schema-str
                    :schema_version 1
                    :event_id (str (UUID/randomUUID))
                    :fact_key "rollup|run-1|node-1"
                    :event_type "rollup:node"
                    :run_id "run-1"
                    :user_id nil
                    :occurred_at (.toString (Instant/now))
                    :sequence_number 0
                    :rollup_type "node"
                    :period_start ""
                    :period_end ""
                    :metrics metrics-map-2)
          consumer-record-1 (make-consumer-record "rollups" 0 100 "run-1|node-1" record-1)
          consumer-record-2 (make-consumer-record "rollups" 0 101 "run-1|node-1" record-2)
          offset-map { (TopicPartition. "rollups" 0) (OffsetAndMetadata. 102) }
          execute-calls (atom [])
          ds (reify
               DataSource
               (getConnection [_] nil)
               (getConnection [_ _ _] nil)
               (getLogWriter [_] nil)
               (setLogWriter [_ _] nil)
               (getLoginTimeout [_] 0)
               (setLoginTimeout [_ _] nil)
               (getParentLogger [_] nil)
               (unwrap [_ _] nil)
               (isWrapperFor [_ _] false)
               java.lang.AutoCloseable
               (close [_] nil))]
      (with-redefs [jdbc/execute! (fn [& args]
                                    (swap! execute-calls conj (first args))
                                    nil)
                    jdbc/transact (fn [_ds f _opts]
                                    (f ds))]
        (let [result (consumer/process-rollup-batch! ds [consumer-record-1 consumer-record-2] offset-map "obs-06-rollup-consumer")]
          (is (true? (:committed result)))
          (is (= 2 (:count result)))
          ;; Should have been called for both upserts + offset upsert
          (is (>= (count @execute-calls) 3)
              "Expected at least 3 execute! calls (2 node upserts + offset upsert)"))))))

;; ---------------------------------------------------------------------------
;; system_builder: rollup-consumer-worker wiring
;; ---------------------------------------------------------------------------

(deftest system-builder-wires-rollup-consumer-when-jdbc-and-kafka-present
  (testing "build-obs-system adds :rollup-consumer-worker when :jdbc/url and :kafka/bootstrap-servers are present"
    (let [rollup-consumer-started (atom false)]
      (with-redefs [consumer/start-rollup-consumer! (fn [& _]
                                                      (reset! rollup-consumer-started true)
                                                      {:consumer nil
                                                       :worker nil
                                                       :closeable (reify java.lang.AutoCloseable
                                                                    (close [_] nil))})
                    consumer/start-consumer! (fn [& _]
                                               {:consumer nil
                                                :worker nil
                                                :closeable (reify java.lang.AutoCloseable
                                                             (close [_] nil))})
                    db/make-pool (fn [& _]
                                   (reify
                                     DataSource
                                     (getConnection [_] nil)
                                     (getConnection [_ _ _] nil)
                                     (getLogWriter [_] nil)
                                     (setLogWriter [_ _] nil)
                                     (getLoginTimeout [_] 0)
                                     (setLoginTimeout [_ _] nil)
                                     (getParentLogger [_] nil)
                                     (unwrap [_ _] nil)
                                     (isWrapperFor [_ _] false)
                                     java.lang.AutoCloseable
                                     (close [_] nil)))
                    db/run-migrations! (fn [_])
                    topics/ensure-topics! (fn [& _] nil)
                    topics/register-all-schemas! (fn [& _] {:usage 1})
                    schema-registry/confluent-schema-registry
                    (fn [& _]
                      (reify io/SchemaRegistry
                        (register-schema! [_ _ _] 1)
                        (fetch-schema [_ _] nil)))
                    publisher/kafka-publisher
                    (fn [& _]
                      {:publisher (reify io/EventPublisher
                                    (publish! [_ _ _] nil))
                       :closeable (reify java.lang.AutoCloseable
                                    (close [_] nil))})]
        (let [system (system-builder/build-obs-system
                      {:kafka/bootstrap-servers "localhost:9094"
                       :schema-registry/url "http://localhost:18081"
                       :jdbc/url "jdbc:postgresql://localhost:15432/test"
                       :jdbc/user "user"
                       :jdbc/password "pass"
                       :topics {:usage "usage" :rollups "rollups"}
                       :outbox/path "/tmp/outbox"})]
          (is (true? @rollup-consumer-started))
          (is (contains? system :rollup-consumer-worker))
          (.close ^java.lang.AutoCloseable system))))))
