(ns observability.consumer-test
  "OBS-06: Unit tests for Kafka consumer factory, Avro-to-event-map
  conversion, batch processing, and consumer lifecycle.

  These tests do NOT require live Kafka or Postgres — all infrastructure
  dependencies are mocked with with-redefs."
  (:require [clojure.test :refer [deftest is testing]]
            [next.jdbc :as jdbc]
            [observability.consumer :as sut]
            [observability.db :as db]
            [observability.io :as io]
            [observability.publisher :as publisher]
            [observability.schema-registry :as schema-registry]
            [observability.system :as system]
            [observability.system-builder :as system-builder]
            [observability.topics :as topics])
  (:import [java.time Instant]
           [java.util UUID]
           [org.apache.avro Schema]
           [org.apache.avro.generic GenericData$Record GenericRecord]
           [org.apache.kafka.clients.consumer ConsumerRecord OffsetAndMetadata]
           [org.apache.kafka.common TopicPartition]
           [javax.sql DataSource]))

;; ---------------------------------------------------------------------------
;; Helpers
;; ---------------------------------------------------------------------------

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


(defn- parse-schema
  "Parse an Avro schema string."
  [schema-str]
  (Schema/parse schema-str))

(defn- make-generic-record
  "Create a GenericRecord from a schema string and field-value pairs."
  [schema-str & field-pairs]
  (let [schema (parse-schema schema-str)
        record (GenericData$Record. schema)]
    (doseq [[k v] (partition 2 field-pairs)]
      (.put record (name k) v))
    record))

(defn- make-consumer-record
  "Create a ConsumerRecord with the given topic, partition, offset, and
  GenericRecord value."
  [topic partition offset key ^GenericRecord value]
  (ConsumerRecord. topic partition offset
                   (or key "") value))

(defn- fake-datasource
  "Create a fake DataSource that returns a mock connection."
  []
  (let [fake-conn (reify
                    java.sql.Connection
                    (setAutoCommit [_ _] nil)
                    (getAutoCommit [_] true)
                    (commit [_] nil)
                    (rollback [_] nil)
                    (close [_] nil)
                    (prepareStatement [_ _] (reify
                                            java.sql.PreparedStatement
                                            (executeUpdate [_] 0)
                                            (execute [_] false)
                                            (close [_] nil)
                                            (setObject [_ _ _] nil)
                                            (setString [_ _ _] nil)
                                            (setInt [_ _ _] nil)
                                            (setLong [_ _ _] nil)
                                            (setTimestamp [_ _ _] nil)
                                            (executeBatch [_] (int-array 0))
                                            (getGeneratedKeys [_] nil)
                                            (getMetaData [_] nil)
                                            (setFetchSize [_ _] nil)
                                            (clearParameters [_] nil)
                                            java.sql.Statement
                                            (getUpdateCount [_] 0)
                                            (getResultSet [_] nil)
                                            (getMoreResults [_] false)
                                            (getWarnings [_] nil)
                                            (clearWarnings [_] nil)
                                            (setCursorName [_ _] nil)
                                            (setQueryTimeout [_ _] nil)
                                            (getQueryTimeout [_] 0)
                                            (setEscapeProcessing [_ _] nil)
                                            (setFetchDirection [_ _] nil)
                                            (getFetchDirection [_] 0)
                                            (getFetchSize [_] 0)
                                            (setMaxRows [_ _] nil)
                                            (getMaxRows [_] 0)
                                            (setMaxFieldSize [_ _] nil)
                                            (getMaxFieldSize [_] 0)
                                            (cancel [_] nil)
                                            (setPoolable [_ _] nil)
                                            (isPoolable [_] false)
                                            (isCloseOnCompletion [_] false)
                                            (closeOnCompletion [_] nil)
                                            (unwrap [_ _] nil)
                                            (isWrapperFor [_ _] false)
                                            (getConnection [_] nil)
                                            (addBatch [_ _] nil)
                                            (clearBatch [_] nil)))
                    (isValid [_ _] true)
                    (getMetaData [_] nil)
                    (getWarnings [_] nil)
                    (clearWarnings [_] nil)
                    (isClosed [_] false)
                    (getCatalog [_] nil)
                    (getSchema [_] nil)
                    (getTransactionIsolation [_] 0)
                    (getTypeMap [_] nil)
                    (getHoldability [_] 0)
                    (getClientInfo [_] nil)
                    (getNetworkTimeout [_] 0)
                    (setSchema [_ _] nil)
                    (setCatalog [_ _] nil)
                    (setTypeMap [_ _] nil)
                    (setHoldability [_ _] nil)
                    (setTransactionIsolation [_ _] nil)
                    (setClientInfo [_ _ _] nil)
                    (setNetworkTimeout [_ _ _] nil)
                    (isReadOnly [_] false)
                    (setReadOnly [_ _] nil)
                    (abort [_ _] nil)
                    (createStatement [_] nil)
                    (nativeSQL [_ _] nil)
                    (createBlob [_] nil)
                    (createClob [_] nil)
                    (createNClob [_] nil)
                    (createSQLXML [_] nil)
                    (createArrayOf [_ _ _] nil)
                    (createStruct [_ _ _] nil)
                    (unwrap [_ _] nil)
                    (isWrapperFor [_ _] false))]
    (reify
      DataSource
      (getConnection [_] fake-conn)
      (getConnection [_ _ _] fake-conn)
      (getLogWriter [_] nil)
      (setLogWriter [_ _] nil)
      (getLoginTimeout [_] 0)
      (setLoginTimeout [_ _] nil)
      (getParentLogger [_] nil)
      (unwrap [_ _] nil)
      (isWrapperFor [_ _] false)
      java.lang.AutoCloseable
      (close [_] nil))))

;; ---------------------------------------------------------------------------
;; consumer-config
;; ---------------------------------------------------------------------------

(deftest consumer-config-returns-properties
  (testing "consumer-config returns a Properties with correct defaults"
    (let [props (sut/consumer-config "localhost:9094" "http://localhost:18081" "test-group")]
      (is (instance? java.util.Properties props))
      (is (= "localhost:9094" (.getProperty props "bootstrap.servers")))
      (is (= "test-group" (.getProperty props "group.id")))
      (is (= "http://localhost:18081" (.getProperty props "schema.registry.url")))
      (is (= "earliest" (.getProperty props "auto.offset.reset")))
      (is (= "false" (.getProperty props "enable.auto.commit")))
      (is (= "500" (.getProperty props "max.poll.records")))
      (is (= "30000" (.getProperty props "session.timeout.ms")))
      (is (= "10000" (.getProperty props "heartbeat.interval.ms"))))))

(deftest consumer-config-reads-committed
  (testing "consumer-config sets isolation.level=read_committed"
    ;; Regression: the rollup topic is produced by the Kafka Streams topology
    ;; under exactly_once_v2 (transactional writes).  A read_uncommitted
    ;; consumer (the Kafka default) can observe records from a transaction
    ;; that is later aborted — e.g. a Streams task that failed and was
    ;; re-processed — and would project them into Postgres.  read_committed
    ;; filters aborted-transaction records so only committed output reaches
    ;; the database projection.
    (let [props (sut/consumer-config "localhost:9094" "http://localhost:18081" "test-group")]
      (is (= "read_committed" (.getProperty props "isolation.level"))))))

(deftest consumer-config-bounds-schema-registry-http-timeouts
  (testing "consumer-config bounds the schema-registry HTTP timeouts and retries"
    ;; Regression: the Confluent client defaults to 60s connect + 60s read and
    ;; 3 retries, so a poll against an unreachable Schema Registry blocked the
    ;; poll thread far beyond any worker/close budget.
    (let [props (sut/consumer-config "localhost:9094" "http://localhost:18081" "test-group")]
      (is (= "5000" (.getProperty props "http.connect.timeout.ms")))
      (is (= "5000" (.getProperty props "http.read.timeout.ms")))
      (is (= "0" (.getProperty props "max.retries"))))
    (testing "the timeouts are overridable"
      (let [props (sut/consumer-config "localhost:9094" "http://localhost:18081" "test-group"
                                       {:schema-registry-timeout-ms 1500
                                        :schema-registry-max-retries 2})]
        (is (= "1500" (.getProperty props "http.connect.timeout.ms")))
        (is (= "1500" (.getProperty props "http.read.timeout.ms")))
        (is (= "2" (.getProperty props "max.retries")))))))

;; ---------------------------------------------------------------------------
;; avro-record->event-map
;; ---------------------------------------------------------------------------

(deftest avro-record->event-map-converts-usage-record
  (testing "avro-record->event-map converts a usage GenericRecord correctly"
    (let [event-id (str (UUID/randomUUID))
          now-str (.toString (Instant/now))
          record (make-generic-record
                  usage-schema-str
                  :schema_version 1
                  :event_id event-id
                  :fact_key "usage:node123:model456"
                  :event_type "stage-metric:recorded"
                  :run_id "run-abc"
                  :user_id "user-xyz"
                  :occurred_at now-str
                  :sequence_number 42
                  :node_id "node123"
                  :stage "infer"
                  :model "gpt-4"
                  :input_tokens 100
                  :output_tokens 50
                  :duration_seconds 2.5
                  :wall_seconds 3.0
                  :estimated_cost_usd 0.002
                  :actual_cost_usd 0.0015
                  :status "completed")
          event-map (sut/avro-record->event-map record :usage)]
      (is (= (UUID/fromString event-id) (:event_id event-map)))
      (is (= "usage:node123:model456" (:fact_key event-map)))
      (is (= "stage-metric:recorded" (:event_type event-map)))
      (is (= "run-abc" (:run_id event-map)))
      (is (= "user-xyz" (:user_id event-map)))
      (is (instance? Instant (:occurred_at event-map)))
      (is (= 42 (:sequence_number event-map)))
      (is (= 1 (:schema_version event-map)))
      ;; Payload should contain topic-specific fields
      (let [p (:payload event-map)]
        (is (map? p))
        (is (= "node123" (:node_id p)))
        (is (= "infer" (:stage p)))
        (is (= "gpt-4" (:model p)))
        (is (= 100 (:input_tokens p)))
        (is (= 50 (:output_tokens p)))
        (is (= 2.5 (:duration_seconds p)))
        (is (= 3.0 (:wall_seconds p)))
        (is (= 0.002 (:estimated_cost_usd p)))
        (is (= 0.0015 (:actual_cost_usd p)))
        (is (= "completed" (:status p)))))))

(deftest avro-record->event-map-converts-attempt-record
  (testing "avro-record->event-map converts an attempt GenericRecord correctly"
    (let [event-id (str (UUID/randomUUID))
          now-str (.toString (Instant/now))
          record (make-generic-record
                  attempt-schema-str
                  :schema_version 1
                  :event_id event-id
                  :fact_key "attempt:rev1:att1"
                  :event_type "attempt:rev:att:started"
                  :run_id "run-abc"
                  :user_id "user-xyz"
                  :occurred_at now-str
                  :sequence_number 7
                  :attempt_type "attempt"
                  :revision "rev"
                  :node_id "node123"
                  :status "started"
                  :attributes {"model" "gpt-4" "temperature" "0.7"})
          event-map (sut/avro-record->event-map record :attempts)]
      (is (= (UUID/fromString event-id) (:event_id event-map)))
      (is (= "attempt:rev:att:started" (:event_type event-map)))
      (is (= "run-abc" (:run_id event-map)))
      ;; Payload should contain topic-specific fields
      (let [p (:payload event-map)]
        (is (map? p))
        (is (= "attempt" (:attempt_type p)))
        (is (= "rev" (:revision p)))
        (is (= "node123" (:node_id p)))
        (is (= "started" (:status p)))
        (is (= {"model" "gpt-4" "temperature" "0.7"} (:attributes p)))))))

(deftest avro-record->event-map-converts-user-run-record
  (testing "avro-record->event-map converts a user-run GenericRecord correctly"
    (let [event-id (str (UUID/randomUUID))
          now-str (.toString (Instant/now))
          record (make-generic-record
                  user-run-schema-str
                  :schema_version 1
                  :event_id event-id
                  :fact_key "user-run:req123"
                  :event_type "user-run:created"
                  :run_id "run-abc"
                  :user_id "user-xyz"
                  :occurred_at now-str
                  :sequence_number 1
                  :request_id "req-123"
                  :status "created")
          event-map (sut/avro-record->event-map record :user-runs)]
      (is (= (UUID/fromString event-id) (:event_id event-map)))
      (is (= "user-run:created" (:event_type event-map)))
      (is (= "run-abc" (:run_id event-map)))
      (let [p (:payload event-map)]
        (is (map? p))
        (is (= "req-123" (:request_id p)))
        (is (= "created" (:status p)))))))

(deftest avro-record->event-map-handles-nullable-fields
  (testing "avro-record->event-map handles nullable fields gracefully"
    (let [event-id (str (UUID/randomUUID))
          now-str (.toString (Instant/now))
          record (make-generic-record
                  usage-schema-str
                  :schema_version 1
                  :event_id event-id
                  :fact_key "usage:null-test"
                  :event_type "stage-metric:recorded"
                  :run_id nil
                  :user_id nil
                  :occurred_at now-str
                  :sequence_number 0
                  :node_id nil
                  :stage nil
                  :model nil
                  :input_tokens nil
                  :output_tokens nil
                  :duration_seconds nil
                  :wall_seconds nil
                  :estimated_cost_usd nil
                  :actual_cost_usd nil
                  :status nil)
          event-map (sut/avro-record->event-map record :usage)]
      (is (= (UUID/fromString event-id) (:event_id event-map)))
      (is (nil? (:run_id event-map)))
      (is (nil? (:user_id event-map)))
      ;; Payload should be empty (all fields nil)
      (is (nil? (:payload event-map))))))

;; ---------------------------------------------------------------------------
;; process-batch! with fake commit
;; ---------------------------------------------------------------------------

(deftest process-batch-calls-commit-fn-on-success
  (testing "process-batch! calls commit-fn on successful DB write"
    (let [commit-called (atom false)
          commit-offset-map (atom nil)
          event-id (str (UUID/randomUUID))
          now-str (.toString (Instant/now))
          record (make-generic-record
                  usage-schema-str
                  :schema_version 1
                  :event_id event-id
                  :fact_key "usage:test"
                  :event_type "stage-metric:recorded"
                  :run_id "run-abc"
                  :user_id "user-xyz"
                  :occurred_at now-str
                  :sequence_number 1)
          consumer-record (make-consumer-record "usage" 0 100 "key" record)
          commit-fn (fn [m]
                      (reset! commit-called true)
                      (reset! commit-offset-map m))
          ds (fake-datasource)]
      ;; Mock jdbc/execute! to succeed (with-transaction is a macro, so we mock execute!)
      (with-redefs [jdbc/execute! (fn [_ & _] nil)
                    jdbc/execute-batch! (fn [_ & _] nil)]
        (let [result (sut/process-batch! ds [consumer-record] "test-group"
                                         commit-fn sut/default-topics)]
          (is (true? (:committed result)))
          (is (= 1 (:count result)))
          (is (true? @commit-called))
          (is (some? @commit-offset-map)))))))

(deftest process-batch-does-not-commit-on-db-failure
  (testing "process-batch! does not call commit-fn on DB failure"
    (let [commit-called (atom false)
          event-id (str (UUID/randomUUID))
          now-str (.toString (Instant/now))
          record (make-generic-record
                  usage-schema-str
                  :schema_version 1
                  :event_id event-id
                  :fact_key "usage:test"
                  :event_type "stage-metric:recorded"
                  :run_id "run-abc"
                  :user_id "user-xyz"
                  :occurred_at now-str
                  :sequence_number 1)
          consumer-record (make-consumer-record "usage" 0 100 "key" record)
          commit-fn (fn [_] (reset! commit-called true))
          ds (fake-datasource)]
      ;; Mock jdbc/transact to throw (with-transaction is a macro that expands to transact)
      (with-redefs [jdbc/transact (fn [_ds _f _opts]
                                    (throw (RuntimeException. "DB failure")))]
        (is (thrown-with-msg? Exception #"process-batch! failed"
              (sut/process-batch! ds [consumer-record] "test-group"
                                  commit-fn sut/default-topics)))
        (is (false? @commit-called))))))

(deftest process-batch-seeks-back-on-db-failure
  (testing "poll-loop! seeks back to first offset on DB failure"
    (let [seek-calls (atom [])
          worker-error (atom nil)
          event-id (str (UUID/randomUUID))
          now-str (.toString (Instant/now))
          record (make-generic-record
                  usage-schema-str
                  :schema_version 1
                  :event_id event-id
                  :fact_key "usage:test"
                  :event_type "stage-metric:recorded"
                  :run_id "run-abc"
                  :user_id "user-xyz"
                  :occurred_at now-str
                  :sequence_number 1)
          consumer-record (make-consumer-record "usage" 0 100 "key" record)
          stop-atom (atom false)
          poll-count (atom 0)
          ;; Minimal consumer reify — only methods poll-loop! actually calls
          topic-partition (TopicPartition. (.topic consumer-record) (.partition consumer-record))
          fake-consumer (reify
                          org.apache.kafka.clients.consumer.Consumer
                          (^org.apache.kafka.clients.consumer.ConsumerRecords
                           poll [_ ^java.time.Duration _]
                            (swap! poll-count inc)
                            (if (<= @poll-count 1)
                              (org.apache.kafka.clients.consumer.ConsumerRecords.
                               {topic-partition
                                [consumer-record]})
                              (org.apache.kafka.clients.consumer.ConsumerRecords.
                               {})))
                          (^void seek [_ ^org.apache.kafka.common.TopicPartition tp ^long offset]
                            (swap! seek-calls conj {:tp tp :offset offset}))
                          (^void close [_] nil)
                          (^void close [_ ^java.time.Duration _] nil)
                          (^void wakeup [_] nil)
                          (^void unsubscribe [_] nil)
                          (^java.util.Set subscription [_] nil)
                          (^java.util.Set assignment [_] (java.util.HashSet.))
                          (^long position [_ ^org.apache.kafka.common.TopicPartition _] 0)
                          (^java.util.Map committed [_ ^java.util.Set _] nil)
                          (^java.util.Map listTopics [_ ^java.time.Duration _] nil)
                          (^java.util.Set paused [_] nil)
                          (^void pause [_ ^java.util.Collection _] nil)
                          (^void resume [_ ^java.util.Collection _] nil)
                          (^org.apache.kafka.clients.consumer.ConsumerGroupMetadata groupMetadata [_] nil)
                          (^java.util.Map metrics [_] nil))
          ds (fake-datasource)]
      (with-redefs [jdbc/transact (fn [_ds _f _opts]
                                    (throw (RuntimeException. "DB failure")))]
        ;; Run poll-loop! briefly (will stop after first batch failure + seek)
        (let [thread (Thread. (fn []
                                (try
                                  (sut/poll-loop! fake-consumer ds "test-group"
                                                  stop-atom sut/default-topics)
                                  (catch Throwable error
                                    (reset! worker-error error)))))]
          (.start thread)
          (Thread/sleep 500)
          (reset! stop-atom true)
          (.join thread 2000)
          (is (not (.isAlive thread)) "poll worker must stop after the DB failure")
          (is (nil? @worker-error) "cleanup must not throw from the worker"))
        ;; Verify seek was called for the partition
        (is (pos? (count @seek-calls))
            "Expected at least one seek call after DB failure")
        (when (seq @seek-calls)
          (let [first-seek (first @seek-calls)]
            (is (= "usage" (.topic ^TopicPartition (:tp first-seek))))
            (is (= 0 (.partition ^TopicPartition (:tp first-seek))))
            (is (= 100 (:offset first-seek))
                "Should seek back to the batch's first offset")))))))

;; ---------------------------------------------------------------------------
;; Rollup branch: Kafka offset commit ordering (poll-loop! with :process-fn)
;; ---------------------------------------------------------------------------

(defn- rollup-poll-consumer
  "A minimal Consumer reify whose poll returns `records` on the first poll and
  an empty batch afterwards.  Records `commitSync` calls into `commit-calls`
  and `seek` calls into `seek-calls`."
  [^org.apache.kafka.clients.consumer.ConsumerRecord record commit-calls seek-calls]
  (let [tp (TopicPartition. (.topic record) (.partition record))
        poll-count (atom 0)]
    (reify
      org.apache.kafka.clients.consumer.Consumer
      (^org.apache.kafka.clients.consumer.ConsumerRecords
       poll [_ ^java.time.Duration _]
       (swap! poll-count inc)
       (if (<= @poll-count 1)
         (org.apache.kafka.clients.consumer.ConsumerRecords. {tp [record]})
         (org.apache.kafka.clients.consumer.ConsumerRecords. {})))
      (^void commitSync [_ ^java.util.Map offsets]
       (swap! commit-calls conj offsets))
      (^void seek [_ ^org.apache.kafka.common.TopicPartition _ ^long _]
       (swap! seek-calls conj :seek))
      (^void close [_] nil)
      (^void close [_ ^java.time.Duration _] nil)
      (^void wakeup [_] nil)
      (^void unsubscribe [_] nil)
      (^java.util.Set subscription [_] nil)
      (^java.util.Set assignment [_] (java.util.HashSet.))
      (^long position [_ ^org.apache.kafka.common.TopicPartition _] 0)
      (^java.util.Map committed [_ ^java.util.Set _] nil)
      (^java.util.Map listTopics [_ ^java.time.Duration _] nil)
      (^java.util.Set paused [_] nil)
      (^void pause [_ ^java.util.Collection _] nil)
      (^void resume [_ ^java.util.Collection _] nil)
      (^org.apache.kafka.clients.consumer.ConsumerGroupMetadata groupMetadata [_] nil)
      (^java.util.Map metrics [_] nil))))

(defn- run-poll-loop-briefly!
  "Run poll-loop! on a background thread with `process-fn`, stopping after a
  short delay.  Returns the thread."
  [consumer ds process-fn]
  (let [stop-atom (atom false)
        thread (Thread. (fn []
                          (sut/poll-loop! consumer ds "test-group" stop-atom
                                          {:rollups "rollups"}
                                          {:process-fn process-fn
                                           :close-timeout-ms 500})))]
    (.start thread)
    (Thread/sleep 500)
    (reset! stop-atom true)
    (.join thread 3000)
    thread))

(deftest rollup-branch-commits-kafka-offsets-after-db-success
  (testing "the rollup branch commits Kafka offsets after process-fn succeeds"
    ;; Regression: the rollup branch only called process-fn (which owns the PG
    ;; transaction but has no Kafka consumer), so no Kafka commitSync ever ran
    ;; and the group had no committed offsets — health rightly reported the
    ;; group unhealthy.  The branch must commit Kafka offsets after DB success.
    (let [commit-calls (atom [])
          seek-calls (atom [])
          record (make-consumer-record "rollups" 0 42 "key" nil)
          consumer (rollup-poll-consumer record commit-calls seek-calls)
          ds (fake-datasource)
          process-fn (fn [_ds _records _offset-map _group-id] {:committed true})]
      (run-poll-loop-briefly! consumer ds process-fn)
      (run-poll-loop-briefly! consumer ds process-fn)
      (is (pos? (count @commit-calls))
          "Kafka commitSync must be called after a successful rollup DB write")
      (when (seq @commit-calls)
        (let [offsets (first @commit-calls)
              tp (TopicPartition. "rollups" 0)]
          (is (contains? offsets tp))
          (is (= 43 (.offset ^OffsetAndMetadata (get offsets tp)))
              "committed offset must be last offset + 1"))))))

(deftest rollup-branch-does-not-commit-kafka-offsets-on-db-failure
  (testing "the rollup branch does not commit Kafka offsets when process-fn throws"
    (let [commit-calls (atom [])
          seek-calls (atom [])
          record (make-consumer-record "rollups" 0 42 "key" nil)
          consumer (rollup-poll-consumer record commit-calls seek-calls)
          ds (fake-datasource)
          process-fn (fn [_ds _records _offset-map _group-id]
                       (throw (ex-info "process-rollup-batch! failed"
                                       {:type ::batch-failed})))]
      (run-poll-loop-briefly! consumer ds process-fn)
      (is (zero? (count @commit-calls))
          "no Kafka commit may happen when the rollup DB transaction fails")
      (is (pos? (count @seek-calls))
          "the batch must be seeked back for replay on DB failure"))))

(deftest rollup-branch-warns-but-continues-on-kafka-commit-failure
  (testing "a Kafka commit failure after DB success is logged, not retried"
    (let [commit-calls (atom 0)
          seek-calls (atom [])
          record (make-consumer-record "rollups" 0 42 "key" nil)
          ds (fake-datasource)
          process-fn (fn [_ds _records _offset-map _group-id] {:committed true})
          tp (TopicPartition. (.topic record) (.partition record))
          poll-count (atom 0)
          throwing-consumer (reify
                                org.apache.kafka.clients.consumer.Consumer
                                (^org.apache.kafka.clients.consumer.ConsumerRecords
                                 poll [_ ^java.time.Duration _ ]
                                 (swap! poll-count inc)
                                 (if (<= @poll-count 1)
                                   (org.apache.kafka.clients.consumer.ConsumerRecords. {tp [record]})
                                   (org.apache.kafka.clients.consumer.ConsumerRecords. {})))
                                (^void commitSync [_ ^java.util.Map _ ]
                                 (swap! commit-calls inc)
                                 (throw (RuntimeException. "commit failed")))
                                (^void seek [_ ^org.apache.kafka.common.TopicPartition _ ^long _ ]
                                 (swap! seek-calls conj :seek))
                                (^void close [_] nil)
                                (^void close [_ ^java.time.Duration _] nil)
                                (^void wakeup [_] nil)
                                (^void unsubscribe [_] nil)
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
        (run-poll-loop-briefly! throwing-consumer ds process-fn)
        (is (pos? @commit-calls) "commitSync was attempted")
        (is (zero? (count @seek-calls))
            "a Kafka commit failure after DB success must NOT seek back / retry"))))

;; ---------------------------------------------------------------------------
;; start-consumer! lifecycle
;; ---------------------------------------------------------------------------

(deftest start-consumer-returns-closeable-map
  (testing "start-consumer! returns a map with :consumer, :worker, :closeable"
    (let [config {:kafka/bootstrap-servers "localhost:9094"
                  :schema-registry/url "http://localhost:18081"
                  :topics sut/default-topics}
          ds (fake-datasource)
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
      (with-redefs [sut/make-consumer (fn [& _] fake-consumer)
                    system/async-worker (fn [_]
                                          {:closeable
                                           (reify java.lang.AutoCloseable
                                             (close [_] nil))
                                           :thread (Thread.)})]
        (let [result (sut/start-consumer! config "test-group" ds)]
          (is (contains? result :consumer))
          (is (contains? result :worker))
          (is (contains? result :closeable))
          (is (instance? java.lang.AutoCloseable (:closeable result))))))))

(deftest start-consumer-close-stops-worker
  (testing "closing the closeable stops the consumer worker"
    (let [config {:kafka/bootstrap-servers "localhost:9094"
                  :schema-registry/url "http://localhost:18081"
                  :topics sut/default-topics}
          ds (fake-datasource)
          worker-stopped (atom false)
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
      (with-redefs [sut/make-consumer (fn [& _] fake-consumer)
                    system/async-worker (fn [_]
                                          {:closeable
                                           (reify java.lang.AutoCloseable
                                             (close [_] (reset! worker-stopped true)))
                                           :thread (Thread.)})]
        (let [result (sut/start-consumer! config "test-group" ds)]
          (.close ^java.lang.AutoCloseable (:closeable result))
          (is (true? @worker-stopped)))))))

(deftest poll-loop-close-is-bounded
  (testing "poll-loop! closes the consumer with an explicit bounded Duration"
    ;; Regression: the finally block used the no-arg close(), which blocks up to
    ;; Kafka's 30s default when the broker is unreachable, blowing the worker
    ;; join budget.  It must pass a Duration strictly shorter than the budget.
    (let [close-duration (atom nil)
          stop-atom (atom false)
          fake-consumer (reify
                          org.apache.kafka.clients.consumer.Consumer
                          (^org.apache.kafka.clients.consumer.ConsumerRecords
                           poll [_ ^java.time.Duration _]
                            (org.apache.kafka.clients.consumer.ConsumerRecords. {}))
                          (^void close [_] (throw (AssertionError. "no-arg close must not be used")))
                          (^void close [_ ^java.time.Duration d] (reset! close-duration d))
                          (^void wakeup [_] nil)
                          (^void unsubscribe [_] nil)
                          (^java.util.Set subscription [_] nil)
                          (^java.util.Set assignment [_] (java.util.HashSet.))
                          (^long position [_ ^org.apache.kafka.common.TopicPartition _] 0)
                          (^java.util.Map committed [_ ^java.util.Set _] nil)
                          (^java.util.Map listTopics [_ ^java.time.Duration _] nil)
                          (^java.util.Set paused [_] nil)
                          (^void pause [_ ^java.util.Collection _] nil)
                          (^void resume [_ ^java.util.Collection _] nil)
                          (^org.apache.kafka.clients.consumer.ConsumerGroupMetadata groupMetadata [_] nil)
                          (^java.util.Map metrics [_] nil))
          ds (fake-datasource)
          thread (Thread. (fn []
                            (sut/poll-loop! fake-consumer ds "test-group" stop-atom
                                            sut/default-topics
                                            {:close-timeout-ms 2000})))]
      (.start thread)
      (Thread/sleep 200)
      (reset! stop-atom true)
      (.join thread 5000)
      (is (not (.isAlive thread)) "poll-loop! must exit after stop")
      (is (some? @close-duration) "close must be called with a Duration")
      (is (= 2000 (.toMillis ^java.time.Duration @close-duration))
          "close must use the configured bounded timeout"))))

(deftest consumer-close-is-bounded-against-disconnected-broker
  (testing "closing a real consumer against an unreachable broker returns within the bounded budget"
    ;; Negative regression: with the Confluent client's default 60s timeouts and
    ;; a 30s no-arg close, close() blocked far beyond the worker budget.  The
    ;; bounded schema-registry timeouts + bounded close + stop-aware backoff must
    ;; make close return quickly even when nothing is reachable.
    (let [config {:kafka/bootstrap-servers "localhost:9094"
                  :schema-registry/url "http://localhost:18081"
                  :topics sut/default-topics}
          ds (fake-datasource)
          result (sut/start-consumer! config "bounded-close-test-group" ds)
          t0 (System/currentTimeMillis)]
      (try
        (.close ^java.lang.AutoCloseable (:closeable result))
        (let [elapsed (- (System/currentTimeMillis) t0)]
          (is (not (system/worker-alive? (:worker result)))
              "the worker must terminate on close")
          (is (< elapsed 10000)
              (str "close must return within the worker budget (10s), took " elapsed "ms")))
        (finally
          (when (system/worker-alive? (:worker result))
            (.close ^java.lang.AutoCloseable (:consumer result))))))))

;; ---------------------------------------------------------------------------
;; default-topics
;; ---------------------------------------------------------------------------

(deftest default-topics-contains-all-raw-fact-topics
  (testing "default-topics contains all 5 raw-fact topic mappings"
    (is (= "run-lifecycle" (:run-lifecycle sut/default-topics)))
    (is (= "attempts" (:attempts sut/default-topics)))
    (is (= "usage" (:usage sut/default-topics)))
    (is (= "errors" (:errors sut/default-topics)))
    (is (= "user-runs" (:user-runs sut/default-topics)))))

;; ---------------------------------------------------------------------------
;; system_builder: consumer-worker wiring
;; ---------------------------------------------------------------------------

(deftest system-builder-adds-consumer-worker-when-jdbc-and-kafka-present
  (testing "build-obs-system adds :consumer-worker when :jdbc/url and :kafka/bootstrap-servers are present"
    (let [consumer-started (atom false)]
      (with-redefs [sut/start-consumer! (fn [& _]
                                          (reset! consumer-started true)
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
                       :topics {:usage "usage"}
                       :outbox/path "/tmp/outbox"})]
          (is (true? @consumer-started))
          (is (contains? system :consumer-worker))
          (.close ^java.lang.AutoCloseable system))))))

(deftest system-builder-skips-consumer-worker-when-jdbc-absent
  (testing "build-obs-system skips :consumer-worker when :jdbc/url is absent"
    (let [consumer-started (atom false)]
      (with-redefs [sut/start-consumer! (fn [& _]
                                          (reset! consumer-started true)
                                          {:closeable (reify java.lang.AutoCloseable
                                                        (close [_] nil))})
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
                       :topics {:usage "usage"}
                       :outbox/path "/tmp/outbox"})]
          (is (false? @consumer-started))
          (is (not (contains? system :consumer-worker)))
          (.close ^java.lang.AutoCloseable system))))))

(deftest system-builder-skips-consumer-worker-when-kafka-absent
  (testing "build-obs-system skips :consumer-worker when :kafka/bootstrap-servers is absent"
    (let [consumer-started (atom false)]
      (with-redefs [sut/start-consumer! (fn [& _]
                                          (reset! consumer-started true)
                                          {:closeable (reify java.lang.AutoCloseable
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
                      {:schema-registry/url "http://localhost:18081"
                       :jdbc/url "jdbc:postgresql://localhost:15432/test"
                       :jdbc/user "user"
                       :jdbc/password "pass"
                       :topics {:usage "usage"}
                       :outbox/path "/tmp/outbox"})]
          (is (false? @consumer-started))
          (is (not (contains? system :consumer-worker)))
          (.close ^java.lang.AutoCloseable system))))))
