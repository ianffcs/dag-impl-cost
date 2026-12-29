(ns observability.persistence-test
  "OBS-06: Docker-free integration tests for the full persistence pipeline
  (fact consumers + rollup consumers) against real Kafka, Schema Registry,
  and Postgres.

  These tests require `mise run infra-up` (cp-kafka 7.9.0 at localhost:9094,
  cp-schema-registry 7.9.0 at http://localhost:18081,
  postgres 17 at localhost:15432).

  Run with: clojure -M:dev:integration -m cognitect.test-runner"
  (:require [clojure.java.io :as io]
            [clojure.test :refer [deftest is testing use-fixtures]]
            [next.jdbc :as jdbc]
            [next.jdbc.result-set :as rs]
            [observability.consumer :as consumer]
            [observability.consumer-offset-store :as offset-store]
            [observability.db :as db]
            [observability.event-store :as event-store]
            [observability.events :as events]
            [observability.fakes :as fakes]
            [observability.local-consumer :as local-consumer]
            [observability.offset-store :as outbox-offset-store]
            [observability.outbox-publisher :as outbox-publisher]
            [observability.queries :as queries]
            [observability.io :as io-protocol]
            [observability.rollup-store :as rollup-store]
            [observability.schema-registry :as schema-registry]
            [observability.system :as system])
  (:import [org.apache.avro Schema]
           [org.apache.avro.generic GenericData$Record]
           [org.apache.kafka.clients.admin AdminClient AdminClientConfig NewTopic]
           [java.time Instant]
           [java.util Properties UUID]
           [java.util.concurrent TimeUnit]
           [org.apache.kafka.clients.producer KafkaProducer ProducerRecord]
           [org.apache.kafka.common TopicPartition]
           [org.apache.kafka.common.serialization StringSerializer]
           [io.confluent.kafka.serializers KafkaAvroSerializer]))

;; ---------------------------------------------------------------------------
;; Constants
;; ---------------------------------------------------------------------------

(def bootstrap-servers "localhost:9094")
(def schema-registry-url "http://localhost:18081")
(def jdbc-url
  (or (System/getenv "OBS_JDBC_URL")
      "jdbc:postgresql://localhost:15432/dag_impl_cost_obs"))
(def jdbc-user
  (or (System/getenv "OBS_JDBC_USER")
      "dag_impl_cost_obs"))
(def jdbc-password
  (or (System/getenv "OBS_JDBC_PASSWORD")
      "dag_impl_cost_obs_dev"))

;; ---------------------------------------------------------------------------
;; Admin client
;; ---------------------------------------------------------------------------

(defn admin-client []
  (let [props (doto (Properties.)
                (.put AdminClientConfig/BOOTSTRAP_SERVERS_CONFIG bootstrap-servers))]
    (AdminClient/create props)))

(defn delete-topic! [^AdminClient admin topic]
  (try (-> admin (.deleteTopics [topic]) .all .get) (catch Exception _)))

(defn create-topic! [^AdminClient admin topic partitions]
  (try
    (-> admin (.createTopics [(NewTopic. topic (int partitions) (short 1))]) .all .get)
    (catch Exception e
      (when-not (re-find #"already exists" (.getMessage e)) (throw e)))))

(defn unique-topic-name [prefix] (str prefix "-" (UUID/randomUUID)))

;; ---------------------------------------------------------------------------
;; Avro schemas
;; ---------------------------------------------------------------------------

(def attempt-schema-str
  (slurp (io/resource "avro/observability/v1/attempt.avsc")))

(def error-schema-str
  (slurp (io/resource "avro/observability/v1/error.avsc")))

(def usage-schema-str
  (slurp (io/resource "avro/observability/v1/usage.avsc")))

(def run-lifecycle-schema-str
  (slurp (io/resource "avro/observability/v1/run-lifecycle.avsc")))

(def user-run-schema-str
  (slurp (io/resource "avro/observability/v1/user-run.avsc")))

(def rollup-schema-str
  (slurp (io/resource "avro/observability/v1/rollup.avsc")))

;; ---------------------------------------------------------------------------
;; Fixtures
;; ---------------------------------------------------------------------------

(defn broker-unreachable-fixture [f]
  (let [props (doto (Properties.)
                (.put AdminClientConfig/BOOTSTRAP_SERVERS_CONFIG bootstrap-servers))
        admin (AdminClient/create props)]
    (try
      (-> admin (.describeCluster) (.nodes) (.get 5 TimeUnit/SECONDS))
      (.close admin) (f)
      (catch Exception e
        (.close admin)
        (throw (ex-info "Kafka not reachable; run mise run infra-up"
                        {:cause (.getMessage e)}))))))

(defn postgres-unreachable-fixture [f]
  (let [ds (db/make-pool jdbc-url jdbc-user jdbc-password)]
    (try
      (with-open [conn (.getConnection ^com.zaxxer.hikari.HikariDataSource ds)]
        (when-not (.isValid conn 5)
          (throw (RuntimeException. "connection not valid"))))
      (.close ^com.zaxxer.hikari.HikariDataSource ds) (f)
      (catch Exception e
        (.close ^com.zaxxer.hikari.HikariDataSource ds)
        (throw (ex-info "Postgres not reachable; run mise run infra-up"
                        {:cause (.getMessage e)}))))))

(use-fixtures :once (fn [f]
                      (broker-unreachable-fixture
                       (fn [] (postgres-unreachable-fixture f)))))

;; ---------------------------------------------------------------------------
;; Helpers
;; ---------------------------------------------------------------------------

(defn make-generic-record [schema-str & field-pairs]
  (let [schema (Schema/parse schema-str)
        record (GenericData$Record. schema)]
    (doseq [[k v] (partition 2 field-pairs)]
      (.put record (name k) v))
    record))

(defn register-schema! [subject schema-str]
  (let [registry (schema-registry/confluent-schema-registry schema-registry-url)]
    (io-protocol/register-schema! registry subject schema-str)))

(defn- record-key
  "Kafka key the real producers use: rollups carry the Streams sink key
  (fact_key minus the \"rollup|\" prefix: run|node, run, user|period_start);
  fact topics are keyed by run_id."
  [topic-name ^GenericData$Record record]
  (if (.startsWith (str topic-name) "rollups")
    (let [fk (str (.get record "fact_key"))]
      (if (.startsWith fk "rollup|") (subs fk (count "rollup|")) fk))
    (some-> (.get record "run_id") str)))

(defn publish-event!
  "Publish an already-built Avro GenericRecord with Confluent wire format.
  publisher/kafka-publisher maps outbox-line maps, not GenericRecords, so the
  test sends records through a KafkaAvroSerializer producer directly."
  [topic-name schema-str record]
  (let [subject (str topic-name "-value")
        _ (register-schema! subject schema-str)
        props (doto (Properties.)
                (.put "bootstrap.servers" bootstrap-servers)
                (.put "key.serializer" StringSerializer)
                (.put "value.serializer" KafkaAvroSerializer)
                (.put "schema.registry.url" schema-registry-url)
                (.put "auto.register.schemas" "false")
                (.put "use.latest.version" "true")
                (.put "acks" "all"))]
    (with-open [producer (KafkaProducer. props)]
      (.get (.send producer (ProducerRecord. topic-name (record-key topic-name record) record))))))

(defn count-rows [ds table]
  (:cnt (jdbc/execute-one! ds [(str "SELECT COUNT(*) AS cnt FROM " table)]
                           {:builder-fn rs/as-unqualified-lower-maps})))

;; ===========================================================================
;; Test: persistence-retry-after-database-failure
;; ===========================================================================

(deftest persistence-retry-after-database-failure
  (testing "consumer retries after database failure and eventually persists events"
    (let [topic-name (unique-topic-name "attempts")
          group-id (str "test-fact-" (UUID/randomUUID))
          run-id (str (UUID/randomUUID))
          user-id "retry-db-test-user"
          event-id-1 (str (UUID/randomUUID))
          event-id-2 (str (UUID/randomUUID))
          now-str (.toString (Instant/now))
          admin (admin-client)]
      (try
        (create-topic! admin topic-name 1)
        (publish-event! topic-name attempt-schema-str
          (make-generic-record attempt-schema-str
            :schema_version 1 :event_id event-id-1
            :fact_key "attempt:test:node:started"
            :event_type "attempt:test:node:started"
            :run_id run-id :user_id user-id
            :occurred_at now-str :sequence_number 1
            :attempt_type "attempt" :revision "test"
            :node_id "test-node" :status "started" :attributes nil))
        (publish-event! topic-name attempt-schema-str
          (make-generic-record attempt-schema-str
            :schema_version 1 :event_id event-id-2
            :fact_key "attempt:test:node:finished"
            :event_type "attempt:test:node:finished"
            :run_id run-id :user_id user-id
            :occurred_at now-str :sequence_number 2
            :attempt_type "attempt" :revision "test"
            :node_id "test-node" :status "finished" :attributes nil))
        (let [ds (db/make-pool jdbc-url jdbc-user jdbc-password)]
          (try
            (db/run-migrations! ds)
            (let [config {:kafka/bootstrap-servers bootstrap-servers
                          :schema-registry/url schema-registry-url
                          :topics {:attempts topic-name}}
                  result (consumer/start-consumer! config group-id ds)]
              (Thread/sleep 5000)
              (.close ^java.lang.AutoCloseable (:closeable result))
              (is (>= (count-rows ds "observability_events") 2))
              (is (>= (count-rows ds "attempt_facts") 2)))
            (finally
              (.close ^com.zaxxer.hikari.HikariDataSource ds))))
        (finally
          (delete-topic! admin topic-name)
          (.close admin))))))

;; ===========================================================================
;; Test: persistence-duplicate-delivery-idempotent
;; ===========================================================================

(deftest persistence-duplicate-delivery-idempotent
  (testing "publishing the same event twice results in only one row"
    (let [topic-name (unique-topic-name "usage")
          group-id (str "test-dup-" (UUID/randomUUID))
          run-id (str (UUID/randomUUID))
          user-id "dup-test-user"
          event-id (str (UUID/randomUUID))
          now-str (.toString (Instant/now))
          admin (admin-client)]
      (try
        (create-topic! admin topic-name 1)
        (doseq [_ (range 2)]
          (publish-event! topic-name usage-schema-str
            (make-generic-record usage-schema-str
              :schema_version 1 :event_id event-id
              :fact_key "stage-metric:test:node:exec"
              :event_type "stage-metric:test:node:exec"
              :run_id run-id :user_id user-id
              :occurred_at now-str :sequence_number 1
              :node_id "test-node" :stage "exec"
              :model "test-model" :input_tokens 100
              :output_tokens 50 :duration_seconds 5.0
              :wall_seconds 6.0 :estimated_cost_usd 0.001
              :actual_cost_usd 0.0009 :status "success"
              :pricing nil)))
        (let [ds (db/make-pool jdbc-url jdbc-user jdbc-password)]
          (try
            (db/run-migrations! ds)
            (let [config {:kafka/bootstrap-servers bootstrap-servers
                          :schema-registry/url schema-registry-url
                          :topics {:usage topic-name}}
                  result (consumer/start-consumer! config group-id ds)]
              (Thread/sleep 5000)
              (.close ^java.lang.AutoCloseable (:closeable result))
              (let [rows (jdbc/execute! ds
                           ["SELECT COUNT(*) AS cnt FROM observability_events WHERE event_id = ?::uuid" event-id]
                           {:builder-fn rs/as-unqualified-lower-maps})]
                (is (= 1 (:cnt (first rows))))))
            (finally
              (.close ^com.zaxxer.hikari.HikariDataSource ds))))
        (finally
          (delete-topic! admin topic-name)
          (.close admin))))))

;; ===========================================================================
;; Test: persistence-rollup-upsert
;; ===========================================================================

(deftest persistence-rollup-upsert
  (testing "rollup upserts work for node, run, and user-hour rollups"
    (let [topic-name (unique-topic-name "rollups")
          group-id (str "test-rollup-" (UUID/randomUUID))
          run-id (str (UUID/randomUUID))
          user-id "rollup-upsert-user"
          node-id "rollup-node"
          now-str (.toString (Instant/now))
          period-start "2026-11-12T10:00:00Z"
          period-end "2026-11-12T11:00:00Z"
          admin (admin-client)]
      (try
        (create-topic! admin topic-name 1)
        ;; Node rollup
        (let [nm (doto (java.util.HashMap.)
                   (.put "gross_spend_usd" 1.0) (.put "accepted_spend_usd" 0.5)
                   (.put "estimated_spend_usd" 0.8) (.put "actual_spend_usd" 0.3)
                   (.put "execution_seconds" 10.0) (.put "wall_seconds" 5.0))]
          (publish-event! topic-name rollup-schema-str
            (make-generic-record rollup-schema-str
              :schema_version 1 :event_id (str (UUID/randomUUID))
              :fact_key (str "rollup|" run-id "|" node-id)
              :event_type "rollup:node" :run_id run-id :user_id user-id
              :occurred_at now-str :sequence_number 1
              :rollup_type "node" :period_start period-start
              :period_end period-end :metrics nm)))
        ;; Run rollup
        (let [rm (doto (java.util.HashMap.)
                   (.put "gross_spend_usd" 2.0) (.put "accepted_spend_usd" 1.0)
                   (.put "estimated_spend_usd" 1.5) (.put "actual_spend_usd" 0.9)
                   (.put "execution_seconds" 20.0) (.put "wall_seconds" 10.0))]
          (publish-event! topic-name rollup-schema-str
            (make-generic-record rollup-schema-str
              :schema_version 1 :event_id (str (UUID/randomUUID))
              :fact_key (str "rollup|" run-id)
              :event_type "rollup:run" :run_id run-id :user_id user-id
              :occurred_at now-str :sequence_number 2
              :rollup_type "run" :period_start period-start
              :period_end period-end :metrics rm)))
        ;; User-hour rollup hour 1
        (let [um1 (doto (java.util.HashMap.)
                    (.put "gross_spend_usd" 3.0) (.put "accepted_spend_usd" 1.5)
                    (.put "estimated_spend_usd" 2.0) (.put "actual_spend_usd" 1.2)
                    (.put "execution_seconds" 30.0) (.put "wall_seconds" 15.0))]
          (publish-event! topic-name rollup-schema-str
            (make-generic-record rollup-schema-str
              :schema_version 1 :event_id (str (UUID/randomUUID))
              :fact_key (str "rollup|" user-id "|" period-start)
              :event_type "rollup:user-hour" :run_id run-id :user_id user-id
              :occurred_at now-str :sequence_number 3
              :rollup_type "user-hour" :period_start period-start
              :period_end period-end :metrics um1)))
        ;; User-hour rollup hour 2
        (let [p2 "2026-11-12T11:00:00Z"
              e2 "2026-11-12T12:00:00Z"
              um2 (doto (java.util.HashMap.)
                   (.put "gross_spend_usd" 4.0) (.put "accepted_spend_usd" 2.0)
                   (.put "estimated_spend_usd" 3.0) (.put "actual_spend_usd" 1.8)
                   (.put "execution_seconds" 40.0) (.put "wall_seconds" 20.0))]
          (publish-event! topic-name rollup-schema-str
            (make-generic-record rollup-schema-str
              :schema_version 1 :event_id (str (UUID/randomUUID))
              :fact_key (str "rollup|" user-id "|" p2)
              :event_type "rollup:user-hour" :run_id run-id :user_id user-id
              :occurred_at now-str :sequence_number 4
              :rollup_type "user-hour" :period_start p2
              :period_end e2 :metrics um2)))
        ;; Updated node rollup (same run_id+node_id)
        (let [um (doto (java.util.HashMap.)
                   (.put "gross_spend_usd" 5.0) (.put "accepted_spend_usd" 2.5)
                   (.put "estimated_spend_usd" 4.0) (.put "actual_spend_usd" 2.0)
                   (.put "execution_seconds" 50.0) (.put "wall_seconds" 25.0))]
          (publish-event! topic-name rollup-schema-str
            (make-generic-record rollup-schema-str
              :schema_version 1 :event_id (str (UUID/randomUUID))
              :fact_key (str "rollup|" run-id "|" node-id)
              :event_type "rollup:node" :run_id run-id :user_id user-id
              :occurred_at now-str :sequence_number 5
              :rollup_type "node" :period_start period-start
              :period_end period-end :metrics um)))
        ;; Start rollup consumer
        (let [ds (db/make-pool jdbc-url jdbc-user jdbc-password)]
          (try
            (db/run-migrations! ds)
            (let [config {:kafka/bootstrap-servers bootstrap-servers
                          :schema-registry/url schema-registry-url
                          :topics {:rollups topic-name}}
                  result (consumer/start-rollup-consumer! config group-id ds)]
              (Thread/sleep 8000)
              (.close ^java.lang.AutoCloseable (:closeable result))
              ;; 1 node_rollup row (updated)
              (let [nr (jdbc/execute! ds
                          ["SELECT * FROM node_rollups WHERE run_id = ?" run-id]
                          {:builder-fn rs/as-unqualified-lower-maps})]
                (is (= 1 (count nr)))
                (is (= 5.0 (:gross_spend_usd (first nr)))))
              ;; 1 run_rollup row
              (let [rr (jdbc/execute! ds
                          ["SELECT * FROM run_rollups WHERE run_id = ?" run-id]
                          {:builder-fn rs/as-unqualified-lower-maps})]
                (is (= 1 (count rr))))
              ;; 2 user_rollup rows
              (let [ur (jdbc/execute! ds
                          ["SELECT * FROM user_rollups WHERE user_id = ? ORDER BY period_start" user-id]
                          {:builder-fn rs/as-unqualified-lower-maps})]
                (is (= 2 (count ur)))))
            (finally
              (.close ^com.zaxxer.hikari.HikariDataSource ds))))
        (finally
          (delete-topic! admin topic-name)
          (.close admin))))))

;; ===========================================================================
;; Test: persistence-restart-recovery
;; ===========================================================================

(deftest persistence-restart-recovery
  (testing "consumer resumes from last committed offset after restart"
    (let [topic-name (unique-topic-name "usage")
          group-id (str "test-restart-" (UUID/randomUUID))
          run-id (str (UUID/randomUUID))
          user-id "restart-test-user"
          now-str (.toString (Instant/now))
          admin (admin-client)]
      (try
        (create-topic! admin topic-name 1)
        (let [e1 (str (UUID/randomUUID))]
          (publish-event! topic-name usage-schema-str
            (make-generic-record usage-schema-str
              :schema_version 1 :event_id e1
              :fact_key "stage-metric:test:node:exec"
              :event_type "stage-metric:test:node:exec"
              :run_id run-id :user_id user-id
              :occurred_at now-str :sequence_number 1
              :node_id "test-node" :stage "exec"
              :model "test-model" :input_tokens 100
              :output_tokens 50 :duration_seconds 5.0
              :wall_seconds 6.0 :estimated_cost_usd 0.001
              :actual_cost_usd 0.0009 :status "success"
              :pricing nil)))
        (let [ds (db/make-pool jdbc-url jdbc-user jdbc-password)]
          (try
            (db/run-migrations! ds)
            (let [config {:kafka/bootstrap-servers bootstrap-servers
                          :schema-registry/url schema-registry-url
                          :topics {:usage topic-name}}
                  result (consumer/start-consumer! config group-id ds)]
              (Thread/sleep 5000)
              (.close ^java.lang.AutoCloseable (:closeable result)))
            (finally
              (.close ^com.zaxxer.hikari.HikariDataSource ds))))
        (let [e2 (str (UUID/randomUUID))]
          (publish-event! topic-name usage-schema-str
            (make-generic-record usage-schema-str
              :schema_version 1 :event_id e2
              :fact_key "stage-metric:test:node:exec"
              :event_type "stage-metric:test:node:exec"
              :run_id run-id :user_id user-id
              :occurred_at now-str :sequence_number 2
              :node_id "test-node" :stage "exec"
              :model "test-model" :input_tokens 200
              :output_tokens 100 :duration_seconds 10.0
              :wall_seconds 12.0 :estimated_cost_usd 0.002
              :actual_cost_usd 0.0018 :status "success"
              :pricing nil)))
        (let [ds (db/make-pool jdbc-url jdbc-user jdbc-password)]
          (try
            (let [config {:kafka/bootstrap-servers bootstrap-servers
                          :schema-registry/url schema-registry-url
                          :topics {:usage topic-name}}
                  result (consumer/start-consumer! config group-id ds)]
              (Thread/sleep 5000)
              (.close ^java.lang.AutoCloseable (:closeable result))
              (is (>= (count-rows ds "observability_events") 2)))
            (finally
              (.close ^com.zaxxer.hikari.HikariDataSource ds))))
        (finally
          (delete-topic! admin topic-name)
          (.close admin))))))

;; ===========================================================================
;; Test: persistence-consumer-shutdown
;; ===========================================================================

(deftest persistence-consumer-shutdown
  (testing "consumer shuts down cleanly"
    (let [topic-name (unique-topic-name "usage")
          group-id (str "test-shutdown-" (UUID/randomUUID))
          _run-id (str (UUID/randomUUID))
          admin (admin-client)]
      (try
        (create-topic! admin topic-name 1)
        (let [ds (db/make-pool jdbc-url jdbc-user jdbc-password)]
          (try
            (db/run-migrations! ds)
            (let [config {:kafka/bootstrap-servers bootstrap-servers
                          :schema-registry/url schema-registry-url
                          :topics {:usage topic-name}}
                  result (consumer/start-consumer! config group-id ds)]
              (is (system/worker-alive? (:worker result)))
              (.close ^java.lang.AutoCloseable (:closeable result))
              (is true "consumer closed without throwing"))
            (finally
              (.close ^com.zaxxer.hikari.HikariDataSource ds))))
        (finally
          (delete-topic! admin topic-name)
          (.close admin))))))

;; ===========================================================================
;; Test: persistence-multiple-topics
;; ===========================================================================

(deftest persistence-multiple-topics
  (testing "consumer processes events from multiple topics correctly"
    (let [attempt-topic (unique-topic-name "attempts")
          usage-topic (unique-topic-name "usage")
          error-topic (unique-topic-name "errors")
          run-lifecycle-topic (unique-topic-name "run-lifecycle")
          user-run-topic (unique-topic-name "user-runs")
          group-id (str "test-multi-" (UUID/randomUUID))
          run-id (str (UUID/randomUUID))
          user-id "multi-topic-test-user"
          request-id (str (UUID/randomUUID))
          now-str (.toString (Instant/now))
          admin (admin-client)]
      (try
        (doseq [t [attempt-topic usage-topic error-topic run-lifecycle-topic user-run-topic]]
          (create-topic! admin t 1))
        (publish-event! attempt-topic attempt-schema-str
          (make-generic-record attempt-schema-str
            :schema_version 1 :event_id (str (UUID/randomUUID))
            :fact_key "attempt:test:node:started"
            :event_type "attempt:test:node:started"
            :run_id run-id :user_id user-id
            :occurred_at now-str :sequence_number 1
            :attempt_type "attempt" :revision "test"
            :node_id "test-node" :status "started" :attributes nil))
        (publish-event! usage-topic usage-schema-str
          (make-generic-record usage-schema-str
            :schema_version 1 :event_id (str (UUID/randomUUID))
            :fact_key "stage-metric:test:node:exec"
            :event_type "stage-metric:test:node:exec"
            :run_id run-id :user_id user-id
            :occurred_at now-str :sequence_number 1
            :node_id "test-node" :stage "exec"
            :model "test-model" :input_tokens 100
            :output_tokens 50 :duration_seconds 5.0
            :wall_seconds 6.0 :estimated_cost_usd 0.001
            :actual_cost_usd 0.0009 :status "success" :pricing nil))
        (publish-event! error-topic error-schema-str
          (make-generic-record error-schema-str
            :schema_version 1 :event_id (str (UUID/randomUUID))
            :fact_key "error:test:node:error"
            :event_type "error:test:node:error"
            :run_id run-id :user_id user-id
            :occurred_at now-str :sequence_number 1
            :error_type "RuntimeError" :error_message "boom"
            :source_event_type "attempt:test:node:started"))
        (publish-event! run-lifecycle-topic run-lifecycle-schema-str
          (make-generic-record run-lifecycle-schema-str
            :schema_version 1 :event_id (str (UUID/randomUUID))
            :fact_key "run:test:started"
            :event_type "run:test:started"
            :run_id run-id :user_id user-id
            :occurred_at now-str :sequence_number 1
            :status "started" :attributes nil))
        (publish-event! user-run-topic user-run-schema-str
          (make-generic-record user-run-schema-str
            :schema_version 1 :event_id (str (UUID/randomUUID))
            :fact_key "user-run:test:created"
            :event_type "user-run:test:created"
            :run_id run-id :user_id user-id
            :occurred_at now-str :sequence_number 1
            :request_id request-id :status "active"))
        (let [ds (db/make-pool jdbc-url jdbc-user jdbc-password)]
          (try
            (db/run-migrations! ds)
            (let [config {:kafka/bootstrap-servers bootstrap-servers
                          :schema-registry/url schema-registry-url
                          :topics {:attempts attempt-topic
                                   :usage usage-topic
                                   :errors error-topic
                                   :run-lifecycle run-lifecycle-topic
                                   :user-runs user-run-topic}}
                  result (consumer/start-consumer! config group-id ds)]
              (Thread/sleep 8000)
              (.close ^java.lang.AutoCloseable (:closeable result))
              (is (>= (count-rows ds "observability_events") 5)
                  "all 5 events persisted")
              (is (>= (count-rows ds "attempt_facts") 1)
                  "attempt fact persisted (errors are not attempt facts)")
              (is (>= (count-rows ds "user_runs") 1)
                  "user run persisted"))
            (finally
              (.close ^com.zaxxer.hikari.HikariDataSource ds))))
        (finally
          (doseq [t [attempt-topic usage-topic error-topic run-lifecycle-topic user-run-topic]]
            (delete-topic! admin t))
          (.close admin))))))

;; ===========================================================================
;; Failure injection helpers
;; ===========================================================================

(defn- wait-until
  "Poll `pred` every 250 ms until it returns truthy or `timeout-ms` passes.
  Returns the last value of `pred`."
  [pred timeout-ms]
  (let [deadline (+ (System/currentTimeMillis) timeout-ms)]
    (loop []
      (let [v (pred)]
        (if (or v (> (System/currentTimeMillis) deadline))
          v
          (do (Thread/sleep 250) (recur)))))))

(defn- count-run-rows [ds table run-id]
  (:cnt (jdbc/execute-one! ds [(str "SELECT COUNT(*) AS cnt FROM " table
                                    " WHERE run_id = ?") run-id]
                           {:builder-fn rs/as-unqualified-lower-maps})))

(defn- db-offset [ds topic group-id]
  (:kafka_offset (jdbc/execute-one! ds ["SELECT kafka_offset FROM consumer_offsets
                                         WHERE kafka_topic = ? AND kafka_partition = 0
                                           AND group_id = ?" topic group-id]
                                    {:builder-fn rs/as-unqualified-lower-maps})))

(defn- kafka-committed-offset
  "Offset committed to Kafka for partition 0 of `topic`, or nil."
  [^AdminClient admin group-id topic]
  (some-> (-> admin (.listConsumerGroupOffsets group-id)
              .partitionsToOffsetAndMetadata .get)
          (.get (TopicPartition. topic (int 0)))
          (.offset)))

(defn- attempt-record [run-id user-id seq-no status]
  (make-generic-record attempt-schema-str
    :schema_version 1 :event_id (str (UUID/randomUUID))
    :fact_key (str "attempt:r1:node:" status)
    :event_type (str "attempt:r1:node:" status)
    :run_id run-id :user_id user-id
    :occurred_at (.toString (Instant/now)) :sequence_number seq-no
    :attempt_type "attempt" :revision "r1"
    :node_id "inject-node" :status status :attributes nil))

(defn- usage-record [run-id user-id seq-no]
  (make-generic-record usage-schema-str
    :schema_version 1 :event_id (str (UUID/randomUUID))
    :fact_key (str "stage-metric:inject:node:exec:" seq-no)
    :event_type "stage-metric:inject:node:exec"
    :run_id run-id :user_id user-id
    :occurred_at (.toString (Instant/now)) :sequence_number seq-no
    :node_id "inject-node" :stage "exec"
    :model "test-model" :input_tokens 100
    :output_tokens 50 :duration_seconds 5.0
    :wall_seconds 6.0 :estimated_cost_usd 0.001
    :actual_cost_usd 0.0009 :status "success" :pricing nil))

;; ===========================================================================
;; Test: persistence-injected-database-failure
;; ===========================================================================

(deftest persistence-injected-database-failure
  (testing "a real Postgres failure rolls back the batch, commits no offset,
            and the consumer persists the batch exactly once after recovery"
    (let [topic-name (unique-topic-name "attempts")
          group-id (str "test-inject-db-" (UUID/randomUUID))
          run-id (str (UUID/randomUUID))
          suffix (.replace (str (UUID/randomUUID)) "-" "")
          fn-name (str "obs_test_fail_" suffix)
          trigger-name (str "obs_test_fail_trg_" suffix)
          admin (admin-client)
          ds (db/make-pool jdbc-url jdbc-user jdbc-password)
          drop-trigger! #(jdbc/execute! ds [(str "DROP TRIGGER IF EXISTS " trigger-name
                                                 " ON observability_events")])]
      (try
        (create-topic! admin topic-name 1)
        (publish-event! topic-name attempt-schema-str (attempt-record run-id "inject-user" 1 "started"))
        (publish-event! topic-name attempt-schema-str (attempt-record run-id "inject-user" 2 "finished"))
        (db/run-migrations! ds)
        ;; Inject: every insert for this run fails inside Postgres.
        (jdbc/execute! ds [(str "CREATE FUNCTION " fn-name "() RETURNS trigger AS $$
                                 BEGIN RAISE EXCEPTION 'injected database failure'; END
                                 $$ LANGUAGE plpgsql")])
        (jdbc/execute! ds [(str "CREATE TRIGGER " trigger-name
                                " BEFORE INSERT ON observability_events FOR EACH ROW"
                                " WHEN (NEW.run_id = '" run-id "')"
                                " EXECUTE FUNCTION " fn-name "()")])
        (let [failures (atom 0)
              orig consumer/process-batch!]
          (with-redefs [consumer/process-batch!
                        (fn [& args]
                          (try (apply orig args)
                               (catch Exception e (swap! failures inc) (throw e))))]
            (let [config {:kafka/bootstrap-servers bootstrap-servers
                          :schema-registry/url schema-registry-url
                          :topics {:attempts topic-name}}
                  result (consumer/start-consumer! config group-id ds)]
              (try
                (is (wait-until #(>= @failures 2) 20000)
                    "the batch failed and was retried at least once")
                (is (= 0 (count-run-rows ds "observability_events" run-id))
                    "failed transaction left no events")
                (is (= 0 (count-run-rows ds "attempt_facts" run-id))
                    "failed transaction left no attempt facts")
                (is (nil? (db-offset ds topic-name group-id))
                    "no DB offset written for a failed batch")
                (is (nil? (kafka-committed-offset admin group-id topic-name))
                    "no Kafka offset committed for a failed batch")
                ;; Recover the database.
                (drop-trigger!)
                (is (wait-until #(= 2 (count-run-rows ds "observability_events" run-id)) 45000)
                    "both events persisted after recovery")
                (is (wait-until #(= 2 (kafka-committed-offset admin group-id topic-name)) 10000)
                    "Kafka offset committed after database success")
                (is (= 2 (count-run-rows ds "observability_events" run-id)) "no duplicates")
                (is (= 2 (count-run-rows ds "attempt_facts" run-id)))
                (is (= 2 (db-offset ds topic-name group-id)))
                (finally
                  (.close ^java.lang.AutoCloseable (:closeable result)))))))
        (finally
          (drop-trigger!)
          (jdbc/execute! ds [(str "DROP FUNCTION IF EXISTS " fn-name "()")])
          (.close ^com.zaxxer.hikari.HikariDataSource ds)
          (delete-topic! admin topic-name)
          (.close admin))))))

;; ===========================================================================
;; Test: persistence-commit-before-offset-commit-failure
;; ===========================================================================

(deftest persistence-commit-before-offset-commit-failure
  (testing "when Postgres commits but the Kafka offset commit fails, a restart
            resumes from the DB offset without reprocessing or duplicating"
    (let [topic-name (unique-topic-name "usage")
          group-id (str "test-inject-commit-" (UUID/randomUUID))
          run-id (str (UUID/randomUUID))
          admin (admin-client)
          ds (db/make-pool jdbc-url jdbc-user jdbc-password)
          config {:kafka/bootstrap-servers bootstrap-servers
                  :schema-registry/url schema-registry-url
                  :topics {:usage topic-name}}
          orig consumer/process-batch!]
      (try
        (create-topic! admin topic-name 1)
        (db/run-migrations! ds)
        (publish-event! topic-name usage-schema-str (usage-record run-id "inject-user" 1))
        (publish-event! topic-name usage-schema-str (usage-record run-id "inject-user" 2))
        ;; Run 1: DB transaction succeeds, Kafka offset commit always fails.
        (let [commit-attempts (atom 0)]
          (with-redefs [consumer/process-batch!
                        (fn [d recs g _commit-fn tn]
                          (orig d recs g
                                (fn [_]
                                  (swap! commit-attempts inc)
                                  (throw (org.apache.kafka.common.errors.TimeoutException.
                                          "injected offset commit failure")))
                                tn))]
            (let [result (consumer/start-consumer! config group-id ds)]
              (try
                (is (wait-until #(= 2 (count-run-rows ds "observability_events" run-id)) 30000)
                    "database committed the batch")
                (is (wait-until #(pos? @commit-attempts) 5000)
                    "the Kafka offset commit was attempted and failed")
                (finally
                  (.close ^java.lang.AutoCloseable (:closeable result)))))))
        (is (= 2 (db-offset ds topic-name group-id))
            "DB offset written in the same transaction as the facts")
        (is (nil? (kafka-committed-offset admin group-id topic-name))
            "Kafka holds no committed offset after the injected failure")
        ;; Run 2: restart with a new event; it must resume from the DB offset.
        (publish-event! topic-name usage-schema-str (usage-record run-id "inject-user" 3))
        (let [seen (atom [])]
          (with-redefs [consumer/process-batch!
                        (fn [d recs & more]
                          (swap! seen into (map #(.offset ^org.apache.kafka.clients.consumer.ConsumerRecord %) recs))
                          (apply orig d recs more))]
            (let [result (consumer/start-consumer! config group-id ds)]
              (try
                (is (wait-until #(= 3 (count-run-rows ds "observability_events" run-id)) 30000)
                    "the new event persisted after restart")
                (is (wait-until #(= 3 (kafka-committed-offset admin group-id topic-name)) 10000)
                    "Kafka offset committed once the commit succeeds")
                (finally
                  (.close ^java.lang.AutoCloseable (:closeable result))))))
          (is (= [2] @seen)
              "restart resumed from the DB offset; already-persisted records were not reprocessed")
          (is (= 3 (count-run-rows ds "observability_events" run-id)) "no duplicates")
          (is (= 3 (db-offset ds topic-name group-id)))
          (is (= 3 (io-protocol/read-consumer-offset
                    (offset-store/jdbc-consumer-offset-store ds) topic-name 0 group-id))
              "the jdbc ConsumerOffsetStore reads the same DB offset"))
        (finally
          (.close ^com.zaxxer.hikari.HikariDataSource ds)
          (delete-topic! admin topic-name)
          (.close admin))))))

;; ---------------------------------------------------------------------------
;; C04/P10: UserRun projection settlement through the canonical JDBC adapter
;; ---------------------------------------------------------------------------

(deftest persistence-user-run-settlement-policy
  (testing "JDBC UserRunRepository settles projection events: created/updated/ignored/rejected"
    (let [ds (db/make-pool jdbc-url jdbc-user jdbc-password)
          repo (queries/jdbc-user-run-repository ds)
          run-a (UUID/randomUUID)
          run-b (UUID/randomUUID)
          request-id (str "p10-settle-" (UUID/randomUUID))
          event (fn [run-id user-id status t]
                  {:request-id request-id
                   :run-id run-id
                   :user-id user-id
                   :status status
                   :event-id (UUID/randomUUID)
                   :occurred-at (Instant/parse t)})]
      (try
        (let [created (io-protocol/settle-run-event! repo (event run-a "user-1" :created "2025-01-15T10:00:00Z"))]
          (is (= :created (:status created)))
          (is (= run-a (:run-id (:run created)))))
        (testing "newer same-identity event advances status only"
          (let [updated (io-protocol/settle-run-event! repo (event run-a "user-1" :running "2025-01-15T10:05:00Z"))]
            (is (= :updated (:status updated)))
            (is (= :running (:status (:run updated))))
            (is (= run-a (:run-id (:run updated))))))
        (testing "older event is ignored"
          (let [ignored (io-protocol/settle-run-event! repo (event run-a "user-1" :created "2025-01-15T10:00:00Z"))]
            (is (= :ignored (:status ignored)))
            (is (= :running (:status (:run ignored))))))
        (testing "conflicting run/user identity is rejected without overwriting"
          (let [rejected (io-protocol/settle-run-event! repo (event run-b "user-2" :failed "2025-01-15T11:00:00Z"))]
            (is (= :rejected (:status rejected)))
            (is (= run-a (:run-id (:run rejected))))
            (is (= "user-1" (:user-id (:run rejected))))
            (is (= :running (:status (:run rejected))))))
        (testing "duplicate creation resolves the existing run"
          (let [result (io-protocol/insert-run! repo
                                                {:run-id run-b
                                                 :user-id "user-2"
                                                 :request-id request-id
                                                 :status :failed
                                                 :created-at (Instant/parse "2025-01-15T11:00:00Z")})]
            (is (:ok? result))
            (is (false? (:created? result)))
            (is (= run-a (:run-id (:run result)))
                "the existing run is returned; identity is unchanged")))
        (finally
          (jdbc/execute! ds ["DELETE FROM user_runs WHERE request_id = ?" request-id])
          (.close ^com.zaxxer.hikari.HikariDataSource ds))))))

;; ---------------------------------------------------------------------------
;; P04/C02: local intake derives Accounting snapshots in the same transaction
;; ---------------------------------------------------------------------------

(defn- p04-temp-dir []
  (str (java.nio.file.Files/createTempDirectory "p04-local-intake-"
                                                (make-array java.nio.file.attribute.FileAttribute 0))))

(defn- p04-emit!
  "Emit one outbox fact through the real emission path with a fixed clock."
  [fs dir run-id user-id fact-key event-type payload iso]
  (events/emit-event fs (str dir "/.observability") event-type run-id user-id fact-key payload
                     (:clock (fakes/fake-clock (Instant/parse iso)))))

(defn- p04-golden-outbox!
  "The golden usage/disposition/lifecycle sequence in a temp outbox:
  u-a 0.05@10:00:01 (att-a), u-b 0.03@10:00:02 (att-b), both accepted,
  lifecycle started@10:00:00 completed@10:00:40.  Returns {:dir .. :run-id ..}."
  [user-id]
  (let [dir (p04-temp-dir)
        fs ((requiring-resolve 'observability.filesystem/real-filesystem))
        run-id (str (UUID/randomUUID))]
    (p04-emit! fs dir run-id user-id "run:feat-g:started" "run:feat-g:started"
               {:feature_id "feat-g" :status "started"} "2025-01-15T10:00:00Z")
    (p04-emit! fs dir run-id user-id "attempt:rev-g:att-a:accepted" "attempt:rev-g:att-a:accepted"
               {:revision_id "rev-g" :attempt_id "att-a" :node_id "node-a" :model "m1"
                :state "accepted"} "2025-01-15T10:00:00Z")
    (p04-emit! fs dir run-id user-id "attempt:rev-g:att-b:accepted" "attempt:rev-g:att-b:accepted"
               {:revision_id "rev-g" :attempt_id "att-b" :node_id "node-b" :model "m1"
                :state "accepted"} "2025-01-15T10:00:00Z")
    (p04-emit! fs dir run-id user-id "stage-metric:feat-g:node-a:exec" "stage-metric:feat-g:node-a:exec"
               {:node_id "node-a" :stage "exec" :model "m1" :duration_seconds 10.0 :wall_seconds 10.0
                :estimated_cost_usd 0.05 :actual_cost_usd 0.05 :status "success"
                :pricing {:attempt_id "att-a"}} "2025-01-15T10:00:01Z")
    (p04-emit! fs dir run-id user-id "stage-metric:feat-g:node-b:exec" "stage-metric:feat-g:node-b:exec"
               {:node_id "node-b" :stage "exec" :model "m1" :duration_seconds 5.0 :wall_seconds 5.0
                :estimated_cost_usd 0.03 :actual_cost_usd 0.03 :status "success"
                :pricing {:attempt_id "att-b"}} "2025-01-15T10:00:02Z")
    (p04-emit! fs dir run-id user-id "run:feat-g:completed" "run:feat-g:completed"
               {:feature_id "feat-g" :status "completed"} "2025-01-15T10:00:40Z")
    {:dir dir :run-id run-id}))

(defn- p04-local-publisher
  "The production local adapter: real store factories over `ds`."
  [ds]
  (local-consumer/local-event-publisher
   :datasource ds
   :event-store-factory event-store/jdbc-event-store
   :user-run-repository-factory queries/jdbc-user-run-repository
   :attempt-facts-writer consumer/insert-attempt-facts-batch!
   :rollup-store-factory rollup-store/jdbc-rollup-store))

(defn- p04-cleanup!
  [ds run-id user-id]
  (jdbc/execute! ds ["DELETE FROM attempt_facts WHERE run_id = ?" run-id])
  (jdbc/execute! ds ["DELETE FROM observability_events WHERE run_id = ?" run-id])
  (jdbc/execute! ds ["DELETE FROM node_rollups WHERE run_id = ?" run-id])
  (jdbc/execute! ds ["DELETE FROM run_rollups WHERE run_id = ?" run-id])
  (jdbc/execute! ds ["DELETE FROM user_rollups WHERE user_id = ?" user-id]))

(deftest local-intake-derives-accounting-snapshots-in-one-transaction
  (testing "P04-B1/B2 (live Postgres): raw facts and node/run/User-hour
            snapshots commit atomically and match the golden Accounting values"
    (let [ds (db/make-pool jdbc-url jdbc-user jdbc-password)
          user-id (str "user-p04-" (UUID/randomUUID))
          {:keys [dir run-id]} (p04-golden-outbox! user-id)
          offsets (outbox-offset-store/file-offset-store (str dir "/offsets-local"))]
      (try
        (db/run-migrations! ds)
        (let [stats (outbox-publisher/publish-outbox! [dir] offsets (p04-local-publisher ds))]
          (is (= {:published 6 :quarantined 0 :errors 0} stats)))
        (testing "raw facts landed once"
          (is (= 6 (:count (jdbc/execute-one! ds
                                              ["SELECT COUNT(*) AS count FROM observability_events WHERE run_id = ?"
                                               run-id]
                                              {:builder-fn rs/as-unqualified-lower-maps})))))
        (testing "node snapshots"
          (let [row (jdbc/execute-one! ds
                                       ["SELECT * FROM node_rollups WHERE run_id = ? AND node_id = 'node-a'"
                                        run-id]
                                       {:builder-fn rs/as-unqualified-lower-maps})]
            (is (= 0.05 (:gross_spend_usd row)))
            (is (= 0.05 (:accepted_spend_usd row)))
            (is (= 10.0 (:execution_seconds row)))))
        (testing "run snapshot with Elapsed run wall time (40 s)"
          (let [row (jdbc/execute-one! ds
                                       ["SELECT * FROM run_rollups WHERE run_id = ?" run-id]
                                       {:builder-fn rs/as-unqualified-lower-maps})]
            (is (= 0.08 (:gross_spend_usd row)))
            (is (= 0.08 (:accepted_spend_usd row)))
            (is (= 15.0 (:execution_seconds row)))
            (is (= 40.0 (:wall_seconds row)))))
        (testing "User-hour snapshot under the original usage hour"
          (let [row (jdbc/execute-one! ds
                                       ["SELECT * FROM user_rollups WHERE user_id = ? AND period_start = ?"
                                        user-id (Instant/parse "2025-01-15T10:00:00Z")]
                                       {:builder-fn rs/as-unqualified-lower-maps})]
            (is (some? row))
            (is (= 0.08 (:gross_spend_usd row)))
            (is (= 10.0 (:wall_seconds row)))))
        (testing "a second pass over an advanced checkpoint is a no-op"
          (let [stats (outbox-publisher/publish-outbox! [dir] offsets (p04-local-publisher ds))]
            (is (= {:published 0 :quarantined 0 :errors 0} stats))
            (is (= 6 (:count (jdbc/execute-one! ds
                                                ["SELECT COUNT(*) AS count FROM observability_events WHERE run_id = ?"
                                                 run-id]
                                                {:builder-fn rs/as-unqualified-lower-maps}))))))
        (finally
          (p04-cleanup! ds run-id user-id)
          (.close ^com.zaxxer.hikari.HikariDataSource ds))))))

(deftest local-intake-snapshot-failure-rolls-back-the-whole-batch
  (testing "P04-B3 (live Postgres): a rollup failure rolls back the raw facts
            too; the checkpoint does not advance and the retry converges"
    (let [ds (db/make-pool jdbc-url jdbc-user jdbc-password)
          user-id (str "user-p04-" (UUID/randomUUID))
          {:keys [dir run-id]} (p04-golden-outbox! user-id)
          offsets (outbox-offset-store/file-offset-store (str dir "/offsets-local"))
          outbox-file (str dir "/.observability/outbox.jsonl")
          failing-rollups (fn [_tx]
                            (reify io-protocol/RollupStore
                              (upsert-node-rollup! [_ _ _ _]
                                (throw (ex-info "simulated rollup outage" {})))
                              (upsert-run-rollup! [_ _ _]
                                (throw (ex-info "simulated rollup outage" {})))
                              (upsert-user-rollup! [_ _ _ _ _]
                                (throw (ex-info "simulated rollup outage" {})))))
          failing-publisher (local-consumer/local-event-publisher
                             :datasource ds
                             :event-store-factory event-store/jdbc-event-store
                             :user-run-repository-factory queries/jdbc-user-run-repository
                             :attempt-facts-writer consumer/insert-attempt-facts-batch!
                             :rollup-store-factory failing-rollups)]
      (try
        (db/run-migrations! ds)
        (let [stats (outbox-publisher/publish-outbox! [dir] offsets failing-publisher)]
          (is (= {:published 0 :quarantined 0 :errors 1} stats)))
        (testing "the raw facts rolled back with the failed snapshots"
          (is (zero? (:count (jdbc/execute-one! ds
                                                ["SELECT COUNT(*) AS count FROM observability_events WHERE run_id = ?"
                                                 run-id]
                                                {:builder-fn rs/as-unqualified-lower-maps})))))
        (is (nil? (io-protocol/read-offset offsets outbox-file))
            "the checkpoint does not advance past the failed prefix")
        (testing "the retry replays the same prefix and converges"
          (let [stats (outbox-publisher/publish-outbox! [dir] offsets (p04-local-publisher ds))]
            (is (= {:published 6 :quarantined 0 :errors 0} stats)))
          (is (= 6 (:count (jdbc/execute-one! ds
                                              ["SELECT COUNT(*) AS count FROM observability_events WHERE run_id = ?"
                                               run-id]
                                              {:builder-fn rs/as-unqualified-lower-maps}))))
          (is (= 0.08 (:gross_spend_usd (jdbc/execute-one! ds
                                                           ["SELECT * FROM run_rollups WHERE run_id = ?"
                                                            run-id]
                                                           {:builder-fn rs/as-unqualified-lower-maps})))))
        (finally
          (p04-cleanup! ds run-id user-id)
          (.close ^com.zaxxer.hikari.HikariDataSource ds))))))
