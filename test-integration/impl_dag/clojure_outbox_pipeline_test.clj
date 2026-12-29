(ns impl-dag.clojure-outbox-pipeline-test
  "OBS-13: live evidence that the existing outbox -> Avro/Kafka -> Postgres
  pipeline consumes outbox events written by the Clojure feature wiring
  (impl-dag.feature) without any model call.

  Requires `mise run infra-up` (Kafka localhost:9094, Schema Registry
  http://localhost:18081, Postgres localhost:15432).
  Run with: clojure -M:dev:integration -m cognitect.test-runner -d test-integration"
  (:require [clojure.java.io :as io]
            [clojure.test :refer [deftest is testing]]
            [impl-dag.run-lifecycle :as run-lifecycle]
            [next.jdbc :as jdbc]
            [next.jdbc.result-set :as rs]
            [observability.consumer :as consumer]
            [observability.db :as db]
            [observability.fakes :as fakes]
            [observability.filesystem :as fs]
            [observability.io :as obs-io]
            [observability.offset-store :as offset-store]
            [observability.outbox-publisher :as outbox-publisher]
            [observability.publisher :as publisher]
            [observability.schema-registry :as schema-registry])
  (:import [java.io File]
           [java.time Instant]
           [java.util Properties UUID]
           [org.apache.kafka.clients.admin AdminClient AdminClientConfig NewTopic]))

(def bootstrap-servers "localhost:9094")
(def schema-registry-url "http://localhost:18081")
(def jdbc-url (or (System/getenv "OBS_JDBC_URL")
                  "jdbc:postgresql://localhost:15432/dag_impl_cost_obs"))
(def jdbc-user (or (System/getenv "OBS_JDBC_USER") "dag_impl_cost_obs"))
(def jdbc-password (or (System/getenv "OBS_JDBC_PASSWORD") "dag_impl_cost_obs_dev"))

(defn- delete-dir [^File f]
  (when (.exists f)
    (doseq [c (.listFiles f)]
      (if (.isDirectory c) (delete-dir c) (.delete c)))
    (.delete f)))

(defn- other-rows
  "Count of run-lifecycle rows that do not belong to `run-id`."
  [ds run-id]
  (:cnt (jdbc/execute-one!
         ds ["SELECT COUNT(*) AS cnt FROM observability_events WHERE kafka_topic = 'run-lifecycle' AND run_id <> ?" run-id]
         {:builder-fn rs/as-unqualified-lower-maps})))

(deftest clojure-written-outbox-flows-through-avro-kafka-to-postgres
  (testing "run:created and lifecycle events written by impl-dag.feature reach Postgres"
    (let [root (File. (str (System/getProperty "java.io.tmpdir")
                           "/obs13-pipeline-" (UUID/randomUUID)))
          out-dir (str root "/feature")
          real-fs (fs/real-filesystem)
          user-id (str "obs13-user-" (subs (str (UUID/randomUUID)) 0 8))
          repo (fakes/fake-repository)
          system {:clock (:clock (fakes/fake-clock (Instant/now)))
                  :uuids (reify obs-io/UuidGenerator
                           (next-uuid [_] (UUID/randomUUID)))
                  :user-run-repository repo}
          base {"id" (str "obs13-feat-" (subs (str (UUID/randomUUID)) 0 8)) "task" "pipeline evidence" "status" "pending"
                "done_documentation" (str out-dir "/done.md")}
          props (doto (Properties.)
                  (.put AdminClientConfig/BOOTSTRAP_SERVERS_CONFIG bootstrap-servers))
          admin (AdminClient/create props)
          ds (db/make-pool jdbc-url jdbc-user jdbc-password)]
      (.mkdirs (File. out-dir))
      (try
        ;; Non-destructive: create the shared topic only when it is missing.
        (when-not (contains? (set (-> admin .listTopics .names .get)) "run-lifecycle")
          (try (-> admin (.createTopics [(NewTopic. "run-lifecycle" 1 (short 1))]) .all .get)
               (catch Exception _ nil)))
        (db/run-migrations! ds)
        (let [created (run-lifecycle/create-user-run-and-emit! system real-fs out-dir base user-id "obs13-req")
              run-id (get created "run_id")
              _ (is (string? run-id))
              running (run-lifecycle/set-status-with-events real-fs out-dir created "running")
              _ (run-lifecycle/set-status-with-events real-fs out-dir running "done")
              outbox (str (get created "outbox_dir") "/outbox.jsonl")
              lines (vec (line-seq (io/reader outbox)))]
          (is (= 3 (count lines)) (str "created + started + completed written by Clojure: "
                                                (pr-str lines)))
          (let [registry (schema-registry/confluent-schema-registry schema-registry-url)]
            (obs-io/register-schema! registry "run-lifecycle-value"
                                     (slurp (io/resource "avro/observability/v1/run-lifecycle.avsc"))))
          (let [{pub :publisher closeable :closeable}
                (publisher/kafka-publisher {:bootstrap-servers bootstrap-servers
                                            :schema-registry-url schema-registry-url})
                store (offset-store/file-offset-store (str root))
                stats (try (outbox-publisher/publish-outbox! [(str root)] store pub)
                           (finally (.close ^java.lang.AutoCloseable closeable)))]
            (is (= 3 (:published stats)) (str "stats " stats))
            (is (= 0 (:quarantined stats)))
            (is (= 0 (:errors stats))))
          ;; Non-destructive: no rows are deleted and the topic is never
          ;; dropped.  Every assertion below is filtered by this run's unique
          ;; run-id, and rows of other runs must not shrink.
          (let [other-before (other-rows ds run-id)
                result (consumer/start-consumer!
                        {:kafka/bootstrap-servers bootstrap-servers
                         :schema-registry/url schema-registry-url
                         :topics {:run-lifecycle "run-lifecycle"}}
                        (str "obs13-" (UUID/randomUUID)) ds)
                deadline (+ (System/currentTimeMillis) 60000)
                n (fn [] (:cnt (jdbc/execute-one!
                                ds ["SELECT COUNT(*) AS cnt FROM observability_events WHERE run_id = ?" run-id]
                                {:builder-fn rs/as-unqualified-lower-maps})))]
            (try
              (loop [] (when (and (< (n) 3) (< (System/currentTimeMillis) deadline))
                         (Thread/sleep 500) (recur)))
              (is (= 3 (n)) "all three Clojure-written events persisted in Postgres")
              (is (>= (other-rows ds run-id) other-before)
                  "other run-lifecycle rows were not reduced")
              (finally (.close ^java.lang.AutoCloseable (:closeable result))))))
        (finally
          (.close admin)
          (.close ^com.zaxxer.hikari.HikariDataSource ds)
          (delete-dir root))))))
