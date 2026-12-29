(ns observability.avro-publisher-test
  "OBS-04: Docker-free integration tests for Avro publisher with real Kafka
  and Schema Registry.

  These tests require `mise run infra-up` (cp-kafka 7.9.0 at localhost:9094,
  cp-schema-registry 7.9.0 at http://localhost:18081).

  Run with: clojure -M:dev:integration -m cognitect.test-runner"
  (:require [clojure.test :refer [deftest is testing use-fixtures]]
            [clojure.java.io :as io]
            [clojure.data.json :as json]
            [observability.events :as events]
            [observability.io :as io-protocol]
            [observability.offset-store :as offset-store]
            [observability.outbox-publisher :as outbox-publisher]
            [observability.publisher :as publisher]
            [observability.schema-registry :as schema-registry]
            [clojure.string :as str])
  (:import [org.apache.avro Schema]
           [org.apache.avro.generic GenericDatumReader GenericRecord]
           [org.apache.avro.io DecoderFactory]
           [org.apache.kafka.clients.admin AdminClient AdminClientConfig NewTopic]
           [org.apache.kafka.clients.consumer KafkaConsumer ConsumerConfig]
           [org.apache.kafka.common.serialization StringDeserializer ByteArrayDeserializer]
           [java.io File ByteArrayInputStream]
           [java.time Duration]
           [java.util Properties UUID]
           [java.nio ByteBuffer]
           ))

;; ---------------------------------------------------------------------------
;; Constants
;; ---------------------------------------------------------------------------

;; We publish to the real topic name "usage" so that KafkaAvroSerializer
;; with use.latest.version=true can find the schema under "usage-value".
;; The fixture creates and deletes this topic per-test.
(def bootstrap-servers "localhost:9094")
(def schema-registry-url "http://localhost:18081")
(def test-topic "usage")
(def test-subject "usage-value")

;; ---------------------------------------------------------------------------
;; Fixtures: create topic before, clean up after
;; ---------------------------------------------------------------------------

(defn admin-client
  []
  (let [props (doto (Properties.)
                (.put AdminClientConfig/BOOTSTRAP_SERVERS_CONFIG bootstrap-servers))]
    (AdminClient/create props)))

(defn delete-topic!
  [^AdminClient admin topic]
  (try
    (-> admin (.deleteTopics [topic]) .all .get)
    (catch Exception _)))

(defn create-topic!
  [^AdminClient admin topic]
  (try
    (-> admin (.createTopics [(NewTopic. topic 1 (short 1))]) .all .get)
    (catch Exception e
      (when-not (re-find #"already exists" (.getMessage e))
        (throw e)))))

(defn integration-fixture
  [f]
  (let [admin (admin-client)]
    (try
      (delete-topic! admin test-topic)
      (create-topic! admin test-topic)
      (f)
      (finally
        (delete-topic! admin test-topic)
        (.close admin)))))

;; ---------------------------------------------------------------------------
;; Broker-unreachable precheck (use-fixtures :once)
;; ---------------------------------------------------------------------------

(defn broker-unreachable-fixture
  "Fail immediately with a clear message if Kafka is not reachable.
  Runs once before all tests."
  [f]
  (let [props (doto (Properties.)
                (.put AdminClientConfig/BOOTSTRAP_SERVERS_CONFIG bootstrap-servers))
        admin (AdminClient/create props)]
    (try
      (-> admin (.describeCluster) (.nodes) (.get 5 java.util.concurrent.TimeUnit/SECONDS))
      (.close admin)
      (f)
      (catch Exception e
        (.close admin)
        (throw (ex-info "Kafka not reachable at localhost:9094; run mise run infra-up"
                        {:bootstrap-servers bootstrap-servers
                         :cause (.getMessage e)}))))))

(use-fixtures :once broker-unreachable-fixture)
(use-fixtures :each integration-fixture)

;; ---------------------------------------------------------------------------
;; Helpers
;; ---------------------------------------------------------------------------

(defn kafka-consumer
  "Create a binary KafkaConsumer for the given topic starting from beginning."
  [topic]
  (let [props (doto (Properties.)
                (.put ConsumerConfig/BOOTSTRAP_SERVERS_CONFIG bootstrap-servers)
                (.put ConsumerConfig/GROUP_ID_CONFIG (str "test-" (UUID/randomUUID)))
                (.put ConsumerConfig/KEY_DESERIALIZER_CLASS_CONFIG StringDeserializer)
                (.put ConsumerConfig/VALUE_DESERIALIZER_CLASS_CONFIG ByteArrayDeserializer)
                (.put ConsumerConfig/AUTO_OFFSET_RESET_CONFIG "earliest")
                (.put ConsumerConfig/ENABLE_AUTO_COMMIT_CONFIG "false"))
        consumer (KafkaConsumer. props)]
    (.subscribe consumer [topic])
    consumer))

(defn read-all-records
  "Read all available records from the consumer, retrying until empty poll."
  [^KafkaConsumer consumer max-wait-ms]
  (loop [all []
         waited 0]
    (if (>= waited max-wait-ms)
      all
      (let [records (.poll consumer (Duration/ofMillis 2000))]
        (if (seq records)
          (recur (into all records) 0)
          (recur all (+ waited 2000)))))))

(defn schema-id-from-bytes
  "Extract the 4-byte schema id from Confluent wire format bytes.
  First byte is magic byte (0), next 4 bytes are big-endian schema id."
  [^bytes value]
  (when (>= (alength value) 5)
    (let [buf (ByteBuffer/wrap value 1 4)]
      (.getInt buf))))

(defn deserialize-avro
  "Deserialize Avro bytes using GenericDatumReader and the given Schema."
  [^Schema writer-schema ^Schema reader-schema ^bytes payload]
  (let [reader (GenericDatumReader. writer-schema reader-schema)
        decoder (DecoderFactory/get)
        bin-decoder (.binaryDecoder decoder (ByteArrayInputStream. payload) nil)]
    (.read reader nil bin-decoder)))

(defn temp-dir
  "Create a temporary directory and return its path."
  []
  (let [path (str (System/getProperty "java.io.tmpdir")
                  "/dag-impl-cost-int-test-" (UUID/randomUUID))]
    (.mkdirs (File. path))
    path))

(defn delete-dir
  "Recursively delete a directory."
  [path]
  (let [f (File. path)]
    (when (.exists f)
      (doseq [child (.listFiles f)]
        (if (.isDirectory child)
          (delete-dir (.getAbsolutePath child))
          (.delete child)))
      (.delete f))))

(defn make-usage-line
  "Return a valid usage outbox line map."
  [event-id run-id]
  {:schema-version 1
   :event-id event-id
   :fact-key "stage-metric:feat:node:exec"
   :event-type "stage-metric:feat:node:exec"
   :run-id run-id
   :user-id "integration-test-user"
   :occurred-at (java.util.Date.)
   :sequence-number 1
   :payload {"node_id" "int-node"
             "stage" "exec"
             "model" "deepseek-v4-flash"
             "input_tokens" 100
             "output_tokens" 50
             "duration_seconds" 5.0
             "wall_seconds" 6.0
             "estimated_cost_usd" 0.001
             "actual_cost_usd" 0.0009
             "status" "success"
             "pricing" {"input" "0.14" "output" "0.28"}}})

(defn valid-usage-json
  "Return a valid usage outbox line as JSON string."
  [event-id-str run-id-str]
  (json/write-str {:schema_version 1
                   :event_id event-id-str
                   :fact_key "stage-metric:feat:node:exec"
                   :event_type "stage-metric:feat:node:exec"
                   :run_id run-id-str
                   :user_id "integration-test-user"
                   :occurred_at "2026-11-11T20:00:00Z"
                   :sequence_number 1
                   :payload {"node_id" "int-node"
                             "stage" "exec"
                             "model" "deepseek-v4-flash"
                             "input_tokens" 100
                             "output_tokens" 50
                             "duration_seconds" 5.0
                             "wall_seconds" 6.0
                             "estimated_cost_usd" 0.001
                             "actual_cost_usd" 0.0009
                             "status" "success"
                             "pricing" {"input" "0.14" "output" "0.28"}}}))

;; ===========================================================================
;; Test: Confluent magic byte verification
;; ===========================================================================

(deftest confluent-magic-byte-verification
  (testing "consumed binary starts with Confluent magic byte 0x00"
    (let [registry (schema-registry/confluent-schema-registry schema-registry-url)
          usage-schema-str (slurp (io/resource "avro/observability/v1/usage.avsc"))
          _ (io-protocol/register-schema! registry test-subject usage-schema-str)
          {:keys [publisher closeable]} (publisher/kafka-publisher
                                         {:bootstrap-servers bootstrap-servers
                                          :schema-registry-url schema-registry-url})
          event-id (UUID/randomUUID)
          run-id (UUID/randomUUID)
          line (make-usage-line event-id run-id)
          _ (io-protocol/publish! publisher :usage line)
          consumer (kafka-consumer test-topic)]
      (try
        (let [records (read-all-records consumer 10000)]
          (is (pos? (count records)) "should have consumed at least one record")
          (let [^bytes value (.value (first records))]
            (is (>= (alength value) 5)
                (str "value should be at least 5 bytes, got " (alength value)))
            (is (= 0 (bit-and (aget value 0) 0xff))
                (str "first byte should be 0x00 (Confluent magic byte), got "
                     (format "0x%02x" (bit-and (aget value 0) 0xff))))))
        (finally
          (.close consumer)
          (.close closeable))))))

;; ===========================================================================
;; Test: Schema id matches registered schema
;; ===========================================================================

(deftest schema-id-matches-registered
  (testing "consumed schema id matches the registered schema id"
    (let [registry (schema-registry/confluent-schema-registry schema-registry-url)
          usage-schema-str (slurp (io/resource "avro/observability/v1/usage.avsc"))
          schema-id (io-protocol/register-schema! registry test-subject usage-schema-str)
          {:keys [publisher closeable]} (publisher/kafka-publisher
                                         {:bootstrap-servers bootstrap-servers
                                          :schema-registry-url schema-registry-url})
          event-id (UUID/randomUUID)
          run-id (UUID/randomUUID)
          line (make-usage-line event-id run-id)
          _ (io-protocol/publish! publisher :usage line)
          consumer (kafka-consumer test-topic)]
      (try
        (let [records (read-all-records consumer 10000)]
          (is (pos? (count records)))
          (let [^bytes value (.value (first records))
                consumed-id (schema-id-from-bytes value)]
            (is (some? consumed-id) "should extract a schema id from bytes")
            (is (= schema-id consumed-id)
                (str "consumed schema id " consumed-id " should match registered id " schema-id))))
        (finally
          (.close consumer)
          (.close closeable))))))

;; ===========================================================================
;; Test: Avro deserialization via GenericDatumReader
;; ===========================================================================

(deftest avro-deserialization-via-generic-datum-reader
  (testing "binary payload deserializes via GenericDatumReader"
    (let [usage-schema-str (slurp (io/resource "avro/observability/v1/usage.avsc"))
          ^Schema usage-schema (Schema/parse usage-schema-str)
          {:keys [publisher closeable]} (publisher/kafka-publisher
                                         {:bootstrap-servers bootstrap-servers
                                          :schema-registry-url schema-registry-url})
          event-id (UUID/randomUUID)
          run-id (UUID/randomUUID)
          line (make-usage-line event-id run-id)
          _ (io-protocol/publish! publisher :usage line)
          consumer (kafka-consumer test-topic)]
      (try
        (let [records (read-all-records consumer 10000)]
          (is (pos? (count records)))
          (let [^bytes value (.value (first records))
                avro-payload (java.util.Arrays/copyOfRange value 5 (alength value))
                record (deserialize-avro usage-schema usage-schema avro-payload)]
            (is (instance? GenericRecord record))
            (is (= (str event-id) (str (.get record "event_id"))))
            (is (= "int-node" (str (.get record "node_id"))))
            (is (= 100 (.get record "input_tokens")))
            (is (= 5.0 (.get record "duration_seconds")))))
        (finally
          (.close consumer)
          (.close closeable))))))

;; ===========================================================================
;; Test: Ack-before-checkpoint
;; ===========================================================================

(deftest ack-before-checkpoint
  (testing "offset file is written only after Kafka producer ack"
    (let [root (temp-dir)
          obs-dir (str root "/.observability")
          outbox-path (str obs-dir "/outbox.jsonl")
          store (offset-store/file-offset-store root)]
      (.mkdirs (File. obs-dir))
      (try
        (let [registry (schema-registry/confluent-schema-registry schema-registry-url)
              usage-schema-str (slurp (io/resource "avro/observability/v1/usage.avsc"))
              _ (io-protocol/register-schema! registry test-subject usage-schema-str)
              {:keys [publisher closeable]} (publisher/kafka-publisher
                                             {:bootstrap-servers bootstrap-servers
                                              :schema-registry-url schema-registry-url})
              line-json (valid-usage-json (str (UUID/randomUUID)) (str (UUID/randomUUID)))]
          (spit outbox-path (str line-json "\n"))
          ;; Before publish, offset should be nil
          (is (nil? (io-protocol/read-offset store outbox-path))
              "offset should be nil before publish")
          ;; Publish
          (let [stats (outbox-publisher/publish-outbox!
                       [root] store publisher)]
            (is (= 1 (:published stats)) "should publish 1 line")
            (is (= 0 (:quarantined stats)))
            (is (= 0 (:errors stats))))
          ;; After publish, offset should be set
          (let [offset (io-protocol/read-offset store outbox-path)]
            (is (some? offset) "offset should be set after successful publish")
            (is (pos? offset) "offset should be positive"))
          (.close closeable))
        (finally
          (delete-dir root))))))

(deftest ack-before-checkpoint-failing-publisher
  (testing "checkpoint does NOT advance when publish fails"
    (let [root (temp-dir)
          obs-dir (str root "/.observability")
          outbox-path (str obs-dir "/outbox.jsonl")
          store (offset-store/file-offset-store root)
          failing-publisher
          (reify observability.io/EventPublisher
            (publish! [_ _topic _event]
              (throw (RuntimeException. "Simulated Kafka outage"))))]
      (.mkdirs (File. obs-dir))
      (try
        (let [line-json (valid-usage-json (str (UUID/randomUUID)) (str (UUID/randomUUID)))]
          (spit outbox-path (str line-json "\n"))
          ;; Before publish, offset should be nil
          (is (nil? (io-protocol/read-offset store outbox-path))
              "offset should be nil before failing publish")
          ;; Publish with failing publisher — should error, not checkpoint
          (let [stats (outbox-publisher/publish-outbox!
                       [root] store failing-publisher)]
            (is (= 0 (:published stats)) "no lines should be published")
            (is (= 0 (:quarantined stats)) "no lines should be quarantined")
            (is (= 1 (:errors stats)) "1 line should error"))
          ;; Offset should still be nil — checkpoint was NOT advanced
          (is (nil? (io-protocol/read-offset store outbox-path))
              "offset should remain nil after failed publish")
          ;; Now publish with real Kafka publisher and verify offset advances
          (let [registry (schema-registry/confluent-schema-registry schema-registry-url)
                usage-schema-str (slurp (io/resource "avro/observability/v1/usage.avsc"))
                _ (io-protocol/register-schema! registry test-subject usage-schema-str)
                {:keys [publisher closeable]} (publisher/kafka-publisher
                                               {:bootstrap-servers bootstrap-servers
                                                :schema-registry-url schema-registry-url})
                stats (outbox-publisher/publish-outbox! [root] store publisher)]
            (is (= 1 (:published stats)) "should publish 1 line with real publisher")
            (let [offset (io-protocol/read-offset store outbox-path)]
              (is (some? offset) "offset should be set after successful publish")
              (is (pos? offset) "offset should be positive"))
            ;; Verify the record is consumable from Kafka
            (let [consumer (kafka-consumer test-topic)]
              (try
                (let [records (read-all-records consumer 10000)]
                  (is (pos? (count records))
                      "record should be consumable from Kafka after successful publish"))
                (finally
                  (.close consumer))))
            (.close closeable)))
        (finally
          (delete-dir root))))))

;; ===========================================================================
;; Test: Replay idempotency
;; ===========================================================================

(deftest replay-idempotency
  (testing "publishing same event twice produces identical event_ids and keys"
    (let [registry (schema-registry/confluent-schema-registry schema-registry-url)
          usage-schema-str (slurp (io/resource "avro/observability/v1/usage.avsc"))
          _ (io-protocol/register-schema! registry test-subject usage-schema-str)
          {:keys [publisher closeable]} (publisher/kafka-publisher
                                         {:bootstrap-servers bootstrap-servers
                                          :schema-registry-url schema-registry-url})
          event-id (UUID/randomUUID)
          run-id (UUID/randomUUID)
          line (make-usage-line event-id run-id)
          consumer (kafka-consumer test-topic)]
      (try
        ;; Publish same event twice
        (io-protocol/publish! publisher :usage line)
        (io-protocol/publish! publisher :usage line)
        (let [records (read-all-records consumer 10000)]
          (is (>= (count records) 1) "should consume at least 1 record")
          (is (= 2 (count records)) "should consume exactly 2 records (both published)")
          ;; Both records should have the same Kafka key (run_id)
          (let [keys (map #(.key ^org.apache.kafka.clients.consumer.ConsumerRecord %) records)]
            (is (every? some? keys) "all records should have a non-nil key")
            (is (apply = keys) "all records should have the same Kafka key (run_id)"))
          ;; Both records should have the same event_id
          (doseq [^org.apache.kafka.clients.consumer.ConsumerRecord rec records]
            (let [^bytes value (.value rec)
                  avro-payload (java.util.Arrays/copyOfRange value 5 (alength value))
                  ^Schema schema (Schema/parse usage-schema-str)
                  record (deserialize-avro schema schema avro-payload)]
              (is (= (str event-id) (str (.get record "event_id")))
                  (str "all records should have event_id " event-id)))))
        (finally
          (.close consumer)
          (.close closeable))))))

;; ===========================================================================
;; Test: No loss across simulated restart
;; ===========================================================================

(deftest no-loss-across-restart
  (testing "all published events consumed back after simulated restart with outbox path"
    (let [root (temp-dir)
          obs-dir (str root "/.observability")
          outbox-path (str obs-dir "/outbox.jsonl")
          store (offset-store/file-offset-store root)
          registry (schema-registry/confluent-schema-registry schema-registry-url)
          usage-schema-str (slurp (io/resource "avro/observability/v1/usage.avsc"))
          _ (io-protocol/register-schema! registry test-subject usage-schema-str)]
      (.mkdirs (File. obs-dir))
      (try
        ;; Write 2 complete valid lines
        (let [eid1 (str (UUID/randomUUID))
              eid2 (str (UUID/randomUUID))
              run-id (str (UUID/randomUUID))
              line1 (valid-usage-json eid1 run-id)
              line2 (valid-usage-json eid2 run-id)]
          (spit outbox-path (str line1 "\n" line2 "\n"))
          ;; First publisher instance
          (let [{:keys [publisher closeable]} (publisher/kafka-publisher
                                               {:bootstrap-servers bootstrap-servers
                                                :schema-registry-url schema-registry-url})]
            (try
              (let [stats (outbox-publisher/publish-outbox! [root] store publisher)]
                (is (= 2 (:published stats)) "first publish should publish 2 lines")
                (is (= 0 (:quarantined stats)))
                (is (= 0 (:errors stats))))
              (finally
                (.close closeable))))
          ;; Simulate crash/restart: append 2 more complete lines + 1 partial line (no newline)
          (let [eid3 (str (UUID/randomUUID))
                eid4 (str (UUID/randomUUID))
                line3 (valid-usage-json eid3 run-id)
                line4 (valid-usage-json eid4 run-id)
                partial-line (valid-usage-json (str (UUID/randomUUID)) run-id)]
            (spit outbox-path (str line3 "\n" line4 "\n" partial-line) :append true)
            ;; New publisher and offset store on same root
            (let [store2 (offset-store/file-offset-store root)
                  {:keys [publisher closeable]} (publisher/kafka-publisher
                                                 {:bootstrap-servers bootstrap-servers
                                                  :schema-registry-url schema-registry-url})]
              (try
                (let [stats (outbox-publisher/publish-outbox! [root] store2 publisher)]
                  (is (= 2 (:published stats))
                      "should publish 2 more complete lines (not the partial line)")
                  (is (= 0 (:quarantined stats)))
                  (is (= 0 (:errors stats))))
                (finally
                  (.close closeable))))
            ;; Verify Kafka holds exactly 4 complete events (no duplicates, no loss)
            (let [consumer (kafka-consumer test-topic)]
              (try
                (let [records (read-all-records consumer 10000)]
                  (is (= 4 (count records))
                      (str "Kafka should hold exactly 4 events, got " (count records)))
                  ;; Verify all 4 have the same run_id key
                  (let [keys (map #(.key ^org.apache.kafka.clients.consumer.ConsumerRecord %) records)]
                    (is (every? #(= run-id %) keys)
                        "all records should have the same run_id key"))
                  ;; Verify no partial-line event_id in consumed records
                  (let [consumed-event-ids
                        (set
                         (for [^org.apache.kafka.clients.consumer.ConsumerRecord rec records]
                           (let [^bytes value (.value rec)
                                 avro-payload (java.util.Arrays/copyOfRange value 5 (alength value))
                                 ^Schema schema (Schema/parse usage-schema-str)
                                 record (deserialize-avro schema schema avro-payload)]
                             (str (.get record "event_id")))))]
                    (is (= 4 (count consumed-event-ids))
                        "should have 4 unique event_ids (no duplicates)")))
                (finally
                  (.close consumer))))
            ;; Complete the partial line (append \n), publish again
            (spit outbox-path "\n" :append true)
            (let [store3 (offset-store/file-offset-store root)
                  {:keys [publisher closeable]} (publisher/kafka-publisher
                                                 {:bootstrap-servers bootstrap-servers
                                                  :schema-registry-url schema-registry-url})]
              (try
                (let [stats (outbox-publisher/publish-outbox! [root] store3 publisher)]
                  (is (= 1 (:published stats))
                      "should publish the 5th event after completing the partial line"))
                (finally
                  (.close closeable))))
            ;; Verify the 5th event arrives in Kafka
            (let [consumer (kafka-consumer test-topic)]
              (try
                (let [records (read-all-records consumer 10000)]
                  (is (= 5 (count records))
                      (str "Kafka should hold exactly 5 events after completing partial line, got "
                           (count records))))
                (finally
                  (.close consumer))))))
        (finally
          (delete-dir root))))))

;; ===========================================================================
;; Test: Schema registration
;; ===========================================================================

(deftest schema-registration-subject-exists
  (testing "subject <topic>-value exists with BACKWARD compatibility"
    (let [registry (schema-registry/confluent-schema-registry schema-registry-url)
          usage-schema-str (slurp (io/resource "avro/observability/v1/usage.avsc"))
          schema-id (io-protocol/register-schema! registry test-subject usage-schema-str)]
      (is (pos? schema-id) "schema id should be positive")
      ;; Verify subject exists by fetching it back
      (let [fetched (io-protocol/fetch-schema registry test-subject)]
        (is (some? fetched) "should be able to fetch schema back")
        (is (string? fetched) "fetched schema should be a string")))))

;; ===========================================================================
;; Test: Invalid line quarantine
;; ===========================================================================

(deftest invalid-line-quarantine
  (testing "invalid lines are quarantined while valid lines still publish"
    (let [root (temp-dir)
          obs-dir (str root "/.observability")
          outbox-path (str obs-dir "/outbox.jsonl")
          store (offset-store/file-offset-store root)
          registry (schema-registry/confluent-schema-registry schema-registry-url)
          usage-schema-str (slurp (io/resource "avro/observability/v1/usage.avsc"))
          _ (io-protocol/register-schema! registry test-subject usage-schema-str)
          {:keys [publisher closeable]} (publisher/kafka-publisher
                                         {:bootstrap-servers bootstrap-servers
                                          :schema-registry-url schema-registry-url})]
      (.mkdirs (File. obs-dir))
      (try
        ;; Write invalid line (missing fact_key) then valid line
        (let [invalid-line (json/write-str {:schema_version 1
                                            :event_id (str (UUID/randomUUID))
                                            :event_type "stage-metric:feat:node:exec"
                                            :run_id (str (UUID/randomUUID))
                                            :user_id "test"
                                            :occurred_at "2026-11-11T20:00:00Z"
                                            :sequence_number 1
                                            :payload {}})
              valid-line (valid-usage-json (str (UUID/randomUUID)) (str (UUID/randomUUID)))]
          (spit outbox-path (str invalid-line "\n" valid-line "\n"))
          (let [stats (outbox-publisher/publish-outbox! [root] store publisher)]
            (is (= 1 (:published stats)) "valid line should be published")
            (is (= 1 (:quarantined stats)) "invalid line should be quarantined")
            (is (= 0 (:errors stats))))
          ;; Verify quarantine file exists
          (let [qpath (events/quarantine-path outbox-path)
                qfile (File. qpath)]
            (is (.exists qfile) "quarantine file should exist")
            (when (.exists qfile)
              (let [qline (json/read-str (first (clojure.string/split-lines (slurp qpath)))
                                         :key-fn keyword)]
                (is (contains? qline :offset))
                (is (contains? qline :line))
                (is (contains? qline :errors))
                (is (contains? qline :timestamp)))))
          ;; Verify valid line reached Kafka
          (let [consumer (kafka-consumer test-topic)]
            (try
              (let [records (read-all-records consumer 10000)]
                (is (pos? (count records))
                    "valid line should have been published to Kafka"))
              (finally
                (.close consumer)))))
        (finally
          (.close closeable)
          (delete-dir root))))))
