(ns observability.topics
  "OBS-04: Topic management and schema registration.

  - ensure-topics!: creates Kafka topics if absent
  - register-all-schemas!: registers all .avsc files on classpath
    under <topic>-value subjects with BACKWARD compatibility"
  (:require [clojure.java.io :as io]
            [observability.io :as io-protocol]
            [observability.publisher :as publisher])
  (:import [org.apache.kafka.clients.admin AdminClient NewTopic]
           [org.apache.kafka.common.config TopicConfig]))

;; ---------------------------------------------------------------------------
;; Topic management
;; ---------------------------------------------------------------------------

(defn- topic-config
  "Return the default topic configuration map for delete-cleanup topics."
  []
  {TopicConfig/CLEANUP_POLICY_CONFIG TopicConfig/CLEANUP_POLICY_DELETE
   TopicConfig/RETENTION_MS_CONFIG 604800000}) ;; 7 days

(defn- compact-topic-config
  "Return the topic configuration map for compacted topics (e.g. rollups)."
  []
  {TopicConfig/CLEANUP_POLICY_CONFIG TopicConfig/CLEANUP_POLICY_COMPACT})

(defn topic-config-for
  "Return the appropriate topic configuration for the given topic name string.

  The rollups topic uses cleanup.policy=compact; all other topics use
  cleanup.policy=delete with 7-day retention."
  [topic-name]
  (if (= topic-name "rollups")
    (compact-topic-config)
    (topic-config)))

(defn ensure-topics!
  "Create Kafka topics if they don't already exist.

  `admin-client` — a Kafka AdminClient instance.
  `topic-names` — collection of topic name strings.

  Creates topics with 1 partition, 1 replication factor (dev defaults).
  The rollups topic uses cleanup.policy=compact; all other topics use
  cleanup.policy=delete, retention.ms=7 days."
  [^AdminClient admin-client topic-names]
  (let [existing (.names (.listTopics admin-client))
        ;; KafkaFutureImpl exposes get() and get(long, TimeUnit); it has no
        ;; get(Duration) overload, so use the timed variant explicitly.
        existing (.get existing 10 java.util.concurrent.TimeUnit/SECONDS)
        to-create (remove #(contains? existing %) topic-names)]
    (when (seq to-create)
      (let [new-topics (mapv (fn [name]
                               (doto (NewTopic. name
                                                (int 1)  ;; partitions
                                                (short 1)) ;; replication factor
                                 ;; NewTopic configs must be String→String;
                                 ;; topic-config-for returns typed values
                                 ;; (e.g. a Long retention.ms) for tests.
                                 (.configs (into {}
                                                 (map (fn [[k v]] [k (str v)]))
                                                 (topic-config-for name)))))
                             to-create)]
        ;; Create once and block on the result.  (Calling createTopics twice
        ;; would race the second call against "already exists".)
        (.get (.all (.createTopics admin-client new-topics))
              30 java.util.concurrent.TimeUnit/SECONDS)))))

;; ---------------------------------------------------------------------------
;; Schema registration
;; ---------------------------------------------------------------------------

(defn- discover-avsc-files
  "Discover all .avsc files on the classpath under avro/observability/v1/.
  Returns a map of topic-keyword → schema string."
  []
  (let [topics [:run-lifecycle :attempts :usage :errors :user-runs :rollups]
        result (java.util.HashMap.)]
    (doseq [topic topics]
      (let [filename (str "avro/observability/v1/" (publisher/schema-for-topic topic))
            resource (io/resource filename)]
        (when resource
          (let [content (slurp resource)]
            (.put result topic content)))))
    (into {} result)))

(defn register-all-schemas!
  "Register all .avsc files on the classpath with the Schema Registry.

  `registry` — a SchemaRegistry instance.
  Each .avsc file is registered under the subject `<topic>-value`.
  Returns a map of topic-keyword → schema-id (integer)."
  [registry]
  (let [schemas (discover-avsc-files)
        result (java.util.HashMap.)]
    (doseq [[topic schema-str] schemas]
      (let [subject (str (name topic) "-value")
            schema-id (io-protocol/register-schema! registry subject schema-str)]
        (.put result topic schema-id)))
    (into {} result)))
