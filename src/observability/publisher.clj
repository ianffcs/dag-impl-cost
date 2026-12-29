(ns observability.publisher
  "OBS-04: Typed Avro mapping from outbox lines and KafkaAvroSerializer publisher.

  - load-avro-schema: loads .avsc from classpath, cached
  - schema-for-topic: maps topic keyword to .avsc filename
  - map-outbox-line-to-generic-record: Clojure map → Avro GenericRecord
  - kafka-publisher: factory returning EventPublisher + AutoCloseable"
  (:require [clojure.java.io :as io]
            [observability.fact-interpretation :as interpretation
             :refer [payload-field] :rename {payload-field pget}]
            [observability.io :as obs-io])
  (:import [org.apache.avro Schema]
           [org.apache.avro.generic GenericData$Record]
           [org.apache.kafka.clients.producer KafkaProducer ProducerRecord]
           [io.confluent.kafka.serializers KafkaAvroSerializer]
           [org.apache.kafka.common.serialization StringSerializer]
           [java.util Properties]))

;; ---------------------------------------------------------------------------
;; Schema loading
;; ---------------------------------------------------------------------------

(def ^:private schema-cache
  "Memoized cache of loaded Avro schemas by topic keyword."
  (atom {}))

(defn schema-for-topic
  "Map topic keyword to .avsc filename stem."
  [topic]
  (case topic
    :run-lifecycle "run-lifecycle.avsc"
    :attempts      "attempt.avsc"
    :usage         "usage.avsc"
    :errors        "error.avsc"
    :user-runs     "user-run.avsc"
    :rollups       "rollup.avsc"
    (throw (ex-info (str "Unknown topic: " topic) {:topic topic}))))

(defn load-avro-schema
  "Load an .avsc file from the classpath and return the parsed Schema object.

  Caches loaded schemas in schema-cache for reuse."
  [topic]
  (or (get @schema-cache topic)
      (let [filename (str "avro/observability/v1/" (schema-for-topic topic))
            resource (io/resource filename)]
        (when-not resource
          (throw (ex-info (str "Avro schema not found: " filename)
                          {:topic topic :filename filename})))
        (let [schema (Schema/parse (io/file resource))]
          (swap! schema-cache assoc topic schema)
          schema))))

;; ---------------------------------------------------------------------------
;; Common field mapping
;; ---------------------------------------------------------------------------

(defn- set-common-fields!
  "Set the 8 common envelope fields on a GenericRecord from an outbox line map."
  [^GenericData$Record record line]
  (doto record
    (.put "schema_version" (int (:schema-version line)))
    (.put "event_id" (str (:event-id line)))
    (.put "fact_key" (:fact-key line))
    (.put "event_type" (:event-type line))
    (.put "run_id" (when (and (:run-id line) (not= :unknown (:run-id line)))
                     (str (:run-id line))))
    (.put "user_id" (when (and (:user-id line) (not= :unknown (:user-id line)))
                      (:user-id line)))
    (.put "occurred_at" (let [oa (:occurred-at line)]
                          (if (instance? java.util.Date oa)
                            (.toString (.toInstant ^java.util.Date oa))
                            (str oa))))
    (.put "sequence_number" (long (:sequence-number line)))))

;; ---------------------------------------------------------------------------
;; Typed payload mapping per topic
;; ---------------------------------------------------------------------------

(defn- ^:private string-map
  "Normalize a nested payload map to Avro `map<string, null|string>`.

  The decoded outbox payload keeps nested JSON keys as keywords
  (`{:attempt_id \"att2\"}`); passing that map straight to Avro writes the
  key as the string \":attempt_id\", which silently drops pointers such as
  `usage.pricing[attempt_id]`. Keys become their `name`, non-nil values
  become strings."
  [m]
  (when (map? m)
    (into {}
          (map (fn [[k v]]
                 [(if (keyword? k) (name k) (str k))
                  (cond (nil? v) nil
                        (string? v) v
                        :else (str v))]))
          m)))

(defn- ^:private map-usage-payload!
  "Map usage-specific fields from payload to GenericRecord."
  [^GenericData$Record record payload]
  (doto record
    (.put "node_id" (pget payload "node_id"))
    (.put "stage" (pget payload "stage"))
    (.put "model" (pget payload "model"))
    (.put "input_tokens" (when-let [v (pget payload "input_tokens")]
                           (long v)))
    (.put "output_tokens" (when-let [v (pget payload "output_tokens")]
                            (long v)))
    (.put "duration_seconds" (when-let [v (pget payload "duration_seconds")]
                               (double v)))
    (.put "wall_seconds" (when-let [v (pget payload "wall_seconds")]
                            (double v)))
    (.put "estimated_cost_usd" (when-let [v (pget payload "estimated_cost_usd")]
                                 (double v)))
    (.put "actual_cost_usd" (when-let [v (pget payload "actual_cost_usd")]
                              (double v)))
    (.put "status" (pget payload "status"))
    (.put "pricing" (string-map (pget payload "pricing")))))

(defn- ^:private map-run-lifecycle-payload!
  "Map run-lifecycle-specific fields from payload to GenericRecord."
  [^GenericData$Record record payload event-type]
  (doto record
    (.put "status" (interpretation/lifecycle-status event-type payload))
    (.put "attributes" (string-map (pget payload "attributes")))))

(defn- ^:private map-attempt-payload!
  "Map attempt-specific fields from payload and event-type to GenericRecord.

  Derives attempt_type, revision, and status from the event-type and payload
  (Python sends flat payloads without these derived fields). All remaining
  scalar payload fields go into the attributes map as strings."
  [^GenericData$Record record payload event-type]
  (let [attributes (interpretation/attempt-attributes payload)]
    (doto record
      (.put "attempt_type" (interpretation/attempt-type event-type))
      (.put "revision" (interpretation/attempt-revision event-type payload))
      (.put "node_id" (pget payload "node_id"))
      (.put "status" (interpretation/attempt-status event-type payload))
      (.put "attributes" (when (seq attributes) attributes)))))

(defn- ^:private map-error-payload!
  "Map error-specific fields from payload to GenericRecord."
  [^GenericData$Record record payload]
  (doto record
    (.put "error_type" (pget payload "error_type"))
    (.put "error_message" (pget payload "error_message"))
    (.put "source_event_type" (pget payload "source_event_type"))))

(defn- ^:private map-user-run-payload!
  "Map user-run-specific fields from payload to GenericRecord."
  [^GenericData$Record record payload]
  (doto record
    (.put "request_id" (pget payload "request_id"))
    (.put "status" (pget payload "status"))))

(defn- ^:private normalize-metrics-map
  "Normalize a decoded metrics map for the Avro map<string, double> field.

  The outbox JSON is decoded with :key-fn keyword, which keywordizes nested
  keys too, so the metrics map arrives with keyword keys (:gross_spend_usd).
  The Avro schema requires string keys and double values, so coerce both.
  Returns nil when the payload has no metrics map."
  [metrics]
  (when metrics
    (into {}
          (map (fn [[k v]]
                 [(name k) (double v)]))
          metrics)))

(defn- ^:private map-rollup-payload!
  "Map rollup-specific fields from payload to GenericRecord."
  [^GenericData$Record record payload]
  (doto record
    (.put "rollup_type" (pget payload "rollup_type"))
    (.put "period_start" (pget payload "period_start"))
    (.put "period_end" (pget payload "period_end"))
    (.put "metrics" (normalize-metrics-map (pget payload "metrics")))))

(def ^:private payload-mappers
  "Dispatch table: topic keyword → payload mapping function.

  Most mappers take (record payload). The :attempts and :run-lifecycle mappers
  take (record payload event-type) because they derive fields from the
  event-type string."
  {:usage         map-usage-payload!
   :run-lifecycle map-run-lifecycle-payload!
   :attempts      map-attempt-payload!
   :errors        map-error-payload!
   :user-runs     map-user-run-payload!
   :rollups       map-rollup-payload!})

;; ---------------------------------------------------------------------------
;; map-outbox-line-to-generic-record
;; ---------------------------------------------------------------------------

(defn map-outbox-line-to-generic-record
  "Map a validated outbox line (Clojure map with kebab-case keys) to an Avro GenericRecord.

  Uses the target Avro Schema to create the record, sets common envelope fields,
  then dispatches to the topic-specific payload mapper."
  [line ^Schema schema topic]
  (let [record (GenericData$Record. schema)]
    (set-common-fields! record line)
    (when-let [mapper (payload-mappers topic)]
      (if (#{:attempts :run-lifecycle} topic)
        (mapper record (:payload line) (:event-type line))
        (mapper record (:payload line))))
    record))

;; ---------------------------------------------------------------------------
;; kafka-publisher
;; ---------------------------------------------------------------------------

(defn kafka-publisher
  "Create a Kafka-based EventPublisher.

  Options:
  - :bootstrap-servers — Kafka bootstrap servers string
  - :schema-registry-url — Confluent Schema Registry URL

  Returns {:publisher <EventPublisher reify> :closeable <AutoCloseable> :state <atom>}.

  The publisher uses:
  - acks=all, enable.idempotence=true for reliable delivery
  - StringSerializer for keys
  - KafkaAvroSerializer for values with auto.register.schemas=false
  - use.latest.version=true (schemas registered explicitly by system integration)

  publish! looks up the Avro schema for the topic, maps the event to a
  GenericRecord, sends with ProducerRecord (topic, key=run_id, value=GenericRecord),
  blocks on .get(). Returns RecordMetadata on success, throws on failure."
  [{:keys [bootstrap-servers schema-registry-url]}]
  (let [props (doto (Properties.)
                (.put "bootstrap.servers" bootstrap-servers)
                (.put "acks" "all")
                (.put "enable.idempotence" "true")
                (.put "key.serializer" StringSerializer)
                (.put "value.serializer" KafkaAvroSerializer)
                (.put "schema.registry.url" schema-registry-url)
                (.put "auto.register.schemas" "false")
                (.put "use.latest.version" "true"))
        producer (KafkaProducer. props)
        state (atom {:producer producer})]
    {:publisher
     (reify observability.io/EventPublisher
       (publish! [_ topic event]
         (let [schema (load-avro-schema topic)
               record (map-outbox-line-to-generic-record event schema topic)
               topic-str (name topic)
               key (when-let [rid (:run-id event)]
                     (if (= :unknown rid) nil (str rid)))
               producer-record (ProducerRecord. topic-str key record)
               metadata (.get (.send producer producer-record))]
           metadata)))
     :closeable
     (reify java.lang.AutoCloseable
       (close [_]
         (.close producer)))
     :state state}))
