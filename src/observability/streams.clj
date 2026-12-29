(ns observability.streams
  "OBS-05/OBS-08: Pure Kafka Streams rollup topology builder.

  Builds a Topology that consumes attempt, usage, and run-lifecycle topics
  and produces node, run, and user-hourly rollups to the rollups topic.

  Key design decisions:
  - Pure topology builder with no I/O — testable via TopologyTestDriver.
  - No suppression on user-hourly windows so consumers see progress.
  - All values flowing through repartition topics are GenericRecords
    (Avro-compatible).

  OBS-08 per-attempt reactive accounting:
  - The domain rules (accepted-head selection, per-attempt attribution,
    legacy missing-pointer fallback, hour bucketing) live in the pure
    `observability.accounting` namespace. This namespace is the Kafka
    Streams/Avro Adapter: it converts Avro facts into normalized domain
    events, materializes the per-node state, and serializes the derived
    snapshots.
  - `usage.pricing[\"attempt_id\"]` is the PRIMARY pointer from a usage fact
    to its attempt. A usage with no pointer uses the documented legacy
    fallback (counts toward accepted iff the node has any accepted head).
  - The accepted contribution is recomputed whenever a disposition changes,
    not only when a usage record arrives. Each usage fact is stored as a
    contribution keyed by event_id and the aggregate is a reactive fold over
    the contribution store, so a disposition (acceptance/promotion/rejection/
    supersession) arriving AFTER its usage still recomputes the earlier
    contribution.
  - No clock or thread sleeps are used to force event order; correctness
    follows from state composition, not delivery order.
  - Dedup is by event_id: a replayed usage or attempt updates its stored
    contribution in place instead of adding a second one."
  (:require [clojure.string :as str]
            [observability.accounting :as accounting]
            [observability.fact-interpretation :as interpretation]
            [observability.publisher :as publisher]
            [observability.system :as system])
  (:import [org.apache.kafka.streams StreamsBuilder StreamsConfig KafkaStreams]
           [org.apache.kafka.streams.kstream
            Consumed Grouped Materialized Named Produced
            TimeWindows]
           [org.apache.kafka.streams.processor TimestampExtractor]
           [org.apache.kafka.streams.processor.api
            Processor ProcessorContext ProcessorSupplier Record]
           [org.apache.kafka.common.serialization Serdes]
           [io.confluent.kafka.streams.serdes.avro GenericAvroSerde]
           [org.apache.avro.generic GenericData$Record GenericRecord]
           [java.time Duration Instant ZonedDateTime]
           [java.time.format DateTimeFormatter]
           [java.util HashMap Map Properties]))

(declare rollup-state-apply-event
         rollup-state->metrics-record
         avro-state->domain
         avro-event->domain
         domain->avro-state
         zero-metrics-record)

;; ---------------------------------------------------------------------------
;; Timestamp extractor
;; ---------------------------------------------------------------------------

(defn occurred-at-timestamp-extractor
  "Return a TimestampExtractor that parses `occurred_at` from the Avro
  GenericRecord value as ISO-8601 and returns epoch millis.

  On parse failure, falls back to the record's built-in timestamp.
  Never throws."
  []
  (reify TimestampExtractor
    (extract [_ record _partition-time]
      (try
        (let [value (.value record)]
          (if (instance? GenericRecord value)
            (let [occurred-at (str (.get value "occurred_at"))]
              (if (and occurred-at (not= "null" occurred-at))
                (let [instant (ZonedDateTime/parse occurred-at DateTimeFormatter/ISO_OFFSET_DATE_TIME)]
                  (.toEpochMilli (.toInstant instant)))
                (.timestamp record)))
            (.timestamp record)))
        (catch Exception _
          (.timestamp record))))))

;; ---------------------------------------------------------------------------
;; Streams config helper
;; ---------------------------------------------------------------------------

(def rocksdb-available?
  "True when the RocksDB JNI library loads on this host.  rocksdbjni ships no
  FreeBSD binary, so persistent DSL stores cannot open there."
  (delay (try (org.rocksdb.RocksDB/loadLibrary) true
              (catch Throwable _ false))))

(defn- dsl-store
  "Resolve :streams/dsl-store (:rocksdb | :in-memory); default :rocksdb when
  the native library loads, else :in-memory."
  [config]
  (or (:streams/dsl-store config)
      (if @rocksdb-available? :rocksdb :in-memory)))

(defn streams-config
  "Build KafkaStreams Properties from a config map.

  Config keys:
  - :kafka/bootstrap-servers
  - :streams/application-id
  - :schema-registry/url
  - :streams/state-dir — optional; when present, sets state.dir so a
    scenario can isolate its Streams state.  Defaults to the Kafka Streams
    default (/tmp/kafka-streams) when absent, preserving existing behavior.
  - :streams/dsl-store — optional :rocksdb or :in-memory.  Defaults to
    :rocksdb, or :in-memory where RocksDB's native library is unavailable
    (FreeBSD).  In-memory stores are rebuilt from their changelog topics.

  Returns java.util.Properties suitable for KafkaStreams constructor."
  [config]
  (let [props (Properties.)]
    (.put props StreamsConfig/BOOTSTRAP_SERVERS_CONFIG
          (:kafka/bootstrap-servers config))
    (.put props StreamsConfig/APPLICATION_ID_CONFIG
          (:streams/application-id config))
    (.put props StreamsConfig/PROCESSING_GUARANTEE_CONFIG
          StreamsConfig/EXACTLY_ONCE_V2)
    (.put props StreamsConfig/DEFAULT_KEY_SERDE_CLASS_CONFIG
          (.getName (class (Serdes/String))))
    (.put props StreamsConfig/DEFAULT_VALUE_SERDE_CLASS_CONFIG
          (.getName GenericAvroSerde))
    (.put props "schema.registry.url"
          (:schema-registry/url config))
    (when-let [state-dir (:streams/state-dir config)]
      (.put props StreamsConfig/STATE_DIR_CONFIG state-dir))
    (when (= :in-memory (dsl-store config))
      (.put props StreamsConfig/DSL_STORE_SUPPLIERS_CLASS_CONFIG
            (.getName org.apache.kafka.streams.state.BuiltInDslStoreSuppliers$InMemoryDslStoreSuppliers)))
    props))

;; ---------------------------------------------------------------------------
;; Serde helpers
;; ---------------------------------------------------------------------------

(defn- avro-serde
  "Create a GenericAvroSerde configured for the given schema registry URL.
  For tests, use 'mock://obs05-test' as the URL."
  [schema-registry-url]
  (let [serde (GenericAvroSerde.)
        config (doto (Properties.)
                 (.put "schema.registry.url" schema-registry-url)
                 (.put "auto.register.schemas" "true"))]
    (.configure serde config false)
    serde))

(defn- string-serde
  "Return the String Serde."
  []
  (Serdes/String))

;; ---------------------------------------------------------------------------
;; Record helpers
;; ---------------------------------------------------------------------------

(defn- record->double
  "Read a nullable double field from a GenericRecord, returning nil when absent."
  [^GenericRecord record field-name]
  (let [v (.get record field-name)]
    (when v
      (if (number? v) (double v) (Double/parseDouble (str v))))))

(defn- record->long
  "Read a nullable long field from a GenericRecord, returning nil when absent."
  [^GenericRecord record field-name]
  (let [v (.get record field-name)]
    (when v
      (if (number? v) (long v) (Long/parseLong (str v))))))

(defn- record->string
  "Read a nullable string field from a GenericRecord, returning nil when absent."
  [^GenericRecord record field-name]
  (let [v (.get record field-name)]
    (when v (str v))))

(defn- parse-iso-instant
  "Parse an ISO-8601 string to epoch millis. Returns nil on failure."
  [s]
  (try
    (when s
      (.toEpochMilli (.toInstant (ZonedDateTime/parse s DateTimeFormatter/ISO_OFFSET_DATE_TIME))))
    (catch Exception _ nil)))

;; ---------------------------------------------------------------------------
;; Metrics GenericRecord (Avro-compatible accumulator)
;; ---------------------------------------------------------------------------

(def ^:private metrics-schema
  "Inline Avro schema for rollup metrics accumulator.
  Used so the aggregation state store can serialize values via GenericAvroSerde."
  (org.apache.avro.Schema/parse
   (str "{"
        "\"type\":\"record\","
        "\"name\":\"RollupMetrics\","
        "\"namespace\":\"observability.v1\","
        "\"fields\":["
        "{\"name\":\"gross_spend_usd\",\"type\":\"double\"},"
        "{\"name\":\"accepted_spend_usd\",\"type\":\"double\"},"
        "{\"name\":\"estimated_spend_usd\",\"type\":\"double\"},"
        "{\"name\":\"actual_spend_usd\",\"type\":\"double\"},"
        "{\"name\":\"execution_seconds\",\"type\":\"double\"},"
        "{\"name\":\"wall_seconds\",\"type\":\"double\"}"
        "]}")))

(def ^:private contribution-costs-schema
  "Inline Avro schema for the cost fields of a single usage contribution.

  One contribution per usage fact (keyed by event_id inside the rollup
  state's contributions map). Holds the PRIMARY attempt pointer
  (`attempt_id`) plus the original UTC hour bucket of the usage fact, so a
  late disposition can update the original usage hour without moving the
  whole node's cost."
  (org.apache.avro.Schema/parse
   (str "{"
        "\"type\":\"record\","
        "\"name\":\"UsageContributionCosts\","
        "\"namespace\":\"observability.v1\","
        "\"fields\":["
        "{\"name\":\"attempt_id\",\"type\":[\"null\",\"string\"],\"default\":null},"
        "{\"name\":\"hour\",\"type\":[\"null\",\"string\"],\"default\":null},"
        "{\"name\":\"gross_spend_usd\",\"type\":\"double\"},"
        "{\"name\":\"estimated_spend_usd\",\"type\":\"double\"},"
        "{\"name\":\"actual_spend_usd\",\"type\":\"double\"},"
        "{\"name\":\"execution_seconds\",\"type\":\"double\"},"
        "{\"name\":\"wall_seconds\",\"type\":\"double\"}"
        "]}")))

(def ^:private attempt-disposition-schema
  "Inline Avro schema for one attempt disposition EVENT inside the node
  state's `dispositions` map (keyed by event_id). The full ordered history is
  retained (not merely the latest per attempt), so a later revocation cannot
  resurrect a superseded accepted head."
  (org.apache.avro.Schema/parse
   (str "{"
        "\"type\":\"record\","
        "\"name\":\"AttemptDisposition\","
        "\"namespace\":\"observability.v1\","
        "\"fields\":["
        "{\"name\":\"attempt_id\",\"type\":[\"null\",\"string\"],\"default\":null},"
        "{\"name\":\"status\",\"type\":[\"null\",\"string\"],\"default\":null},"
        "{\"name\":\"revision\",\"type\":[\"null\",\"string\"],\"default\":null},"
        "{\"name\":\"occurred_at\",\"type\":[\"null\",\"long\"],\"default\":null},"
        "{\"name\":\"seq\",\"type\":\"long\",\"default\":0}"
        "]}")))

(def ^:private rollup-state-schema
  "Inline Avro schema for the per-node rollup state.

  The state holds EVERY usage contribution for the node (keyed by event_id),
  EVERY attempt disposition EVENT (keyed by event_id — the full ordered
  history), the CURRENT accepted head (`accepted_head`), and the node's
  `user_id`.

  The rollup metrics are a pure fold over this state, so a disposition
  change recomputes the accepted total from the stored contributions —
  arrival order of usage vs. disposition does not matter. Replayed usage
  updates its contribution in place (dedup by event_id). Each contribution
  carries its PRIMARY attempt pointer (`usage.pricing[attempt_id]`) and its
  original UTC hour bucket.

  The run and user rollups are derived by re-keying this per-node state
  (to run_id and user_id respectively) and folding, so a rejected
  speculation on one node never zeroes another node's accepted spend."
  (org.apache.avro.Schema/parse
   (str "{"
        "\"type\":\"record\","
        "\"name\":\"RollupState\","
        "\"namespace\":\"observability.v1\","
        "\"fields\":["
        "{\"name\":\"accepted_head\",\"type\":[\"null\",\"string\"],\"default\":null},"
        "{\"name\":\"user_id\",\"type\":[\"null\",\"string\"],\"default\":null},"
        "{\"name\":\"node_id\",\"type\":[\"null\",\"string\"],\"default\":null},"
        "{\"name\":\"contributions\",\"type\":"
        "{\"type\":\"map\","
        "\"values\":{\"type\":\"record\",\"name\":\"ContributionCosts\","
        "\"namespace\":\"observability.v1\",\"fields\":["
        "{\"name\":\"attempt_id\",\"type\":[\"null\",\"string\"],\"default\":null},"
        "{\"name\":\"hour\",\"type\":[\"null\",\"string\"],\"default\":null},"
        "{\"name\":\"gross_spend_usd\",\"type\":\"double\"},"
        "{\"name\":\"estimated_spend_usd\",\"type\":\"double\"},"
        "{\"name\":\"actual_spend_usd\",\"type\":\"double\"},"
        "{\"name\":\"execution_seconds\",\"type\":\"double\"},"
        "{\"name\":\"wall_seconds\",\"type\":\"double\"}"
        "]}}},"
        "{\"name\":\"dispositions\",\"type\":"
        "{\"type\":\"map\","
        "\"values\":{\"type\":\"record\",\"name\":\"AttemptDisposition\","
        "\"namespace\":\"observability.v1\",\"fields\":["
        "{\"name\":\"attempt_id\",\"type\":[\"null\",\"string\"],\"default\":null},"
        "{\"name\":\"status\",\"type\":[\"null\",\"string\"],\"default\":null},"
        "{\"name\":\"revision\",\"type\":[\"null\",\"string\"],\"default\":null},"
        "{\"name\":\"occurred_at\",\"type\":[\"null\",\"long\"],\"default\":null},"
        "{\"name\":\"seq\",\"type\":\"long\",\"default\":0}"
        "]}}}"
        "]}")))

(def ^:private rollup-event-schema
  "Inline Avro schema for a rollup-state input event.

  A single serializable envelope for the two things that feed a node's
  rollup state: a usage contribution (`kind` = \"usage\") or a disposition
  change (`kind` = \"disposition\"). Using one Avro record means the merged
  stream can be repartitioned with the Avro serde (no vector/map values)."
  (org.apache.avro.Schema/parse
   (str "{"
        "\"type\":\"record\","
        "\"name\":\"RollupEvent\","
        "\"namespace\":\"observability.v1\","
        "\"fields\":["
        "{\"name\":\"kind\",\"type\":\"string\"},"
        "{\"name\":\"attempt_id\",\"type\":[\"null\",\"string\"],\"default\":null},"
        "{\"name\":\"status\",\"type\":[\"null\",\"string\"],\"default\":null},"
        "{\"name\":\"revision\",\"type\":[\"null\",\"string\"],\"default\":null},"
        "{\"name\":\"event_id\",\"type\":[\"null\",\"string\"],\"default\":null},"
        "{\"name\":\"user_id\",\"type\":[\"null\",\"string\"],\"default\":null},"
        "{\"name\":\"node_id\",\"type\":[\"null\",\"string\"],\"default\":null},"
        "{\"name\":\"run_id\",\"type\":[\"null\",\"string\"],\"default\":null},"
        "{\"name\":\"occurred_at_ms\",\"type\":[\"null\",\"long\"],\"default\":null},"
        "{\"name\":\"seq\",\"type\":\"long\",\"default\":0},"
        "{\"name\":\"gross_spend_usd\",\"type\":\"double\",\"default\":0.0},"
        "{\"name\":\"estimated_spend_usd\",\"type\":\"double\",\"default\":0.0},"
        "{\"name\":\"actual_spend_usd\",\"type\":\"double\",\"default\":0.0},"
        "{\"name\":\"execution_seconds\",\"type\":\"double\",\"default\":0.0},"
        "{\"name\":\"wall_seconds\",\"type\":\"double\",\"default\":0.0}"
        "]}")))

(defn- usage->rollup-event
  "Build a `:usage` rollup event from a usage record.

  `attempt_id` is read from `usage.pricing[\"attempt_id\"]` — the PRIMARY
  pointer from a usage fact to its attempt — else from an adaptive event type
  (`interpretation/usage-attempt-id`). When both are absent, the contribution
  is pointer-less and the legacy fallback applies at fold time."
  [^GenericRecord usage-val]
  (let [cost (or (record->double usage-val "actual_cost_usd")
                 (record->double usage-val "estimated_cost_usd")
                 0.0)
        pricing ^Map (.get usage-val "pricing")
        pointer (when pricing
                  (or (.get pricing "attempt_id")
                      (.get pricing (org.apache.avro.util.Utf8. "attempt_id"))))
        attempt-id (interpretation/usage-attempt-id
                    (record->string usage-val "event_type") (record->string usage-val "node_id")
                    (record->string usage-val "stage") pointer)
        record (GenericData$Record. rollup-event-schema)]
    (.put record "kind" "usage")
    (.put record "attempt_id" attempt-id)
    (.put record "status" nil)
    (.put record "revision" nil)
    (.put record "event_id" (record->string usage-val "event_id"))
    (.put record "user_id" (record->string usage-val "user_id"))
    (.put record "node_id" (record->string usage-val "node_id"))
    (.put record "run_id" (record->string usage-val "run_id"))
    (.put record "occurred_at_ms"
          (parse-iso-instant (record->string usage-val "occurred_at")))
    (.put record "seq" (long (or (record->long usage-val "sequence_number") 0)))
    (.put record "gross_spend_usd" (double cost))
    (.put record "estimated_spend_usd"
          (double (or (record->double usage-val "estimated_cost_usd") 0.0)))
    (.put record "actual_spend_usd"
          (double (or (record->double usage-val "actual_cost_usd") 0.0)))
    (.put record "execution_seconds"
          (double (or (record->double usage-val "duration_seconds") 0.0)))
    (.put record "wall_seconds"
          (double (or (record->double usage-val "wall_seconds") 0.0)))
    record))

(defn- attempt->rollup-event
  "Build a `:disposition` rollup event from an attempt record.

  The attempt identity is `attributes[\"attempt_id\"]` when present, falling
  back to the record's `event_id` so a disposition always has a stable key."
  [^GenericRecord attempt-val]
  (let [attributes ^Map (.get attempt-val "attributes")
        attempt-id (or (when attributes
                         (let [v (or (.get attributes "attempt_id")
                                     (.get attributes (org.apache.avro.util.Utf8. "attempt_id")))]
                           (when v (str v))))
                       (record->string attempt-val "event_id"))
        record (GenericData$Record. rollup-event-schema)]
    (.put record "kind" "disposition")
    (.put record "attempt_id" attempt-id)
    (.put record "status" (record->string attempt-val "status"))
    (.put record "revision" (record->string attempt-val "revision"))
    (.put record "event_id" (record->string attempt-val "event_id"))
    (.put record "user_id" (record->string attempt-val "user_id"))
    (.put record "node_id" (record->string attempt-val "node_id"))
    (.put record "run_id" (record->string attempt-val "run_id"))
    (.put record "occurred_at_ms"
          (parse-iso-instant (record->string attempt-val "occurred_at")))
    (.put record "seq" (long (or (record->long attempt-val "sequence_number") 0)))
    (.put record "gross_spend_usd" 0.0)
    (.put record "estimated_spend_usd" 0.0)
    (.put record "actual_spend_usd" 0.0)
    (.put record "execution_seconds" 0.0)
    (.put record "wall_seconds" 0.0)
    record))

(defn- rollup-state-apply-event
  "Apply one rollup event to a rollup-state, returning a NEW state.

  The domain rules live in `observability.accounting`: this Adapter converts
  the Avro state and event into the pure domain model, delegates to
  `accounting/apply-event`, and converts the result back to Avro. The node's
  user/node identity travels inside the domain state (stamped by usage
  facts), so no identity is patched after the domain call."
  [^GenericRecord state ^GenericRecord event]
  (domain->avro-state
   (accounting/apply-event (avro-state->domain state)
                           (avro-event->domain event))))

(defn- zero-metrics-record
  "Return a GenericRecord with all metrics zeroed."
  []
  (let [record (GenericData$Record. metrics-schema)]
    (.put record "gross_spend_usd" 0.0)
    (.put record "accepted_spend_usd" 0.0)
    (.put record "estimated_spend_usd" 0.0)
    (.put record "actual_spend_usd" 0.0)
    (.put record "execution_seconds" 0.0)
    (.put record "wall_seconds" 0.0)
    record))

(defn- zero-rollup-state
  "Return an empty rollup-state GenericRecord (no contributions, no
  dispositions, no accepted head)."
  []
  (let [record (GenericData$Record. rollup-state-schema)]
    (.put record "accepted_head" nil)
    (.put record "user_id" nil)
    (.put record "node_id" nil)
    (.put record "contributions" (HashMap.))
    (.put record "dispositions" (HashMap.))
    record))

(defn- normalize-map-keys
  "Copy an Avro map, normalizing its keys to String.

  Avro map keys deserialize as org.apache.avro.util.Utf8, which is not `=`
  to a same-content String — mixing them would create duplicate entries."
  [^Map m]
  (let [out (HashMap.)]
    (doseq [[k v] m]
      (.put out (str k) v))
    out))

(defn- avro-event->domain
  "Convert a `RollupEvent` Avro record into a normalized accounting domain
  event (a plain Clojure map) for `observability.accounting`."
  [^GenericRecord event]
  (let [kind (record->string event "kind")]
    (case kind
      "usage"
      {:kind "usage"
       :event-id (record->string event "event_id")
       :attempt-id (record->string event "attempt_id")
       :node-id (record->string event "node_id")
       :run-id (record->string event "run_id")
       :user-id (record->string event "user_id")
       :gross (.get event "gross_spend_usd")
       :estimated (.get event "estimated_spend_usd")
       :actual (.get event "actual_spend_usd")
       :execution (.get event "execution_seconds")
       :wall (.get event "wall_seconds")
       :occurred-at (.get event "occurred_at_ms")}
      "disposition"
      {:kind "attempt"
       :event-id (record->string event "event_id")
       :attempt-id (record->string event "attempt_id")
       :node-id (record->string event "node_id")
       :run-id (record->string event "run_id")
       :status (record->string event "status")
       :revision (record->string event "revision")
       :occurred-at (.get event "occurred_at_ms")
       :seq (or (.get event "seq") 0)}
      nil)))

(defn- avro-state->domain
  "Convert a `RollupState` Avro record into a normalized accounting domain
  state (a plain Clojure map) for `observability.accounting`."
  [^GenericRecord state]
  (let [contributions (into {}
                            (map (fn [[k ^GenericRecord v]]
                                   [(str k)
                                    {:event-id (str k)
                                     :attempt-id (record->string v "attempt_id")
                                     :gross (.get v "gross_spend_usd")
                                     :estimated (.get v "estimated_spend_usd")
                                     :actual (.get v "actual_spend_usd")
                                     :execution (.get v "execution_seconds")
                                     :wall (.get v "wall_seconds")
                                     :occurred-at nil
                                     :hour (record->string v "hour")}]))
                            ^Map (.get state "contributions"))
        dispositions (into {}
                           (map (fn [[k ^GenericRecord v]]
                                  [(str k)
                                   {:event-id (str k)
                                    :attempt-id (record->string v "attempt_id")
                                    :status (record->string v "status")
                                    :revision (record->string v "revision")
                                    :occurred-at (.get v "occurred_at")
                                    :seq (or (.get v "seq") 0)}]))
                           ^Map (.get state "dispositions"))]
    {:contributions contributions
     :dispositions dispositions
     :lifecycle {}
     :user-id (record->string state "user_id")
     :node-id (record->string state "node_id")}))

(defn- domain->avro-state
  "Convert a normalized accounting domain state back into a `RollupState`
  Avro record, preserving the node's `user_id`/`node_id` identity."
  [domain-state]
  (let [contributions (HashMap.)
        dispositions (HashMap.)
        _ (doseq [[event-id c] (:contributions domain-state)]
            (let [entry (GenericData$Record. contribution-costs-schema)]
              (.put entry "attempt_id" (:attempt-id c))
              (.put entry "hour" (:hour c))
              (.put entry "gross_spend_usd" (double (:gross c)))
              (.put entry "estimated_spend_usd" (double (:estimated c)))
              (.put entry "actual_spend_usd" (double (:actual c)))
              (.put entry "execution_seconds" (double (:execution c)))
              (.put entry "wall_seconds" (double (:wall c)))
              (.put contributions (str event-id) entry)))
        _ (doseq [[event-id d] (:dispositions domain-state)]
            (let [entry (GenericData$Record. attempt-disposition-schema)]
              (.put entry "attempt_id" (:attempt-id d))
              (.put entry "status" (:status d))
              (.put entry "revision" (:revision d))
              (.put entry "occurred_at" (:occurred-at d))
              (.put entry "seq" (long (or (:seq d) 0)))
              (.put dispositions (str event-id) entry)))
        record (GenericData$Record. rollup-state-schema)]
    (.put record "accepted_head" (:accepted-head domain-state))
    (.put record "user_id" (:user-id domain-state))
    (.put record "node_id" (:node-id domain-state))
    (.put record "contributions" contributions)
    (.put record "dispositions" dispositions)
    record))

(defn- rollup-state->metrics-record
  "Fold a rollup-state into a metrics GenericRecord by delegating to
  `accounting/node-metrics`."
  [^GenericRecord state]
  (let [m (accounting/node-metrics (avro-state->domain state))
        acc (zero-metrics-record)]
    (.put acc "gross_spend_usd" (double (:gross m)))
    (.put acc "accepted_spend_usd" (double (:accepted m)))
    (.put acc "estimated_spend_usd" (double (:estimated m)))
    (.put acc "actual_spend_usd" (double (:actual m)))
    (.put acc "execution_seconds" (double (:execution m)))
    (.put acc "wall_seconds" (double (:wall m)))
    acc))

(defn- metrics-record->map
  "Convert a metrics GenericRecord to a java.util.HashMap suitable for the rollup Avro schema."
  [^GenericData$Record metrics-rec]
  (doto (HashMap.)
    (.put "gross_spend_usd" (.get metrics-rec "gross_spend_usd"))
    (.put "accepted_spend_usd" (.get metrics-rec "accepted_spend_usd"))
    (.put "estimated_spend_usd" (.get metrics-rec "estimated_spend_usd"))
    (.put "actual_spend_usd" (.get metrics-rec "actual_spend_usd"))
    (.put "execution_seconds" (.get metrics-rec "execution_seconds"))
    (.put "wall_seconds" (.get metrics-rec "wall_seconds"))))


(def ^:private run-rollup-state-schema
  "Inline Avro schema for a run's rollup state, keyed by run_id.

  Holds the LATEST metrics per contributing node (so re-emission replaces
  instead of double-counting) plus the run lifecycle timestamps, so the run
  wall-clock can follow the lifecycle when present."
  (org.apache.avro.Schema/parse
   (str "{"
        "\"type\":\"record\","
        "\"name\":\"RunRollupState\","
        "\"namespace\":\"observability.v1\","
        "\"fields\":["
        "{\"name\":\"started_at\",\"type\":[\"null\",\"long\"],\"default\":null},"
        "{\"name\":\"completed_at\",\"type\":[\"null\",\"long\"],\"default\":null},"
        "{\"name\":\"nodes\",\"type\":"
        "{\"type\":\"map\","
        "\"values\":{\"type\":\"record\",\"name\":\"RunNodeMetrics\","
        "\"namespace\":\"observability.v1\",\"fields\":["
        "{\"name\":\"gross_spend_usd\",\"type\":\"double\"},"
        "{\"name\":\"accepted_spend_usd\",\"type\":\"double\"},"
        "{\"name\":\"estimated_spend_usd\",\"type\":\"double\"},"
        "{\"name\":\"actual_spend_usd\",\"type\":\"double\"},"
        "{\"name\":\"execution_seconds\",\"type\":\"double\"},"
        "{\"name\":\"wall_seconds\",\"type\":\"double\"}"
        "]}}}"
        "]}")))

(defn- zero-run-rollup-state
  "Return an empty run-rollup state."
  []
  (let [record (GenericData$Record. run-rollup-state-schema)]
    (.put record "started_at" nil)
    (.put record "completed_at" nil)
    (.put record "nodes" (HashMap.))
    record))


(def ^:private run-rollup-event-schema
  "Inline Avro schema for a run-rollup input event.

  A serializable envelope for the two things that feed a run's rollup state:
  a node's current metrics (`kind` = \"node\") or a run-lifecycle fact
  (`kind` = \"lifecycle\"). Using one Avro record means the merged stream can
  be repartitioned with the Avro serde (no KeyValue/vector values)."
  (org.apache.avro.Schema/parse
   (str "{"
        "\"type\":\"record\","
        "\"name\":\"RunRollupEvent\","
        "\"namespace\":\"observability.v1\","
        "\"fields\":["
        "{\"name\":\"kind\",\"type\":\"string\"},"
        "{\"name\":\"node_id\",\"type\":[\"null\",\"string\"],\"default\":null},"
        "{\"name\":\"status\",\"type\":[\"null\",\"string\"],\"default\":null},"
        "{\"name\":\"occurred_at_ms\",\"type\":[\"null\",\"long\"],\"default\":null},"
        "{\"name\":\"gross_spend_usd\",\"type\":\"double\",\"default\":0.0},"
        "{\"name\":\"accepted_spend_usd\",\"type\":\"double\",\"default\":0.0},"
        "{\"name\":\"estimated_spend_usd\",\"type\":\"double\",\"default\":0.0},"
        "{\"name\":\"actual_spend_usd\",\"type\":\"double\",\"default\":0.0},"
        "{\"name\":\"execution_seconds\",\"type\":\"double\",\"default\":0.0},"
        "{\"name\":\"wall_seconds\",\"type\":\"double\",\"default\":0.0}"
        "]}")))

(defn- node-state->run-rollup-event
  "Build a `:node` run-rollup event from a node state's metrics."
  [^GenericRecord state]
  (let [metrics (rollup-state->metrics-record state)
        record (GenericData$Record. run-rollup-event-schema)]
    (.put record "kind" "node")
    (.put record "node_id" (record->string state "node_id"))
    (.put record "status" nil)
    (.put record "occurred_at_ms" nil)
    (.put record "gross_spend_usd" (.get metrics "gross_spend_usd"))
    (.put record "accepted_spend_usd" (.get metrics "accepted_spend_usd"))
    (.put record "estimated_spend_usd" (.get metrics "estimated_spend_usd"))
    (.put record "actual_spend_usd" (.get metrics "actual_spend_usd"))
    (.put record "execution_seconds" (.get metrics "execution_seconds"))
    (.put record "wall_seconds" (.get metrics "wall_seconds"))
    record))

(defn- lifecycle->run-rollup-event
  "Build a `:lifecycle` run-rollup event from a run-lifecycle record."
  [^GenericRecord lifecycle-val]
  (let [record (GenericData$Record. run-rollup-event-schema)]
    (.put record "kind" "lifecycle")
    (.put record "node_id" nil)
    (.put record "status" (interpretation/run-phase (record->string lifecycle-val "event_type")
                                                    (record->string lifecycle-val "status")))
    (.put record "occurred_at_ms"
          (parse-iso-instant (record->string lifecycle-val "occurred_at")))
    (.put record "gross_spend_usd" 0.0)
    (.put record "accepted_spend_usd" 0.0)
    (.put record "estimated_spend_usd" 0.0)
    (.put record "actual_spend_usd" 0.0)
    (.put record "execution_seconds" 0.0)
    (.put record "wall_seconds" 0.0)
    record))

(defn- run-node-metrics-schema
  "Return the Avro schema for one node's metrics inside the run-rollup state."
  []
  (-> run-rollup-state-schema
      (.getField "nodes")
      (.schema)
      (.getValueType)))

(defn- run-rollup-state->domain
  "Convert a `RunRollupState` Avro record into the pure run accounting state
  (`:nodes` of per-node metric snapshots plus `:lifecycle`)."
  [^GenericRecord state]
  {:nodes (into {}
                (map (fn [[node-id ^GenericRecord m]]
                       [(str node-id)
                        {:gross (.get m "gross_spend_usd")
                         :accepted (.get m "accepted_spend_usd")
                         :estimated (.get m "estimated_spend_usd")
                         :actual (.get m "actual_spend_usd")
                         :execution (.get m "execution_seconds")
                         :wall (.get m "wall_seconds")}]))
                (normalize-map-keys ^Map (.get state "nodes")))
   :lifecycle {:started-at (.get state "started_at")
               :completed-at (.get state "completed_at")}})

(defn- domain->run-rollup-state
  "Convert the pure run accounting state back into a `RunRollupState` Avro
  record (same schema and field shapes as the stored state)."
  [run-state]
  (let [nodes (HashMap.)]
    (doseq [[node-id m] (:nodes run-state)]
      (let [entry (GenericData$Record. (run-node-metrics-schema))]
        (.put entry "gross_spend_usd" (double (:gross m)))
        (.put entry "accepted_spend_usd" (double (:accepted m)))
        (.put entry "estimated_spend_usd" (double (:estimated m)))
        (.put entry "actual_spend_usd" (double (:actual m)))
        (.put entry "execution_seconds" (double (:execution m)))
        (.put entry "wall_seconds" (double (:wall m)))
        (.put nodes (str node-id) entry)))
    (doto (GenericData$Record. run-rollup-state-schema)
      (.put "started_at" (get-in run-state [:lifecycle :started-at]))
      (.put "completed_at" (get-in run-state [:lifecycle :completed-at]))
      (.put "nodes" nodes))))

(defn- run-rollup-apply-event
  "Apply one run-rollup event to a run-rollup state, returning a NEW state.

  Lifecycle sequencing and node replacement rules live in
  `observability.accounting` (`apply-lifecycle`, `apply-run-node`); this
  Adapter only converts between the Avro state and the pure run state."
  [^GenericRecord state ^GenericRecord event]
  (domain->run-rollup-state
   (if (= "lifecycle" (record->string event "kind"))
     (accounting/apply-lifecycle (run-rollup-state->domain state)
                                 {:status (record->string event "status")
                                  :occurred-at (.get event "occurred_at_ms")})
     (accounting/apply-run-node (run-rollup-state->domain state)
                                (record->string event "node_id")
                                {:gross (.get event "gross_spend_usd")
                                 :accepted (.get event "accepted_spend_usd")
                                 :estimated (.get event "estimated_spend_usd")
                                 :actual (.get event "actual_spend_usd")
                                 :execution (.get event "execution_seconds")
                                 :wall (.get event "wall_seconds")}))))

(defn- run-rollup->metrics-record
  "Fold a run-rollup state into a metrics record by delegating to
  `accounting/run-metrics` (sums over nodes; lifecycle elapsed wall-clock
  when present, otherwise the max node wall)."
  [^GenericRecord state]
  (let [m (accounting/run-metrics (run-rollup-state->domain state))
        acc (zero-metrics-record)]
    (.put acc "gross_spend_usd" (double (:gross m)))
    (.put acc "accepted_spend_usd" (double (:accepted m)))
    (.put acc "estimated_spend_usd" (double (:estimated m)))
    (.put acc "actual_spend_usd" (double (:actual m)))
    (.put acc "execution_seconds" (double (:execution m)))
    (.put acc "wall_seconds" (double (:wall m)))
    acc))

(def ^:private hour-metrics-schema
  "Inline Avro schema for one hour bucket's metrics."
  (org.apache.avro.Schema/parse
   (str "{\"type\":\"record\",\"name\":\"HourMetrics\","
        "\"namespace\":\"observability.v1\",\"fields\":["
        "{\"name\":\"gross_spend_usd\",\"type\":\"double\"},"
        "{\"name\":\"accepted_spend_usd\",\"type\":\"double\"},"
        "{\"name\":\"estimated_spend_usd\",\"type\":\"double\"},"
        "{\"name\":\"actual_spend_usd\",\"type\":\"double\"},"
        "{\"name\":\"execution_seconds\",\"type\":\"double\"},"
        "{\"name\":\"wall_seconds\",\"type\":\"double\"}"
        "]}")))

(def ^:private node-hour-event-schema
  "Inline Avro schema for one node's metrics in ONE original usage hour.

  This is the Adapter's per-hour carrier: a node state is expanded into one
  `NodeHourEvent` per ORIGINAL usage hour, each forwarded with the timestamp
  of that hour's start. Windowing on this stream therefore buckets by the
  usage hour itself, so a late disposition updates the ORIGINAL hour's window
  instead of the arrival hour's."
  (org.apache.avro.Schema/parse
   (str "{\"type\":\"record\",\"name\":\"NodeHourEvent\","
        "\"namespace\":\"observability.v1\",\"fields\":["
        "{\"name\":\"node_id\",\"type\":\"string\"},"
        "{\"name\":\"hour\",\"type\":\"string\"},"
        "{\"name\":\"occurred_at_ms\",\"type\":\"long\"},"
        "{\"name\":\"metrics\",\"type\":"
        hour-metrics-schema
        "}]}")))

(defn- node-state->hour-events
  "Expand a node accounting state into a seq of `NodeHourEvent` records, one
  per ORIGINAL usage hour, delegating the hour bucketing and accepted
  attribution to `accounting/hour-metrics`.

  Each event carries the hour's start as `occurred_at_ms` so the caller can
  forward it with that timestamp — the window then IS the usage hour."
  [^GenericRecord node-state]
  (let [node-id (record->string node-state "node_id")
        hours (accounting/hour-metrics (avro-state->domain node-state))]
    (for [[hour m] hours
          :when (and node-id hour)]
      (let [record (GenericData$Record. node-hour-event-schema)
            metrics (GenericData$Record. hour-metrics-schema)]
        (.put metrics "gross_spend_usd" (double (or (:gross m) 0.0)))
        (.put metrics "accepted_spend_usd" (double (or (:accepted m) 0.0)))
        (.put metrics "estimated_spend_usd" (double (or (:estimated m) 0.0)))
        (.put metrics "actual_spend_usd" (double (or (:actual m) 0.0)))
        (.put metrics "execution_seconds" (double (or (:execution m) 0.0)))
        (.put metrics "wall_seconds" (double (or (:wall m) 0.0)))
        (.put record "node_id" node-id)
        (.put record "hour" (str hour))
        (.put record "occurred_at_ms"
              (long (or (accounting/parse-instant-ms (str hour)) 0)))
        (.put record "metrics" metrics)
        record))))

(def ^:private user-hour-accumulator-schema
  "Inline Avro schema for a user's hourly rollup accumulator.

  Holds the LATEST per-hour metrics for each contributing NODE (`nodes` keyed
  by node_id, each value a map of ORIGINAL-usage-hour → metrics). Keying by
  node means a node state's re-emission REPLACES its own hours instead of
  adding them again — the same anti-double-count discipline the run rollup
  uses. The per-node hour buckets are what let a late disposition update the
  ORIGINAL usage hour without moving the whole node's cost."
  (org.apache.avro.Schema/parse
   (str "{"
        "\"type\":\"record\","
        "\"name\":\"UserHourAccumulator\","
        "\"namespace\":\"observability.v1\","
        "\"fields\":["
        "{\"name\":\"nodes\",\"type\":"
        "{\"type\":\"map\","
        "\"values\":{\"type\":\"map\",\"values\":"
        hour-metrics-schema
        "}}}"
        "]}")))

(defn- zero-user-hour-accumulator
  "Return an empty user-hour accumulator."
  []
  (let [record (GenericData$Record. user-hour-accumulator-schema)]
    (.put record "nodes" (HashMap.))
    record))

(defn- user-hour-accumulate-node
  "Return a NEW user-hour accumulator with the node's LATEST hour metrics
  REPLACING its previous entry (keyed by node_id), from a `NodeHourEvent`.

  The event carries ONE original usage hour and its metrics, computed by
  `accounting/hour-metrics`. Because the windowed aggregation is fed
  per-hour events timestamped at their ORIGINAL hour, a window holds exactly
  one hour per node; REPLACEMENT (not addition) makes a node's re-emission
  idempotent — a late disposition overwrites the original hour's entry
  instead of double-counting gross."
  [^GenericRecord acc ^GenericRecord hour-event]
  (let [node-id (record->string hour-event "node_id")
        hour (record->string hour-event "hour")
        metrics (.get hour-event "metrics")
        nodes (normalize-map-keys ^Map (.get acc "nodes"))
        new-acc (GenericData$Record. user-hour-accumulator-schema)]
    (when (and node-id hour)
      (let [node-hours (normalize-map-keys ^Map (or (.get nodes node-id) (HashMap.)))]
        (.put node-hours (str hour) metrics)
        (.put nodes node-id node-hours)))
    (.put new-acc "nodes" nodes)
    new-acc))

(defn- user-hour-accumulator->hours
  "Convert a user-hour accumulator into a map of hour-string → metrics HashMap.

  The cross-node User-hour snapshot fold (sum once per original hour, wall is
  the maximum) lives in `observability.accounting/user-hour-metrics`; this
  Adapter only converts the Avro accumulator into per-node replacement hour
  maps and the folded snapshot back into HashMaps."
  [^GenericRecord acc]
  (let [nodes ^Map (.get acc "nodes")
        node-hours (into {}
                         (map (fn [[node-id node-hours-map]]
                                [(str node-id)
                                 (into {}
                                       (map (fn [[hour ^GenericRecord v]]
                                              [(str hour)
                                               {:gross (.get v "gross_spend_usd")
                                                :accepted (.get v "accepted_spend_usd")
                                                :estimated (.get v "estimated_spend_usd")
                                                :actual (.get v "actual_spend_usd")
                                                :execution (.get v "execution_seconds")
                                                :wall (.get v "wall_seconds")}]))
                                       (normalize-map-keys ^Map node-hours-map))]))
                         nodes)
        hours (accounting/user-hour-metrics node-hours)]
    (into {}
          (map (fn [[hour m]]
                 [(str hour)
                  (doto (HashMap.)
                    (.put "gross_spend_usd" (double (:gross m)))
                    (.put "accepted_spend_usd" (double (:accepted m)))
                    (.put "estimated_spend_usd" (double (:estimated m)))
                    (.put "actual_spend_usd" (double (:actual m)))
                    (.put "execution_seconds" (double (:execution m)))
                    (.put "wall_seconds" (double (:wall m))))]))
          hours)))

;; ---------------------------------------------------------------------------
;; Composite key helpers
;; ---------------------------------------------------------------------------

(defn- run-node-key
  "Build a composite key string for (run_id, node_id)."
  [run-id node-id]
  (str run-id "|" node-id))

;; ---------------------------------------------------------------------------
;; Rollup record builder
;; ---------------------------------------------------------------------------

(defn- build-rollup-record
  "Build a rollup GenericRecord from rollup-type, period bounds, metrics HashMap, and metadata.

  Every LOGICAL time is derived from the record's own event time, passed as
  `occurred-at` (an epoch-millis long from the source record's timestamp) —
  never from the wall clock. `event_id` is a deterministic digest of the
  record's identity (rollup type, run/user, period bounds) so a replayed or
  re-emitted rollup is idempotent instead of a fresh random id.

  Uses the rollup Avro schema loaded from the classpath."
  [rollup-type period-start period-end ^HashMap metrics run-id user-id occurred-at]
  (let [schema (publisher/load-avro-schema :rollups)
        record (GenericData$Record. schema)
        occurred-at-iso (if (and occurred-at (pos? (long occurred-at)))
                          (.toString (Instant/ofEpochMilli (long occurred-at)))
                          period-start)
        event-id (str (java.util.UUID/nameUUIDFromBytes
                       (.getBytes (str (name rollup-type) "|" (or run-id "") "|"
                                       (or user-id "") "|" period-start "|"
                                       period-end)
                                  java.nio.charset.StandardCharsets/UTF_8)))]
    (.put record "schema_version" (int 1))
    (.put record "event_id" event-id)
    (.put record "fact_key" (str (name rollup-type) "|" (or run-id "") "|" (or user-id "")))
    (.put record "event_type" (str "rollup:" (name rollup-type)))
    (.put record "run_id" (when run-id (str run-id)))
    (.put record "user_id" (when user-id (str user-id)))
    (.put record "occurred_at" occurred-at-iso)
    (.put record "sequence_number" (long 0))
    (.put record "rollup_type" (name rollup-type))
    (.put record "period_start" period-start)
    (.put record "period_end" period-end)
    (.put record "metrics" metrics)
    record))

;; ---------------------------------------------------------------------------
;; Topology builder
;; ---------------------------------------------------------------------------

(defn build-topology
  "Build a pure Kafka Streams Topology for attempt rollups.

  Config map carries:
  - :kafka/bootstrap-servers
  - :schema-registry/url
  - :streams/application-id
  - :streams/grace-period-ms (default 600000 = 10 min)
  - Topic name strings for source/sink topics

  Topology structure (OBS-08 per-attempt reactive accounting):

  1. Attempt source → dedup by event_id → re-key by (run_id|node_id) → map
     to a `:disposition` rollup event carrying the attempt identity
     (`attributes[attempt_id]`), status, revision, occurred_at and seq.

  2. Usage source → dedup by event_id → re-key by (run_id|node_id) → map to
     a `:usage` rollup event carrying the PRIMARY attempt pointer
     (`usage.pricing[attempt_id]`) and the original usage occurred_at.

  3. The two event streams are MERGED and aggregated into a per-node
     `node-rollup-store` (RollupState) holding every contribution keyed by
     event_id and every attempt's latest disposition keyed by attempt_id,
     plus the current accepted head. The accepted total is a pure fold over
     the stored contributions, so a disposition arriving AFTER its usage
     still recomputes the earlier contribution — arrival order does not
     matter.

  4. Node rollups fold each node's state into metrics.

  5. Run rollups re-key node states to run_id, merge with run-lifecycle
     events re-keyed to run_id, and aggregate into a `run-rollup-store`
     (RunRollupState) holding the latest metrics per node plus the lifecycle
     timestamps. Run wall-clock follows the lifecycle elapsed time when
     present.

  6. User-hourly rollups re-key node states to user_id, window by 1 hour
     with grace, and fold each contribution into its ORIGINAL usage hour
     bucket (so a late disposition updates the original hour).

  7. Publish all rollup types to the rollups topic.

  Key insight: the state is a pure function of the fact set, so no
  clock/thread sleeps are needed to force event order. Only GenericRecords
  flow through repartition topics.

  Internal topics created by repartition:
  - Attempt re-key (node): <app-id>-attempt-rekey-node-repartition
  - Usage re-key (node): <app-id>-usage-rekey-node-repartition
  - Run-lifecycle re-key: <app-id>-run-lifecycle-rekey-repartition
  - Node rollup changelog: <app-id>-node-rollup-store-changelog
  - Run rollup changelog: <app-id>-run-rollup-store-changelog
  - User-hourly rollup changelog: <app-id>-user-hourly-rollup-store-changelog"
  [config]
  (let [builder (StreamsBuilder.)
        ;; Config values
        schema-registry-url (:schema-registry/url config)
        grace-ms (or (:streams/grace-period-ms config) 600000)
        attempts-topic (:topics/attempts config "attempts")
        usage-topic (:topics/usage config "usage")
        run-lifecycle-topic (:topics/run-lifecycle config "run-lifecycle")
        rollups-topic (:topics/rollups config "rollups")

        ;; Serdes
        string-serde (string-serde)
        avro-serde (avro-serde schema-registry-url)

        ;; Consumed/Produced/Grouped with explicit Serdes
        ;; Source consumption applies the ACTUAL `occurred_at` timestamp
        ;; extractor so every logical time in the topology — window
        ;; assignment, grace enforcement, stream-time — is derived from the
        ;; records themselves, never from the wall clock. Without this the
        ;; user-hourly window would be bucketed by processing time.
        consumed-avro-event-time
        (-> (Consumed/with string-serde avro-serde)
            (.withTimestampExtractor (occurred-at-timestamp-extractor)))
        produced-avro (Produced/with string-serde avro-serde)
        grouped-str-avro (Grouped/with string-serde avro-serde)

    ;; -----------------------------------------------------------------------
    ;; 1. Attempt source → dedup by event_id → per-node disposition events
    ;; -----------------------------------------------------------------------
          attempts (.stream builder attempts-topic consumed-avro-event-time)

          ;; Dedup by event_id: group by event_id, reduce to record with
          ;; highest sequence_number (tie-break: latest occurred_at)
          attempts-deduped-stream
          (-> attempts
              (.selectKey (reify org.apache.kafka.streams.kstream.KeyValueMapper
                            (apply [_ _ value]
                              (record->string value "event_id"))))
              (.groupByKey (Grouped/with string-serde avro-serde))
              (.reduce
               (reify org.apache.kafka.streams.kstream.Reducer
                 (apply [_ agg new-val]
                   (let [agg-seq (or (record->long agg "sequence_number") 0)
                         new-seq (or (record->long new-val "sequence_number") 0)]
                     (cond
                       (> new-seq agg-seq) new-val
                       (< new-seq agg-seq) agg
                       :else
                       (let [agg-ts (or (parse-iso-instant (record->string agg "occurred_at")) 0)
                             new-ts (or (parse-iso-instant (record->string new-val "occurred_at")) 0)]
                         (if (> new-ts agg-ts) new-val agg))))))
               (Materialized/as "attempt-dedup-store"))
              .toStream)

          ;; Re-key by (run_id|node_id) and map to a `:disposition` rollup
          ;; event carrying the attempt identity, status, revision, and
          ;; occurred_at/seq (used for latest-disposition tie-breaking).
          node-disposition-events
          (-> attempts-deduped-stream
              (.selectKey (reify org.apache.kafka.streams.kstream.KeyValueMapper
                            (apply [_ _ value]
                              (run-node-key (record->string value "run_id")
                                           (record->string value "node_id")))))
              (.mapValues (reify org.apache.kafka.streams.kstream.ValueMapper
                            (apply [_ attempt-val]
                              (attempt->rollup-event attempt-val)))))

      ;; -----------------------------------------------------------------------
      ;; 2. Usage source → dedup by event_id → per-node usage events
      ;; -----------------------------------------------------------------------
        usage (.stream builder usage-topic consumed-avro-event-time)

          ;; Dedup usage by event_id so a replayed usage fact updates its
          ;; single contribution instead of adding a second one.
          usage-deduped-stream
          (-> usage
              (.selectKey (reify org.apache.kafka.streams.kstream.KeyValueMapper
                            (apply [_ _ value]
                              (record->string value "event_id"))))
              (.groupByKey (Grouped/with string-serde avro-serde))
              (.reduce
               (reify org.apache.kafka.streams.kstream.Reducer
                 (apply [_ agg new-val]
                   (let [agg-seq (or (record->long agg "sequence_number") 0)
                         new-seq (or (record->long new-val "sequence_number") 0)]
                     (if (>= new-seq agg-seq) new-val agg))))
               (Materialized/as "usage-dedup-store"))
              .toStream)

          node-usage-events
          (-> usage-deduped-stream
              (.selectKey (reify org.apache.kafka.streams.kstream.KeyValueMapper
                            (apply [_ _ value]
                              (run-node-key (record->string value "run_id")
                                           (record->string value "node_id")))))
              (.mapValues (reify org.apache.kafka.streams.kstream.ValueMapper
                            (apply [_ usage-val]
                              (usage->rollup-event usage-val)))))

          ;; -----------------------------------------------------------------
          ;; 2a. Per-node reactive rollup state keyed by (run_id|node_id)
          ;; -----------------------------------------------------------------
          ;; Usage contributes costs; dispositions record each attempt's
          ;; latest status and recompute the accepted head. Merging both into
          ;; one keyed stream means the node state recomputes whenever EITHER
          ;; changes — so a disposition arriving after its usage still
          ;; recomputes the earlier contribution.
          node-state-stream
          (-> node-usage-events
              (.merge node-disposition-events)
              (.groupByKey grouped-str-avro)
              (.aggregate
               (reify org.apache.kafka.streams.kstream.Initializer
                 (apply [_] (zero-rollup-state)))
               (reify org.apache.kafka.streams.kstream.Aggregator
                 (apply [_ _ event acc]
                   (rollup-state-apply-event acc event)))
               (Materialized/as "node-rollup-store"))
              .toStream)

          ;; -----------------------------------------------------------------
          ;; 2b. Node rollup: fold each node's state into metrics
          ;; -----------------------------------------------------------------
          node-rollups
          (-> node-state-stream
              (.mapValues (reify org.apache.kafka.streams.kstream.ValueMapper
                            (apply [_ state]
                              (rollup-state->metrics-record state)))))

          _ (.to (.process node-rollups
                      (reify ProcessorSupplier
                        (get [_]
                          (let [ctx (volatile! nil)]
                            (reify Processor
                              (init [_ context] (vreset! ctx context))
                              (process [_ record]
                                (let [^ProcessorContext context @ctx
                                      key-str (str (.key record))
                                      metrics (.value record)
                                      key-parts (str/split key-str #"\|" 2)]
                                  (.forward context
                                            (Record. key-str
                                                     (build-rollup-record :node
                                                                          "" ""
                                                                          (metrics-record->map metrics)
                                                                          (first key-parts)
                                                                          nil
                                                                          (.timestamp record))
                                                     (.timestamp record)))))
                              (close [_])))))
                      (Named/as "node-rollup-publish")
                      (into-array String []))
                 rollups-topic produced-avro)

          ;; -----------------------------------------------------------------
          ;; 2c. Run rollup: re-key node states to run_id, merge with the
          ;;     run lifecycle, and fold into a run-rollup state
          ;; -----------------------------------------------------------------
          ;; Deriving the run rollup from the per-node state (rather than a
          ;; run-level disposition) means a rejected speculation on one node
          ;; never zeroes another node's accepted spend. The state keeps the
          ;; latest metrics per node, so re-emission replaces instead of
          ;; double-counting. The lifecycle timestamps make the run
          ;; wall-clock authoritative when present.
          run-node-events
          (-> node-state-stream
              (.selectKey (reify org.apache.kafka.streams.kstream.KeyValueMapper
                            (apply [_ key _]
                              (let [key-str (str key)
                                    sep (.indexOf key-str "|")]
                                (subs key-str 0 sep)))))
              (.mapValues (reify org.apache.kafka.streams.kstream.ValueMapper
                            (apply [_ state]
                              (node-state->run-rollup-event state)))))

          run-lifecycle-events
          (-> (.stream builder run-lifecycle-topic consumed-avro-event-time)
              (.selectKey (reify org.apache.kafka.streams.kstream.KeyValueMapper
                            (apply [_ _ value]
                              (record->string value "run_id"))))
              (.mapValues (reify org.apache.kafka.streams.kstream.ValueMapper
                            (apply [_ lifecycle-val]
                              (lifecycle->run-rollup-event lifecycle-val)))))

          run-rollup-state-stream
          (-> run-node-events
              (.merge run-lifecycle-events)
              (.groupByKey grouped-str-avro)
              (.aggregate
               (reify org.apache.kafka.streams.kstream.Initializer
                 (apply [_] (zero-run-rollup-state)))
               (reify org.apache.kafka.streams.kstream.Aggregator
                 (apply [_ _ event acc]
                   (run-rollup-apply-event acc event)))
               (Materialized/as "run-rollup-store"))
              .toStream)

          _ (.to (.process run-rollup-state-stream
                      (reify ProcessorSupplier
                        (get [_]
                          (let [ctx (volatile! nil)]
                            (reify Processor
                              (init [_ context] (vreset! ctx context))
                              (process [_ record]
                                (let [^ProcessorContext context @ctx
                                      state (.value record)]
                                  (.forward context
                                            (Record. (str (.key record))
                                                     (build-rollup-record :run
                                                                          "" ""
                                                                          (metrics-record->map
                                                                           (run-rollup->metrics-record state))
                                                                          (str (.key record))
                                                                          nil
                                                                          (.timestamp record))
                                                     (.timestamp record)))))
                              (close [_])))))
                      (Named/as "run-rollup-publish")
                      (into-array String []))
                 rollups-topic produced-avro)

          ;; -----------------------------------------------------------------
          ;; 2d. User-hourly rollup: expand each node state into one event per
          ;;     ORIGINAL usage hour, timestamped at that hour, then window by
          ;;     1 hour with grace. Because each event carries its own usage
          ;;     hour as its timestamp, the window IS the usage hour: a late
          ;;     disposition re-emits the node's hours under their ORIGINAL
          ;;     windows and never recharges cost into the arrival hour.
          ;; -----------------------------------------------------------------
          user-hourly-windows
          (TimeWindows/ofSizeAndGrace
           (Duration/ofHours 1)
           (Duration/ofMillis grace-ms))

          user-hour-events
          (.process node-state-stream
                    (reify ProcessorSupplier
                      (get [_]
                        (let [ctx (volatile! nil)]
                          (reify Processor
                            (init [_ context] (vreset! ctx context))
                            (process [_ record]
                              (let [^ProcessorContext context @ctx
                                    state (.value record)
                                    user-id (record->string state "user_id")]
                                (when user-id
                                  (doseq [^GenericRecord ev (node-state->hour-events state)]
                                    (.forward context
                                              (Record. user-id ev
                                                       (.get ev "occurred_at_ms")))))))
                            (close [_])))))
                    (Named/as "user-hour-expand")
                    (into-array String []))

          user-hourly-rollups
          (-> user-hour-events
              (.groupBy (reify org.apache.kafka.streams.kstream.KeyValueMapper
                          (apply [_ user-id _] user-id))
                        grouped-str-avro)
              (.windowedBy user-hourly-windows)
              (.aggregate
               (reify org.apache.kafka.streams.kstream.Initializer
                 (apply [_] (zero-user-hour-accumulator)))
               (reify org.apache.kafka.streams.kstream.Aggregator
                 (apply [_ _ hour-event acc]
                   (user-hour-accumulate-node acc hour-event)))
               (Materialized/as "user-hourly-rollup-store"))
              (.mapValues (reify org.apache.kafka.streams.kstream.ValueMapper
                            (apply [_ acc]
                              (user-hour-accumulator->hours acc)))))

          ;; Key is "<user_id>|<period_start>|<hour>" so compaction keeps all
          ;; hours and a late disposition updates the ORIGINAL usage hour.
          ;; `period_start` is the window start (the usage hour) so the
          ;; rollup consumer's (user_id, period_start) upsert lands on the
          ;; ORIGINAL hour row.
          _ (.to (.flatMap (.toStream user-hourly-rollups)
                           (reify org.apache.kafka.streams.kstream.KeyValueMapper
                             (apply [_ windowed-key hours]
                               (let [key (.key windowed-key)
                                     window (.window windowed-key)
                                     window-start-ms (.start window)
                                     window-start (.toString
                                                   (Instant/ofEpochMilli window-start-ms))]
                                 (map (fn [[hour metrics]]
                                        (org.apache.kafka.streams.KeyValue.
                                         (str key "|" window-start "|" hour)
                                         (build-rollup-record :user-hour
                                                             hour
                                                             (str (.plus (Instant/parse (str hour))
                                                                         (Duration/ofHours 1)))
                                                             metrics
                                                             nil key
                                                             window-start-ms)))
                                      hours)))))
                 rollups-topic produced-avro)]

    ;; Return the built topology
    (.build builder)))

;; ---------------------------------------------------------------------------
;; Streams runtime
;; ---------------------------------------------------------------------------

(defn start-streams!
  "Create a KafkaStreams instance from config and topology, start it, and return a closeable-map.

  Config must contain :kafka/bootstrap-servers, :schema-registry/url, and
  :streams/application-id. The topology is a Kafka Streams Topology object.

  Returns a closeable-map with:
  - :streams — the KafkaStreams instance
  - :state — the current KafkaStreams/state (as a keyword)

  On close, calls KafkaStreams/close with a 30-second timeout, then blocks
  until the state reaches NOT_RUNNING so the state-directory lock is released
  before a subsequent instance (e.g. a restart) opens the same state dir.
  Any pending thread interrupt is cleared before closing so the close is not
  aborted mid-flight (which would leave the state dir locked).  The close is
  idempotent (atom-guarded)."
  [config topology]
  (let [props (streams-config config)
        ks (KafkaStreams. topology props)
        _ (.start ks)
        guard (atom false)]
    (system/closeable-map
     {:streams ks
      :state (fn [] (.state ks))}
     (fn []
       (when (compare-and-set! guard false true)
         ;; A pending interrupt (e.g. from a worker-stop interrupt) would make
         ;; KafkaStreams.close throw InterruptedException and leave the state
         ;; dir locked.  Clear it first; the close itself is bounded.
         (when (Thread/interrupted)
           (Thread/interrupted))
         (.close ks (Duration/ofSeconds 30))
         ;; close(Duration) returns before the state dir lock is released;
         ;; wait (bounded) for NOT_RUNNING so a restart can re-open it.
         (let [deadline (+ (System/currentTimeMillis) 30000)]
           (loop []
             (when (and (not= org.apache.kafka.streams.KafkaStreams$State/NOT_RUNNING
                              (.state ks))
                        (< (System/currentTimeMillis) deadline))
               (Thread/sleep 200)
               (recur)))))))))
