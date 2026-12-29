(ns observability.consumer
  "OBS-06: Kafka consumer factory and batch processor for raw fact topics.

  Reads from 5 raw-fact topics (run-lifecycle, attempts, usage, errors,
  user-runs), deserializes Avro GenericRecords via KafkaAvroDeserializer,
  converts to Clojure maps, batch-writes to Postgres, and commits offsets
  only after database success.

  Thread safety: KafkaConsumer is single-threaded.  The poll-loop runs on
  one thread; close sets a stop flag and calls .wakeup on the consumer.
  The poll thread catches WakeupException, exits the loop and closes the
  consumer itself."
  (:require [clojure.data.json :as json]
            [clojure.string :as str]
            [next.jdbc :as jdbc]
            [next.jdbc.date-time] ; Instant -> TIMESTAMPTZ parameters
            [observability.consumer-offset-store :as offset-store]
            [observability.event-store :as event-store]
            [observability.io :as io]
            [observability.queries :as queries]
            [observability.rollup-store :as rollup-store]
            [observability.system :as system])
  (:import [java.util Properties]
           [org.apache.avro.generic GenericRecord]
           [org.apache.kafka.clients.consumer
            ConsumerRebalanceListener KafkaConsumer
            OffsetAndMetadata]
           [org.apache.kafka.common TopicPartition]
           [org.apache.kafka.common.errors WakeupException]
           [org.apache.kafka.common.serialization StringDeserializer]
           [io.confluent.kafka.serializers KafkaAvroDeserializer]))

;; ---------------------------------------------------------------------------
;; Default topic names
;; ---------------------------------------------------------------------------

(def default-topics
  "Default raw-fact topic names by keyword."
  {:run-lifecycle "run-lifecycle"
   :attempts      "attempts"
   :usage         "usage"
   :errors        "errors"
   :user-runs     "user-runs"})

(defn raw-fact-topic-names
  "Return the raw-fact topic name strings from a config's :topics map.

  The raw fact consumer must NOT subscribe to the :rollups topic: rollup
  records are a different schema and belong to the rollup consumer.  When the
  config's :topics includes :rollups (as the canonical default does), it is
  excluded here so the raw consumer only reads the 5 raw-fact topics."
  [config]
  (let [topics (or (:topics config) default-topics)]
    (vec (vals (dissoc topics :rollups)))))

;; ---------------------------------------------------------------------------
;; Consumer configuration
;; ---------------------------------------------------------------------------

(defn consumer-config
  "Build consumer Properties for raw-fact consumers.

  Returns a java.util.Properties with:
  - bootstrap.servers, group.id
  - key.deserializer=StringDeserializer
  - value.deserializer=KafkaAvroDeserializer
  - schema.registry.url
  - http.connect.timeout.ms / http.read.timeout.ms (bounded)
  - max.retries (bounded)
  - auto.offset.reset=earliest
  - enable.auto.commit=false (manual offset management)
  - isolation.level=read_committed (see below)
  - max.poll.records=500
  - session.timeout.ms=30000
  - heartbeat.interval.ms=10000

  The schema-registry HTTP timeouts are BOUNDED so that a poll against an
  unreachable Schema Registry returns within the worker budget instead of
  blocking the poll thread inside the Avro deserializer (the Confluent client
  defaults to 60s connect + 60s read and 3 retries, which no close budget can
  outlast).  `opts` may override :schema-registry-timeout-ms (default 5000)
  and :schema-registry-max-retries (default 0).

  `isolation.level=read_committed` is REQUIRED: the rollup topic is produced
  by the Kafka Streams topology under `exactly_once_v2`, which writes
  transactional records.  A `read_uncommitted` consumer (the Kafka default)
  can observe records from a transaction that is later ABORTED — e.g. a
  Streams task that failed and was re-processed — and would project them into
  Postgres.  `read_committed` filters aborted-transaction records, so only
  committed output reaches the database projection."
  ([bootstrap-servers schema-registry-url group-id]
   (consumer-config bootstrap-servers schema-registry-url group-id {}))
  ([bootstrap-servers schema-registry-url group-id opts]
   (let [timeout-ms (or (:schema-registry-timeout-ms opts) 5000)
         max-retries (or (:schema-registry-max-retries opts) 0)]
     (doto (Properties.)
       (.put "bootstrap.servers" bootstrap-servers)
       (.put "group.id" group-id)
       (.put "key.deserializer" StringDeserializer)
       (.put "value.deserializer" KafkaAvroDeserializer)
       (.put "schema.registry.url" schema-registry-url)
       (.put "http.connect.timeout.ms" (str timeout-ms))
       (.put "http.read.timeout.ms" (str timeout-ms))
       (.put "max.retries" (str max-retries))
       (.put "auto.offset.reset" "earliest")
       (.put "enable.auto.commit" "false")
       (.put "isolation.level" "read_committed")
       (.put "max.poll.records" "500")
       (.put "session.timeout.ms" "30000")
       (.put "heartbeat.interval.ms" "10000")))))

;; ---------------------------------------------------------------------------
;; Consumer factory
;; ---------------------------------------------------------------------------

(defn make-consumer
  "Create a KafkaConsumer subscribed to all raw-fact topics.

  `config` — a map with :kafka/bootstrap-servers, :schema-registry/url,
             and :topics (map of keyword→topic-name-string).
  `group-id` — consumer group id string.

  Returns a KafkaConsumer[String, GenericRecord]."
  [config group-id]
  (let [props (consumer-config (:kafka/bootstrap-servers config)
                               (:schema-registry/url config)
                               group-id)
        topic-names (raw-fact-topic-names config)
        consumer (KafkaConsumer. props)]
    (.subscribe consumer topic-names)
    consumer))

;; ---------------------------------------------------------------------------
;; Avro record to event map conversion
;; ---------------------------------------------------------------------------

(defn- utf8->string
  "Convert an Avro Utf8 value to a String, or return nil for null."
  [v]
  (when v
    (if (instance? org.apache.avro.util.Utf8 v)
      (.toString ^org.apache.avro.util.Utf8 v)
      (str v))))

(defn- avro-map->clj-map
  "Convert an Avro map (java.util.Map with CharSequence keys) to a
  string-keyed Clojure map, converting all values via utf8->string."
  [^java.util.Map m]
  (when m
    (into {}
          (map (fn [[k v]]
                 [(utf8->string k) (utf8->string v)]))
          m)))

(defn- extract-payload
  "Extract topic-specific fields from a GenericRecord as a JSONB-compatible
  Clojure map.  Returns all fields except the common envelope fields."
  [^GenericRecord record _topic]
  (let [all-fields (.getSchema record)
        envelope-keys #{"schema_version" "event_id" "fact_key" "event_type"
                        "run_id" "user_id" "occurred_at" "sequence_number"}
        fields (remove #(contains? envelope-keys (.name ^org.apache.avro.Schema$Field %))
                       (.getFields all-fields))]
    (into {}
          (comp
           (map (fn [^org.apache.avro.Schema$Field f]
                  (let [k (.name f)
                        v (.get record k)]
                    [(keyword k) (cond
                                   (instance? org.apache.avro.util.Utf8 v) (.toString v)
                                   (instance? java.util.Map v) (avro-map->clj-map v)
                                   :else v)])))
           (remove (fn [[_ v]] (nil? v))))
          fields)))

(defn avro-record->event-map
  "Convert an Avro GenericRecord to a Clojure map suitable for the
  observability_events table.

  Extracts: event_id (string→UUID), fact_key, event_type, run_id, user_id,
  occurred_at (ISO string→Instant), sequence_number, schema_version,
  and the full topic-specific payload as a JSONB-compatible map."
  [^GenericRecord record topic]
  (let [event-id-str (utf8->string (.get record "event_id"))
        occurred-at-str (utf8->string (.get record "occurred_at"))
        run-id (utf8->string (.get record "run_id"))
        user-id (utf8->string (.get record "user_id"))
        fact-key (utf8->string (.get record "fact_key"))
        event-type (utf8->string (.get record "event_type"))
        schema-version (.get record "schema_version")
        sequence-number (.get record "sequence_number")
        payload (extract-payload record topic)]
    {:event_id (java.util.UUID/fromString event-id-str)
     :fact_key fact-key
     :event_type event-type
     :run_id run-id
     :user_id user-id
     :occurred_at (java.time.Instant/parse occurred-at-str)
     :sequence_number (long (or sequence-number 0))
     :schema_version (int (or schema-version 1))
     :payload (when (seq payload) payload)}))

;; ---------------------------------------------------------------------------
;; Attempt fact extraction
;; ---------------------------------------------------------------------------

(defn- extract-attempt-fact
  "Extract an attempt_facts row from an event map and GenericRecord.

  Only applicable for records from the :attempts topic.  Returns a map
  with keys: event_id, run_id, attempt_type, revision, node_id, status,
  attributes, occurred_at."
  [event-map ^GenericRecord record]
  (let [attempt-type (utf8->string (.get record "attempt_type"))
        revision (utf8->string (.get record "revision"))
        node-id (utf8->string (.get record "node_id"))
        status (utf8->string (.get record "status"))
        attributes (avro-map->clj-map (.get record "attributes"))]
    {:event_id (:event_id event-map)
     :run_id (:run_id event-map)
     :attempt_type attempt-type
     :revision revision
     :node_id node-id
     :status status
     :attributes (when (seq attributes) (json/write-str attributes))
     :occurred_at (:occurred_at event-map)}))

;; ---------------------------------------------------------------------------
;; User run extraction
;; ---------------------------------------------------------------------------

(defn- extract-user-run
  "Extract a user_runs row from an event map and GenericRecord.

  Only applicable for records from the :user-runs topic.  Returns a map
  with keys: event_id, run_id, user_id, request_id, status, occurred_at."
  [event-map ^GenericRecord record]
  (let [request-id (utf8->string (.get record "request_id"))
        status (utf8->string (.get record "status"))]
    {:event_id (:event_id event-map)
     :run_id (:run_id event-map)
     :user_id (:user_id event-map)
     :request_id request-id
     :status status
     :occurred_at (:occurred_at event-map)}))

;; ---------------------------------------------------------------------------
;; Batch processing
;; ---------------------------------------------------------------------------

(defn insert-attempt-facts-batch!
  "INSERT INTO attempt_facts for each attempt event in the batch.
  Uses ON CONFLICT (event_id) DO NOTHING for idempotent replay.

  Returns the count of offered rows.  Shared by the Kafka batch consumer and
  the local DB intake adapter (P03/C02) so attempt attribution persistence is
  one implementation on both paths."
  [datasource attempt-facts]
  (when (seq attempt-facts)
    (let [rows (mapv (fn [af]
                       {:event_id (:event_id af)
                        :run_id (:run_id af)
                        :attempt_type (:attempt_type af)
                        :revision (:revision af)
                        :node_id (:node_id af)
                        :status (:status af)
                        :attributes (:attributes af)
                        :occurred_at (:occurred_at af)})
                     attempt-facts)]
      (jdbc/execute-batch! datasource
                     "INSERT INTO attempt_facts
                       (event_id, run_id, attempt_type, revision, node_id,
                        status, attributes, occurred_at)
                       VALUES (?, ?, ?, ?, ?, ?, ?::jsonb, ?)
                       ON CONFLICT (event_id) DO NOTHING"
                      (vec (for [r rows]
                              [(:event_id r)
                               (:run_id r)
                               (:attempt_type r)
                               (:revision r)
                               (:node_id r)
                               (:status r)
                               (:attributes r)
                               (:occurred_at r)]))
                     {})
      (count rows))))

(declare process-batch-impl process-rollup-batch-impl)

(defn process-batch!
  "Process a batch of ConsumerRecords within a single Postgres transaction.

  `datasource` — javax.sql.DataSource
  `records` — a java.util.Collection of ConsumerRecords (from one poll)
  `group-id` — consumer group id string
  `commit-fn` — function of (offset-map) that calls consumer.commitSync
  `topic-names` — map of keyword→topic-name-string (for topic detection)

  1. For each record, convert to event map and add kafka_topic, kafka_partition,
     kafka_offset.
  2. INSERT INTO observability_events ON CONFLICT (event_id) DO NOTHING.
  3. For records from the :attempts topic, also INSERT INTO attempt_facts
     ON CONFLICT (event_id) DO NOTHING.
  4. For records from the :user-runs topic, UPSERT user_runs by request_id.
  5. UPSERT consumer_offsets for each (topic, partition, group-id) with
     offset = last_offset + 1.
  6. If commit-fn is provided, call it with the offset map.
  7. Commit the DB transaction.

  On database failure: rollback, do NOT commit offsets (next poll retries).
  On commit failure after DB success: log warning, do NOT retry (next poll
  re-processes and finds event_id conflicts → no-ops).

  Returns {:committed true :count N} on success.

  `opts` — optional map with store factories for adapter injection
           (defaults construct the JDBC adapters against the active
           transaction; tests inject exhaustive fakes):

             :event-store-factory         fn of the transaction -> EventStore
             :offset-store-factory        fn of the transaction -> ConsumerOffsetStore
             :user-run-repository-factory fn of the transaction -> UserRunRepository"
  ([datasource records group-id commit-fn topic-names]
   (process-batch-impl datasource records group-id commit-fn topic-names {}))
  ([datasource records group-id commit-fn topic-names opts]
   (process-batch-impl datasource records group-id commit-fn topic-names opts)))

(defn- process-batch-impl
  "Implementation of `process-batch!`; both arities delegate here (never
  through the public var) so integration tests can wrap `process-batch!`
  with with-redefs without recursing into the wrapper."
  [datasource records group-id commit-fn topic-names
   {:keys [event-store-factory offset-store-factory user-run-repository-factory]
    :or {event-store-factory event-store/jdbc-event-store
         offset-store-factory offset-store/jdbc-consumer-offset-store
         user-run-repository-factory queries/jdbc-user-run-repository}}]
   (let [;; Build reverse topic map: topic-name-string → keyword
        name->keyword (into {} (map (fn [[k v]] [v k]) topic-names))
        ;; Convert all records to event maps with metadata
        events (vec (for [^org.apache.kafka.clients.consumer.ConsumerRecord r records
                          :let [topic-name (.topic r)
                                topic-kw (get name->keyword topic-name topic-name)
                                record ^GenericRecord (.value r)
                                event-map (avro-record->event-map record topic-kw)]]
                      (assoc event-map
                             :kafka_topic topic-name
                             :kafka_partition (.partition r)
                             :kafka_offset (.offset r))))
        ;; Build offset map: TopicPartition → OffsetAndMetadata (offset = last + 1)
        offset-map (reduce (fn [m ^org.apache.kafka.clients.consumer.ConsumerRecord r]
                             (let [tp (TopicPartition. (.topic r) (.partition r))
                                   next-offset (inc (.offset r))]
                               (assoc m tp (OffsetAndMetadata. next-offset))))
                           {} records)
        ;; Build attempt facts for records from the :attempts topic
        attempt-facts (vec (for [e events
                                 :when (= (:kafka_topic e) (get topic-names :attempts))
                                 :let [r (first (filter (fn [^org.apache.kafka.clients.consumer.ConsumerRecord cr]
                                                (and (= (.topic cr) (:kafka_topic e))
                                                     (= (.partition cr) (:kafka_partition e))
                                                     (= (.offset cr) (:kafka_offset e))))
                                              records))
                                       record ^GenericRecord (.value r)]
                                 :when record]
                             (extract-attempt-fact e record)))
        ;; Build user-run upserts for records from the :user-runs topic
        user-runs (vec (for [e events
                             :when (= (:kafka_topic e) (get topic-names :user-runs))
                             :let [r (first (filter (fn [^org.apache.kafka.clients.consumer.ConsumerRecord cr]
                                                (and (= (.topic cr) (:kafka_topic e))
                                                     (= (.partition cr) (:kafka_partition e))
                                                     (= (.offset cr) (:kafka_offset e))))
                                              records))
                                   record ^GenericRecord (.value r)]
                             :when record]
                         (extract-user-run e record)))]
    (try
      (jdbc/with-transaction [tx datasource {:isolation :serializable}]
        (let [events-store (event-store-factory tx)
              offsets (offset-store-factory tx)
              user-runs-repo (user-run-repository-factory tx)]
          ;; 1. Insert events through the EventStore seam (idempotent by event_id)
          (doseq [e events]
            (io/insert-event! events-store e))
          ;; 2. Insert attempt facts
          (insert-attempt-facts-batch! tx attempt-facts)
          ;; 3. Settle UserRun projection events through the UserRunRepository
          ;;    seam: newer same-identity events advance status/event
          ;;    identity/occurred_at only; older events are ignored; conflicting
          ;;    run/user identity is rejected without overwriting the stored row.
          (doseq [ur user-runs]
            (io/settle-run-event! user-runs-repo
                                  {:request-id (:request_id ur)
                                   :run-id (:run_id ur)
                                   :user-id (:user_id ur)
                                   :status (:status ur)
                                   :event-id (:event_id ur)
                                   :occurred-at (:occurred_at ur)}))
          ;; 4. Upsert consumer offsets inside the same transaction through the
          ;;    ConsumerOffsetStore seam
          (doseq [[^TopicPartition tp ^OffsetAndMetadata om] offset-map]
            (io/write-consumer-offset! offsets
                                       (.topic tp)
                                       (.partition tp)
                                       group-id
                                       (.offset om)))))
      ;; DB transaction committed successfully — now commit Kafka offsets
      (when commit-fn
        (try
          (commit-fn offset-map)
          (catch Exception e
            ;; Kafka commit failed after DB success — log warning, don't retry.
            ;; Next poll will re-process and find event_id conflicts → no-ops.
            (println "WARN: Kafka offset commit failed after DB success:"
                     (.getMessage e)))))
      {:committed true :count (count events)}
      (catch Exception e
        ;; Database failure — rollback already happened (with-transaction).
        ;; Do NOT commit Kafka offsets.  The caller must seek back.
        (throw (ex-info "process-batch! failed"
                        {:type ::batch-failed
                         :cause (.getMessage e)}
                        e))))))

;; ---------------------------------------------------------------------------
;; Poll loop
;; ---------------------------------------------------------------------------

(defn- interruptible-sleep!
  "Sleep up to `ms`, waking early when `stop-atom` becomes true or the thread
  is interrupted.  Returns true when the sleep was cut short (stop requested
  or interrupted), false when the full duration elapsed.

  A single long `Thread/sleep` is unsafe here: the close path interrupts the
  worker once and then joins with a bounded budget, so if the interrupt lands
  before the sleep (e.g. inside `.poll` or `.seek`) the flag is consumed and a
  full-duration sleep (up to the 30s max backoff) would blow the join budget.
  Slicing the sleep keeps close bounded."
  [stop-atom ms]
  (let [deadline (+ (System/currentTimeMillis) (long ms))]
    (loop []
      (cond
        @stop-atom true
        (Thread/interrupted) true
        (>= (System/currentTimeMillis) deadline) false
        :else (do (Thread/sleep (min 100 (- deadline (System/currentTimeMillis))))
                  (recur))))))

(defn poll-loop!
  "Poll a KafkaConsumer in a loop, processing batches until stopped.

  `consumer` — KafkaConsumer[String, GenericRecord]
  `datasource` — javax.sql.DataSource
  `group-id` — consumer group id string
  `stop-atom` — atom; when true, exits the loop
  `topic-names` — map of keyword→topic-name-string
  `opts` — optional map with :backoff-ms (default 1000), :max-backoff-ms (default 30000),
           :close-timeout-ms (default 5000), and :process-fn (default process-batch!)

  On database failure: seeks all partitions back to the batch's first offset,
  backs off, and retries on the next poll.  Catches and logs all exceptions
  without crashing the loop.

  Close is BOUNDED: the finally block calls `consumer.close` with an explicit
  Duration strictly shorter than the worker join budget, so a consumer that
  cannot complete a graceful close (e.g. a disconnected broker) still returns
  within the budget instead of blocking up to Kafka's 30s default and making
  the async worker's join time out."
  [consumer datasource group-id stop-atom topic-names & [opts]]
  (let [backoff-ms (or (:backoff-ms opts) 1000)
        max-backoff-ms (or (:max-backoff-ms opts) 30000)
        close-timeout-ms (or (:close-timeout-ms opts) 5000)
        process-fn (or (:process-fn opts) process-batch!)]
    (try
      (loop [current-backoff backoff-ms]
        (if @stop-atom
          nil
          (let [next-backoff
                (try
                  (let [records (.poll consumer (java.time.Duration/ofMillis 1000))]
                    (if (pos? (.count records))
                      (let [records-list (java.util.ArrayList.)
                            _ (doseq [r records] (.add records-list r))
                            ;; Build offset map for this batch
                            offset-map (reduce (fn [m ^org.apache.kafka.clients.consumer.ConsumerRecord r]
                                                 (let [tp (TopicPartition. (.topic r) (.partition r))
                                                       next-offset (inc (.offset r))]
                                                   (assoc m tp (OffsetAndMetadata. next-offset))))
                                               {} records)
                            commit-fn (fn [offset-map]
                                        (.commitSync consumer offset-map))]
                        (try
                          ;; Call the process function with datasource, records, offset-map, group-id, topic-names
                          (if (= process-fn process-batch!)
                            ;; process-batch! uses commit-fn internally
                            (process-batch! datasource records-list group-id commit-fn topic-names)
                            ;; Rollup process function takes (datasource records offset-map group-id).
                            ;; It owns the Postgres transaction but has no Kafka consumer
                            ;; reference, so it cannot commit Kafka offsets itself.  Commit
                            ;; Kafka offsets ONLY after the DB transaction succeeds; on DB
                            ;; failure the exception propagates and no commit happens (the
                            ;; batch is replayed).  A Kafka commit failure after DB success is
                            ;; logged and NOT retried — the next poll re-processes the batch
                            ;; and the DB upserts are idempotent.
                            (do
                              (process-fn datasource records-list offset-map group-id)
                              (try
                                (commit-fn offset-map)
                                (catch Exception e
                                  (println "WARN: Kafka offset commit failed after DB success:"
                                           (.getMessage e))))))
                          ;; Success — reset backoff
                          backoff-ms
                          (catch Exception e
                            (println "ERROR: processing failed:" (.getMessage e) (or (:cause (ex-data e)) ""))
                            (when (System/getenv "OBS08_DEBUG") (.printStackTrace e))
                            ;; Seek all partitions back to the first offset in this batch
                            (let [first-offsets (reduce (fn [m ^org.apache.kafka.clients.consumer.ConsumerRecord r]
                                                          (let [tp (TopicPartition. (.topic r) (.partition r))]
                                                            (if (contains? m tp)
                                                              m
                                                              (assoc m tp (.offset r)))))
                                                        {} records-list)]
                              (doseq [[^TopicPartition tp offset] first-offsets]
                                (.seek consumer tp offset)))
                            ;; Back off before next poll (stop-aware so close
                            ;; is not delayed by the full backoff).
                            (interruptible-sleep! stop-atom (min current-backoff max-backoff-ms))
                            (min (* current-backoff 2) max-backoff-ms))))
                      ;; No records — reset backoff
                      backoff-ms))
                  (catch WakeupException _
                    ;; Wakeup is expected on close — exit loop
                    nil)
                  (catch InterruptedException _
                    (.interrupt (Thread/currentThread))
                    nil)
                  (catch Exception e
                    (println "ERROR: poll-loop! exception:" (.getMessage e))
                    (when (System/getenv "OBS08_DEBUG") (.printStackTrace e))
                    (interruptible-sleep! stop-atom current-backoff)
                    (min (* current-backoff 2) max-backoff-ms)))]
            (when next-backoff
              (recur next-backoff)))))
      (finally
        ;; A pending interrupt (set when the worker thread was interrupted on
        ;; close) would make KafkaConsumer.close throw InterruptedException and
        ;; leave the consumer unclosed.  Clear it so close completes.
        (when (Thread/interrupted)
          (Thread/interrupted))
        (try
          ;; Bounded close: an explicit Duration strictly shorter than the
          ;; worker join budget guarantees the worker returns within budget
          ;; even when the broker is unreachable (Kafka's default close would
          ;; otherwise block up to 30s and make the join time out).  The
          ;; ^Consumer hint selects the close(Duration) overload on the
          ;; interface directly instead of resolving it reflectively, and (unlike
          ;; a ^KafkaConsumer hint) still works for the reify-based test fakes.
          (.close ^org.apache.kafka.clients.consumer.Consumer consumer
                  (java.time.Duration/ofMillis close-timeout-ms))
          (catch Exception e
            (println "WARN: consumer close failed:" (.getMessage e))))))))

;; ---------------------------------------------------------------------------
;; Thread-local consumer holder (for rebalance listener access)
;; ---------------------------------------------------------------------------

(def ^:private ^ThreadLocal consumer-thread-local
  "ThreadLocal holding the KafkaConsumer for the current poll thread.
  Used by the rebalance listener to seek to DB-stored offsets."
  (ThreadLocal.))

(declare ThreadLocalHolder)

;; ---------------------------------------------------------------------------
;; Consumer rebalance listener
;; ---------------------------------------------------------------------------

(defn- rebalance-listener
  "Create a ConsumerRebalanceListener that seeks to DB-stored offsets.

  On partition assignment, seeks to the offset stored in consumer_offsets
  when it is greater than the Kafka committed offset.  This handles the
  case where a DB commit succeeded but the Kafka offset commit failed."
  [datasource group-id]
  (let [offsets (offset-store/jdbc-consumer-offset-store datasource)]
    (reify ConsumerRebalanceListener
      (onPartitionsAssigned [_ partitions]
        (doseq [^TopicPartition tp partitions]
          (try
            (when-let [stored-offset (io/read-consumer-offset offsets
                                                                (.topic tp)
                                                                (.partition tp)
                                                                group-id)]
              ;; The DB offset is written in the same transaction as the facts,
              ;; so it is authoritative even when the Kafka offset commit
              ;; failed after a DB commit.
              (.seek ^KafkaConsumer (.get ^ThreadLocal (ThreadLocalHolder))
                     tp (long stored-offset)))
            (catch Exception e
              (println "WARN: rebalance seek failed for" (.topic tp) (.partition tp)
                       (.getMessage e))))))
      (onPartitionsRevoked [_ _]))))

(defn- with-consumer-thread-local
  "Run body with consumer stored in thread-local for rebalance listener."
  [consumer body-fn]
  (.set consumer-thread-local consumer)
  (try
    (body-fn)
    (finally
      (.remove consumer-thread-local))))

;; ---------------------------------------------------------------------------
;; Consumer lifecycle
;; ---------------------------------------------------------------------------

(defn start-consumer!
  "Start a Kafka consumer worker for raw-fact topics.

  `config` — full observability config map with :kafka/bootstrap-servers,
             :schema-registry/url, :topics.
  `group-id` — consumer group id string.
  `datasource` — javax.sql.DataSource.

  Returns a closeable-map with :consumer and :worker keys.
  On close: sets stop-atom, calls .wakeup on consumer, joins worker.

  The worker join budget (10s) is strictly longer than the poll-loop's
  bounded consumer close (5s), so a disconnected broker cannot make the
  worker join time out."
  [config group-id datasource]
  (let [stop-atom (atom false)
        ;; Detection map keeps every topic keyword (including :rollups) so
        ;; process-batch! can resolve :attempts/:user-runs, but the raw
        ;; consumer only SUBSCRIBES to the raw-fact topics.
        topic-names (:topics config default-topics)
        topic-name-list (raw-fact-topic-names config)
        consumer (make-consumer config group-id)
        listener (rebalance-listener datasource group-id)]
    ;; Subscribe with rebalance listener
    (.subscribe consumer topic-name-list listener)
    ;; Start async worker
    (let [worker (system/async-worker
                  {:step-fn (fn []
                              (try
                                (with-consumer-thread-local
                                  consumer
                                  #(poll-loop! consumer datasource group-id
                                                stop-atom topic-names
                                                {:close-timeout-ms 5000}))
                                (catch InterruptedException _
                                  (throw (InterruptedException.)))
                                (catch Exception e
                                  (println "ERROR: consumer worker:" (.getMessage e))
                                  (when (System/getenv "OBS08_DEBUG") (.printStackTrace e))
                                  (interruptible-sleep! stop-atom 5000)))
                              ;; poll-loop! clears the interrupt flag during its
                              ;; bounded close, which would otherwise make the
                              ;; async-worker while-loop spin forever (it exits
                              ;; only on the interrupt flag).  Re-assert the
                              ;; interrupt once stop was requested so the worker
                              ;; terminates promptly.
                              (when @stop-atom
                                (.interrupt (Thread/currentThread))))
                   :join-timeout-ms 10000})]
      {:consumer consumer
       :worker worker
       :closeable
       (reify java.lang.AutoCloseable
         (close [_]
           (reset! stop-atom true)
           (.wakeup consumer)
           (let [c (:closeable worker)]
             (.close ^java.lang.AutoCloseable c))))})))

;; ---------------------------------------------------------------------------
;; Rollup consumer
;; ---------------------------------------------------------------------------

(defn avro-rollup->metrics-map
  "Extract the metrics map from a rollup GenericRecord.

  Returns a Clojure map with keyword keys:
  :gross-spend-usd, :accepted-spend-usd, :estimated-spend-usd,
  :actual-spend-usd, :execution-seconds, :wall-seconds.
  Each value defaults to 0.0 when absent."
  [^GenericRecord record]
  (let [metrics (.get record "metrics")]
    (if metrics
      (let [m (into {}
                    (map (fn [[k v]]
                           [(keyword (str/replace (str k) "_" "-"))
                            (if (number? v) (double v) 0.0)]))
                    ^java.util.Map metrics)]
        {:gross-spend-usd (get m :gross-spend-usd 0.0)
         :accepted-spend-usd (get m :accepted-spend-usd 0.0)
         :estimated-spend-usd (get m :estimated-spend-usd 0.0)
         :actual-spend-usd (get m :actual-spend-usd 0.0)
         :execution-seconds (get m :execution-seconds 0.0)
         :wall-seconds (get m :wall-seconds 0.0)})
      {:gross-spend-usd 0.0
       :accepted-spend-usd 0.0
       :estimated-spend-usd 0.0
       :actual-spend-usd 0.0
       :execution-seconds 0.0
       :wall-seconds 0.0})))

(defn- parse-rollup-key
  "Parse a Kafka record key for a rollup record.

  Returns {:run-id <string> :node-id <string>} for node rollups
  (key is \"<run_id>|<node_id>\").
  Returns {:run-id <string>} for run rollups (key is run_id).
  Returns {:user-id <string> :period-start <string>} for user-hour
  rollups (key is \"<user_id>|<period_start>\")."
  [key-str rollup-type]
  ;; User-hour keys may carry extra segments (\"<user>|<window>|<hour>\");
  ;; process-rollup-batch! prefers the record's own user_id/period_start.
  (case rollup-type
    "node"
    (let [parts (clojure.string/split (str key-str) #"\|" 2)]
      {:run-id (first parts) :node-id (second parts)})
    "run"
    {:run-id (str key-str)}
    "user-hour"
    (let [parts (clojure.string/split (str key-str) #"\|" 2)]
      {:user-id (first parts) :period-start (second parts)})
    {}))

(defn process-rollup-batch!
  "Process a batch of rollup ConsumerRecords within a single Postgres transaction.

  `datasource` — javax.sql.DataSource
  `rollup-batch` — a java.util.Collection of ConsumerRecords (from one poll)
  `offset-map` — map of TopicPartition → OffsetAndMetadata
  `group-id` — consumer group id string
  `opts` — optional map with store factories for adapter injection
           (defaults construct the JDBC adapters against the active
           transaction; tests inject exhaustive fakes):

             :rollup-store-factory  fn of the transaction -> RollupStore
             :offset-store-factory  fn of the transaction -> ConsumerOffsetStore

  For each rollup record:
  1. Extract rollup_type and metrics.
  2. Dispatch by rollup_type through the RollupStore seam:
     - \"node\": UPSERT node_rollups SET metrics WHERE (run_id, node_id).
     - \"run\": UPSERT run_rollups SET metrics WHERE run_id.
     - \"user-hour\": UPSERT user_rollups SET metrics WHERE (user_id, period_start).
  3. Upsert consumer_offsets inside the same transaction through the
     ConsumerOffsetStore seam.

  Returns {:committed true :count N} on success.
  On failure, throws ex-info with ::batch-failed."
  ([datasource rollup-batch offset-map group-id]
   (process-rollup-batch-impl datasource rollup-batch offset-map group-id {}))
  ([datasource rollup-batch offset-map group-id opts]
   (process-rollup-batch-impl datasource rollup-batch offset-map group-id opts)))

(defn- process-rollup-batch-impl
  "Implementation of `process-rollup-batch!`; both arities delegate here for
  the same with-redefs safety as `process-batch-impl`."
  [datasource rollup-batch offset-map group-id
   {:keys [rollup-store-factory offset-store-factory]
    :or {rollup-store-factory rollup-store/jdbc-rollup-store
         offset-store-factory offset-store/jdbc-consumer-offset-store}}]
   (try
     (jdbc/with-transaction [tx datasource {:isolation :serializable}]
       (let [rollups (rollup-store-factory tx)
             offsets (offset-store-factory tx)]
         (doseq [^org.apache.kafka.clients.consumer.ConsumerRecord r rollup-batch
                 :let [record ^GenericRecord (.value r)
                       rollup-type (utf8->string (.get record "rollup_type"))
                       metrics (avro-rollup->metrics-map record)
                       key-str (str (.key r))
                       parsed (parse-rollup-key key-str rollup-type)]]
           (case rollup-type
             "node"
             (io/upsert-node-rollup! rollups
                                     (:run-id parsed) (:node-id parsed)
                                     metrics)

             "run"
             (io/upsert-run-rollup! rollups
                                    (:run-id parsed)
                                    metrics)

             "user-hour"
             (io/upsert-user-rollup! rollups
                                     (or (some-> (.get record "user_id") utf8->string not-empty)
                                         (:user-id parsed))
                                     (or (some-> (.get record "period_start") utf8->string not-empty)
                                         (:period-start parsed))
                                     (utf8->string (.get record "period_end"))
                                     metrics)

             ;; Unknown rollup type — log and skip
             (println "WARN: unknown rollup_type:" rollup-type
                      "for key:" key-str)))

         ;; Upsert consumer offsets inside the same transaction
         (doseq [[^TopicPartition tp ^OffsetAndMetadata om] offset-map]
           (io/write-consumer-offset! offsets
                                      (.topic tp)
                                      (.partition tp)
                                      group-id
                                      (.offset om)))))
     {:committed true :count (count rollup-batch)}
     (catch Exception e
       (throw (ex-info "process-rollup-batch! failed"
                       {:type ::batch-failed
                        :cause (.getMessage e)}
                       e)))))

(defn start-rollup-consumer!
  "Start a Kafka consumer worker for the rollups topic.

  `config` — full observability config map with :kafka/bootstrap-servers,
             :schema-registry/url, :topics.
  `group-id` — consumer group id string.
  `datasource` — javax.sql.DataSource.

  Subscribes only to the rollups topic and uses process-rollup-batch!.

  Returns a closeable-map with :consumer and :worker keys.
  On close: sets stop-atom, calls .wakeup on consumer, joins worker.

  The worker join budget (10s) is strictly longer than the poll-loop's
  bounded consumer close (5s), so a disconnected broker cannot make the
  worker join time out."
  [config group-id datasource]
  (let [stop-atom (atom false)
        rollups-topic (get (:topics config) :rollups "rollups")
        topic-names {:rollups rollups-topic}
        consumer (doto (make-consumer (assoc config :topics topic-names) group-id)
                   ;; Re-subscribe to only the rollups topic
                   (.unsubscribe)
                   (.subscribe [rollups-topic]))
        worker (system/async-worker
                {:step-fn (fn []
                            (try
                              (poll-loop! consumer datasource group-id
                                          stop-atom topic-names
                                          {:process-fn process-rollup-batch!
                                           :close-timeout-ms 5000})
                              (catch InterruptedException _
                                (throw (InterruptedException.)))
                              (catch Exception e
                                (println "ERROR: rollup consumer worker:" (.getMessage e))
                                (interruptible-sleep! stop-atom 5000)))
                            ;; See start-consumer!: re-assert the interrupt
                            ;; after poll-loop! cleared it, so the
                            ;; async-worker loop terminates on stop.
                            (when @stop-atom
                              (.interrupt (Thread/currentThread))))
                 :join-timeout-ms 10000})]
    {:consumer consumer
     :worker worker
     :closeable
     (reify java.lang.AutoCloseable
       (close [_]
         (reset! stop-atom true)
         (.wakeup consumer)
         (let [c (:closeable worker)]
           (.close ^java.lang.AutoCloseable c))))}))

;; ---------------------------------------------------------------------------
;; ThreadLocalHolder (public access for rebalance listener)
;; ---------------------------------------------------------------------------

(defn ThreadLocalHolder
  "Access the thread-local KafkaConsumer.  Used by rebalance listener
  to seek to DB-stored offsets."
  []
  consumer-thread-local)
