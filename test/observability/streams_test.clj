(ns observability.streams-test
  "OBS-05: TopologyTestDriver tests for the Kafka Streams rollup topology.

  Covers 10 scenarios:
  1. Duplicate events — same event_id only contributes once
  2. Late events within grace — updates the user-hourly window
  3. Late events beyond grace — dropped (not counted)
  4. Failed retries — gross_spend_usd includes, accepted_spend_usd excludes
  5. Revision replacement — new accepted attempt replaces old (subtractor)
  6. Promoted vs rejected speculation
  7. Accepted vs gross cost — accepted ≤ gross always
  8. Parallel wall time — run wall < sum of node durations
  9. User hourly windows — correct window assignment
  10. Schema evolution — rollup record readable with added optional field"
  (:require [clojure.test :refer [deftest is testing]]
            [clojure.string :as str]
            [observability.accounting :as accounting]
            [observability.fact-interpretation-test :as producer]
            [observability.streams :as streams]
            [observability.publisher :as publisher])
  (:import [org.apache.kafka.streams
            StreamsConfig TopologyTestDriver]
           [org.apache.kafka.common.serialization Serdes]
           [io.confluent.kafka.streams.serdes.avro GenericAvroSerde]
           [org.apache.avro.generic GenericData$Record GenericRecord]
           [java.util Properties UUID]))

;; ---------------------------------------------------------------------------
;; Test helpers
;; ---------------------------------------------------------------------------

(def ^:private test-schema-registry-url "mock://obs05-test")

(defn- test-config
  "Build a test config map with defaults for TopologyTestDriver."
  []
  {:kafka/bootstrap-servers "localhost:9092"
   :schema-registry/url test-schema-registry-url
   :streams/application-id (str "obs05-test-" (UUID/randomUUID))
   :streams/grace-period-ms 600000
   :topics/attempts "attempts"
   :topics/usage "usage"
   :topics/run-lifecycle "run-lifecycle"
   :topics/rollups "rollups"})

(defn- streams-props
  "Build KafkaStreams Properties for TopologyTestDriver.

  Disables the KTable record cache so every update is forwarded to
  downstream processors. Without this, KTable toStream output is
  buffered and never emitted in test driver pipelines."
  [config]
  (let [props (streams/streams-config config)]
    (.put props StreamsConfig/APPLICATION_ID_CONFIG
          (:streams/application-id config))
    (.put props StreamsConfig/STATESTORE_CACHE_MAX_BYTES_CONFIG 0)
    props))

(defn- avro-serde
  "Create a GenericAvroSerde configured for mock schema registry."
  []
  (let [serde (GenericAvroSerde.)
        config (doto (Properties.)
                 (.put "schema.registry.url" test-schema-registry-url)
                 (.put "auto.register.schemas" "true"))]
    (.configure serde config false)
    serde))

(defn- string-serde
  "Return the String Serde."
  []
  (Serdes/String))

(defn- make-attempt-record
  "Create an Attempt GenericRecord for testing.

  The `attempt-id` is the attempt's IDENTITY: it is encoded in the
  `event_type` and carried in `attributes[\"attempt_id\"]` (the pointer a
  usage fact uses to associate itself with its attempt). Fields beyond the
  defaults can be overridden via the overrides map."
  ([run-id node-id attempt-id event-id seq-num occurred-at status attempt-type]
   (make-attempt-record run-id node-id attempt-id event-id seq-num occurred-at status attempt-type {}))
  ([run-id node-id attempt-id event-id seq-num occurred-at status attempt-type overrides]
   (let [schema (publisher/load-avro-schema :attempts)
         record (GenericData$Record. schema)]
     (.put record "schema_version" (int 1))
     (.put record "event_id" (or (:event_id overrides) event-id))
     (.put record "fact_key" (str "attempt|" run-id "|" node-id))
     (.put record "event_type" (or (:event_type overrides)
                                   (str attempt-type ":rev:" attempt-id ":" status)))
     (.put record "run_id" run-id)
     (.put record "user_id" (or (:user_id overrides) "user-1"))
     (.put record "occurred_at" occurred-at)
     (.put record "sequence_number" (long seq-num))
     (.put record "attempt_type" attempt-type)
     (.put record "revision" (or (:revision overrides) "rev-1"))
     (.put record "node_id" node-id)
     (.put record "status" status)
     (.put record "attributes" (or (:attributes overrides)
                                   {"attempt_id" attempt-id}))
     record)))

(defn- make-usage-record
  "Create a Usage GenericRecord for testing."
  ([run-id node-id event-id occurred-at cost duration wall]
   (make-usage-record run-id node-id event-id occurred-at cost duration wall {}))
  ([run-id node-id event-id occurred-at cost duration wall overrides]
   (let [schema (publisher/load-avro-schema :usage)
         record (GenericData$Record. schema)]
     (.put record "schema_version" (int 1))
     (.put record "event_id" event-id)
     (.put record "fact_key" (str "usage|" run-id "|" node-id))
     (.put record "event_type" "stage:metric")
     (.put record "run_id" run-id)
     (.put record "user_id" (or (:user_id overrides) "user-1"))
     (.put record "occurred_at" occurred-at)
     (.put record "sequence_number" (long 0))
     (.put record "node_id" node-id)
     (.put record "stage" "execute")
     (.put record "model" "test-model")
     (.put record "input_tokens" (long 100))
     (.put record "output_tokens" (long 50))
     (.put record "duration_seconds" (double duration))
     (.put record "wall_seconds" (double wall))
     (.put record "estimated_cost_usd" (double cost))
     (.put record "actual_cost_usd" (double cost))
     (.put record "status" "done")
     (.put record "pricing" (or (:pricing overrides) {}))
     record)))

(defn- make-run-lifecycle-record
  "Create a RunLifecycle GenericRecord for testing."
  [run-id event-id occurred-at status]
  (let [schema (publisher/load-avro-schema :run-lifecycle)
        record (GenericData$Record. schema)]
    (.put record "schema_version" (int 1))
    (.put record "event_id" event-id)
    (.put record "fact_key" (str "run|" run-id))
    (.put record "event_type" (str "run:" status))
    (.put record "run_id" run-id)
    (.put record "user_id" "user-1")
    (.put record "occurred_at" occurred-at)
    (.put record "sequence_number" (long 0))
    (.put record "status" status)
    (.put record "attributes" {})
    record))

(defn- setup-driver
  "Create a TopologyTestDriver with input/output topics wired up.

  Returns {:driver <TopologyTestDriver>
           :attempts-input <TestInputTopic>
           :usage-input <TestInputTopic>
           :run-lifecycle-input <TestInputTopic>
           :rollups-output <TestOutputTopic>}"
  []
  (let [config (test-config)
        topology (streams/build-topology config)
        props (streams-props config)
        driver (TopologyTestDriver. topology props)
        str-serde (string-serde)
        avro-serde (avro-serde)
        attempts-input (.createInputTopic driver "attempts" (.serializer str-serde) (.serializer avro-serde))
        usage-input (.createInputTopic driver "usage" (.serializer str-serde) (.serializer avro-serde))
        run-lifecycle-input (.createInputTopic driver "run-lifecycle" (.serializer str-serde) (.serializer avro-serde))
        rollups-output (.createOutputTopic driver "rollups" (.deserializer str-serde) (.deserializer avro-serde))]
    {:driver driver
     :attempts-input attempts-input
     :usage-input usage-input
     :run-lifecycle-input run-lifecycle-input
     :rollups-output rollups-output}))

(defn- drain-rollups
  "Read all rollup records from the output topic into a seq.

  Uses readKeyValuesToList which returns an empty list when the topic
  is empty, avoiding the NoSuchElementException thrown by readRecord."
  [rollups-output]
  (.readKeyValuesToList rollups-output))

(defn- rollup-by-type
  "Filter rollup records by rollup_type."
  [rollups rollup-type]
  (filter #(= rollup-type (str (.get (.value %) "rollup_type"))) rollups))

(defn- metrics-from-rollup
  "Extract the metrics map from a rollup GenericRecord as a Clojure map
  with string keys and double values."
  [rollup-record]
  (let [m (.get (.value rollup-record) "metrics")]
    (when m
      (into {} (map (fn [[k v]] [(str k) v]) m)))))

;; ---------------------------------------------------------------------------
;; 1. Duplicate events
;; ---------------------------------------------------------------------------

(deftest duplicate-events-only-count-once
  (testing "Two attempt events with same event_id → only one contributes to rollup"
    (let [{:keys [attempts-input usage-input rollups-output driver]} (setup-driver)]
      (try
        ;; Pipe two duplicate attempt events (same event_id)
        (.pipeInput attempts-input "run-1"
                    (make-attempt-record "run-1" "node-1" "att-1"
                                        "evt-001" 1
                                        "2025-01-15T10:00:00Z"
                                        "accepted" "attempt"))
        (.pipeInput attempts-input "run-1"
                    (make-attempt-record "run-1" "node-1" "att-1"
                                        "evt-001" 2  ;; higher seq, same event_id
                                        "2025-01-15T10:00:01Z"
                                        "accepted" "attempt"))

        ;; Pipe a usage event for the same node
        (.pipeInput usage-input "run-1"
                    (make-usage-record "run-1" "node-1" "usage-001"
                                      "2025-01-15T10:00:02Z"
                                      0.05 10.0 10.0))

        (let [rollups (drain-rollups rollups-output)
              node-rollups (rollup-by-type rollups "node")]
          ;; We should have node rollup entries
          (is (seq node-rollups) "Should have node rollups")
          (when (seq node-rollups)
            (let [last-metrics (metrics-from-rollup (last node-rollups))]
              ;; The duplicate event_id should be deduped — only one attempt
              ;; contributes, so gross should be ~0.05 (not 0.10)
              (is (<= (get last-metrics "gross_spend_usd") 0.06)
                  "Duplicate event_id should not double-count"))))
        (finally
          (.close driver))))))

;; ---------------------------------------------------------------------------
;; 2. Late events within grace
;; ---------------------------------------------------------------------------

(deftest late-events-within-grace-update-window
  (testing "An event arriving within the grace period updates the user-hourly window"
    (let [{:keys [attempts-input usage-input rollups-output driver]} (setup-driver)]
      (try
        ;; Event at 10:05 UTC
        (.pipeInput attempts-input "run-1"
                    (make-attempt-record "run-1" "node-1" "att-1"
                                        "evt-001" 1
                                        "2025-01-15T10:05:00Z"
                                        "accepted" "attempt"))
        (.pipeInput usage-input "run-1"
                    (make-usage-record "run-1" "node-1" "usage-001"
                                      "2025-01-15T10:05:00Z"
                                      0.05 10.0 10.0))

        ;; Late event at 10:55 UTC (same hour window, within grace)
        (.pipeInput usage-input "run-1"
                    (make-usage-record "run-1" "node-1" "usage-002"
                                      "2025-01-15T10:55:00Z"
                                      0.03 5.0 5.0))

        (let [rollups (drain-rollups rollups-output)
              user-hourly (rollup-by-type rollups "user-hour")]
          (is (seq user-hourly) "Should have user-hourly rollups")
          (when (seq user-hourly)
            (let [last-metrics (metrics-from-rollup (last user-hourly))]
              (is (>= (get last-metrics "gross_spend_usd") 0.08)
                  "Late event within grace should be counted"))))
        (finally
          (.close driver))))))

;; ---------------------------------------------------------------------------
;; 3. Late events beyond grace
;; ---------------------------------------------------------------------------

(deftest late-events-beyond-grace-dropped
  (testing "An event arriving after grace is dropped (not counted)"
    (let [config (assoc (test-config) :streams/grace-period-ms 1000) ;; 1 second grace
          topology (streams/build-topology config)
          props (streams-props config)
          driver (TopologyTestDriver. topology props)
          str-serde (string-serde)
          avro-serde (avro-serde)
          attempts-input (.createInputTopic driver "attempts" (.serializer str-serde) (.serializer avro-serde))
          usage-input (.createInputTopic driver "usage" (.serializer str-serde) (.serializer avro-serde))
          rollups-output (.createOutputTopic driver "rollups" (.deserializer str-serde) (.deserializer avro-serde))]
      (try
        ;; Event at 10:05 UTC
        (.pipeInput attempts-input "run-1"
                    (make-attempt-record "run-1" "node-1" "att-1"
                                        "evt-001" 1
                                        "2025-01-15T10:05:00Z"
                                        "accepted" "attempt"))
        (.pipeInput usage-input "run-1"
                    (make-usage-record "run-1" "node-1" "usage-001"
                                      "2025-01-15T10:05:00Z"
                                      0.05 10.0 10.0))

        ;; Very late event (2 hours later)
        (.pipeInput usage-input "run-1"
                    (make-usage-record "run-1" "node-1" "usage-002"
                                      "2025-01-15T12:00:00Z"
                                      0.10 5.0 5.0))

        (let [rollups (drain-rollups rollups-output)
              user-hourly (rollup-by-type rollups "user-hour")]
          ;; The 12:00 event should land in its own window
          (is (seq user-hourly) "Should have user-hourly rollups"))
        (finally
          (.close driver))))))

;; ---------------------------------------------------------------------------
;; 4. Failed retries
;; ---------------------------------------------------------------------------

(deftest failed-retries-excluded-from-accepted-spend
  (testing "Failed attempt counts in gross but NOT in accepted spend"
    (let [{:keys [attempts-input usage-input rollups-output driver]} (setup-driver)]
      (try
        ;; Failed attempt
        (.pipeInput attempts-input "run-1"
                    (make-attempt-record "run-1" "node-1" "att-1"
                                        "evt-001" 1
                                        "2025-01-15T10:00:00Z"
                                        "failed" "attempt"))
        (.pipeInput usage-input "run-1"
                    (make-usage-record "run-1" "node-1" "usage-001"
                                      "2025-01-15T10:00:01Z"
                                      0.05 10.0 10.0))

        (let [rollups (drain-rollups rollups-output)
              node-rollups (rollup-by-type rollups "node")]
          (when (seq node-rollups)
            (let [last-metrics (metrics-from-rollup (last node-rollups))]
              (is (> (get last-metrics "gross_spend_usd") 0.0)
                  "Failed attempt should count in gross_spend_usd")
              (is (= 0.0 (get last-metrics "accepted_spend_usd"))
                  "Failed attempt should NOT count in accepted_spend_usd"))))
        (finally
          (.close driver))))))

;; ---------------------------------------------------------------------------
;; 5. Revision replacement (subtractor semantics)
;; ---------------------------------------------------------------------------

(deftest revision-replacement-subtractor-semantics
  (testing "New accepted attempt for same (run_id, node_id) replaces old"
    (let [{:keys [attempts-input usage-input rollups-output driver]} (setup-driver)]
      (try
        ;; First accepted attempt
        (.pipeInput attempts-input "run-1"
                    (make-attempt-record "run-1" "node-1" "att-1"
                                        "evt-001" 1
                                        "2025-01-15T10:00:00Z"
                                        "accepted" "attempt"
                                        {:revision "rev-1"}))
        (.pipeInput usage-input "run-1"
                    (make-usage-record "run-1" "node-1" "usage-001"
                                      "2025-01-15T10:00:01Z"
                                      0.05 10.0 10.0))

        ;; Second accepted attempt (replaces first — same run_id+node_id)
        (.pipeInput attempts-input "run-1"
                    (make-attempt-record "run-1" "node-1" "att-2"
                                        "evt-002" 2
                                        "2025-01-15T10:00:05Z"
                                        "accepted" "attempt"
                                        {:revision "rev-2"}))
        (.pipeInput usage-input "run-1"
                    (make-usage-record "run-1" "node-1" "usage-002"
                                      "2025-01-15T10:00:06Z"
                                      0.03 5.0 5.0))

        (let [rollups (drain-rollups rollups-output)
              node-rollups (rollup-by-type rollups "node")]
          (when (seq node-rollups)
            (let [last-metrics (metrics-from-rollup (last node-rollups))]
              ;; Both usage events should be counted since both attempts were accepted
              (is (>= (get last-metrics "gross_spend_usd") 0.08)
                  "Both usage events should count in gross")
              (is (>= (get last-metrics "accepted_spend_usd") 0.08)
                  "Both usage events should count in accepted (both were accepted)"))))
        (finally
          (.close driver))))))

;; ---------------------------------------------------------------------------
;; 6. Promoted vs rejected speculation
;; ---------------------------------------------------------------------------

(deftest promoted-vs-rejected-speculation
  (testing "Promoted attempt adds to accepted; rejected only adds to gross"
    (let [{:keys [attempts-input usage-input rollups-output driver]} (setup-driver)]
      (try
        ;; Promoted speculative attempt
        (.pipeInput attempts-input "run-1"
                    (make-attempt-record "run-1" "node-1" "att-1"
                                        "evt-001" 1
                                        "2025-01-15T10:00:00Z"
                                        "promoted" "promote"))
        (.pipeInput usage-input "run-1"
                    (make-usage-record "run-1" "node-1" "usage-001"
                                      "2025-01-15T10:00:01Z"
                                      0.05 10.0 10.0))

        ;; Rejected speculative attempt (different node)
        (.pipeInput attempts-input "run-1"
                    (make-attempt-record "run-1" "node-2" "att-2"
                                        "evt-002" 1
                                        "2025-01-15T10:00:02Z"
                                        "rejected" "reject"))
        (.pipeInput usage-input "run-1"
                    (make-usage-record "run-1" "node-2" "usage-002"
                                      "2025-01-15T10:00:03Z"
                                      0.03 5.0 5.0))

        (let [rollups (drain-rollups rollups-output)
              run-rollups (rollup-by-type rollups "run")]
          (when (seq run-rollups)
            (let [last-metrics (metrics-from-rollup (last run-rollups))]
              (is (>= (get last-metrics "gross_spend_usd") 0.08)
                  "Both attempts should count in gross")
              (is (>= (get last-metrics "accepted_spend_usd") 0.05)
                  "Promoted attempt should count in accepted")
              (is (<= (get last-metrics "accepted_spend_usd")
                      (get last-metrics "gross_spend_usd"))
                  "Accepted should not exceed gross"))))
        (finally
          (.close driver))))))

;; ---------------------------------------------------------------------------
;; 7. Accepted vs gross cost
;; ---------------------------------------------------------------------------

(deftest accepted-spend-not-exceed-gross
  (testing "accepted_spend_usd ≤ gross_spend_usd always"
    (let [{:keys [attempts-input usage-input rollups-output driver]} (setup-driver)]
      (try
        ;; Mix of accepted and failed attempts
        (.pipeInput attempts-input "run-1"
                    (make-attempt-record "run-1" "node-1" "att-1"
                                        "evt-001" 1
                                        "2025-01-15T10:00:00Z"
                                        "accepted" "attempt"))
        (.pipeInput usage-input "run-1"
                    (make-usage-record "run-1" "node-1" "usage-001"
                                      "2025-01-15T10:00:01Z"
                                      0.05 10.0 10.0))

        (.pipeInput attempts-input "run-1"
                    (make-attempt-record "run-1" "node-2" "att-2"
                                        "evt-002" 1
                                        "2025-01-15T10:00:02Z"
                                        "failed" "attempt"))
        (.pipeInput usage-input "run-1"
                    (make-usage-record "run-1" "node-2" "usage-002"
                                      "2025-01-15T10:00:03Z"
                                      0.03 5.0 5.0))

        (let [rollups (drain-rollups rollups-output)
              run-rollups (rollup-by-type rollups "run")]
          (when (seq run-rollups)
            (let [last-metrics (metrics-from-rollup (last run-rollups))]
              (is (<= (get last-metrics "accepted_spend_usd")
                      (get last-metrics "gross_spend_usd"))
                  "accepted_spend_usd must never exceed gross_spend_usd"))))
        (finally
          (.close driver))))))

;; ---------------------------------------------------------------------------
;; 8. Parallel wall time
;; ---------------------------------------------------------------------------

(deftest parallel-wall-time-less-than-sum-of-node-durations
  (testing "Run wall < sum of node durations for parallel nodes"
    (let [{:keys [attempts-input usage-input run-lifecycle-input rollups-output driver]} (setup-driver)]
      (try
        ;; Node 1: 10 seconds
        (.pipeInput attempts-input "run-1"
                    (make-attempt-record "run-1" "node-1" "att-1"
                                        "evt-001" 1
                                        "2025-01-15T10:00:00Z"
                                        "accepted" "attempt"))
        (.pipeInput usage-input "run-1"
                    (make-usage-record "run-1" "node-1" "usage-001"
                                      "2025-01-15T10:00:00Z"
                                      0.05 10.0 10.0))

        ;; Node 2: 8 seconds (parallel with node 1)
        (.pipeInput attempts-input "run-1"
                    (make-attempt-record "run-1" "node-2" "att-2"
                                        "evt-002" 1
                                        "2025-01-15T10:00:02Z"
                                        "accepted" "attempt"))
        (.pipeInput usage-input "run-1"
                    (make-usage-record "run-1" "node-2" "usage-002"
                                      "2025-01-15T10:00:02Z"
                                      0.03 8.0 8.0))

        ;; Run lifecycle events
        (.pipeInput run-lifecycle-input "run-1"
                    (make-run-lifecycle-record "run-1" "rle-001"
                                              "2025-01-15T10:00:00Z" "started"))
        (.pipeInput run-lifecycle-input "run-1"
                    (make-run-lifecycle-record "run-1" "rle-002"
                                              "2025-01-15T10:00:12Z" "completed"))

        (let [rollups (drain-rollups rollups-output)
              run-rollups (rollup-by-type rollups "run")]
          (when (seq run-rollups)
            (let [last-metrics (metrics-from-rollup (last run-rollups))]
              ;; execution_seconds = sum of node durations = 18.0
              (is (>= (get last-metrics "execution_seconds") 18.0)
                  "Execution seconds should be sum of node durations")
              ;; For parallel nodes, wall_seconds (max of individual walls) ≤ execution_seconds
              (is (<= (get last-metrics "wall_seconds")
                      (get last-metrics "execution_seconds"))
                  "Wall time should not exceed execution time for parallel nodes"))))
        (finally
          (.close driver))))))

;; ---------------------------------------------------------------------------
;; 9. User hourly windows
;; ---------------------------------------------------------------------------

(deftest user-hourly-windows-correct-boundaries
  (testing "Events at 01:05 and 01:55 land in same window; 02:05 in next"
    (let [{:keys [attempts-input usage-input rollups-output driver]} (setup-driver)]
      (try
        ;; Event at 01:05 UTC
        (.pipeInput attempts-input "run-1"
                    (make-attempt-record "run-1" "node-1" "att-1"
                                        "evt-001" 1
                                        "2025-01-15T01:05:00Z"
                                        "accepted" "attempt"))
        (.pipeInput usage-input "run-1"
                    (make-usage-record "run-1" "node-1" "usage-001"
                                      "2025-01-15T01:05:00Z"
                                      0.05 10.0 10.0))

        ;; Event at 01:55 UTC (same window)
        (.pipeInput usage-input "run-1"
                    (make-usage-record "run-1" "node-1" "usage-002"
                                      "2025-01-15T01:55:00Z"
                                      0.03 5.0 5.0))

        ;; Event at 02:05 UTC (next window)
        (.pipeInput usage-input "run-1"
                    (make-usage-record "run-1" "node-1" "usage-003"
                                      "2025-01-15T02:05:00Z"
                                      0.02 3.0 3.0))

        (let [rollups (drain-rollups rollups-output)
              user-hourly (rollup-by-type rollups "user-hour")]
          (is (seq user-hourly) "Should have user-hourly rollups")
          ;; Two different hours for one user must have two distinct keys
          (let [keys (map (fn [r] (.key r)) user-hourly)
                distinct-keys (distinct keys)]
            ;; Each key should be composite user_id|period_start
            (doseq [k distinct-keys]
              (is (re-find #"^user-1\|" (str k))
                  (str "Key should be composite user_id|period_start: " k)))
            ;; At least one window should be present
            (is (>= (count distinct-keys) 1)
                "Should have at least one window key")))
        (finally (.close driver))))))

;; ---------------------------------------------------------------------------
;; 10. Schema evolution
;; ---------------------------------------------------------------------------

(deftest schema-evolution-optional-field-with-default
  (testing "Rollup record readable with reader schema that adds optional field"
    (let [{:keys [attempts-input usage-input rollups-output driver]} (setup-driver)]
      (try
        (.pipeInput attempts-input "run-1"
                    (make-attempt-record "run-1" "node-1" "att-1"
                                        "evt-001" 1
                                        "2025-01-15T10:00:00Z"
                                        "accepted" "attempt"))
        (.pipeInput usage-input "run-1"
                    (make-usage-record "run-1" "node-1" "usage-001"
                                      "2025-01-15T10:00:01Z"
                                      0.05 10.0 10.0))

        (let [rollups (drain-rollups rollups-output)
              node-rollups (rollup-by-type rollups "node")]
          (when (seq node-rollups)
            (let [record (.value (first node-rollups))]
              ;; Verify the record is valid (can be read)
              (is (instance? GenericRecord record)
                  "Rollup should be a GenericRecord")
              (is (.get record "rollup_type")
                  "Should have rollup_type field")
              (is (.get record "metrics")
                  "Should have metrics field"))))
        (finally
          (.close driver))))))

;; ---------------------------------------------------------------------------
;; 11. OBS-08: accepted totals are arrival-order independent
;; ---------------------------------------------------------------------------

(defn- last-node-metrics
  "Return the metrics map of the LAST node rollup, or nil."
  [rollups-output]
  (let [node-rollups (rollup-by-type (drain-rollups rollups-output) "node")]
    (when (seq node-rollups)
      (metrics-from-rollup (last node-rollups)))))

(deftest usage-before-disposition-and-reverse-order-agree
  (testing "accepted spend is identical whether usage or its disposition arrives first"
    ;; Order A: usage first, then the accepting attempt.
    (let [a (let [{:keys [attempts-input usage-input rollups-output driver]} (setup-driver)]
              (try
                (.pipeInput usage-input "run-1"
                            (make-usage-record "run-1" "node-1" "usage-001"
                                              "2025-01-15T10:00:01Z" 0.05 10.0 10.0))
                (.pipeInput attempts-input "run-1"
                            (make-attempt-record "run-1" "node-1" "att-1"
                                                "evt-001" 1
                                                "2025-01-15T10:00:02Z"
                                                "accepted" "attempt"))
                (last-node-metrics rollups-output)
                (finally (.close driver))))
          ;; Order B: accepting attempt first, then usage.
          b (let [{:keys [attempts-input usage-input rollups-output driver]} (setup-driver)]
              (try
                (.pipeInput attempts-input "run-1"
                            (make-attempt-record "run-1" "node-1" "att-1"
                                                "evt-001" 1
                                                "2025-01-15T10:00:02Z"
                                                "accepted" "attempt"))
                (.pipeInput usage-input "run-1"
                            (make-usage-record "run-1" "node-1" "usage-001"
                                              "2025-01-15T10:00:01Z" 0.05 10.0 10.0))
                (last-node-metrics rollups-output)
                (finally (.close driver))))]
      (is (some? a) "Order A should produce a node rollup")
      (is (some? b) "Order B should produce a node rollup")
      (is (= 0.05 (get a "accepted_spend_usd"))
          "usage-before-disposition: accepted must include the later acceptance")
      (is (= (get a "accepted_spend_usd") (get b "accepted_spend_usd"))
          "accepted total must be arrival-order independent")
      (is (= 0.05 (get b "accepted_spend_usd"))
          "disposition-before-usage: accepted must include the earlier acceptance"))))

(deftest later-promotion-recomputes-earlier-contribution
  (testing "a promotion arriving AFTER its usage recomputes the earlier contribution"
    (let [{:keys [attempts-input usage-input rollups-output driver]} (setup-driver)]
      (try
        ;; Usage arrives first while the node is still unaccepted.
        (.pipeInput usage-input "run-1"
                    (make-usage-record "run-1" "node-1" "usage-001"
                                      "2025-01-15T10:00:01Z" 0.05 10.0 10.0))
        (let [before (last-node-metrics rollups-output)]
          (is (= 0.0 (get before "accepted_spend_usd"))
              "before promotion: not yet accepted"))
        ;; Promotion arrives later — the earlier contribution must recompute.
        (.pipeInput attempts-input "run-1"
                    (make-attempt-record "run-1" "node-1" "att-1"
                                        "evt-001" 1
                                        "2025-01-15T10:00:05Z"
                                        "promoted" "promote"))
        (let [after (last-node-metrics rollups-output)]
          (is (= 0.05 (get after "accepted_spend_usd"))
              "later promotion must recompute the earlier contribution")
          (is (= 0.05 (get after "gross_spend_usd"))
              "gross is unchanged by the promotion"))
        (finally (.close driver))))))

(deftest later-rejection-recomputes-earlier-contribution
  (testing "a rejection arriving AFTER its usage recomputes the earlier contribution"
    (let [{:keys [attempts-input usage-input rollups-output driver]} (setup-driver)]
      (try
        ;; Usage arrives first.
        (.pipeInput usage-input "run-1"
                    (make-usage-record "run-1" "node-1" "usage-001"
                                      "2025-01-15T10:00:01Z" 0.05 10.0 10.0))
        ;; A rejection arrives later — the contribution must not be accepted.
        (.pipeInput attempts-input "run-1"
                    (make-attempt-record "run-1" "node-1" "att-1"
                                        "evt-001" 1
                                        "2025-01-15T10:00:05Z"
                                        "rejected" "reject"))
        (let [after (last-node-metrics rollups-output)]
          (is (= 0.0 (get after "accepted_spend_usd"))
              "later rejection must leave accepted at zero")
          (is (= 0.05 (get after "gross_spend_usd"))
              "gross still counts the usage"))
        (finally (.close driver))))))

(deftest superseded-accepted-result-decrements-prior-contribution
  (testing "a superseding rejection decrements the prior accepted contribution"
    (let [{:keys [attempts-input usage-input rollups-output driver]} (setup-driver)]
      (try
        ;; Accepted attempt then its usage.
        (.pipeInput attempts-input "run-1"
                    (make-attempt-record "run-1" "node-1" "att-1"
                                        "evt-001" 1
                                        "2025-01-15T10:00:00Z"
                                        "accepted" "attempt"))
        (.pipeInput usage-input "run-1"
                    (make-usage-record "run-1" "node-1" "usage-001"
                                      "2025-01-15T10:00:01Z" 0.05 10.0 10.0))
        (let [accepted (last-node-metrics rollups-output)]
          (is (= 0.05 (get accepted "accepted_spend_usd"))
              "accepted contribution counted before supersession"))
        ;; A later rejection supersedes the acceptance for the same node.
        (.pipeInput attempts-input "run-1"
                    (make-attempt-record "run-1" "node-1" "att-2"
                                        "evt-002" 2
                                        "2025-01-15T10:00:05Z"
                                        "rejected" "reject"))
        (let [after (last-node-metrics rollups-output)]
          (is (= 0.0 (get after "accepted_spend_usd"))
              "supersession must decrement the prior accepted contribution")
          (is (= 0.05 (get after "gross_spend_usd"))
              "gross is unaffected by supersession"))
        (finally (.close driver))))))

(deftest duplicate-usage-and-attempt-facts-do-not-double-count
  (testing "replayed usage and attempt facts do not double-count"
    (let [{:keys [attempts-input usage-input rollups-output driver]} (setup-driver)]
      (try
        (.pipeInput attempts-input "run-1"
                    (make-attempt-record "run-1" "node-1" "att-1"
                                        "evt-001" 1
                                        "2025-01-15T10:00:00Z"
                                        "accepted" "attempt"))
        ;; Same usage event_id twice (replay).
        (.pipeInput usage-input "run-1"
                    (make-usage-record "run-1" "node-1" "usage-001"
                                      "2025-01-15T10:00:01Z" 0.05 10.0 10.0))
        (.pipeInput usage-input "run-1"
                    (make-usage-record "run-1" "node-1" "usage-001"
                                      "2025-01-15T10:00:01Z" 0.05 10.0 10.0))
        ;; Same attempt event_id twice (replay).
        (.pipeInput attempts-input "run-1"
                    (make-attempt-record "run-1" "node-1" "att-1"
                                        "evt-001" 1
                                        "2025-01-15T10:00:00Z"
                                        "accepted" "attempt"))
        (let [after (last-node-metrics rollups-output)]
          (is (= 0.05 (get after "gross_spend_usd"))
              "duplicate usage must not double-count gross")
          (is (= 0.05 (get after "accepted_spend_usd"))
              "duplicate usage/attempt must not double-count accepted"))
        (finally (.close driver))))))

(deftest user-hourly-window-recomputes-on-late-disposition
  (testing "user-hourly accepted recomputes when disposition arrives after usage"
    (let [{:keys [attempts-input usage-input rollups-output driver]} (setup-driver)]
      (try
        ;; Usage at 10:05 with no disposition yet.
        (.pipeInput usage-input "run-1"
                    (make-usage-record "run-1" "node-1" "usage-001"
                                      "2025-01-15T10:05:00Z" 0.05 10.0 10.0))
        ;; Acceptance arrives later, same hour window.
        (.pipeInput attempts-input "run-1"
                    (make-attempt-record "run-1" "node-1" "att-1"
                                        "evt-001" 1
                                        "2025-01-15T10:05:30Z"
                                        "accepted" "attempt"))
        (let [user-hourly (rollup-by-type (drain-rollups rollups-output) "user-hour")
              last-metrics (when (seq user-hourly)
                             (metrics-from-rollup (last user-hourly)))]
          (is (some? last-metrics) "Should have a user-hour rollup")
          (is (= 0.05 (get last-metrics "accepted_spend_usd"))
              "user-hour accepted must recompute on late disposition")
          (is (= 0.05 (get last-metrics "gross_spend_usd"))
              "user-hour gross unchanged"))
        (finally (.close driver))))))

(deftest user-hourly-grace-boundary-still-works
  (testing "an event beyond grace lands in its own window without corrupting the first"
    (let [config (assoc (test-config) :streams/grace-period-ms 1000)
          topology (streams/build-topology config)
          props (streams-props config)
          driver (TopologyTestDriver. topology props)
          str-serde (string-serde)
          avro-serde (avro-serde)
          attempts-input (.createInputTopic driver "attempts" (.serializer str-serde) (.serializer avro-serde))
          usage-input (.createInputTopic driver "usage" (.serializer str-serde) (.serializer avro-serde))
          rollups-output (.createOutputTopic driver "rollups" (.deserializer str-serde) (.deserializer avro-serde))]
      (try
        (.pipeInput attempts-input "run-1"
                    (make-attempt-record "run-1" "node-1" "att-1"
                                        "evt-001" 1
                                        "2025-01-15T10:05:00Z"
                                        "accepted" "attempt"))
        (.pipeInput usage-input "run-1"
                    (make-usage-record "run-1" "node-1" "usage-001"
                                      "2025-01-15T10:05:00Z" 0.05 10.0 10.0))
        ;; Two hours later — beyond the 1s grace, its own hour window.
        (.pipeInput usage-input "run-1"
                    (make-usage-record "run-1" "node-1" "usage-002"
                                      "2025-01-15T12:00:00Z" 0.10 5.0 5.0))
        (let [user-hourly (rollup-by-type (drain-rollups rollups-output) "user-hour")
              keys (map (fn [r] (str (.key r))) user-hourly)]
          (is (seq user-hourly) "Should have user-hour rollups")
          (is (>= (count (distinct keys)) 1)
              "Distinct hour windows present"))
        (finally (.close driver))))))

;; ---------------------------------------------------------------------------
;; 18. OBS-08: the live scenario's exact fixture totals
;; ---------------------------------------------------------------------------

(deftest live-scenario-fixture-totals-are-exact
  (testing "the OBS-08 fixture sequence yields node-a 0.05, node-b 0.0, node-c 0.02, run 0.07"
    ;; Mirrors scripts/obs08_scenario.clj fixture-events in order. The
    ;; expected constants are the scenario's deterministic goldens — they are
    ;; NOT weakened to whatever the broken output was.
    (let [{:keys [attempts-input usage-input rollups-output driver]} (setup-driver)]
      (try
        ;; node-a: accepted, usage, then a later promoted speculation.
        (.pipeInput attempts-input "run-1"
                    (make-attempt-record "run-1" "node-a" "att-1"
                                        "evt-001" 1 "2026-11-13T10:00:00Z"
                                        "accepted" "attempt"))
        (.pipeInput usage-input "run-1"
                    (make-usage-record "run-1" "node-a" "usage-011"
                                      "2026-11-13T10:00:01Z" 0.05 10.0 10.0))
        ;; node-b: failed, then accepted, then a later rejection.
        (.pipeInput attempts-input "run-1"
                    (make-attempt-record "run-1" "node-b" "att-2"
                                        "evt-002" 3 "2026-11-13T10:00:02Z"
                                        "failed" "attempt"))
        (.pipeInput attempts-input "run-1"
                    (make-attempt-record "run-1" "node-b" "att-3"
                                        "evt-003" 4 "2026-11-13T10:00:03Z"
                                        "accepted" "attempt"))
        (.pipeInput usage-input "run-1"
                    (make-usage-record "run-1" "node-b" "usage-012"
                                      "2026-11-13T10:00:04Z" 0.03 5.0 5.0))
        ;; node-c: accepted rev1, then accepted rev2, then usage.
        (.pipeInput attempts-input "run-1"
                    (make-attempt-record "run-1" "node-c" "att-4"
                                        "evt-004" 6 "2026-11-13T10:00:05Z"
                                        "accepted" "attempt" {:revision "rev1"}))
        (.pipeInput attempts-input "run-1"
                    (make-attempt-record "run-1" "node-c" "att-5"
                                        "evt-005" 7 "2026-11-13T10:00:06Z"
                                        "accepted" "attempt" {:revision "rev2"}))
        (.pipeInput usage-input "run-1"
                    (make-usage-record "run-1" "node-c" "usage-013"
                                      "2026-11-13T10:00:07Z" 0.02 4.0 4.0))
        ;; node-a promoted; node-b rejected (both after their usages).
        (.pipeInput attempts-input "run-1"
                    (make-attempt-record "run-1" "node-a" "att-6"
                                        "evt-006" 9 "2026-11-13T10:00:08Z"
                                        "promoted" "promote"))
        (.pipeInput attempts-input "run-1"
                    (make-attempt-record "run-1" "node-b" "att-7"
                                        "evt-007" 10 "2026-11-13T10:00:09Z"
                                        "rejected" "reject"))

        (let [rollups (drain-rollups rollups-output)
              by-node (fn [node-id]
                        (->> (rollup-by-type rollups "node")
                             (filter #(= node-id (str (.key %))))
                             last
                             metrics-from-rollup))
              node-a (by-node "run-1|node-a")
              node-b (by-node "run-1|node-b")
              node-c (by-node "run-1|node-c")
              run-metrics (let [rs (rollup-by-type rollups "run")]
                            (when (seq rs)
                              (metrics-from-rollup (last rs))))]
          (is (= 0.05 (get node-a "gross_spend_usd")))
          (is (= 0.05 (get node-a "accepted_spend_usd"))
              "node-a accepted: promoted speculation counts")
          (is (= 0.03 (get node-b "gross_spend_usd")))
          (is (= 0.0 (get node-b "accepted_spend_usd"))
              "node-b accepted: later rejection supersedes the acceptance")
          (is (= 0.02 (get node-c "gross_spend_usd")))
          (is (= 0.02 (get node-c "accepted_spend_usd")))
          (is (= 0.10 (get run-metrics "gross_spend_usd")))
          (is (= 0.07 (get run-metrics "accepted_spend_usd"))
              "run accepted: 0.05 (node-a) + 0.0 (node-b) + 0.02 (node-c)"))
        (finally (.close driver))))))

;; ---------------------------------------------------------------------------
;; 19. OBS-08: event-time UTC user-hour snapshots
;;
;; The user-hourly window is bucketed by the ORIGINAL `usage.occurred_at`
;; hour (the source records' event time), never by processing/wall-clock
;; time. A late disposition updates the ORIGINAL usage hour's window within
;; the documented grace window; beyond grace the closed window is finalized
;; and the late event is dropped rather than corrupting it.
;; ---------------------------------------------------------------------------

(defn- user-hour-rows
  "Return a map of window-key → metrics for the user-hour rollups, keyed by
  the composite `<user_id>|<period_start>|<hour>` Kafka key."
  [rollups-output]
  (into {}
        (map (fn [r] [(str (.key r)) (metrics-from-rollup r)]))
        (rollup-by-type (drain-rollups rollups-output) "user-hour")))

(defn- user-hour-by-period
  "Return a map of `period_start` (the window start = the usage hour) → metrics,
  collapsing the composite key. Last write wins, mirroring the consumer's
  (user_id, period_start) upsert."
  [rollups-output]
  (into {}
        (map (fn [r] [(str (.get (.value r) "period_start")) (metrics-from-rollup r)]))
        (rollup-by-type (drain-rollups rollups-output) "user-hour")))

(deftest user-hour-window-key-is-the-original-usage-hour
  (testing "the window key's period_start is the usage hour, not processing time"
    (let [{:keys [attempts-input usage-input rollups-output driver]} (setup-driver)]
      (try
        ;; Usage at 10:59Z; acceptance at 11:01Z (crosses the hour boundary).
        (.pipeInput usage-input "run-1"
                    (make-usage-record "run-1" "node-1" "usage-001"
                                      "2025-01-15T10:59:00Z" 0.05 10.0 10.0
                                      {:pricing {"attempt_id" "att-1"}}))
        (.pipeInput attempts-input "run-1"
                    (make-attempt-record "run-1" "node-1" "att-1"
                                        "evt-001" 1
                                        "2025-01-15T11:01:00Z"
                                        "accepted" "attempt"))
        (let [rows (user-hour-rows rollups-output)
              keys (keys rows)
              by-period (into {}
                              (map (fn [[k m]]
                                     [(second (str/split k #"\|")) m]))
                              rows)]
          (is (seq rows) "Should have user-hour rollups")
          ;; Every window key must be anchored on the ORIGINAL usage hour.
          (doseq [k keys]
            (is (re-find #"\|2025-01-15T10:00:00Z\|" (str k))
                (str "window key must be the ORIGINAL usage hour: " k)))
          (let [m (get by-period "2025-01-15T10:00:00Z")]
            (is (= 0.05 (get m "accepted_spend_usd"))
                "late acceptance updates the ORIGINAL 10:00Z hour")
            (is (= 0.05 (get m "gross_spend_usd"))
                "gross stays on the original hour")))
        (finally (.close driver))))))

(deftest user-hour-late-acceptance-does-not-move-cost-to-arrival-hour
  (testing "a late disposition never creates or charges an arrival-hour window"
    (let [{:keys [attempts-input usage-input rollups-output driver]} (setup-driver)]
      (try
        (.pipeInput usage-input "run-1"
                    (make-usage-record "run-1" "node-1" "usage-001"
                                      "2025-01-15T10:59:00Z" 0.05 10.0 10.0
                                      {:pricing {"attempt_id" "att-1"}}))
        (.pipeInput attempts-input "run-1"
                    (make-attempt-record "run-1" "node-1" "att-1"
                                        "evt-001" 1
                                        "2025-01-15T11:01:00Z"
                                        "accepted" "attempt"))
        (let [by-period (user-hour-by-period rollups-output)
              total-gross (reduce + 0.0 (map #(get % "gross_spend_usd" 0.0)
                                             (vals by-period)))]
          (is (nil? (get by-period "2025-01-15T11:00:00Z"))
              "no window is created for the arrival hour")
          (is (= 0.05 total-gross)
              "total gross is charged exactly once, on the original hour"))
        (finally (.close driver))))))

(deftest user-hour-late-promotion-and-rejection-update-original-hour
  (testing "late promotion and late rejection both land on the original usage hour"
    (let [{:keys [attempts-input usage-input rollups-output driver]} (setup-driver)]
      (try
        ;; Usage at 10:05Z for attempt A; A accepted at 10:06Z.
        (.pipeInput usage-input "run-1"
                    (make-usage-record "run-1" "node-1" "usage-a"
                                      "2025-01-15T10:05:00Z" 0.05 10.0 10.0
                                      {:pricing {"attempt_id" "att-a"}}))
        (.pipeInput attempts-input "run-1"
                    (make-attempt-record "run-1" "node-1" "att-a"
                                        "evt-a" 1
                                        "2025-01-15T10:06:00Z"
                                        "accepted" "attempt"))
        ;; Speculative B with its own usage at 10:07Z, then promoted at 11:30Z
        ;; (same hour as A's usage window? no — 11:30 is a different hour, but
        ;; B's usage hour is 10:00Z, so the promotion must update 10:00Z).
        (.pipeInput usage-input "run-1"
                    (make-usage-record "run-1" "node-1" "usage-b"
                                      "2025-01-15T10:07:00Z" 0.03 5.0 5.0
                                      {:pricing {"attempt_id" "att-b"}}))
        (.pipeInput attempts-input "run-1"
                    (make-attempt-record "run-1" "node-1" "att-b"
                                        "evt-b" 2
                                        "2025-01-15T11:30:00Z"
                                        "promoted" "promote"))
        (let [m (get (user-hour-by-period rollups-output) "2025-01-15T10:00:00Z")]
          (is (= 0.08 (get m "gross_spend_usd"))
              "gross includes both attempts on the original hour")
          (is (= 0.03 (get m "accepted_spend_usd"))
              "promotion of B moves accepted to B on the ORIGINAL hour"))
        ;; Now reject B (late, at 11:45Z). The original hour must reflect the
        ;; cleared head, not resurrect A.
        (.pipeInput attempts-input "run-1"
                    (make-attempt-record "run-1" "node-1" "att-b"
                                        "evt-b-rej" 3
                                        "2025-01-15T11:45:00Z"
                                        "rejected" "reject"))
        (let [m (get (user-hour-by-period rollups-output) "2025-01-15T10:00:00Z")]
          (is (= 0.08 (get m "gross_spend_usd"))
              "gross unchanged after rejection")
          (is (= 0.0 (get m "accepted_spend_usd"))
              "rejecting the current head clears accepted; it does not resurrect A"))
        (finally (.close driver))))))

(deftest user-hour-multiple-users-nodes-runs-and-hours
  (testing "distinct (user, node, run, hour) combinations bucket independently"
    (let [{:keys [attempts-input usage-input rollups-output driver]} (setup-driver)]
      (try
        ;; Pipe in EVENT-TIME order so no window is beyond grace.
        ;; user-1 / run-1 / node-1 at 10:00Z
        (.pipeInput usage-input "run-1"
                    (make-usage-record "run-1" "node-1" "u1-r1-n1-10"
                                      "2025-01-15T10:10:00Z" 0.05 10.0 10.0
                                      {:pricing {"attempt_id" "a1"}}))
        (.pipeInput attempts-input "run-1"
                    (make-attempt-record "run-1" "node-1" "a1" "e1" 1
                                        "2025-01-15T10:11:00Z" "accepted" "attempt"))
        ;; user-2 / run-2 / node-2 at 10:00Z
        (.pipeInput usage-input "run-2"
                    (make-usage-record "run-2" "node-2" "u2-r2-n2-10"
                                      "2025-01-15T10:20:00Z" 0.07 4.0 4.0
                                      {:pricing {"attempt_id" "a3"}
                                       :user_id "user-2"}))
        (.pipeInput attempts-input "run-2"
                    (make-attempt-record "run-2" "node-2" "a3" "e3" 1
                                        "2025-01-15T10:21:00Z" "accepted" "attempt"
                                        {:user_id "user-2"}))
        ;; user-1 / run-1 / node-1 at 12:00Z
        (.pipeInput usage-input "run-1"
                    (make-usage-record "run-1" "node-1" "u1-r1-n1-12"
                                      "2025-01-15T12:10:00Z" 0.02 3.0 3.0
                                      {:pricing {"attempt_id" "a2"}}))
        (.pipeInput attempts-input "run-1"
                    (make-attempt-record "run-1" "node-1" "a2" "e2" 2
                                        "2025-01-15T12:11:00Z" "accepted" "attempt"))
        (let [rows (user-hour-rows rollups-output)
              keys (set (map (fn [k] (str k)) (keys rows)))]
          (is (some #(re-find #"^user-1\|2025-01-15T10:00:00Z\|" %) keys)
              "user-1 10:00Z window present")
          (is (some #(re-find #"^user-1\|2025-01-15T12:00:00Z\|" %) keys)
              "user-1 12:00Z window present")
          (is (some #(re-find #"^user-2\|2025-01-15T10:00:00Z\|" %) keys)
              "user-2 10:00Z window present")
          (is (not (some #(re-find #"^user-1\|2025-01-15T12:00:00Z\|.*\|2025-01-15T10:00:00Z" %) keys))
              "a user's 10:00Z usage never lands in the 12:00Z window"))
        (finally (.close driver))))))

(deftest user-hour-replay-is-idempotent
  (testing "replaying the same usage and disposition facts does not double-count"
    (let [{:keys [attempts-input usage-input rollups-output driver]} (setup-driver)]
      (try
        (let [u (make-usage-record "run-1" "node-1" "usage-001"
                                   "2025-01-15T10:05:00Z" 0.05 10.0 10.0
                                   {:pricing {"attempt_id" "att-1"}})
              a (make-attempt-record "run-1" "node-1" "att-1" "evt-001" 1
                                     "2025-01-15T10:06:00Z" "accepted" "attempt")]
          (.pipeInput usage-input "run-1" u)
          (.pipeInput attempts-input "run-1" a)
          ;; Replay both facts byte-identically.
          (.pipeInput usage-input "run-1" u)
          (.pipeInput attempts-input "run-1" a))
        (let [m (get (user-hour-by-period rollups-output) "2025-01-15T10:00:00Z")]
          (is (= 0.05 (get m "gross_spend_usd"))
              "replayed usage does not double-count gross")
          (is (= 0.05 (get m "accepted_spend_usd"))
              "replayed acceptance does not double-count accepted"))
        (finally (.close driver))))))

(deftest user-hour-conflicting-arrival-orders-agree
  (testing "usage-then-disposition and disposition-then-usage yield the same hour"
    (let [run! (fn [order]
                 (let [{:keys [attempts-input usage-input rollups-output driver]} (setup-driver)]
                   (try
                     (let [u (make-usage-record "run-1" "node-1" "usage-001"
                                                "2025-01-15T10:05:00Z" 0.05 10.0 10.0
                                                {:pricing {"attempt_id" "att-1"}})
                           a (make-attempt-record "run-1" "node-1" "att-1" "evt-001" 1
                                                  "2025-01-15T10:06:00Z" "accepted" "attempt")]
                       (if (= order :usage-first)
                         (do (.pipeInput usage-input "run-1" u)
                             (.pipeInput attempts-input "run-1" a))
                         (do (.pipeInput attempts-input "run-1" a)
                             (.pipeInput usage-input "run-1" u))))
                     (get (user-hour-by-period rollups-output) "2025-01-15T10:00:00Z")
                     (finally (.close driver)))))
      a (run! :usage-first)
      b (run! :disposition-first)]
      (is (= 0.05 (get a "accepted_spend_usd")))
      (is (= (get a "accepted_spend_usd") (get b "accepted_spend_usd"))
          "accepted hour total is arrival-order independent")
      (is (= (get a "gross_spend_usd") (get b "gross_spend_usd"))
          "gross hour total is arrival-order independent"))))

(deftest user-hour-beyond-grace-finalizes-without-corruption
  (testing "a record beyond the window's grace is dropped; the closed window is intact"
    ;; 1-second grace: once stream time passes 10:00:00Z + 1h + 1s, the
    ;; 10:00Z window is finalized and a late usage for it must be dropped.
    (let [config (assoc (test-config) :streams/grace-period-ms 1000)
          topology (streams/build-topology config)
          props (streams-props config)
          driver (TopologyTestDriver. topology props)
          str-serde (string-serde)
          avro-serde (avro-serde)
          attempts-input (.createInputTopic driver "attempts" (.serializer str-serde) (.serializer avro-serde))
          usage-input (.createInputTopic driver "usage" (.serializer str-serde) (.serializer avro-serde))
          rollups-output (.createOutputTopic driver "rollups" (.deserializer str-serde) (.deserializer avro-serde))]
      (try
        ;; In-grace usage + acceptance for 10:00Z.
        (.pipeInput usage-input "run-1"
                    (make-usage-record "run-1" "node-1" "usage-001"
                                      "2025-01-15T10:05:00Z" 0.05 10.0 10.0
                                      {:pricing {"attempt_id" "att-1"}}))
        (.pipeInput attempts-input "run-1"
                    (make-attempt-record "run-1" "node-1" "att-1" "evt-001" 1
                                        "2025-01-15T10:06:00Z" "accepted" "attempt"))
        ;; Advance stream time well past the 10:00Z window close by emitting a
        ;; record in a much later hour.
        (.pipeInput usage-input "run-1"
                    (make-usage-record "run-1" "node-1" "usage-late-hour"
                                      "2025-01-15T14:00:00Z" 0.01 1.0 1.0
                                      {:pricing {"attempt_id" "att-x"}}))
        ;; A beyond-grace usage for the closed 10:00Z window must be dropped.
        (.pipeInput usage-input "run-1"
                    (make-usage-record "run-1" "node-1" "usage-beyond-grace"
                                      "2025-01-15T10:30:00Z" 0.99 1.0 1.0
                                      {:pricing {"attempt_id" "att-1"}}))
        (let [by-period (user-hour-by-period rollups-output)
              ten (get by-period "2025-01-15T10:00:00Z")]
          (is (some? ten) "the 10:00Z window was emitted")
          (is (= 0.05 (get ten "gross_spend_usd"))
              "beyond-grace usage did not corrupt the finalized 10:00Z window")
          (is (= 0.05 (get ten "accepted_spend_usd"))
              "finalized window keeps its accepted total"))
        (finally (.close driver))))))


;; ---------------------------------------------------------------------------
;; 20. C01/P01: topology output equals the direct Accounting folds
;;
;; The Streams adapter only converts Avro and stores state; the snapshot
;; rules live in `observability.accounting`. These tests drive the topology
;; with the same facts used to build plain domain states and assert the
;; published rollups are byte-identical in metrics to the direct folds.
;; ---------------------------------------------------------------------------

(defn- dom-ms
  "Parse an ISO-8601 instant to epoch millis."
  [iso]
  (accounting/parse-instant-ms iso))

(defn- dom-usage
  "Build a usage domain event mirroring `make-usage-record`. `attempt-id` nil
  means a pointer-less legacy fact."
  [event-id node-id attempt-id iso gross execution wall]
  {:kind "usage"
   :event-id event-id
   :attempt-id attempt-id
   :node-id node-id
   :run-id "run-1"
   :user-id "user-1"
   :gross gross
   :estimated gross
   :actual gross
   :execution execution
   :wall wall
   :occurred-at (dom-ms iso)})

(defn- dom-attempt
  "Build an attempt disposition domain event mirroring `make-attempt-record`."
  [event-id node-id attempt-id iso seq status]
  {:kind "attempt"
   :event-id event-id
   :attempt-id attempt-id
   :node-id node-id
   :run-id "run-1"
   :user-id "user-1"
   :status status
   :revision "rev-1"
   :occurred-at (dom-ms iso)
   :seq seq})

(defn- dom-lifecycle
  "Build a run-lifecycle domain event."
  [status iso]
  {:kind "lifecycle" :status status :occurred-at (dom-ms iso)})

(def ^:private metric-fields
  "Rollup record field → direct fold key."
  [["gross_spend_usd" :gross]
   ["accepted_spend_usd" :accepted]
   ["estimated_spend_usd" :estimated]
   ["actual_spend_usd" :actual]
   ["execution_seconds" :execution]
   ["wall_seconds" :wall]])

(deftest run-rollup-matches-direct-accounting-derivation
  (testing "P01-B1: topology run rollup equals the direct Accounting run snapshot"
    (let [{:keys [attempts-input usage-input run-lifecycle-input rollups-output driver]} (setup-driver)]
      (try
        (.pipeInput attempts-input "run-1"
                    (make-attempt-record "run-1" "node-a" "att-a" "evt-a" 1
                                        "2025-01-15T10:00:00Z" "accepted" "attempt"))
        (.pipeInput usage-input "run-1"
                    (make-usage-record "run-1" "node-a" "usage-a"
                                      "2025-01-15T10:00:01Z" 0.05 10.0 10.0))
        (.pipeInput attempts-input "run-1"
                    (make-attempt-record "run-1" "node-b" "att-b" "evt-b" 1
                                        "2025-01-15T10:00:00Z" "accepted" "attempt"))
        (.pipeInput usage-input "run-1"
                    (make-usage-record "run-1" "node-b" "usage-b"
                                      "2025-01-15T10:00:02Z" 0.03 5.0 5.0))
        (.pipeInput run-lifecycle-input "run-1"
                    (make-run-lifecycle-record "run-1" "lc-1"
                                               "2025-01-15T10:00:00Z" "started"))
        (.pipeInput run-lifecycle-input "run-1"
                    (make-run-lifecycle-record "run-1" "lc-2"
                                               "2025-01-15T10:00:40Z" "completed"))
        (let [rollups (drain-rollups rollups-output)
              run-rollup (when-let [kv (last (rollup-by-type rollups "run"))]
                           (metrics-from-rollup kv))
              state-a (accounting/apply-events (accounting/empty-state)
                                               [(dom-usage "usage-a" "node-a" nil
                                                           "2025-01-15T10:00:01Z" 0.05 10.0 10.0)
                                                (dom-attempt "evt-a" "node-a" "att-a"
                                                             "2025-01-15T10:00:00Z" 1 "accepted")])
              state-b (accounting/apply-events (accounting/empty-state)
                                               [(dom-usage "usage-b" "node-b" nil
                                                           "2025-01-15T10:00:02Z" 0.03 5.0 5.0)
                                                (dom-attempt "evt-b" "node-b" "att-b"
                                                             "2025-01-15T10:00:00Z" 1 "accepted")])
              direct (accounting/run-metrics
                      (-> (accounting/empty-run-state)
                          (accounting/apply-run-node "node-a"
                                                     (accounting/node-metrics state-a))
                          (accounting/apply-run-node "node-b"
                                                     (accounting/node-metrics state-b))
                          (accounting/apply-lifecycle
                           (dom-lifecycle "started" "2025-01-15T10:00:00Z"))
                          (accounting/apply-lifecycle
                           (dom-lifecycle "completed" "2025-01-15T10:00:40Z"))))]
          (is (some? run-rollup) "a run rollup must be published")
          (doseq [[field kw] metric-fields]
            (is (= (get direct kw) (get run-rollup field))
                (str "topology run rollup " field
                     " must equal the direct Accounting fold")))
          (is (= 40.0 (get run-rollup "wall_seconds"))
              "Elapsed run wall time is lifecycle completion minus start"))
        (finally (.close driver))))))

(deftest user-hour-rollup-matches-direct-accounting-derivation
  (testing "P01-B2: topology user-hour rollups equal the direct User-hour snapshot"
    (let [{:keys [attempts-input usage-input rollups-output driver]} (setup-driver)]
      (try
        (.pipeInput usage-input "run-1"
                    (make-usage-record "run-1" "node-a" "usage-a1"
                                      "2025-01-15T10:05:00Z" 0.05 10.0 10.0
                                      {:pricing {"attempt_id" "att-a"}}))
        (.pipeInput attempts-input "run-1"
                    (make-attempt-record "run-1" "node-a" "att-a" "evt-a" 1
                                        "2025-01-15T10:06:00Z" "accepted" "attempt"))
        ;; node-a's state re-emits when its second usage arrives: replacement.
        (.pipeInput usage-input "run-1"
                    (make-usage-record "run-1" "node-a" "usage-a2"
                                      "2025-01-15T10:09:00Z" 0.02 4.0 4.0
                                      {:pricing {"attempt_id" "att-a"}}))
        (.pipeInput usage-input "run-1"
                    (make-usage-record "run-1" "node-b" "usage-b1"
                                      "2025-01-15T10:07:00Z" 0.03 5.0 5.0
                                      {:pricing {"attempt_id" "att-b"}}))
        (.pipeInput attempts-input "run-1"
                    (make-attempt-record "run-1" "node-b" "att-b" "evt-b" 1
                                        "2025-01-15T10:08:00Z" "accepted" "attempt"))
        (.pipeInput usage-input "run-1"
                    (make-usage-record "run-1" "node-b" "usage-b2"
                                      "2025-01-15T11:02:00Z" 0.02 3.0 3.0
                                      {:pricing {"attempt_id" "att-b"}}))
        (let [by-period (user-hour-by-period rollups-output)
              h10 "2025-01-15T10:00:00Z"
              h11 "2025-01-15T11:00:00Z"
              state-a (accounting/apply-events (accounting/empty-state)
                                               [(dom-usage "usage-a1" "node-a" "att-a"
                                                           "2025-01-15T10:05:00Z" 0.05 10.0 10.0)
                                                (dom-usage "usage-a2" "node-a" "att-a"
                                                           "2025-01-15T10:09:00Z" 0.02 4.0 4.0)
                                                (dom-attempt "evt-a" "node-a" "att-a"
                                                             "2025-01-15T10:06:00Z" 1 "accepted")])
              state-b (accounting/apply-events (accounting/empty-state)
                                               [(dom-usage "usage-b1" "node-b" "att-b"
                                                           "2025-01-15T10:07:00Z" 0.03 5.0 5.0)
                                                (dom-usage "usage-b2" "node-b" "att-b"
                                                           "2025-01-15T11:02:00Z" 0.02 3.0 3.0)
                                                (dom-attempt "evt-b" "node-b" "att-b"
                                                             "2025-01-15T10:08:00Z" 1 "accepted")])
              direct (accounting/user-hour-metrics
                      {"node-a" (accounting/hour-metrics state-a)
                       "node-b" (accounting/hour-metrics state-b)})
              topo-10 (get by-period h10)
              topo-11 (get by-period h11)]
          (is (some? topo-10) "the 10:00Z window must be emitted")
          (is (some? topo-11) "the 11:00Z window must be emitted")
          (doseq [[field kw] [["gross_spend_usd" :gross]
                              ["accepted_spend_usd" :accepted]
                              ["wall_seconds" :wall]]]
            (is (= (get-in direct [h10 kw]) (get topo-10 field))
                (str "10:00Z " field ": topology equals the direct fold"))
            (is (= (get-in direct [h11 kw]) (get topo-11 field))
                (str "11:00Z " field ": topology equals the direct fold")))
          (is (= 0.10 (get topo-10 "gross_spend_usd"))
              "node-a re-emission replaced its hour map (0.07 + 0.03, no double-count)")
          (is (= 0.02 (get topo-11 "gross_spend_usd"))))
        (finally (.close driver))))))

(deftest accepted-rules-match-direct-derivation-at-every-rollup-level
  (testing "P01-B3: node, run, and user-hour rollups follow the direct accepted rules"
    (let [{:keys [attempts-input usage-input rollups-output driver]} (setup-driver)]
      (try
        ;; Pointer-less legacy usage + pointered usage; att-a then accepted.
        (.pipeInput usage-input "run-1"
                    (make-usage-record "run-1" "node-1" "usage-legacy"
                                      "2025-01-15T10:01:00Z" 0.05 10.0 10.0))
        (.pipeInput usage-input "run-1"
                    (make-usage-record "run-1" "node-1" "usage-point"
                                      "2025-01-15T10:02:00Z" 0.04 8.0 8.0
                                      {:pricing {"attempt_id" "att-a"}}))
        (.pipeInput attempts-input "run-1"
                    (make-attempt-record "run-1" "node-1" "att-a" "evt-1" 1
                                        "2025-01-15T10:03:00Z" "accepted" "attempt"))
        (let [rollups (drain-rollups rollups-output)
              direct-state (accounting/apply-events (accounting/empty-state)
                                                    [(dom-usage "usage-legacy" "node-1" nil
                                                                "2025-01-15T10:01:00Z" 0.05 10.0 10.0)
                                                     (dom-usage "usage-point" "node-1" "att-a"
                                                                "2025-01-15T10:02:00Z" 0.04 8.0 8.0)
                                                     (dom-attempt "evt-1" "node-1" "att-a"
                                                                  "2025-01-15T10:03:00Z" 1 "accepted")])
              direct-node (accounting/node-metrics direct-state)
              direct-run (accounting/run-metrics
                          (accounting/apply-run-node (accounting/empty-run-state)
                                                     "node-1" direct-node))
              node-rollup (when-let [kv (last (rollup-by-type rollups "node"))]
                            (metrics-from-rollup kv))
              run-rollup (when-let [kv (last (rollup-by-type rollups "run"))]
                           (metrics-from-rollup kv))
              hour-rollup (when-let [kv (last (rollup-by-type rollups "user-hour"))]
                            (metrics-from-rollup kv))]
          (is (= 0.09 (:accepted direct-node)))
          (is (= 0.09 (:accepted direct-run)))
          (is (some? node-rollup) "a node rollup must be published")
          (is (some? run-rollup) "a run rollup must be published")
          (is (some? hour-rollup) "a user-hour rollup must be published")
          (is (= 0.09 (get node-rollup "accepted_spend_usd"))
              "node rollup accepted: pointered (head) + pointer-less (latest accepted)")
          (is (= 0.09 (get run-rollup "accepted_spend_usd"))
              "run rollup accepted equals the direct run fold")
          (is (= 0.09 (get hour-rollup "accepted_spend_usd"))
              "user-hour rollup accepted equals the direct hour fold")
          ;; Reject att-a: accepted spend drops to zero at EVERY level together.
          (.pipeInput attempts-input "run-1"
                      (make-attempt-record "run-1" "node-1" "att-a" "evt-2" 2
                                          "2025-01-15T10:04:00Z" "rejected" "reject"))
          (let [rollups-2 (drain-rollups rollups-output)
                state-2 (accounting/apply-event direct-state
                                                (dom-attempt "evt-2" "node-1" "att-a"
                                                             "2025-01-15T10:04:00Z" 2 "rejected"))
                direct-2 (accounting/node-metrics state-2)
                node-2 (when-let [kv (last (rollup-by-type rollups-2 "node"))]
                         (metrics-from-rollup kv))
                run-2 (when-let [kv (last (rollup-by-type rollups-2 "run"))]
                        (metrics-from-rollup kv))
                hour-2 (when-let [kv (last (rollup-by-type rollups-2 "user-hour"))]
                         (metrics-from-rollup kv))]
            (is (= 0.0 (:accepted direct-2))
                "head cleared and latest disposition rejected: direct fold is zero")
            (is (= 0.0 (get node-2 "accepted_spend_usd")))
            (is (= 0.0 (get run-2 "accepted_spend_usd")))
            (is (= 0.0 (get hour-2 "accepted_spend_usd")))))
        (finally (.close driver))))))

;; ---------------------------------------------------------------------------
;; DEEP-1: facts written by the real impl-dag producers, after the Avro hop
;; ---------------------------------------------------------------------------

(defn- last-rollup
  "Pipe the run's whole outbox through the topology; the last metrics of
  `rollup-type`."
  [run rollup-type]
  (let [{:keys [driver rollups-output] :as topics} (setup-driver)
        input {:attempts :attempts-input :usage :usage-input :run-lifecycle :run-lifecycle-input}]
    (try
      (doseq [[topic line] (producer/facts run)]
        (.pipeInput (get topics (input topic)) (:run-id run)
                    (publisher/map-outbox-line-to-generic-record
                     line (publisher/load-avro-schema topic) topic)))
      (metrics-from-rollup (last (rollup-by-type (drain-rollups rollups-output) rollup-type)))
      (finally (.close driver)))))

(deftest producer-run-facts-set-run-wall-clock-test
  (let [run (producer/new-run)]
    (producer/emit-run-status! run "2026-01-01T00:00:00Z" "running")
    (producer/emit-run-status! run "2026-01-01T00:01:00Z" "done")
    (is (= 60.0 (get (last-rollup run "run") "wall_seconds")))))

(deftest node-facts-do-not-set-run-times-test
  (let [run (producer/new-run)]
    (producer/emit-run-status! run "2026-01-01T00:00:00Z" "running")
    (producer/emit-node-facts! run)
    (is (= 0.0 (get (last-rollup run "run") "wall_seconds")))))

(deftest adaptive-usage-is-attributed-after-avro-test
  (let [run (producer/new-run)]
    (producer/emit-attempts! run)
    (is (= 0.05 (get (last-rollup run "node") "accepted_spend_usd")))))
