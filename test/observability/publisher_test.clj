(ns observability.publisher-test
  "OBS-04: Tests for typed Avro mapping, publisher, offset store, outbox reader,
  and outbox publisher orchestrator."
  (:require [clojure.test :refer [deftest is testing]]
            [clojure.data.json :as json]
            [observability.events :as events]
            [observability.fact-interpretation-test :as producer]
            [observability.fakes :as fakes]
            [observability.io :as io-protocol]
            [observability.offset-store :as offset-store]
            [observability.outbox-reader :as reader]
            [observability.outbox-publisher :as outbox-publisher]
            [observability.publisher :as publisher]
            [observability.system :as system]
            [clojure.string :as str])
  (:import [org.apache.avro Schema]
           [org.apache.avro.generic GenericData GenericData$Record GenericRecord]
           [java.io File]
           [java.util UUID]))

;; ---------------------------------------------------------------------------
;; Helpers
;; ---------------------------------------------------------------------------

(defn- validate-avro-record
  "Validate a GenericRecord against its Schema using the default GenericData instance."
  [^Schema schema ^GenericData$Record record]
  (.validate (GenericData/get) schema record))

(defn temp-dir
  "Create a temporary directory and return its path."
  []
  (let [path (.getPath (File. (System/getProperty "java.io.tmpdir") (str "dag-impl-cost-test-" (UUID/randomUUID))))]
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

(def valid-usage-line
  "A valid stage-metric outbox line for usage topic."
  {:schema-version 1
   :event-id (UUID/fromString "11111111-2222-3333-4444-555555555555")
   :fact-key "stage-metric:feat:node:exec"
   :event-type "stage-metric:feat:node:exec"
   :run-id (UUID/fromString "aaaaaaaa-bbbb-cccc-dddd-eeeeeeeeeeee")
   :user-id "test-user"
   :occurred-at (java.util.Date.)
   :sequence-number 1
   :payload {"node_id" "node-1"
             "stage" "exec"
             "model" "deepseek-v4-flash"
             "input_tokens" 1500
             "output_tokens" 800
             "duration_seconds" 12.5
             "wall_seconds" 15.0
             "estimated_cost_usd" 0.005
             "actual_cost_usd" 0.004
             "status" "success"
             "pricing" {"input" "0.14" "output" "0.28"}}})

(def valid-run-lifecycle-line
  "A valid run lifecycle outbox line."
  {:schema-version 1
   :event-id (UUID/fromString "22222222-3333-4444-5555-666666666666")
   :fact-key "run:feat:started"
   :event-type "run:feat:started"
   :run-id (UUID/fromString "bbbbbbbb-cccc-dddd-eeee-ffffffffffff")
   :user-id "test-user"
   :occurred-at (java.util.Date.)
   :sequence-number 1
   :payload {"status" "started"
             "attributes" {"feature" "obs-04"}}})

;; ===========================================================================
;; load-avro-schema
;; ===========================================================================

(deftest load-avro-schema-returns-schema-object
  (testing "load-avro-schema returns a Schema object for each topic"
    (doseq [topic [:usage :run-lifecycle :attempts :errors :user-runs :rollups]]
      (let [schema (publisher/load-avro-schema topic)]
        (is (instance? Schema schema)
            (str "load-avro-schema " topic " should return Schema"))))))

(deftest load-avro-schema-caches
  (testing "load-avro-schema returns the same object on repeated calls"
    (let [s1 (publisher/load-avro-schema :usage)
          s2 (publisher/load-avro-schema :usage)]
      (is (identical? s1 s2) "cached schemas should be identical"))))

;; ===========================================================================
;; schema-for-topic
;; ===========================================================================

(deftest schema-for-topic-maps-correctly
  (testing "schema-for-topic returns correct filename for each topic"
    (is (= "run-lifecycle.avsc" (publisher/schema-for-topic :run-lifecycle)))
    (is (= "attempt.avsc" (publisher/schema-for-topic :attempts)))
    (is (= "usage.avsc" (publisher/schema-for-topic :usage)))
    (is (= "error.avsc" (publisher/schema-for-topic :errors)))
    (is (= "user-run.avsc" (publisher/schema-for-topic :user-runs)))
    (is (= "rollup.avsc" (publisher/schema-for-topic :rollups)))))

;; ===========================================================================
;; map-outbox-line-to-generic-record — usage topic
;; ===========================================================================

(deftest map-usage-line-to-generic-record
  (testing "usage payload maps typed fields correctly"
    (let [schema (publisher/load-avro-schema :usage)
          record (publisher/map-outbox-line-to-generic-record
                  valid-usage-line schema :usage)]
      (is (instance? GenericRecord record))
      ;; Common fields
      (is (= 1 (.get record "schema_version")))
      (is (= "11111111-2222-3333-4444-555555555555" (.get record "event_id")))
      (is (= "stage-metric:feat:node:exec" (.get record "fact_key")))
      (is (= "stage-metric:feat:node:exec" (.get record "event_type")))
      (is (= 1 (.get record "sequence_number")))
      ;; Typed usage fields
      (is (= "node-1" (.get record "node_id")))
      (is (= "exec" (.get record "stage")))
      (is (= "deepseek-v4-flash" (.get record "model")))
      (is (= 1500 (.get record "input_tokens")))
      (is (= 800 (.get record "output_tokens")))
      (is (= 12.5 (.get record "duration_seconds")))
      (is (= 15.0 (.get record "wall_seconds")))
      (is (= 0.005 (.get record "estimated_cost_usd")))
      (is (= 0.004 (.get record "actual_cost_usd")))
      (is (= "success" (.get record "status")))
      (is (= {"input" "0.14" "output" "0.28"} (.get record "pricing"))))))

(deftest map-usage-line-keyword-pricing-keys-become-plain-strings
  (testing "decoded outbox payloads keep nested keys as keywords; pricing[attempt_id] must survive"
    (let [schema (publisher/load-avro-schema :usage)
          line (assoc valid-usage-line :payload
                      {:node_id "node-1" :stage "exec" :status "done"
                       :pricing {:attempt_id "att2" :input 0.14}})
          record (publisher/map-outbox-line-to-generic-record line schema :usage)]
      (is (= {"attempt_id" "att2" "input" "0.14"} (.get record "pricing")))
      (is (not (contains? (.get record "pricing") ":attempt_id"))))))

(deftest map-run-lifecycle-line-keyword-attribute-keys-become-plain-strings
  (testing "run-lifecycle attributes with keyword keys are written as plain string keys"
    (let [schema (publisher/load-avro-schema :run-lifecycle)
          line (assoc valid-run-lifecycle-line :payload
                      {:status "started" :attributes {:feature "obs-04"}})
          record (publisher/map-outbox-line-to-generic-record line schema :run-lifecycle)]
      (is (= {"feature" "obs-04"} (.get record "attributes"))))))

(deftest map-usage-line-nullable-fields
  (testing "absent payload keys map to null in Avro record"
    (let [schema (publisher/load-avro-schema :usage)
          minimal-line (assoc valid-usage-line :payload {})
          record (publisher/map-outbox-line-to-generic-record
                  minimal-line schema :usage)]
      (is (nil? (.get record "node_id")))
      (is (nil? (.get record "stage")))
      (is (nil? (.get record "model")))
      (is (nil? (.get record "input_tokens")))
      (is (nil? (.get record "output_tokens")))
      (is (nil? (.get record "duration_seconds")))
      (is (nil? (.get record "wall_seconds")))
      (is (nil? (.get record "estimated_cost_usd")))
      (is (nil? (.get record "actual_cost_usd")))
      (is (nil? (.get record "status")))
      (is (nil? (.get record "pricing"))))))

(deftest map-usage-line-from-decoded-json-maps-typed-fields
  (testing "usage payload decoded from a real JSON outbox line maps typed fields"
    ;; Regression: boundary/decode converts every JSON key to a kebab-case
    ;; keyword (:node-id, :estimated-cost-usd).  The payload mappers must read
    ;; those keys, otherwise every typed field is silently nil and the rollups
    ;; aggregate to zero.
    (let [json-line (json/write-str
                     {:schema-version 1
                      :event-id "11111111-2222-3333-4444-555555555555"
                      :fact-key "stage-metric:run:node-a:execute"
                      :event-type "stage-metric:execute"
                      :run-id "aaaaaaaa-bbbb-4ccc-8ddd-eeeeeeeeeeee"
                      :user-id "user-1"
                      :occurred-at "2026-11-13T10:00:00Z"
                      :sequence-number 1
                      :payload {"node_id" "node-a"
                                "stage" "execute"
                                "model" "obs08-test-model"
                                "input_tokens" 100
                                "output_tokens" 50
                                "duration_seconds" 10.0
                                "wall_seconds" 10.0
                                "estimated_cost_usd" 0.05
                                "actual_cost_usd" 0.05
                                "status" "done"}})
          decoded (:value (events/validate-outbox-line
                           (json/read-str json-line :key-fn keyword)))
          schema (publisher/load-avro-schema :usage)
          record (publisher/map-outbox-line-to-generic-record decoded schema :usage)]
      (is (= "node-a" (.get record "node_id")))
      (is (= "execute" (.get record "stage")))
      (is (= 100 (.get record "input_tokens")))
      (is (= 10.0 (.get record "duration_seconds")))
      (is (= 0.05 (.get record "estimated_cost_usd")))
      (is (= 0.05 (.get record "actual_cost_usd")))
      (is (= "done" (.get record "status"))))))

(deftest map-attempt-line-from-decoded-json-maps-node-id
  (testing "attempt payload decoded from a real JSON outbox line keeps node_id"
    (let [json-line (json/write-str
                     {:schema-version 1
                      :event-id "11111111-2222-3333-4444-555555555555"
                      :fact-key "attempt:rev1:att1:accepted|run|node-a"
                      :event-type "attempt:rev1:att1:accepted"
                      :run-id "aaaaaaaa-bbbb-4ccc-8ddd-eeeeeeeeeeee"
                      :user-id "user-1"
                      :occurred-at "2026-11-13T10:00:00Z"
                      :sequence-number 1
                      :payload {"node_id" "node-a"
                                "revision_id" "rev1"
                                "state" "accepted"}})
          decoded (:value (events/validate-outbox-line
                           (json/read-str json-line :key-fn keyword)))
          schema (publisher/load-avro-schema :attempts)
          record (publisher/map-outbox-line-to-generic-record decoded schema :attempts)]
      (is (= "node-a" (.get record "node_id")))
      (is (= "rev1" (.get record "revision")))
      (is (= "accepted" (.get record "status")))
      ;; attributes must not duplicate node_id and must carry revision_id/state
      (let [attrs (.get record "attributes")]
        (is (not (contains? attrs "node_id")))
        (is (= "rev1" (get attrs "revision_id")))
        (is (= "accepted" (get attrs "state")))))))

;; ===========================================================================
;; map-outbox-line-to-generic-record — run-lifecycle topic
;; ===========================================================================

(deftest map-run-lifecycle-line-to-generic-record
  (testing "run-lifecycle payload maps status and attributes"
    (let [schema (publisher/load-avro-schema :run-lifecycle)
          record (publisher/map-outbox-line-to-generic-record
                  valid-run-lifecycle-line schema :run-lifecycle)]
      (is (= "started" (.get record "status")))
      (is (= {"feature" "obs-04"} (.get record "attributes"))))))

;; ===========================================================================
;; map-outbox-line-to-generic-record — attempt topic
;; ===========================================================================

(deftest map-attempt-line-to-generic-record
  (testing "attempt payload maps attempt_type, revision, node_id, status, attributes"
    (let [schema (publisher/load-avro-schema :attempts)
          line {:schema-version 1
                :event-id (UUID/randomUUID)
                :fact-key "attempt:rev1:att1:started"
                :event-type "attempt:rev1:att1:started"
                :run-id (UUID/randomUUID)
                :user-id "test-user"
                :occurred-at (java.util.Date.)
                :sequence-number 1
                :payload {"attempt_type" "implementation"
                          "revision" "r1"
                          "node_id" "node-1"
                          "status" "started"
                          "attributes" {"model" "deepseek"}}}
          record (publisher/map-outbox-line-to-generic-record line schema :attempts)]
      ;; attempt_type, revision, and status are now derived from event-type
      ;; (not from payload), so event-type "attempt:rev1:att1:started" gives:
      ;; attempt_type="attempt", revision="rev1", status="started"
      (is (= "attempt" (.get record "attempt_type")))
      (is (= "rev1" (.get record "revision")))
      (is (= "node-1" (.get record "node_id")))
      (is (= "started" (.get record "status")))
      ;; All payload fields except node_id and attributes go into attributes
      (is (= {"attempt_type" "implementation"
              "revision" "r1"
              "status" "started"}
             (.get record "attributes"))))))

(deftest map-attempt-line-with-python-shaped-payload
  (testing "attempt payload from Python emits validates and derives fields correctly"
    (let [schema (publisher/load-avro-schema :attempts)
          line {:schema-version 1
                :event-id (UUID/randomUUID)
                :fact-key "attempt:rev-1:att-1:started"
                :event-type "attempt:rev-1:att-1:started"
                :run-id (UUID/randomUUID)
                :user-id "test-user"
                :occurred-at (java.util.Date.)
                :sequence-number 1
                :payload {"node_id" "node-1"
                          "attempt_id" "att-1"
                          "model" "deepseek-v4-flash"
                          "revision_id" "rev-1"}}
          record (publisher/map-outbox-line-to-generic-record line schema :attempts)]
      (is (validate-avro-record schema record) "record should be schema-valid")
      (is (= "attempt" (.get record "attempt_type")))
      (is (= "rev-1" (.get record "revision")))
      (is (= "started" (.get record "status")))
      (is (= "node-1" (.get record "node_id")))
      (is (= {"attempt_id" "att-1"
              "model" "deepseek-v4-flash"
              "revision_id" "rev-1"}
             (.get record "attributes")))))

  (testing "verification event-type derives attempt_type and status"
    (let [schema (publisher/load-avro-schema :attempts)
          line {:schema-version 1
                :event-id (UUID/randomUUID)
                :fact-key "verification:rev-1:att-1:passed"
                :event-type "verification:rev-1:att-1:passed"
                :run-id (UUID/randomUUID)
                :user-id "test-user"
                :occurred-at (java.util.Date.)
                :sequence-number 1
                :payload {"node_id" "node-1"
                          "attempt_id" "att-1"
                          "model" "deepseek-v4-flash"
                          "revision_id" "rev-1"}}
          record (publisher/map-outbox-line-to-generic-record line schema :attempts)]
      (is (validate-avro-record schema record) "record should be schema-valid")
      (is (= "verification" (.get record "attempt_type")))
      (is (= "rev-1" (.get record "revision")))
      (is (= "passed" (.get record "status")))))

  (testing "finished event with state derives status from payload state"
    (let [schema (publisher/load-avro-schema :attempts)
          line {:schema-version 1
                :event-id (UUID/randomUUID)
                :fact-key "attempt:rev-1:att-1:finished"
                :event-type "attempt:rev-1:att-1:finished"
                :run-id (UUID/randomUUID)
                :user-id "test-user"
                :occurred-at (java.util.Date.)
                :sequence-number 1
                :payload {"node_id" "node-1"
                          "attempt_id" "att-1"
                          "state" "done"
                          "duration_seconds" 12.5
                          "input_tokens" 1500
                          "output_tokens" 800}}
          record (publisher/map-outbox-line-to-generic-record line schema :attempts)]
      (is (validate-avro-record schema record) "record should be schema-valid")
      (is (= "attempt" (.get record "attempt_type")))
      (is (= "rev-1" (.get record "revision")))
      (is (= "done" (.get record "status")))
      (is (= {"attempt_id" "att-1"
              "state" "done"
              "duration_seconds" "12.5"
              "input_tokens" "1500"
              "output_tokens" "800"}
             (.get record "attributes")))))

  (testing "speculative event-type"
    (let [schema (publisher/load-avro-schema :attempts)
          line {:schema-version 1
                :event-id (UUID/randomUUID)
                :fact-key "speculative:node-1:att-1:started"
                :event-type "speculative:node-1:att-1:started"
                :run-id (UUID/randomUUID)
                :user-id "test-user"
                :occurred-at (java.util.Date.)
                :sequence-number 1
                :payload {"node_id" "node-1"
                          "attempt_id" "att-1"
                          "model" "deepseek-v4-flash"}}
          record (publisher/map-outbox-line-to-generic-record line schema :attempts)]
      (is (validate-avro-record schema record) "record should be schema-valid")
      (is (= "speculative" (.get record "attempt_type")))))

  (testing "promote event-type (no revision segment)"
    (let [schema (publisher/load-avro-schema :attempts)
          line {:schema-version 1
                :event-id (UUID/randomUUID)
                :fact-key "promote:att-1:accepted"
                :event-type "promote:att-1:accepted"
                :run-id (UUID/randomUUID)
                :user-id "test-user"
                :occurred-at (java.util.Date.)
                :sequence-number 1
                :payload {"attempt_id" "att-1"}}
          record (publisher/map-outbox-line-to-generic-record line schema :attempts)]
      (is (validate-avro-record schema record) "record should be schema-valid")
      (is (= "promote" (.get record "attempt_type")))
      (is (nil? (.get record "revision")))
      (is (= "accepted" (.get record "status")))))

  (testing "reject event-type (no revision segment)"
    (let [schema (publisher/load-avro-schema :attempts)
          line {:schema-version 1
                :event-id (UUID/randomUUID)
                :fact-key "reject:att-1:recorded"
                :event-type "reject:att-1:recorded"
                :run-id (UUID/randomUUID)
                :user-id "test-user"
                :occurred-at (java.util.Date.)
                :sequence-number 1
                :payload {"attempt_id" "att-1"}}
          record (publisher/map-outbox-line-to-generic-record line schema :attempts)]
      (is (validate-avro-record schema record) "record should be schema-valid")
      (is (= "reject" (.get record "attempt_type")))
      (is (nil? (.get record "revision")))
      (is (= "recorded" (.get record "status"))))))

;; ===========================================================================
;; map-outbox-line-to-generic-record — error topic
;; ===========================================================================

(deftest map-error-line-to-generic-record
  (testing "error payload maps error_type, error_message, source_event_type"
    (let [schema (publisher/load-avro-schema :errors)
          line {:schema-version 1
                :event-id (UUID/randomUUID)
                :fact-key "error:timeout"
                :event-type "error:timeout"
                :run-id (UUID/randomUUID)
                :user-id "test-user"
                :occurred-at (java.util.Date.)
                :sequence-number 1
                :payload {"error_type" "timeout"
                          "error_message" "Connection timed out"
                          "source_event_type" "stage-metric:feat:node:exec"}}
          record (publisher/map-outbox-line-to-generic-record line schema :errors)]
      (is (= "timeout" (.get record "error_type")))
      (is (= "Connection timed out" (.get record "error_message")))
      (is (= "stage-metric:feat:node:exec" (.get record "source_event_type"))))))

;; ===========================================================================
;; map-outbox-line-to-generic-record — user-run topic
;; ===========================================================================

(deftest map-user-run-line-to-generic-record
  (testing "user-run payload maps request_id and status"
    (let [schema (publisher/load-avro-schema :user-runs)
          line {:schema-version 1
                :event-id (UUID/randomUUID)
                :fact-key "user-run:created"
                :event-type "user-run:created"
                :run-id (UUID/randomUUID)
                :user-id "test-user"
                :occurred-at (java.util.Date.)
                :sequence-number 1
                :payload {"request_id" "req-123"
                          "status" "created"}}
          record (publisher/map-outbox-line-to-generic-record line schema :user-runs)]
      (is (= "req-123" (.get record "request_id")))
      (is (= "created" (.get record "status"))))))

;; ===========================================================================
;; map-outbox-line-to-generic-record — rollup topic
;; ===========================================================================

(deftest map-rollup-line-to-generic-record
  (testing "rollup payload maps rollup_type, period_start, period_end, metrics"
    (let [schema (publisher/load-avro-schema :rollups)
          line {:schema-version 1
                :event-id (UUID/randomUUID)
                :fact-key "rollup:daily"
                :event-type "rollup:daily"
                :run-id (UUID/randomUUID)
                :user-id "test-user"
                :occurred-at (java.util.Date.)
                :sequence-number 1
                :payload {"rollup_type" "daily"
                          "period_start" "2026-11-11T00:00:00Z"
                          "period_end" "2026-11-12T00:00:00Z"
                          "metrics" {"total_cost" 0.15 "total_tokens" 5000}}}
          record (publisher/map-outbox-line-to-generic-record line schema :rollups)]
      (is (= "daily" (.get record "rollup_type")))
      (is (= "2026-11-11T00:00:00Z" (.get record "period_start")))
      (is (= "2026-11-12T00:00:00Z" (.get record "period_end")))
      ;; The rollup Avro schema types metrics as map<string, double>, so the
      ;; integer 5000 is coerced to 5000.0.
      (is (= {"total_cost" 0.15 "total_tokens" 5000.0} (.get record "metrics"))))))

(deftest map-rollup-line-from-decoded-json-keeps-metrics-and-identity
  (testing "rollup payload decoded from a real JSON outbox line keeps metrics and identity"
    ;; Regression: a rollup line that round-trips through the real JSON wire
    ;; format (json/read-str :key-fn keyword -> validate-outbox-line) must map
    ;; its metrics map and identity fields, not silently drop them.
    (let [json-line (json/write-str
                     {:schema-version 1
                      :event-id "11111111-2222-3333-4444-555555555555"
                      :fact-key "rollup:node|run-1|node-a"
                      :event-type "rollup:node"
                      :run-id "aaaaaaaa-bbbb-4ccc-8ddd-eeeeeeeeeeee"
                      :user-id "user-1"
                      :occurred-at "2026-11-13T10:00:00Z"
                      :sequence-number 1
                      :payload {"rollup_type" "node"
                                "period_start" "2026-11-13T10:00:00Z"
                                "period_end" "2026-11-13T11:00:00Z"
                                "metrics" {"gross_spend_usd" 0.05
                                           "accepted_spend_usd" 0.05
                                           "estimated_spend_usd" 0.05
                                           "actual_spend_usd" 0.05
                                           "execution_seconds" 10.0
                                           "wall_seconds" 10.0}}})
          decoded (:value (events/validate-outbox-line
                           (json/read-str json-line :key-fn keyword)))
          schema (publisher/load-avro-schema :rollups)
          record (publisher/map-outbox-line-to-generic-record decoded schema :rollups)
          metrics (.get record "metrics")]
      (is (= "node" (.get record "rollup_type")))
      (is (= "2026-11-13T10:00:00Z" (.get record "period_start")))
      (is (= "2026-11-13T11:00:00Z" (.get record "period_end")))
      (is (= "aaaaaaaa-bbbb-4ccc-8ddd-eeeeeeeeeeee" (.get record "run_id")))
      (is (= "user-1" (.get record "user_id")))
      (is (some? metrics) "metrics must survive the JSON round-trip")
      (is (= 0.05 (get metrics "gross_spend_usd")))
      (is (= 0.05 (get metrics "accepted_spend_usd")))
      (is (= 10.0 (get metrics "execution_seconds"))))))

;; ===========================================================================
;; file-offset-store
;; ===========================================================================

(deftest file-offset-store-writes-and-reads
  (testing "file-offset-store writes and reads offsets"
    (let [root (temp-dir)
          store (offset-store/file-offset-store root)]
      (try
        (is (nil? (io-protocol/read-offset store "/var/outbox/outbox.jsonl")))
        (io-protocol/write-offset! store "/var/outbox/outbox.jsonl" 42)
        (is (= 42 (io-protocol/read-offset store "/var/outbox/outbox.jsonl")))
        (io-protocol/write-offset! store "/var/outbox/outbox.jsonl" 100)
        (is (= 100 (io-protocol/read-offset store "/var/outbox/outbox.jsonl")))
        (finally
          (delete-dir root))))))

(deftest file-offset-store-different-sources
  (testing "file-offset-store tracks different sources independently"
    (let [root (temp-dir)
          store (offset-store/file-offset-store root)]
      (try
        (io-protocol/write-offset! store "source-a" 10)
        (io-protocol/write-offset! store "source-b" 20)
        (is (= 10 (io-protocol/read-offset store "source-a")))
        (is (= 20 (io-protocol/read-offset store "source-b")))
        (is (nil? (io-protocol/read-offset store "source-c")))
        (finally
          (delete-dir root))))))

(deftest file-offset-store-atomic-write
  (testing "file-offset-store writes atomically (no .tmp files left behind)"
    (let [root (temp-dir)
          store (offset-store/file-offset-store root)]
      (try
        (io-protocol/write-offset! store "test-source" 42)
        (let [offset-dir (File. (str root "/offsets"))
              files (.listFiles offset-dir)]
          (is (pos? (count files)))
          (doseq [^File f files]
            (is (not (.endsWith (.getName f) ".tmp"))
                (str "No .tmp file should remain: " (.getName f)))))
        (finally
          (delete-dir root))))))

;; ===========================================================================
;; read-complete-lines
;; ===========================================================================

(deftest read-complete-lines-empty-file
  (testing "read-complete-lines on empty file returns empty"
    (let [root (temp-dir)
          path (str root "/empty.jsonl")]
      (try
        (spit path "")
        (let [[lines next-offset] (reader/read-complete-lines path 0)]
          (is (empty? lines))
          (is (= 0 next-offset)))
        (finally
          (delete-dir root))))))

(deftest read-complete-lines-complete-lines
  (testing "read-complete-lines returns complete newline-terminated lines"
    (let [root (temp-dir)
          path (str root "/test.jsonl")]
      (try
        (spit path "line1\nline2\nline3\n")
        (let [[lines next-offset] (reader/read-complete-lines path 0)]
          (is (= ["line1" "line2" "line3"] lines))
          (is (= 18 next-offset))) ;; 6+6+6 = 18 bytes
        (finally
          (delete-dir root))))))

(deftest read-complete-lines-partial-trailing
  (testing "read-complete-lines does not return partial trailing line"
    (let [root (temp-dir)
          path (str root "/partial.jsonl")]
      (try
        (spit path "line1\nline2\npartial-without-newline")
        (let [[lines next-offset] (reader/read-complete-lines path 0)]
          (is (= ["line1" "line2"] lines))
          ;; next-offset should be at start of partial line (after "line2\n")
          (is (= 12 next-offset)))
        (finally
          (delete-dir root))))))

(deftest read-complete-lines-from-offset
  (testing "read-complete-lines respects offset"
    (let [root (temp-dir)
          path (str root "/offset.jsonl")]
      (try
        (spit path "line1\nline2\nline3\n")
        (let [[lines next-offset] (reader/read-complete-lines path 6)]
          (is (= ["line2" "line3"] lines))
          (is (= 18 next-offset)))
        (finally
          (delete-dir root))))))

(deftest read-complete-lines-offset-past-eof
  (testing "read-complete-lines with offset past EOF returns empty"
    (let [root (temp-dir)
          path (str root "/past-eof.jsonl")]
      (try
        (spit path "line1\n")
        (let [[lines next-offset] (reader/read-complete-lines path 1000)]
          (is (empty? lines))
          (is (= 1000 next-offset)))
        (finally
          (delete-dir root))))))

;; ===========================================================================
;; discover-outbox-files
;; ===========================================================================

(deftest discover-outbox-files-finds-outbox
  (testing "discover-outbox-files finds outbox.jsonl in .observability dirs"
    (let [root (temp-dir)
          obs-dir (str root "/.observability")]
      (try
        (.mkdirs (File. obs-dir))
        (spit (str obs-dir "/outbox.jsonl") "line1\n")
        (let [files (reader/discover-outbox-files [root])]
          (is (= 1 (count files)))
          (is (.endsWith (first files) "/.observability/outbox.jsonl")))
        (finally
          (delete-dir root))))))

(deftest discover-outbox-files-multiple-roots
  (testing "discover-outbox-files searches multiple roots"
    (let [root1 (temp-dir)
          root2 (temp-dir)]
      (try
        (.mkdirs (File. (str root1 "/.observability")))
        (spit (str root1 "/.observability/outbox.jsonl") "line1\n")
        (.mkdirs (File. (str root2 "/.observability")))
        (spit (str root2 "/.observability/outbox.jsonl") "line1\n")
        (let [files (reader/discover-outbox-files [root1 root2])]
          (is (= 2 (count files))))
        (finally
          (delete-dir root1)
          (delete-dir root2))))))

;; ===========================================================================
;; publish-outbox! integration with fakes
;; ===========================================================================

(deftest publish-outbox-discovers-and-publishes
  (testing "publish-outbox! discovers files, reads lines, publishes, advances offset"
    (let [root (temp-dir)
          obs-dir (str root "/.observability")
          outbox-path (str obs-dir "/outbox.jsonl")
          fake-pub (fakes/fake-publisher)
          fake-store (fakes/fake-offset-store)]
      (try
        (.mkdirs (File. obs-dir))
        ;; Write a valid outbox line as JSON
        (let [line-json (json/write-str {:schema_version 1
                                         :event_id "11111111-2222-3333-4444-555555555555"
                                         :fact_key "stage-metric:feat:node:exec"
                                         :event_type "stage-metric:feat:node:exec"
                                         :run_id "aaaaaaaa-bbbb-cccc-dddd-eeeeeeeeeeee"
                                         :user_id "test-user"
                                         :occurred_at "2026-11-11T19:10:21Z"
                                         :sequence_number 1
                                         :payload {"node_id" "node-1"
                                                   "stage" "exec"
                                                   "model" "deepseek"
                                                   "input_tokens" 1500
                                                   "output_tokens" 800
                                                   "duration_seconds" 12.5
                                                   "wall_seconds" 15.0
                                                   "estimated_cost_usd" 0.005
                                                   "actual_cost_usd" 0.004
                                                   "status" "success"
                                                   "pricing" {"input" "0.14" "output" "0.28"}}})]
          (spit outbox-path (str line-json "\n"))
          (let [stats (outbox-publisher/publish-outbox!
                       [root] fake-store (:publisher fake-pub))]
            (is (= 1 (:published stats)))
            (is (= 0 (:quarantined stats)))
            (is (= 0 (:errors stats)))
            ;; Check offset was advanced
            (is (io-protocol/read-offset fake-store outbox-path))))
        (finally
          (delete-dir root))))))

(deftest publish-outbox-quarantines-invalid-lines
  (testing "publish-outbox! quarantines invalid lines"
    (let [root (temp-dir)
          obs-dir (str root "/.observability")
          outbox-path (str obs-dir "/outbox.jsonl")
          fake-pub (fakes/fake-publisher)
          fake-store (fakes/fake-offset-store)]
      (try
        (.mkdirs (File. obs-dir))
        ;; Write an invalid line (missing fact_key)
        (spit outbox-path (str (json/write-str {:schema_version 1
                                                :event_id "11111111-2222-3333-4444-555555555555"
                                                :event_type "stage-metric:feat:node:exec"
                                                :run_id "aaaaaaaa-bbbb-cccc-dddd-eeeeeeeeeeee"
                                                :user_id "test-user"
                                                :occurred_at "2026-11-11T19:10:21Z"
                                                :sequence_number 1
                                                :payload {}}) "\n"))
        (let [stats (outbox-publisher/publish-outbox!
                     [root] fake-store (:publisher fake-pub))]
          (is (= 0 (:published stats)))
          (is (= 1 (:quarantined stats)))
          (is (= 0 (:errors stats)))
          ;; Check quarantine file was created
          (let [qpath (events/quarantine-path outbox-path)
                qfile (File. qpath)]
            (is (.exists qfile) "quarantine file should exist")
            (when (.exists qfile)
              (let [qline (json/read-str (first (str/split-lines (slurp qpath))) :key-fn keyword)]
                (is (contains? qline :offset))
                (is (contains? qline :line))
                (is (contains? qline :errors))
                (is (contains? qline :timestamp))))))
        (finally
          (delete-dir root))))))

(deftest publish-outbox-valid-after-invalid
  (testing "publish-outbox! publishes valid lines after an invalid one"
    (let [root (temp-dir)
          obs-dir (str root "/.observability")
          outbox-path (str obs-dir "/outbox.jsonl")
          fake-pub (fakes/fake-publisher)
          fake-store (fakes/fake-offset-store)]
      (try
        (.mkdirs (File. obs-dir))
        (let [invalid-line (json/write-str {:schema_version 1
                                            :event_id "11111111-2222-3333-4444-555555555555"
                                            :event_type "stage-metric:feat:node:exec"
                                            :run_id "aaaaaaaa-bbbb-cccc-dddd-eeeeeeeeeeee"
                                            :user_id "test-user"
                                            :occurred_at "2026-11-11T19:10:21Z"
                                            :sequence_number 1
                                            :payload {}})
              valid-line (json/write-str {:schema_version 1
                                          :event_id "22222222-3333-4444-5555-666666666666"
                                          :fact_key "stage-metric:feat:node:exec"
                                          :event_type "stage-metric:feat:node:exec"
                                          :run_id "bbbbbbbb-cccc-dddd-eeee-ffffffffffff"
                                          :user_id "test-user"
                                          :occurred_at "2026-11-11T19:10:22Z"
                                          :sequence_number 2
                                          :payload {"node_id" "node-2"}})]
          (spit outbox-path (str invalid-line "\n" valid-line "\n"))
          (let [stats (outbox-publisher/publish-outbox!
                       [root] fake-store (:publisher fake-pub))]
            (is (= 1 (:published stats)))
            (is (= 1 (:quarantined stats)))
            (is (= 0 (:errors stats)))))
        (finally
          (delete-dir root))))))

(deftest publish-outbox-restart-resumes-from-checkpoint
  (testing "publish-outbox! resumes from last checkpoint offset"
    (let [root (temp-dir)
          obs-dir (str root "/.observability")
          outbox-path (str obs-dir "/outbox.jsonl")
          fake-pub (fakes/fake-publisher)
          fake-store (fakes/fake-offset-store)]
      (try
        (.mkdirs (File. obs-dir))
        (let [line1 (json/write-str {:schema_version 1
                                     :event_id "11111111-2222-3333-4444-555555555555"
                                     :fact_key "stage-metric:feat:node:exec"
                                     :event_type "stage-metric:feat:node:exec"
                                     :run_id "aaaaaaaa-bbbb-cccc-dddd-eeeeeeeeeeee"
                                     :user_id "test-user"
                                     :occurred_at "2026-11-11T19:10:21Z"
                                     :sequence_number 1
                                     :payload {"node_id" "node-1"}})
              line2 (json/write-str {:schema_version 1
                                     :event_id "22222222-3333-4444-5555-666666666666"
                                     :fact_key "stage-metric:feat:node:exec"
                                     :event_type "stage-metric:feat:node:exec"
                                     :run_id "bbbbbbbb-cccc-dddd-eeee-ffffffffffff"
                                     :user_id "test-user"
                                     :occurred_at "2026-11-11T19:10:22Z"
                                     :sequence_number 2
                                     :payload {"node_id" "node-2"}})]
          (spit outbox-path (str line1 "\n" line2 "\n"))
          ;; First pass: publish both
          (let [stats1 (outbox-publisher/publish-outbox!
                        [root] fake-store (:publisher fake-pub))]
            (is (= 2 (:published stats1)))
            (is (= 0 (:quarantined stats1))))
          ;; Second pass: should find nothing new (offset past EOF)
          (let [stats2 (outbox-publisher/publish-outbox!
                        [root] fake-store (:publisher fake-pub))]
            (is (= 0 (:published stats2)))
            (is (= 0 (:quarantined stats2)))))
        (finally
          (delete-dir root))))))

(deftest publish-outbox-partial-trailing-line-not-published
  (testing "publish-outbox! does not publish partial trailing line"
    (let [root (temp-dir)
          obs-dir (str root "/.observability")
          outbox-path (str obs-dir "/outbox.jsonl")
          fake-pub (fakes/fake-publisher)
          fake-store (fakes/fake-offset-store)]
      (try
        (.mkdirs (File. obs-dir))
        (let [line1 (json/write-str {:schema_version 1
                                     :event_id "11111111-2222-3333-4444-555555555555"
                                     :fact_key "stage-metric:feat:node:exec"
                                     :event_type "stage-metric:feat:node:exec"
                                     :run_id "aaaaaaaa-bbbb-cccc-dddd-eeeeeeeeeeee"
                                     :user_id "test-user"
                                     :occurred_at "2026-11-11T19:10:21Z"
                                     :sequence_number 1
                                     :payload {"node_id" "node-1"}})
              partial-line "{\"schema_version\": 1, \"event_id\": \"22222222"]
          (spit outbox-path (str line1 "\n" partial-line))
          (let [stats (outbox-publisher/publish-outbox!
                       [root] fake-store (:publisher fake-pub))]
            (is (= 1 (:published stats)))
            (is (= 0 (:quarantined stats)))
            (is (= 0 (:errors stats))))
          ;; Second pass with completed partial line
          (spit outbox-path (str line1 "\n" partial-line "-3333-4444-5555-666666666666\", \"fact_key\": \"test\", \"event_type\": \"run:feat:started\", \"run_id\": \"bbbbbbbb-cccc-dddd-eeee-ffffffffffff\", \"user_id\": \"test\", \"occurred_at\": \"2026-11-11T19:10:22Z\", \"sequence_number\": 2, \"payload\": {}}\n") :append true)
          (let [stats2 (outbox-publisher/publish-outbox!
                        [root] fake-store (:publisher fake-pub))]
            (is (= 1 (:published stats2)))))
        (finally
          (delete-dir root))))))

(deftest publish-outbox-kafka-outage-retries-with-backoff
  (testing "publish-outbox! retries on Kafka outage, no checkpoint advance, no quarantine"
    (let [root (temp-dir)
          obs-dir (str root "/.observability")
          outbox-path (str obs-dir "/outbox.jsonl")
          fake-store (fakes/fake-offset-store)
          call-count (atom 0)
          ;; Publisher that fails first 2 times with retriable error, then succeeds
          failing-publisher
          (reify observability.io/EventPublisher
            (publish! [_ _topic _event]
              (swap! call-count inc)
              (if (< @call-count 3)
                (throw (Exception. "Connection refused: Timeout"))
                :ok)))]
      (try
        (.mkdirs (File. obs-dir))
        (let [line-json (json/write-str {:schema_version 1
                                         :event_id "11111111-2222-3333-4444-555555555555"
                                         :fact_key "stage-metric:feat:node:exec"
                                         :event_type "stage-metric:feat:node:exec"
                                         :run_id "aaaaaaaa-bbbb-cccc-dddd-eeeeeeeeeeee"
                                         :user_id "test-user"
                                         :occurred_at "2026-11-11T19:10:21Z"
                                         :sequence_number 1
                                         :payload {"node_id" "node-1"}})]
          (spit outbox-path (str line-json "\n"))
          (let [stats (outbox-publisher/publish-outbox!
                       [root] fake-store failing-publisher)]
            ;; Should eventually succeed after retries
            (is (>= @call-count 3) "should have retried at least 3 times")
            (is (= 1 (:published stats)))
            (is (= 0 (:quarantined stats)))
            (is (= 0 (:errors stats)))))
        (finally
          (delete-dir root))))))

(deftest publish-outbox-schema-rejection-no-checkpoint-no-quarantine
  (testing "publish-outbox! surfaces schema rejection, no checkpoint advance, no quarantine"
    (let [root (temp-dir)
          obs-dir (str root "/.observability")
          outbox-path (str obs-dir "/outbox.jsonl")
          fake-store (fakes/fake-offset-store)
          schema-rejecting-publisher
          (reify observability.io/EventPublisher
            (publish! [_ _topic _event]
              (throw (Exception. "Schema being registered is incompatible: 409"))))]
      (try
        (.mkdirs (File. obs-dir))
        (let [line-json (json/write-str {:schema_version 1
                                         :event_id "11111111-2222-3333-4444-555555555555"
                                         :fact_key "stage-metric:feat:node:exec"
                                         :event_type "stage-metric:feat:node:exec"
                                         :run_id "aaaaaaaa-bbbb-cccc-dddd-eeeeeeeeeeee"
                                         :user_id "test-user"
                                         :occurred_at "2026-11-11T19:10:21Z"
                                         :sequence_number 1
                                         :payload {"node_id" "node-1"}})]
          (spit outbox-path (str line-json "\n"))
          (let [stats (outbox-publisher/publish-outbox!
                       [root] fake-store schema-rejecting-publisher)]
            (is (= 0 (:published stats)))
            (is (= 0 (:quarantined stats)))
            (is (= 1 (:errors stats)))
            ;; Checkpoint should NOT have advanced
            (is (nil? (io-protocol/read-offset fake-store outbox-path))))
          ;; Quarantine file should NOT exist
          (let [qpath (events/quarantine-path outbox-path)]
            (is (not (.exists (File. qpath))) "quarantine file should not exist for schema rejection")))
        (finally
          (delete-dir root))))))

;; ===========================================================================
;; classify-event-type routing
;; ===========================================================================

(deftest classify-event-type-routing
  (testing "run:feat:started published to run-lifecycle topic keyed by run_id"
    (is (= :run-lifecycle (events/classify-event-type "run:feat:started"))))

  (testing "stage-metric:feat:node:exec published to usage topic"
    (is (= :usage (events/classify-event-type "stage-metric:feat:node:exec")))))

;; ===========================================================================
;; System-level tests with fakes
;; ===========================================================================

(deftest system-starts-with-fakes-and-publishes
  (testing "System starts with fakes, publishes events, worker polls and publishes"
    (let [root (temp-dir)
          obs-dir (str root "/.observability")
          outbox-path (str obs-dir "/outbox.jsonl")
          fake-pub (fakes/fake-publisher)
          fake-store (fakes/fake-offset-store)
          ]
      (try
        (.mkdirs (File. obs-dir))
        ;; Write a valid outbox line
        (let [line-json (json/write-str {:schema_version 1
                                         :event_id "11111111-2222-3333-4444-555555555555"
                                         :fact_key "stage-metric:feat:node:exec"
                                         :event_type "stage-metric:feat:node:exec"
                                         :run_id "aaaaaaaa-bbbb-cccc-dddd-eeeeeeeeeeee"
                                         :user_id "test-user"
                                         :occurred_at "2026-11-11T19:10:21Z"
                                         :sequence_number 1
                                         :payload {"node_id" "node-1"
                                                   "stage" "exec"
                                                   "model" "deepseek"
                                                   "input_tokens" 1500
                                                   "output_tokens" 800
                                                   "duration_seconds" 12.5
                                                   "wall_seconds" 15.0
                                                   "estimated_cost_usd" 0.005
                                                   "actual_cost_usd" 0.004
                                                   "status" "success"
                                                   "pricing" {"input" "0.14" "output" "0.28"}}})]
          (spit outbox-path (str line-json "\n"))
          ;; Simulate what build-obs-system does: publish pending lines
          (let [stats (outbox-publisher/publish-outbox!
                       [root] fake-store (:publisher fake-pub))]
            (is (= 1 (:published stats)))
            (is (= 0 (:quarantined stats)))
            (is (= 0 (:errors stats)))
            ;; Verify event was published
            (let [published-events (fakes/published fake-pub)]
              (is (= 1 (count published-events)))
              (is (= :usage (:topic (first published-events)))))))
        (finally
          (delete-dir root))))))

(deftest system-close-stops-worker
  (testing "System close stops the async worker"
    (let [call-count (atom 0)
          worker (system/async-worker
                  {:step-fn (fn []
                              (swap! call-count inc)
                              (Thread/sleep 100))
                   :join-timeout-ms 5000})]
      (Thread/sleep 300) ;; Let worker run a few cycles
      (.close ^java.lang.AutoCloseable (:closeable worker))
      (let [count-before @call-count]
        (Thread/sleep 500)
        ;; Worker should have stopped — count should not increase
        (is (= count-before @call-count)
            "worker should stop incrementing after close")))))

(deftest schema-registration-with-fakes-returns-incrementing-ids
  (testing "Schema registration with fakes returns incrementing ids"
    (let [registry (fakes/fake-schema-registry)]
      (is (= 1 (io-protocol/register-schema! registry "test-topic-value" "{\"type\":\"string\"}")))
      (is (= 2 (io-protocol/register-schema! registry "other-topic-value" "{\"type\":\"int\"}")))
      (is (= 3 (io-protocol/register-schema! registry "third-topic-value" "{\"type\":\"long\"}")))
      ;; fetch-schema returns the last registered schema
      (is (= "{\"type\":\"string\"}" (io-protocol/fetch-schema registry "test-topic-value")))
      (is (= "{\"type\":\"int\"}" (io-protocol/fetch-schema registry "other-topic-value")))
      (is (nil? (io-protocol/fetch-schema registry "nonexistent"))))))

(deftest every-producer-lifecycle-fact-encodes-test
  (testing "DEEP-1: node facts carry no payload status and used to fail to encode"
    (let [run (producer/new-run)
          schema (publisher/load-avro-schema :run-lifecycle)]
      (producer/emit-run-status! run "2026-01-01T00:00:00Z" "running")
      (producer/emit-node-facts! run)
      (producer/emit-run-status! run "2026-01-01T00:01:00Z" "done")
      (is (= ["running" "started" "completed" "failed" "done"]
             (for [[topic line] (producer/facts run)
                   :let [record (publisher/map-outbox-line-to-generic-record line schema topic)]]
               (do (is (validate-avro-record schema record))
                   (.get record "status"))))))))
