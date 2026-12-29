(ns observability.events-test
  (:require [clojure.data.json :as json]
            [clojure.string :as str]
            [clojure.test :refer [deftest is testing]]
            [malli.core :as m]
            [observability.boundary :as boundary]
            [observability.events :as events]
            [observability.fakes :as fakes]
            [observability.filesystem]
            [observability.io :as obs-io])
  (:import [java.util Date UUID]
           [java.time Instant]))

;; ---------------------------------------------------------------------------
;; Helper: valid event envelope data
;; ---------------------------------------------------------------------------

(def base-envelope
  "Base valid envelope data shared across event type tests."
  {:event-id #uuid "11111111-2222-3333-4444-555555555555"
   :event-type :run/started
   :schema-version 1
   :run-id #uuid "aaaaaaaa-bbbb-cccc-dddd-eeeeeeeeeeee"
   :user-id "test-user"
   :occurred-at (java.util.Date.)
   :payload {}})

;; ---------------------------------------------------------------------------
;; Envelope schema
;; ---------------------------------------------------------------------------

(deftest envelope-valid
  (testing "valid Envelope passes m/validate"
    (is (m/validate events/Envelope base-envelope)))

  (testing "valid Envelope passes boundary/validate"
    (is (= {:ok? true :value base-envelope}
           (boundary/validate events/Envelope base-envelope)))))

(deftest envelope-invalid
  (testing "Envelope with missing event-id is rejected"
    (is (not (m/validate events/Envelope (dissoc base-envelope :event-id)))))

  (testing "Envelope with wrong schema-version is rejected"
    (is (not (m/validate events/Envelope (assoc base-envelope :schema-version 2)))))

  (testing "Envelope with non-uuid event-id is rejected"
    (is (not (m/validate events/Envelope (assoc base-envelope :event-id "not-a-uuid")))))

  (testing "Envelope with blank user-id is rejected"
    (is (not (m/validate events/Envelope (assoc base-envelope :user-id "")))))

  (testing "Envelope with :unknown user-id is accepted"
    (is (m/validate events/Envelope (assoc base-envelope :user-id :unknown))))

  (testing "Envelope with non-inst occurred-at is rejected"
    (is (not (m/validate events/Envelope (assoc base-envelope :occurred-at "not-a-date"))))))

;; ---------------------------------------------------------------------------
;; Event multi-schema — one valid + one invalid example per event type
;; ---------------------------------------------------------------------------

(def valid-event-types
  "All valid event types with their expected payload shapes."
  [[:run/started    {}]
   [:run/completed  {}]
   [:run/failed     {}]
   [:node/started   {}]
   [:node/completed {}]
   [:node/failed    {}]
   [:stage/metrics  {:cost-usd 0.05
                     :input-tokens 1500
                     :output-tokens 800
                     :duration-ms 12000}]
   [:attempt/started   {}]
   [:attempt/finished  {}]
   [:attempt/accepted  {}]
   [:attempt/promoted  {}]
   [:attempt/rejected  {}]
   [:verification/passed {}]
   [:verification/failed {}]
   [:error/occurred  {:error/type :timeout
                      :error/message "Connection timed out"}]])

(deftest event-valid-examples
  (testing "every event type has a valid example"
    (doseq [[event-type payload] valid-event-types]
      (let [event (assoc base-envelope :event-type event-type :payload payload)]
        (is (m/validate events/Event event)
            (str "Event " event-type " should be valid"))
        (is (:ok? (boundary/validate events/Event event))
            (str "boundary/validate should accept " event-type))))))

(deftest event-invalid-examples
  (testing "every event type has an invalid example"
    (doseq [[event-type _] valid-event-types]
      (let [event (assoc base-envelope
                         :event-type event-type
                         :payload :not-a-map)]
        (is (not (m/validate events/Event event))
            (str "Event " event-type " with non-map payload should be invalid"))
        (is (false? (:ok? (boundary/validate events/Event event)))
            (str "boundary/validate should reject " event-type " with non-map payload"))))))

(deftest event-unknown-type-rejected
  (testing "unknown event type is rejected"
    (let [event (assoc base-envelope :event-type :some/unknown)]
      (is (not (m/validate events/Event event)))
      (is (false? (:ok? (boundary/validate events/Event event)))))))

;; ---------------------------------------------------------------------------
;; decode-event
;; ---------------------------------------------------------------------------

(deftest decode-event-coerces-string-keys
  (testing "decode-event coerces snake_case string keys to kebab-case"
    (let [input {:event_id "11111111-2222-3333-4444-555555555555"
                 :event_type "run/started"
                 :schema_version 1
                 :run_id "aaaaaaaa-bbbb-cccc-dddd-eeeeeeeeeeee"
                 :user_id "test-user"
                 :occurred_at "2026-11-10T12:00:00Z"
                 :payload {}}
          result (events/decode-event input)]
      (is (:ok? result))
      (is (= :run/started (get-in result [:value :event-type])))
      (is (uuid? (get-in result [:value :event-id])))
      (is (uuid? (get-in result [:value :run-id])))
      (is (instance? java.util.Date (get-in result [:value :occurred-at]))))))

(deftest decode-event-rejects-invalid
  (testing "decode-event returns errors for invalid input"
    (let [input {:event-id "not-a-uuid"
                 :event-type "run/started"
                 :schema-version 1
                 :run-id "aaaaaaaa-bbbb-cccc-dddd-eeeeeeeeeeee"
                 :user-id "test-user"
                 :occurred-at "2026-11-10T12:00:00Z"
                 :payload {}}
          result (events/decode-event input)]
      (is (false? (:ok? result)))
      (is (map? (:errors result))))))

(deftest decode-event-rejects-unknown-type
  (testing "decode-event rejects unknown event type"
    (let [input {:event-id "11111111-2222-3333-4444-555555555555"
                 :event-type "some/unknown"
                 :schema-version 1
                 :run-id "aaaaaaaa-bbbb-cccc-dddd-eeeeeeeeeeee"
                 :user-id "test-user"
                 :occurred-at "2026-11-10T12:00:00Z"
                 :payload {}}
          result (events/decode-event input)]
      (is (false? (:ok? result)))
      (is (map? (:errors result))))))

;; ---------------------------------------------------------------------------
;; StageMetrics payload validation
;; ---------------------------------------------------------------------------

(deftest stage-metrics-payload-valid
  (testing "valid stage/metrics payload passes validation"
    (let [event (assoc base-envelope
                       :event-type :stage/metrics
                       :payload {:cost-usd 0.05
                                 :input-tokens 1500
                                 :output-tokens 800
                                 :duration-ms 12000})]
      (is (m/validate events/Event event))
      (is (:ok? (boundary/validate events/Event event))))))

(deftest stage-metrics-payload-invalid
  (testing "stage/metrics with missing input-tokens is rejected"
    (let [event (assoc base-envelope
                       :event-type :stage/metrics
                       :payload {:cost-usd 0.05
                                 :output-tokens 800
                                 :duration-ms 12000})]
      (is (not (m/validate events/Event event)))))

  (testing "stage/metrics with negative input-tokens is rejected"
    (let [event (assoc base-envelope
                       :event-type :stage/metrics
                       :payload {:cost-usd 0.05
                                 :input-tokens -1
                                 :output-tokens 800
                                 :duration-ms 12000})]
      (is (not (m/validate events/Event event))))))

;; ---------------------------------------------------------------------------
;; ErrorOccurred payload validation
;; ---------------------------------------------------------------------------

(deftest error-occurred-payload-valid
  (testing "valid error/occurred payload passes validation"
    (let [event (assoc base-envelope
                       :event-type :error/occurred
                       :payload {:error/type :timeout
                                 :error/message "Connection timed out"})]
      (is (m/validate events/Event event))
      (is (:ok? (boundary/validate events/Event event))))))

(deftest error-occurred-payload-invalid
  (testing "error/occurred with missing error/message is rejected"
    (let [event (assoc base-envelope
                       :event-type :error/occurred
                       :payload {:error/type :timeout})]
      (is (not (m/validate events/Event event)))))

  (testing "error/occurred with non-keyword error/type is rejected"
    (let [event (assoc base-envelope
                       :event-type :error/occurred
                       :payload {:error/type "timeout"
                                 :error/message "Connection timed out"})]
      (is (not (m/validate events/Event event))))))

;; ===========================================================================
;; OBS-04: OutboxLine schema
;; ===========================================================================

(def valid-outbox-line
  "A valid outbox line matching the Python wire format (snake_case keys)."
  {:schema_version 1
   :event_id "11111111-2222-3333-4444-555555555555"
   :fact_key "test:key"
   :event_type "run:feat:started"
   :run_id "aaaaaaaa-bbbb-cccc-dddd-eeeeeeeeeeee"
   :user_id "test-user"
   :occurred_at "2026-11-11T19:10:21Z"
   :sequence_number 1
   :payload {}})

(deftest valid-outbox-line-passes-validation
  (testing "valid outbox line passes validate-outbox-line"
    (let [result (events/validate-outbox-line valid-outbox-line)]
      (is (:ok? result))
      (is (uuid? (get-in result [:value :event-id])))
      (is (= "test:key" (get-in result [:value :fact-key])))
      (is (= 1 (get-in result [:value :sequence-number])))
      (is (instance? Date (get-in result [:value :occurred-at]))))))

(deftest missing-fact-key-rejected
  (testing "outbox line missing fact-key is rejected"
    (let [result (events/validate-outbox-line (dissoc valid-outbox-line :fact_key))]
      (is (false? (:ok? result)))
      (is (map? (:errors result))))))

(deftest missing-sequence-number-rejected
  (testing "outbox line missing sequence-number is rejected"
    (let [result (events/validate-outbox-line (dissoc valid-outbox-line :sequence_number))]
      (is (false? (:ok? result)))
      (is (map? (:errors result))))))

(deftest sequence-number-zero-rejected
  (testing "outbox line with sequence-number 0 is rejected (must be positive)"
    (let [result (events/validate-outbox-line (assoc valid-outbox-line :sequence_number 0))]
      (is (false? (:ok? result)))
      (is (map? (:errors result))))))

(deftest run-id-as-unknown-accepted
  (testing "outbox line with run-id as \"unknown\" string is accepted and coerced"
    (let [result (events/validate-outbox-line (assoc valid-outbox-line
                                                     :run_id "unknown"
                                                     :event_id "22222222-3333-4444-5555-666666666666"))]
      (is (:ok? result))
      (is (= :unknown (get-in result [:value :run-id]))))))

(deftest run-id-as-uuid-accepted
  (testing "outbox line with run-id as valid UUID string is accepted and coerced"
    (let [result (events/validate-outbox-line (assoc valid-outbox-line
                                                     :run_id "bbbbbbbb-cccc-dddd-eeee-ffffffffffff"
                                                     :event_id "33333333-4444-5555-6666-777777777777"))]
      (is (:ok? result))
      (is (uuid? (get-in result [:value :run-id]))))))

(deftest user-id-as-unknown-accepted
  (testing "outbox line with user-id as \"unknown\" is accepted"
    (let [result (events/validate-outbox-line (assoc valid-outbox-line :user_id "unknown"))]
      (is (:ok? result))
      ;; user-id schema is [:or non-blank-string [:= :unknown]], so "unknown"
      ;; matches as a non-blank string, not coerced to keyword
      (is (= "unknown" (get-in result [:value :user-id]))))))

(deftest snake-case-keys-accepted-via-decode
  (testing "snake_case JSON keys are accepted via decode transformer"
    (let [result (events/validate-outbox-line valid-outbox-line)]
      (is (:ok? result))
      ;; All keys should be kebab-case keywords after decode
      (is (contains? (get result :value) :event-id))
      (is (contains? (get result :value) :fact-key))
      (is (contains? (get result :value) :sequence-number))
      (is (contains? (get result :value) :occurred-at)))))

;; ===========================================================================
;; OBS-04: classify-event-type
;; ===========================================================================

(deftest classify-run-prefix
  (testing "run: prefix → :run-lifecycle"
    (is (= :run-lifecycle (events/classify-event-type "run:feat:started")))
    (is (= :run-lifecycle (events/classify-event-type "run:completed"))))

  (testing "node: prefix → :run-lifecycle"
    (is (= :run-lifecycle (events/classify-event-type "node:feat:exec")))
    (is (= :run-lifecycle (events/classify-event-type "node:failed")))))

(deftest classify-attempt-prefix
  (testing "attempt: prefix → :attempts"
    (is (= :attempts (events/classify-event-type "attempt:rev1:att1:started")))
    (is (= :attempts (events/classify-event-type "attempt:finished"))))

  (testing "verification: prefix → :attempts"
    (is (= :attempts (events/classify-event-type "verification:rev1:started"))))

  (testing "speculative: prefix → :attempts"
    (is (= :attempts (events/classify-event-type "speculative:rev1:exec"))))

  (testing "promote: prefix → :attempts"
    (is (= :attempts (events/classify-event-type "promote:rev1:done"))))

  (testing "reject: prefix → :attempts"
    (is (= :attempts (events/classify-event-type "reject:rev1:done")))))

(deftest classify-stage-metric-prefix
  (testing "stage-metric: prefix → :usage"
    (is (= :usage (events/classify-event-type "stage-metric:feat:node:exec")))
    (is (= :usage (events/classify-event-type "stage-metric:feat:node:verify")))))

(deftest classify-unknown-prefix
  (testing "unknown prefix returns :unknown"
    (is (= :unknown (events/classify-event-type "unknown:type")))
    (is (= :unknown (events/classify-event-type "something:else")))
    (is (= :unknown (events/classify-event-type "bare-string")))))

;; ===========================================================================
;; OBS-04: quarantine-path
;; ===========================================================================

(deftest quarantine-path-returns-correct-path
  (testing "quarantine-path returns correct path for a given outbox file"
    (is (= "/var/outbox/.observability/outbox.quarantine.jsonl"
           (events/quarantine-path "/var/outbox/outbox.jsonl"))))

  (testing "quarantine-path handles relative paths"
    (is (= "outbox/.observability/outbox.quarantine.jsonl"
           (events/quarantine-path "outbox/outbox.jsonl")))))

;; ===========================================================================
;; OBS-13: Deterministic event ID
;; ===========================================================================

(deftest deterministic-event-id-run-started
  (testing "deterministic-event-id for run:feat-1:started matches Python oracle"
    (is (= (UUID/fromString "c353fa61-797a-560a-a3e1-98a72a33ce90")
           (events/deterministic-event-id "run:feat-1:started")))))

(deftest deterministic-event-id-run-completed
  (testing "deterministic-event-id for run:feat-1:completed matches Python oracle"
    (is (= (UUID/fromString "bd3d95c0-b9a3-5ad0-9a33-f2d29b2ec117")
           (events/deterministic-event-id "run:feat-1:completed")))))

(deftest deterministic-event-id-node-started
  (testing "deterministic-event-id for node:feat-1:a:started matches Python oracle"
    (is (= (UUID/fromString "232c03c6-358a-5a54-b44b-1fe50b22cdc2")
           (events/deterministic-event-id "node:feat-1:a:started")))))

;; ===========================================================================
;; OBS-13: build-envelope
;; ===========================================================================

(deftest envelope-has-all-keys
  (testing "build-envelope returns map with all 9 envelope keys"
    (let [env (events/build-envelope "run:feat-1:started" "run-uuid" "user-1"
                                     "run:feat-1:started" {"feature_id" "feat-1"} 0)]
      (is (= #{"schema_version" "event_id" "fact_key" "event_type"
               "run_id" "user_id" "occurred_at" "sequence_number" "payload"}
             (set (keys env)))))))

(deftest envelope-identity-fields
  (testing "build-envelope produces correct identity fields"
    (let [env (events/build-envelope "run:feat-1:started" "run-uuid" "user-1"
                                     "run:feat-1:started" {"feature_id" "feat-1"} 0)]
      (is (= 1 (get env "schema_version")))
      (is (= "c353fa61-797a-560a-a3e1-98a72a33ce90" (get env "event_id")))
      (is (= "run:feat-1:started" (get env "fact_key")))
      (is (= "run:feat-1:started" (get env "event_type")))
      (is (= "run-uuid" (get env "run_id")))
      (is (= "user-1" (get env "user_id")))
      (is (= 0 (get env "sequence_number")))
      (is (= {"feature_id" "feat-1"} (get env "payload"))))))

(deftest envelope-occurred-at-format
  (testing "build-envelope occurred_at matches Python isoformat (+00:00, not Z)"
    (let [env (events/build-envelope "run:feat-1:started" "run-uuid" "user-1"
                                     "run:feat-1:started" {"feature_id" "feat-1"} 0
                                     :occurred-at "2026-11-15T12:00:00.000000+00:00")]
      (is (= "2026-11-15T12:00:00.000000+00:00" (get env "occurred_at"))))))

;; ===========================================================================
;; OBS-13: sanitize-payload
;; ===========================================================================

(deftest sanitize-payload-drops-content-keys
  (testing "sanitize-payload drops content keys (prompt, brief, content, source, stdout, stderr, log)"
    (let [result (events/sanitize-payload {"feature_id" "feat-1"
                                           "prompt" "secret prompt"
                                           "api_key" "sk-123"
                                           "input_tokens" 5
                                           "nested" {"stderr" "log" "keep" "ok"}})]
      (is (= {"feature_id" "feat-1"
              "input_tokens" 5
              "nested" {"keep" "ok"}}
             result)))))

(deftest sanitize-payload-drops-credential-keys
  (testing "sanitize-payload drops credential-named keys (api_key, secret, password, token, etc.)"
    (let [result (events/sanitize-payload {"api_key" "sk-123"
                                           "secret" "my-secret"
                                           "password" "p@ss"
                                           "token" "abc"
                                           "safe" "keep"})]
      (is (= {"safe" "keep"} result)))))

(deftest sanitize-payload-truncates-strings
  (testing "sanitize-payload truncates strings to max-error-length (1024)"
    (let [long-str (apply str (repeat 2000 "x"))
          result (events/sanitize-payload {"data" long-str})]
      (is (= 1024 (count (get result "data"))))
      (is (= (apply str (repeat 1024 "x")) (get result "data"))))))

;; ===========================================================================
;; OBS-13: emit-event append/dedupe
;; ===========================================================================

(deftest emit-event-append-and-dedupe
  (testing "emit-event: first append returns sequence 1, duplicate returns same sequence, event_count=1"
    (let [fs-map (fakes/fake-filesystem)
          fs (:filesystem fs-map)
          outbox-dir "/tmp/test-outbox-append"
          seq1 (events/emit-event fs outbox-dir "run:feat-1:started" "run-uuid" "user-1"
                                  "run:feat-1:started" {"feature_id" "feat-1"})
          seq2 (events/emit-event fs outbox-dir "run:feat-1:started" "run-uuid" "user-1"
                                  "run:feat-1:started" {"feature_id" "feat-1"})
          events-list (events/read-events fs outbox-dir)]
      (is (= 1 seq1))
      (is (= 1 seq2))
      (is (= 1 (count events-list)))
      (is (= [1] (mapv #(get % "sequence_number") events-list))))))

(deftest emit-event-conflicting-fact
  (testing "emit-event with same fact_key but different content raises OutboxError"
    (let [fs-map (fakes/fake-filesystem)
          fs (:filesystem fs-map)
          outbox-dir "/tmp/test-outbox-conflict"]
      (events/emit-event fs outbox-dir "run:feat-1:started" "run-uuid" "user-1"
                         "run:feat-1:started" {"feature_id" "feat-1"})
      (try
        (events/emit-event fs outbox-dir "run:feat-1:started" "run-uuid" "user-1"
                           "run:feat-1:started" {"feature_id" "different"})
        (is false "expected OutboxError")
        (catch clojure.lang.ExceptionInfo e
          (is (events/outbox-error? e))
          (is (.startsWith (.getMessage e) "fact_key 'run"))
          (is (re-find #"already present with different content" (.getMessage e))))))))

;; ===========================================================================
;; OBS-13: reconcile-events
;; ===========================================================================

(deftest reconcile-events-emits-missing-facts
  (testing "reconcile-events emits missing facts and returns them, read-events shows all"
    (let [fs-map (fakes/fake-filesystem)
          fs (:filesystem fs-map)
          outbox-dir "/tmp/test-outbox-reconcile"
          known-facts [{:fact-key "node:feat-1:a:started"
                        :event-type "node:feat-1:a:started"
                        :run-id "run-uuid"
                        :user-id "user-1"
                        :payload {"node_id" "a"}}]
          emitted (events/reconcile-events fs outbox-dir known-facts)
          events-list (events/read-events fs outbox-dir)]
      (is (= 1 (count emitted)))
      (is (= [1] (mapv #(get % "sequence_number") emitted)))
      (is (= 1 (count events-list))))))

;; ===========================================================================
;; OBS-13: Multi-thread concurrent append
;; ===========================================================================

(deftest concurrent-append-no-duplicates
  (testing "N threads append N distinct events, no duplicate/torn lines, all events present"
    (let [fs-map (fakes/fake-filesystem)
          fs (:filesystem fs-map)
          outbox-dir "/tmp/test-outbox-concurrent"
          n 10
          facts (vec (for [i (range n)]
                       {:fact-key (str "concurrent:test:" i)
                        :event-type "test:concurrent"
                        :run-id "run-uuid"
                        :user-id "user-1"
                        :payload {"idx" i}}))
          threads (doall (for [fact facts]
                           (doto (Thread. (fn []
                                            (events/emit-event fs outbox-dir
                                              (:event-type fact) (:run-id fact) (:user-id fact)
                                              (:fact-key fact) (:payload fact))))
                             (.start))))
          _ (doseq [t threads] (.join t))
          events-list (events/read-events fs outbox-dir)]
      (is (= n (count events-list)))
      (is (= (set (range 1 (inc n)))
             (set (mapv #(get % "sequence_number") events-list))))
      (is (= (set (mapv :fact-key facts))
             (set (mapv #(get % "fact_key") events-list)))))))

;; ===========================================================================
;; OBS-13: Partial trailing line — negative test
;; ===========================================================================

(deftest x3-keyword-keyed-payload-replay-is-idempotent
  (testing "emit-event twice with the same keyword-keyed payload returns the existing seq and writes one line"
    (let [{fs :filesystem} (fakes/fake-filesystem)
          outbox "/tmp/x3-kw-outbox"
          s1 (events/emit-event fs outbox "run:f:x" "run-1" "u" "fk-x3" {:feature_id "f" :n 1})
          s2 (events/emit-event fs outbox "run:f:x" "run-1" "u" "fk-x3" {:feature_id "f" :n 1})]
      (is (= s1 s2))
      (is (= 1 (count (str/split-lines (obs-io/read-file fs (str outbox "/outbox.jsonl")))))))))

(deftest partial-trailing-line-ignored
  (testing "An outbox with a malformed/partial trailing line (no trailing newline) is read without error"
    (let [fs-map (fakes/fake-filesystem)
          fs (:filesystem fs-map)
          outbox-dir "/tmp/test-outbox-partial"
          path (str outbox-dir "/outbox.jsonl")]
      ;; Seed the outbox with a valid event followed by a partial line
      ;; (no trailing newline) through the same filesystem adapter.
      (obs-io/write-atomic!
       fs path
       (str "{\"schema_version\":1,\"event_id\":\"aaaaaaaa-aaaa-aaaa-aaaa-aaaaaaaaaaaa\",\"fact_key\":\"test:valid\",\"event_type\":\"test:valid\",\"run_id\":\"run-uuid\",\"user_id\":\"user-1\",\"occurred_at\":\"2026-11-15T12:00:00.000000+00:00\",\"sequence_number\":1,\"payload\":{}}\n"
            "{\"schema_version\":1,\"event_id\":\"bbbbbbbb-bbbb-bbbb-bbbb-bbbbbbbbbbbb\",\"fact_key\":\"test:partial\",\"event_type\":\"test:partial\",\"run_id\":\"run-uuid\",\"user_id\":\"user-1\",\"occurred_at\":\"2026-11-15T12:00:00.000000+00:00\",\"sequence_number\":2,\"payload\":{}}"))
      ;; Read — should return only the first (complete) event without error
      (let [events-list (events/read-events fs outbox-dir)]
        (is (= 1 (count events-list)))
        (is (= "test:valid" (get (first events-list) "fact_key"))))
      ;; Append a new event — should overwrite the partial bytes
      (let [seq-num (events/emit-event fs outbox-dir "test:new" "run-uuid" "user-1"
                                       "test:new" {})]
        (is (= 2 seq-num))
        (let [events-list (events/read-events fs outbox-dir)]
          (is (= 2 (count events-list)))
          ;; Verify the file contains only complete lines (no partial trailing):
          ;; every line parses as JSON and the file ends with a newline.
          (let [content (obs-io/read-file fs path)
                lines (remove empty? (str/split content #"\n"))]
            (is (str/ends-with? content "\n"))
            (is (= 2 (count lines)))
            (is (every? (fn [l] (map? (json/read-str l))) lines))))))))

(deftest deterministic-event-id-run-created-oracle
  (testing "characterisation: run:obs13-feat:created id equals Python uuid5 oracle (captured from observability/events.py)"
    (is (= #uuid "e9ae1663-ecc3-5685-98fb-a0b2de7f8cc3"
           (events/deterministic-event-id "run:obs13-feat:created")))))

;; ===========================================================================
;; OBS-13 fix wave 1: B1 / B2 / m3 / M7
;; ===========================================================================

(defn- seed-valid-line
  "Emit one valid event into a fresh outbox and return [fs outbox-dir path line]."
  [dir]
  (let [fs (:filesystem (fakes/fake-filesystem))
        path (str dir "/outbox.jsonl")]
    (events/emit-event fs dir "run:f:a" "run-uuid" "u" "run:f:a" {})
    [fs dir path (str/trim-newline (obs-io/read-file fs path))]))

(defn- thrown-outbox-message
  "Run `f`; return the OutboxError message, or nil when nothing / other thrown."
  [f]
  (try (f) nil
       (catch clojure.lang.ExceptionInfo e
         (when (events/outbox-error? e) (.getMessage e)))
       (catch Throwable _ nil)))

(deftest newline-terminated-malformed-last-line-is-an-error
  (testing "B1: '<valid>\\n{\"bad\\n' is a non-trailing malformed line -> OutboxError, file untouched"
    (let [[fs dir path line] (seed-valid-line "/tmp/test-b1-bad")
          content (str line "\n{\"bad\n")]
      (obs-io/write-atomic! fs path content)
      (is (re-find #"malformed non-trailing line at position"
                   (or (thrown-outbox-message
                        #(events/emit-event fs dir "run:f:b" "run-uuid" "u" "run:f:b" {})) "")))
      (is (re-find #"malformed non-trailing line at position"
                   (or (thrown-outbox-message #(doall (events/read-events fs dir))) "")))
      (is (= content (obs-io/read-file fs path))))))

(deftest unterminated-partial-tail-is-overwritten
  (testing "B1: '<valid>\\n{\"partial' (no newline) + emit -> two valid lines, sequences 1 and 2"
    (let [[fs dir path line] (seed-valid-line "/tmp/test-b1-partial")]
      (obs-io/write-atomic! fs path (str line "\n{\"partial"))
      (is (= 2 (events/emit-event fs dir "run:f:b" "run-uuid" "u" "run:f:b" {})))
      (let [content (obs-io/read-file fs path)
            lines (str/split content #"\n")]
        (is (str/ends-with? content "\n"))
        (is (= 2 (count lines)))
        (is (= [1 2] (mapv #(get (json/read-str %) "sequence_number") lines)))))))

(deftest conflicting-duplicate-event-id-is-reported
  (let [[fs dir path line] (seed-valid-line "/tmp/test-b2")
        conflicting (str/replace line "\"payload\":{}" "\"payload\":{\"x\":1}")
        other (str/replace (str/replace line "run:f:a" "run:f:z")
                           "\"sequence_number\":1" "\"sequence_number\":2")
        other (str/replace other #"\"event_id\":\"[^\"]+\"" "\"event_id\":\"zzzzzzzz-zzzz-zzzz-zzzz-zzzzzzzzzzzz\"")]
    (testing "B2: conflicting duplicate as LAST (newline-terminated) line"
      (obs-io/write-atomic! fs path (str line "\n" conflicting "\n"))
      (is (re-find #"conflicting duplicate event_id"
                   (or (thrown-outbox-message #(doall (events/read-events fs dir))) "")))
      (is (re-find #"conflicting duplicate event_id"
                   (or (thrown-outbox-message
                        #(events/emit-event fs dir "run:f:b" "run-uuid" "u" "run:f:b" {})) ""))))
    (testing "B2: conflicting duplicate as a MIDDLE line"
      (obs-io/write-atomic! fs path (str line "\n" conflicting "\n" other "\n"))
      (is (re-find #"conflicting duplicate event_id"
                   (or (thrown-outbox-message #(doall (events/read-events fs dir))) ""))))))

(deftest missing-required-event-keys-are-outbox-errors
  (testing "m3: event_id / fact_key / sequence_number missing -> OutboxError (Python KeyError)"
    (let [[fs dir path line] (seed-valid-line "/tmp/test-m3")]
      (doseq [k ["event_id" "fact_key" "sequence_number"]]
        (let [m (dissoc (json/read-str line) k)]
          (obs-io/write-atomic! fs path (str (json/write-str m) "\n"))
          (is (some? (thrown-outbox-message #(doall (events/read-events fs dir))))
              (str "missing " k " must raise OutboxError")))))))

(def ^:private fixed-clock
  (:clock (fakes/fake-clock (Instant/parse "2026-11-16T00:00:00.123456Z"))))

(deftest format-instant-matches-python-isoformat
  (testing "Python isoformat: '+00:00', microseconds only when non-zero (oracle values captured)"
    (is (= "2026-11-16T00:00:00+00:00"
           (events/format-instant (Instant/parse "2026-11-16T00:00:00Z"))))
    (is (= "2026-11-16T00:00:00.123000+00:00"
           (events/format-instant (Instant/parse "2026-11-16T00:00:00.123Z"))))
    (is (= "2026-11-16T00:00:00.123456+00:00"
           (events/format-instant (Instant/parse "2026-11-16T00:00:00.123456789Z"))))))

(deftest envelope-uses-injected-clock
  (testing "M7: build-envelope takes occurred_at from the injected clock"
    (let [env (events/build-envelope "run:f:a" "run-uuid" "u" "run:f:a" {} 0
                                     :clock fixed-clock)]
      (is (= "2026-11-16T00:00:00.123456+00:00" (get env "occurred_at"))))))

(deftest emit-event-uses-injected-clock
  (testing "M7: emit-event with a clock writes the clock's occurred_at"
    (let [fs (:filesystem (fakes/fake-filesystem))]
      (events/emit-event fs "/tmp/test-m7-emit" "run:f:a" "run-uuid" "u" "run:f:a" {}
                         fixed-clock)
      (is (= ["2026-11-16T00:00:00.123456+00:00"]
             (mapv #(get % "occurred_at") (events/read-events fs "/tmp/test-m7-emit")))))))

(deftest reconcile-keeps-original-occurred-at-and-uses-clock
  (testing "M7: reconciled fact keeps its own occurred_at; without one, uses the injected clock"
    (let [fs (:filesystem (fakes/fake-filesystem))
          emitted (events/reconcile-events
                   fs "/tmp/test-m7-reconcile"
                   [{:fact-key "a" :event-type "a" :run-id "r" :user-id "u" :payload {}
                     :occurred-at "2026-01-02T03:04:05+00:00"}
                    {:fact-key "b" :event-type "b" :run-id "r" :user-id "u" :payload {}}]
                   fixed-clock)]
      (is (= ["2026-01-02T03:04:05+00:00" "2026-11-16T00:00:00.123456+00:00"]
             (mapv #(get % "occurred_at") emitted))))))

(deftest outbox-lines-are-newline-terminated-without-blank-lines
  (testing "each appended event is exactly one line: no blank lines between events (Python writes one \\n per event)"
    (let [fs (:filesystem (fakes/fake-filesystem))
          outbox-dir "/tmp/test-outbox-no-blank"
          path (str outbox-dir "/outbox.jsonl")]
      (events/emit-event fs outbox-dir "run:f:a" "run-uuid" "u" "run:f:a" {})
      (events/emit-event fs outbox-dir "run:f:b" "run-uuid" "u" "run:f:b" {})
      (let [content (obs-io/read-file fs path)]
        (is (not (str/includes? content "\n\n")) "no blank line between events")
        (is (= 2 (count (str/split-lines content))))
        (is (str/ends-with? content "}\n"))
        (is (not (str/ends-with? content "\n\n")))))))

(deftest obs13-b3-outbox-lock-file-path-equals-python
  (testing "real filesystem: the outbox lock file is <outbox_dir>/outbox.lock (Python _lock_path), not outbox.lock.lock"
    (let [dir (.toFile (java.nio.file.Files/createTempDirectory
                        "obs13-lock" (make-array java.nio.file.attribute.FileAttribute 0)))
          outbox-dir (str dir "/ob")
          fs (observability.filesystem/real-filesystem)]
      (events/emit-event fs outbox-dir "run:f:a" "run-uuid" "u" "run:f:a" {})
      (is (= ["outbox.jsonl" "outbox.lock"]
             (vec (sort (.list (java.io.File. outbox-dir)))))
          "outbox dir holds exactly outbox.jsonl and outbox.lock"))))
