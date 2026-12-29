(ns impl-dag.observability-test
  "OBS-13: Tests for telemetry failure isolation wrappers.

  Every safe_* wrapper is tested with:
  - A positive path where the underlying function succeeds.
  - A negative path where the underlying function throws — the wrapper
    must catch the exception, log a warning, and return nil.
  - The telemetry-isolated macro is tested as a wrapper around a function
    body that may throw.

  The retained Python golden contracts are the read-only reference for the
  safe_* wrapper signatures."
  (:require [clojure.test :refer [deftest is testing use-fixtures]]
            [impl-dag.observability :as sut]
            [observability.events :as events]
            [observability.fakes :as fakes]
            [observability.io :as obs-io]))

;; ---------------------------------------------------------------------------
;; Fixture: none needed — log-warn writes to *err* directly
;; ---------------------------------------------------------------------------

(use-fixtures :each (fn [f] (f)))

;; ---------------------------------------------------------------------------
;; Helper: a failing FileSystem adapter
;; ---------------------------------------------------------------------------

(defn- failing-filesystem
  "An io/FileSystem adapter whose every method throws."
  []
  (reify obs-io/FileSystem
    (mkdirs! [_ _] (throw (ex-info "simulated mkdirs failure" {})))
    (write-atomic! [_ _ _] (throw (ex-info "simulated write failure" {})))
    (read-file [_ _] (throw (ex-info "simulated read failure" {})))
    (exists? [_ _] (throw (ex-info "simulated exists failure" {})))
    (append-line! [_ _ _] (throw (ex-info "simulated append failure" {})))
    (acquire-lock! [_ _] (throw (ex-info "simulated lock failure" {})))
    (release-lock! [_ _] (throw (ex-info "simulated release failure" {})))
    (list-dir [_ _] (throw (ex-info "simulated list-dir failure" {})))
    (delete! [_ _] (throw (ex-info "simulated delete failure" {})))
    (last-modified [_ _] (throw (ex-info "simulated last-modified failure" {})))))

;; ---------------------------------------------------------------------------
;; outbox-dir-for-feature
;; ---------------------------------------------------------------------------

(deftest outbox-dir-for-feature-default
  (testing "returns <out-dir>/.observability when no explicit outbox dir"
    (is (= "/tmp/test/.observability"
           (sut/outbox-dir-for-feature "/tmp/test")))))

(deftest outbox-dir-for-feature-explicit
  (testing "returns explicit-outbox-dir when provided"
    (is (= "/custom/outbox"
           (sut/outbox-dir-for-feature "/tmp/test"
                                       :explicit-outbox-dir "/custom/outbox")))))

(deftest outbox-dir-for-feature-nil-explicit
  (testing "returns <out-dir>/.observability when explicit-outbox-dir is nil"
    (is (= "/tmp/test/.observability"
           (sut/outbox-dir-for-feature "/tmp/test"
                                       :explicit-outbox-dir nil)))))

(deftest outbox-dir-for-feature-blank-explicit
  (testing "returns <out-dir>/.observability when explicit-outbox-dir is blank"
    (is (= "/tmp/test/.observability"
           (sut/outbox-dir-for-feature "/tmp/test"
                                       :explicit-outbox-dir "")))))

;; ---------------------------------------------------------------------------
;; safe-emit-event — positive
;; ---------------------------------------------------------------------------

(deftest safe-emit-event-positive
  (testing "safe-emit-event succeeds and returns a sequence number"
    (let [fs (:filesystem (fakes/fake-filesystem))
          outbox-dir "/tmp/test-outbox"]
      (is (some? (sut/safe-emit-event fs outbox-dir "run:test:started"
                                      "run-id-1" "user-1" "test:started" {:status "ok"}))))))

(deftest safe-emit-event-positive-defaults-unknown
  (testing "safe-emit-event defaults nil run-id and user-id to 'unknown'"
    (let [fs (:filesystem (fakes/fake-filesystem))
          outbox-dir "/tmp/test-outbox-2"]
      (is (some? (sut/safe-emit-event fs outbox-dir "run:test:started"
                                      nil nil "test:started-2" {:status "ok"}))))))

;; ---------------------------------------------------------------------------
;; safe-emit-event — negative
;; ---------------------------------------------------------------------------

(deftest safe-emit-event-negative
  (testing "safe-emit-event catches exception and returns nil"
    (let [fs (failing-filesystem)
          result (sut/safe-emit-event fs "/nonexistent" "run:test:fail"
                                      "run-id" "user" "test:fail" {:status "fail"})]
      (is (nil? result)))))

;; ---------------------------------------------------------------------------
;; telemetry-isolated macro — positive
;; ---------------------------------------------------------------------------

(deftest telemetry-isolated-positive
  (testing "telemetry-isolated returns the body result on success"
    (let [result (sut/telemetry-isolated (+ 1 2))]
      (is (= 3 result)))))

(deftest telemetry-isolated-positive-with-side-effects
  (testing "telemetry-isolated allows side-effecting body"
    (let [state (atom [])]
      (sut/telemetry-isolated
        (swap! state conj :ran))
      (is (= [:ran] @state)))))

;; ---------------------------------------------------------------------------
;; telemetry-isolated macro — negative
;; ---------------------------------------------------------------------------

(deftest telemetry-isolated-negative
  (testing "telemetry-isolated catches exception and returns nil"
    (let [result (sut/telemetry-isolated
                   (throw (ex-info "boom" {})))]
      (is (nil? result)))))

(deftest telemetry-isolated-negative-preserves-state
  (testing "telemetry-isolated does not prevent prior side effects"
    (let [state (atom [])]
      (sut/telemetry-isolated
        (swap! state conj :before)
        (throw (ex-info "boom" {}))
        (swap! state conj :after))
      (is (= [:before] @state)))))

;; ---------------------------------------------------------------------------
;; safe-reconcile-events — positive
;; ---------------------------------------------------------------------------

(deftest safe-reconcile-events-positive
  (testing "safe-reconcile-events returns emitted envelopes on success"
    (let [fs (:filesystem (fakes/fake-filesystem))
          outbox-dir "/tmp/test-reconcile"
          known-facts [{:fact-key "reconcile:test:1"
                        :event-type "test:event"
                        :run-id "run-1"
                        :user-id "user-1"
                        :payload {:status "ok"}}]]
      ;; First emit the event
      (sut/safe-emit-event fs outbox-dir "test:event" "run-1" "user-1"
                           "reconcile:test:1" {:status "ok"})
      ;; Reconcile with the same fact — should be a no-op (empty result)
      (let [result (sut/safe-reconcile-events fs outbox-dir known-facts)]
        (is (sequential? result))
        (is (empty? result))))))

(deftest safe-reconcile-events-positive-new-facts
  (testing "safe-reconcile-events emits new facts"
    (let [fs (:filesystem (fakes/fake-filesystem))
          outbox-dir "/tmp/test-reconcile-new"
          known-facts [{:fact-key "reconcile:test:new"
                        :event-type "test:event"
                        :run-id "run-1"
                        :user-id "user-1"
                        :payload {:status "new"}}]
          result (sut/safe-reconcile-events fs outbox-dir known-facts)]
      (is (sequential? result))
      (is (= 1 (count result)))
      (is (= "reconcile:test:new" (get (first result) "fact_key"))))))

;; ---------------------------------------------------------------------------
;; safe-reconcile-events — negative
;; ---------------------------------------------------------------------------

(deftest safe-reconcile-events-negative
  (testing "safe-reconcile-events catches exception and returns nil"
    (let [fs (failing-filesystem)
          result (sut/safe-reconcile-events fs "/nonexistent"
                                            [{:fact-key "test:fail"
                                              :event-type "test:event"
                                              :run-id "run-1"
                                              :user-id "user-1"
                                              :payload {:status "fail"}}])]
      (is (nil? result)))))

;; ---------------------------------------------------------------------------
;; safe-create-user-run — positive
;; ---------------------------------------------------------------------------

(deftest safe-create-user-run-positive
  (testing "safe-create-user-run succeeds and returns a result map"
    (let [clock (:clock (fakes/fake-clock (java.time.Instant/now)))
          uuids (fakes/fake-uuids)
          repo (fakes/fake-repository)
          system {:clock clock :uuids uuids :user-run-repository repo}
          input {:user-id "test-user" :request-id "req-1"}
          result (sut/safe-create-user-run system input)]
      (is (map? result))
      (is (:ok? result))
      (is (= "test-user" (get-in result [:run :user-id])))
      (is (= "req-1" (get-in result [:run :request-id]))))))

(deftest safe-create-user-run-positive-existing
  (testing "safe-create-user-run returns existing run on duplicate request-id"
    (let [clock (:clock (fakes/fake-clock (java.time.Instant/now)))
          uuids (fakes/fake-uuids)
          repo (fakes/fake-repository)
          system {:clock clock :uuids uuids :user-run-repository repo}
          input {:user-id "test-user" :request-id "req-2"}
          first-result (sut/safe-create-user-run system input)
          second-result (sut/safe-create-user-run system input)]
      (is (map? second-result))
      (is (:ok? second-result))
      (is (false? (:created? second-result)))
      (is (= (get-in first-result [:run :run-id])
             (get-in second-result [:run :run-id]))))))

;; ---------------------------------------------------------------------------
;; safe-create-user-run — negative
;; ---------------------------------------------------------------------------

(deftest safe-create-user-run-negative
  (testing "safe-create-user-run catches exception and returns nil"
    (let [system {:clock nil :uuids nil :user-run-repository nil}
          input {:user-id "test-user" :request-id "req-fail"}
          result (sut/safe-create-user-run system input)]
      ;; Missing adapters cause create-user-run! to throw
      (is (nil? result)))))

;; ---------------------------------------------------------------------------
;; safe-update-user-run-status — positive
;; ---------------------------------------------------------------------------

(deftest safe-update-user-run-status-positive
  (testing "safe-update-user-run-status succeeds and returns updated record"
    (let [fs (:filesystem (fakes/fake-filesystem))
          clock (:clock (fakes/fake-clock (java.time.Instant/now)))
          uuids (fakes/fake-uuids)
          repo (fakes/fake-repository)
          system {:clock clock :uuids uuids :user-run-repository repo
                  :filesystem fs :user-run-root "/tmp/test-runs"}
          input {:user-id "test-user" :request-id "req-3"}
          create-result (sut/safe-create-user-run system input)
          run-id (str (get-in create-result [:run :run-id]))]
      (is (map? create-result))
      (let [updated (sut/safe-update-user-run-status fs "/tmp/test-runs" run-id :completed)]
        (is (map? updated))
        ;; Raw wire map (string keys), as Python returns the dict.
        (is (= "completed" (get updated "status")))))))

;; ---------------------------------------------------------------------------
;; safe-update-user-run-status — negative
;; ---------------------------------------------------------------------------

(deftest safe-update-user-run-status-negative
  (testing "safe-update-user-run-status catches missing-run exception and returns nil"
    (let [fs (:filesystem (fakes/fake-filesystem))
          result (sut/safe-update-user-run-status fs "/tmp/test-runs" "nonexistent-run" :completed)]
      (is (nil? result)))))

(deftest safe-update-user-run-status-negative-failing-fs
  (testing "safe-update-user-run-status catches filesystem exception and returns nil"
    (let [fs (failing-filesystem)
          result (sut/safe-update-user-run-status fs "/tmp/test-runs" "some-run" :completed)]
      (is (nil? result)))))

;; ---------------------------------------------------------------------------
;; Integration: safe-emit-event writes events readable by read-events
;; ---------------------------------------------------------------------------

(deftest safe-emit-event-round-trip
  (testing "events emitted via safe-emit-event are readable by read-events"
    (let [fs (:filesystem (fakes/fake-filesystem))
          outbox-dir "/tmp/test-roundtrip"]
      (sut/safe-emit-event fs outbox-dir "run:test:roundtrip"
                           "run-id" "user" "test:roundtrip" {:status "ok"})
      (let [events (events/read-events fs outbox-dir)]
        (is (= 1 (count events)))
        (is (= "run:test:roundtrip" (get (first events) "event_type")))))))

;; ---------------------------------------------------------------------------
;; user-run-identity
;; ---------------------------------------------------------------------------

(deftest user-run-identity-extracts-fields
  (testing "user-run-identity extracts run-id, user-id, outbox-dir from a feature map"
    (let [feature {"run_id" "abc-123" "user_id" "user-1" "outbox_dir" "/tmp/out"}
          result (sut/user-run-identity feature)]
      (is (= "abc-123" (:run-id result)))
      (is (= "user-1" (:user-id result)))
      (is (= "/tmp/out" (:outbox-dir result))))))

(deftest user-run-identity-missing-fields
  (testing "user-run-identity returns nil for missing fields"
    (let [feature {}
          result (sut/user-run-identity feature)]
      (is (nil? (:run-id result)))
      (is (nil? (:user-id result)))
      (is (nil? (:outbox-dir result))))))

(deftest user-run-identity-partial-fields
  (testing "user-run-identity returns nil for missing fields and value for present ones"
    (let [feature {"run_id" "abc-123"}
          result (sut/user-run-identity feature)]
      (is (= "abc-123" (:run-id result)))
      (is (nil? (:user-id result)))
      (is (nil? (:outbox-dir result))))))

(deftest user-run-identity-nil-input
  (testing "user-run-identity returns all-nil map on nil input"
    (let [result (sut/user-run-identity nil)]
      (is (nil? (:run-id result)))
      (is (nil? (:user-id result)))
      (is (nil? (:outbox-dir result))))))

;; ---------------------------------------------------------------------------
;; enrich-status-with-identity
;; ---------------------------------------------------------------------------

(deftest enrich-status-with-identity-adds-both
  (testing "enrich-status-with-identity adds run-id and user-id when both are non-nil"
    (let [doc {"status" "running"}
          result (sut/enrich-status-with-identity doc "run-1" "user-1")]
      (is (= "running" (get result "status")))
      (is (= "run-1" (get result "run_id")))
      (is (= "user-1" (get result "user_id"))))))

(deftest enrich-status-with-identity-run-id-only
  (testing "enrich-status-with-identity adds only run-id when user-id is nil"
    (let [doc {"status" "running"}
          result (sut/enrich-status-with-identity doc "run-1" nil)]
      (is (= "running" (get result "status")))
      (is (= "run-1" (get result "run_id")))
      (is (nil? (get result "user_id"))))))

(deftest enrich-status-with-identity-user-id-only
  (testing "enrich-status-with-identity adds only user-id when run-id is nil"
    (let [doc {"status" "running"}
          result (sut/enrich-status-with-identity doc nil "user-1")]
      (is (= "running" (get result "status")))
      (is (nil? (get result "run_id")))
      (is (= "user-1" (get result "user_id"))))))

(deftest enrich-status-with-identity-both-nil
  (testing "enrich-status-with-identity returns doc unchanged when both are nil"
    (let [doc {"status" "running"}
          result (sut/enrich-status-with-identity doc nil nil)]
      (is (= {"status" "running"} result)))))

(deftest enrich-status-with-identity-preserves-existing-keys
  (testing "enrich-status-with-identity preserves existing keys in the doc"
    (let [doc {"status" "completed" "stage" "validate"}
          result (sut/enrich-status-with-identity doc "run-1" "user-1")]
      (is (= "completed" (get result "status")))
      (is (= "validate" (get result "stage")))
      (is (= "run-1" (get result "run_id")))
      (is (= "user-1" (get result "user_id"))))))

;; ---------------------------------------------------------------------------
;; enrich-verdict-with-identity
;; ---------------------------------------------------------------------------

(deftest enrich-verdict-with-identity-adds-both
  (testing "enrich-verdict-with-identity adds run-id and user-id when both are non-nil"
    (let [verdict {"outcome" "pass"}
          result (sut/enrich-verdict-with-identity verdict "run-1" "user-1")]
      (is (= "pass" (get result "outcome")))
      (is (= "run-1" (get result "run_id")))
      (is (= "user-1" (get result "user_id"))))))

(deftest enrich-verdict-with-identity-run-id-only
  (testing "enrich-verdict-with-identity adds only run-id when user-id is nil"
    (let [verdict {"outcome" "pass"}
          result (sut/enrich-verdict-with-identity verdict "run-1" nil)]
      (is (= "pass" (get result "outcome")))
      (is (= "run-1" (get result "run_id")))
      (is (nil? (get result "user_id"))))))

(deftest enrich-verdict-with-identity-user-id-only
  (testing "enrich-verdict-with-identity adds only user-id when run-id is nil"
    (let [verdict {"outcome" "pass"}
          result (sut/enrich-verdict-with-identity verdict nil "user-1")]
      (is (= "pass" (get result "outcome")))
      (is (nil? (get result "run_id")))
      (is (= "user-1" (get result "user_id"))))))

(deftest enrich-verdict-with-identity-both-nil
  (testing "enrich-verdict-with-identity returns verdict unchanged when both are nil"
    (let [verdict {"outcome" "pass"}
          result (sut/enrich-verdict-with-identity verdict nil nil)]
      (is (= {"outcome" "pass"} result)))))

(deftest enrich-verdict-with-identity-preserves-existing-keys
  (testing "enrich-verdict-with-identity preserves existing keys in the verdict"
    (let [verdict {"outcome" "fail" "reason" "timeout"}
          result (sut/enrich-verdict-with-identity verdict "run-1" "user-1")]
      (is (= "fail" (get result "outcome")))
      (is (= "timeout" (get result "reason")))
      (is (= "run-1" (get result "run_id")))
      (is (= "user-1" (get result "user_id"))))))

;; ---------------------------------------------------------------------------
;; emit-run-event
;; ---------------------------------------------------------------------------

(deftest emit-run-event-positive
  (testing "emit-run-event emits a run:<feature-id>:<event-suffix> event and returns a seq number"
    (let [fs (:filesystem (fakes/fake-filesystem))
          outbox-dir "/tmp/test-emit-run"
          result (sut/emit-run-event fs outbox-dir "feat-1" "run-uuid" "user-1" "started" {:feature_id "feat-1"})]
      (is (some? result))
      (is (integer? result))
      (is (pos? result))
      ;; Verify the event was written
      (let [events (events/read-events fs outbox-dir)]
        (is (= 1 (count events)))
        (is (= "run:feat-1:started" (get (first events) "event_type")))
        (is (= "run:feat-1:started" (get (first events) "fact_key")))))))

(deftest emit-run-event-nil-ids
  (testing "emit-run-event defaults nil run-id and user-id to 'unknown'"
    (let [fs (:filesystem (fakes/fake-filesystem))
          outbox-dir "/tmp/test-emit-run-nil"
          result (sut/emit-run-event fs outbox-dir "feat-1" nil nil "started" {:feature_id "feat-1"})]
      (is (some? result))
      (let [events (events/read-events fs outbox-dir)]
        (is (= "unknown" (get (first events) "run_id")))
        (is (= "unknown" (get (first events) "user_id")))))))

(deftest emit-run-event-fact-key-format
  (testing "emit-run-event uses fact-key format run:<feature-id>:<event-suffix>"
    (let [fs (:filesystem (fakes/fake-filesystem))
          outbox-dir "/tmp/test-emit-run-fk"
          _ (sut/emit-run-event fs outbox-dir "feat-abc" "r1" "u1" "completed" {:status "ok"})
          events (events/read-events fs outbox-dir)]
      (is (= "run:feat-abc:completed" (get (first events) "fact_key"))))))

;; ---------------------------------------------------------------------------
;; emit-node-event
;; ---------------------------------------------------------------------------

(deftest emit-node-event-positive
  (testing "emit-node-event emits a node:<feature-id>:<node-id>:<event-suffix> event"
    (let [fs (:filesystem (fakes/fake-filesystem))
          outbox-dir "/tmp/test-emit-node"
          result (sut/emit-node-event fs outbox-dir "feat-1" "node-a" "run-uuid" "user-1" "started" {:node_id "a"})]
      (is (some? result))
      (let [events (events/read-events fs outbox-dir)]
        (is (= "node:feat-1:node-a:started" (get (first events) "event_type")))
        (is (= "node:feat-1:node-a:started" (get (first events) "fact_key")))))))

(deftest emit-node-event-nil-ids
  (testing "emit-node-event defaults nil run-id and user-id to 'unknown'"
    (let [fs (:filesystem (fakes/fake-filesystem))
          outbox-dir "/tmp/test-emit-node-nil"
          result (sut/emit-node-event fs outbox-dir "feat-1" "node-a" nil nil "started" {:node_id "a"})]
      (is (some? result))
      (let [events (events/read-events fs outbox-dir)]
        (is (= "unknown" (get (first events) "run_id")))
        (is (= "unknown" (get (first events) "user_id")))))))

;; ---------------------------------------------------------------------------
;; emit-attempt-event
;; ---------------------------------------------------------------------------

(deftest emit-attempt-event-positive
  (testing "emit-attempt-event emits an attempt:<revision-id>:<attempt-id>:<event-suffix> event"
    (let [fs (:filesystem (fakes/fake-filesystem))
          outbox-dir "/tmp/test-emit-attempt"
          result (sut/emit-attempt-event fs outbox-dir "rev-1" "attempt-1" "run-uuid" "user-1" "started" {:attempt_id "1"})]
      (is (some? result))
      (let [events (events/read-events fs outbox-dir)]
        (is (= "attempt:rev-1:attempt-1:started" (get (first events) "event_type")))
        (is (= "attempt:rev-1:attempt-1:started" (get (first events) "fact_key")))))))

;; ---------------------------------------------------------------------------
;; emit-verification-event
;; ---------------------------------------------------------------------------

(deftest emit-verification-event-positive
  (testing "emit-verification-event emits a verification:<revision-id>:<verification-attempt-id>:<event-suffix> event"
    (let [fs (:filesystem (fakes/fake-filesystem))
          outbox-dir "/tmp/test-emit-verification"
          result (sut/emit-verification-event fs outbox-dir "rev-1" "ver-attempt-1" "run-uuid" "user-1" "started" {:attempt_id "1"})]
      (is (some? result))
      (let [events (events/read-events fs outbox-dir)]
        (is (= "verification:rev-1:ver-attempt-1:started" (get (first events) "event_type")))
        (is (= "verification:rev-1:ver-attempt-1:started" (get (first events) "fact_key")))))))

;; ---------------------------------------------------------------------------
;; emit-speculative-event
;; ---------------------------------------------------------------------------

(deftest emit-speculative-event-positive
  (testing "emit-speculative-event emits a speculative:<node-id>:<attempt-id>:<event-suffix> event"
    (let [fs (:filesystem (fakes/fake-filesystem))
          outbox-dir "/tmp/test-emit-speculative"
          result (sut/emit-speculative-event fs outbox-dir "node-a" "attempt-1" "run-uuid" "user-1" "started" {:node_id "a"})]
      (is (some? result))
      (let [events (events/read-events fs outbox-dir)]
        (is (= "speculative:node-a:attempt-1:started" (get (first events) "event_type")))
        (is (= "speculative:node-a:attempt-1:started" (get (first events) "fact_key")))))))

;; ---------------------------------------------------------------------------
;; emit-promote-event
;; ---------------------------------------------------------------------------

(deftest emit-promote-event-positive
  (testing "emit-promote-event emits a promote:<attempt-id>:<event-suffix> event"
    (let [fs (:filesystem (fakes/fake-filesystem))
          outbox-dir "/tmp/test-emit-promote"
          result (sut/emit-promote-event fs outbox-dir "attempt-1" "run-uuid" "user-1" "completed" {:attempt_id "1"})]
      (is (some? result))
      (let [events (events/read-events fs outbox-dir)]
        (is (= "promote:attempt-1:completed" (get (first events) "event_type")))
        (is (= "promote:attempt-1:completed" (get (first events) "fact_key")))))))

;; ---------------------------------------------------------------------------
;; emit-reject-event
;; ---------------------------------------------------------------------------

(deftest emit-reject-event-positive
  (testing "emit-reject-event emits a reject:<attempt-id>:<event-suffix> event"
    (let [fs (:filesystem (fakes/fake-filesystem))
          outbox-dir "/tmp/test-emit-reject"
          result (sut/emit-reject-event fs outbox-dir "attempt-1" "run-uuid" "user-1" "failed" {:reason "timeout"})]
      (is (some? result))
      (let [events (events/read-events fs outbox-dir)]
        (is (= "reject:attempt-1:failed" (get (first events) "event_type")))
        (is (= "reject:attempt-1:failed" (get (first events) "fact_key")))))))

;; ---------------------------------------------------------------------------
;; emit-stage-metric-event — positive
;; ---------------------------------------------------------------------------

(deftest emit-stage-metric-event-positive
  (testing "emit-stage-metric-event emits a stage-metric:<feature-id>:<node-id>:<stage> event"
    (let [fs (:filesystem (fakes/fake-filesystem))
          outbox-dir "/tmp/test-emit-stage-metric"
          payload {"node_id" "node-a" "stage" "plan" "model" "gpt-4"
                   "input_tokens" 100 "output_tokens" 50
                   "duration_seconds" 10.5 "wall_seconds" 12.3
                   "estimated_cost_usd" 0.005 "actual_cost_usd" nil
                   "status" "success" "pricing" {"gpt-4" 0.01}}
          result (sut/emit-stage-metric-event fs outbox-dir "feat-1" "node-a" "run-uuid" "user-1" "plan" payload)]
      (is (some? result))
      (is (integer? result))
      (let [events (events/read-events fs outbox-dir)]
        (is (= 1 (count events)))
        (is (= "stage-metric:feat-1:node-a:plan" (get (first events) "event_type")))
        (is (= "stage-metric:feat-1:node-a:plan" (get (first events) "fact_key")))))))

;; ---------------------------------------------------------------------------
;; emit-stage-metric-event — negative: invalid stage
;; ---------------------------------------------------------------------------

(deftest emit-stage-metric-event-invalid-stage
  (testing "emit-stage-metric-event throws on invalid stage value"
    (let [fs (:filesystem (fakes/fake-filesystem))
          outbox-dir "/tmp/test-emit-stage-invalid"
          payload {"node_id" "node-a" "stage" "invalid" "model" "gpt-4"
                   "input_tokens" 100 "output_tokens" 50
                   "duration_seconds" 10.5 "wall_seconds" 12.3
                   "estimated_cost_usd" 0.005 "actual_cost_usd" nil
                   "status" "success" "pricing" {"gpt-4" 0.01}}]
      (is (thrown? clojure.lang.ExceptionInfo
                   (sut/emit-stage-metric-event fs outbox-dir "feat-1" "node-a" "run-uuid" "user-1" "invalid" payload))))))

;; ---------------------------------------------------------------------------
;; emit-stage-metric-event — negative: missing payload fields
;; ---------------------------------------------------------------------------

(deftest emit-stage-metric-event-missing-fields
  (testing "emit-stage-metric-event throws on missing payload fields"
    (let [fs (:filesystem (fakes/fake-filesystem))
          outbox-dir "/tmp/test-emit-stage-missing"
          payload {"node_id" "node-a" "stage" "plan"}]
      (is (thrown? clojure.lang.ExceptionInfo
                   (sut/emit-stage-metric-event fs outbox-dir "feat-1" "node-a" "run-uuid" "user-1" "plan" payload))))))

;; ---------------------------------------------------------------------------
;; emit-stage-metric-event — negative: extra payload fields
;; ---------------------------------------------------------------------------

(deftest emit-stage-metric-event-extra-fields
  (testing "emit-stage-metric-event throws on extra payload fields"
    (let [fs (:filesystem (fakes/fake-filesystem))
          outbox-dir "/tmp/test-emit-stage-extra"
          payload {"node_id" "node-a" "stage" "plan" "model" "gpt-4"
                   "input_tokens" 100 "output_tokens" 50
                   "duration_seconds" 10.5 "wall_seconds" 12.3
                   "estimated_cost_usd" 0.005 "actual_cost_usd" nil
                   "status" "success" "pricing" {"gpt-4" 0.01}
                   "extra_field" "should-not-be-here"}]
      (is (thrown? clojure.lang.ExceptionInfo
                   (sut/emit-stage-metric-event fs outbox-dir "feat-1" "node-a" "run-uuid" "user-1" "plan" payload))))))

;; ---------------------------------------------------------------------------
;; emit-stage-metric-event — negative: exec stage
;; ---------------------------------------------------------------------------

(deftest emit-stage-metric-event-exec-stage
  (testing "emit-stage-metric-event accepts 'exec' stage"
    (let [fs (:filesystem (fakes/fake-filesystem))
          outbox-dir "/tmp/test-emit-stage-exec"
          payload {"node_id" "node-a" "stage" "exec" "model" "gpt-4"
                   "input_tokens" 100 "output_tokens" 50
                   "duration_seconds" 10.5 "wall_seconds" 12.3
                   "estimated_cost_usd" 0.005 "actual_cost_usd" nil
                   "status" "success" "pricing" {"gpt-4" 0.01}}
          result (sut/emit-stage-metric-event fs outbox-dir "feat-1" "node-a" "run-uuid" "user-1" "exec" payload)]
      (is (some? result))
      (is (= "stage-metric:feat-1:node-a:exec" (get (first (events/read-events fs outbox-dir)) "event_type"))))))

(deftest emit-stage-metric-event-verification-stage
  (testing "emit-stage-metric-event accepts 'verification' stage"
    (let [fs (:filesystem (fakes/fake-filesystem))
          outbox-dir "/tmp/test-emit-stage-verification"
          payload {"node_id" "node-a" "stage" "verification" "model" "gpt-4"
                   "input_tokens" 100 "output_tokens" 50
                   "duration_seconds" 10.5 "wall_seconds" 12.3
                   "estimated_cost_usd" 0.005 "actual_cost_usd" nil
                   "status" "success" "pricing" {"gpt-4" 0.01}}
          result (sut/emit-stage-metric-event fs outbox-dir "feat-1" "node-a" "run-uuid" "user-1" "verification" payload)]
      (is (some? result))
      (is (= "stage-metric:feat-1:node-a:verification" (get (first (events/read-events fs outbox-dir)) "event_type"))))))

;; ---------------------------------------------------------------------------
;; fact-key derivation helpers
;; ---------------------------------------------------------------------------

(deftest run-fact-key
  (testing "run-fact-key derives run:<feature-id>:<event-suffix>"
    (is (= "run:feat-1:started" (sut/run-fact-key "feat-1" "started")))))

(deftest node-fact-key
  (testing "node-fact-key derives node:<feature-id>:<node-id>:<event-suffix>"
    (is (= "node:feat-1:a:started" (sut/node-fact-key "feat-1" "a" "started")))))

(deftest attempt-fact-key
  (testing "attempt-fact-key derives attempt:<revision-id>:<attempt-id>:<event-suffix>"
    (is (= "attempt:rev-1:att-1:started" (sut/attempt-fact-key "rev-1" "att-1" "started")))))

(deftest verification-fact-key
  (testing "verification-fact-key derives verification:<revision-id>:<verification-attempt-id>:<event-suffix>"
    (is (= "verification:rev-1:v-att-1:started" (sut/verification-fact-key "rev-1" "v-att-1" "started")))))

(deftest speculative-fact-key
  (testing "speculative-fact-key derives speculative:<node-id>:<attempt-id>:<event-suffix>"
    (is (= "speculative:n-1:att-1:started" (sut/speculative-fact-key "n-1" "att-1" "started")))))

(deftest promote-fact-key
  (testing "promote-fact-key derives promote:<attempt-id>:<event-suffix>"
    (is (= "promote:att-1:completed" (sut/promote-fact-key "att-1" "completed")))))

(deftest reject-fact-key
  (testing "reject-fact-key derives reject:<attempt-id>:<event-suffix>"
    (is (= "reject:att-1:failed" (sut/reject-fact-key "att-1" "failed")))))

(deftest stage-metric-fact-key
  (testing "stage-metric-fact-key derives stage-metric:<feature-id>:<node-id>:<stage>"
    (is (= "stage-metric:feat-1:a:plan" (sut/stage-metric-fact-key "feat-1" "a" "plan")))))

;; ---------------------------------------------------------------------------
;; emit events round-trip through read-events
;; ---------------------------------------------------------------------------

(deftest emit-events-round-trip
  (testing "multiple emit-* events are all readable via read-events with correct fact-keys"
    (let [fs (:filesystem (fakes/fake-filesystem))
          outbox-dir "/tmp/test-emit-all"]
      ;; Emit one of each event type
      (sut/emit-run-event fs outbox-dir "feat-1" "run-1" "user-1" "started" {:feature_id "feat-1"})
      (sut/emit-node-event fs outbox-dir "feat-1" "node-a" "run-1" "user-1" "started" {:node_id "a"})
      (sut/emit-attempt-event fs outbox-dir "rev-1" "att-1" "run-1" "user-1" "started" {:attempt_id "1"})
      (sut/emit-verification-event fs outbox-dir "rev-1" "v-att-1" "run-1" "user-1" "started" {:verification_id "1"})
      (sut/emit-speculative-event fs outbox-dir "node-a" "att-1" "run-1" "user-1" "started" {:speculative true})
      (sut/emit-promote-event fs outbox-dir "att-1" "run-1" "user-1" "completed" {:approved true})
      (sut/emit-reject-event fs outbox-dir "att-1" "run-1" "user-1" "failed" {:reason "timeout"})
      (let [payload {"node_id" "node-a" "stage" "plan" "model" "gpt-4"
                     "input_tokens" 100 "output_tokens" 50
                     "duration_seconds" 10.5 "wall_seconds" 12.3
                     "estimated_cost_usd" 0.005 "actual_cost_usd" nil
                     "status" "success" "pricing" {"gpt-4" 0.01}}]
        (sut/emit-stage-metric-event fs outbox-dir "feat-1" "node-a" "run-1" "user-1" "plan" payload))
      ;; Read all events back
      (let [events (events/read-events fs outbox-dir)]
        (is (= 8 (count events)))
        (is (= #{"run:feat-1:started" "node:feat-1:node-a:started"
                 "attempt:rev-1:att-1:started" "verification:rev-1:v-att-1:started"
                 "speculative:node-a:att-1:started" "promote:att-1:completed"
                 "reject:att-1:failed" "stage-metric:feat-1:node-a:plan"}
               (set (map #(get % "fact_key") events))))))))