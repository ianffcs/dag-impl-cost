(ns impl-dag.exec-ladder-test
  "Unit tests for the pure ladder logic in impl-dag.exec-ladder."
  (:require [clojure.test :refer [deftest is testing]]
            [impl-dag.exec-ladder :as ladder]))

;; ------------------------------------------------------------ ladder-models

(deftest ladder-order-exec-model-first
  (testing "exec_model is always first in the ladder"
    (is (= ["em1" "flash-a" "flash-b"]
           (ladder/ladder-models "em1" ["flash-a" "flash-b"] "vm" nil)))))

(deftest ladder-order-deduplicates
  (testing "duplicates are removed, keeping the first occurrence"
    (is (= ["em1" "flash-b"]
           (ladder/ladder-models "em1" ["em1" "flash-b"] "vm" nil)))))

(deftest ladder-excludes-verification-model
  (testing "verification model is excluded from the ladder"
    (is (= ["em1" "flash-a"]
           (ladder/ladder-models "em1" ["flash-a" "vm"] "vm" nil)))))

(deftest ladder-excludes-verification-model-when-only-candidate
  (testing "when cheap_candidates only has the verifier, ladder is just exec_model"
    (is (= ["em1"]
           (ladder/ladder-models "em1" ["vm"] "vm" nil)))))

(deftest ladder-escalation-models-override-candidates
  (testing "--escalation-models replaces cheap_execution_candidates"
    (is (= ["em1" "model-x" "model-y"]
           (ladder/ladder-models "em1" ["flash-a" "flash-b"] "vm"
                                 ["model-x" "model-y"])))))

(deftest ladder-escalation-models-still-dedupe-with-exec
  (testing "escalation models that duplicate exec_model are deduplicated"
    (is (= ["em1" "model-y"]
           (ladder/ladder-models "em1" ["flash-a"] "vm"
                                 ["em1" "model-y"])))))

(deftest ladder-escalation-models-still-exclude-verifier
  (testing "escalation models still exclude the verification model"
    (is (= ["em1" "model-x"]
           (ladder/ladder-models "em1" ["flash-a"] "vm"
                                 ["model-x" "vm"])))))

(deftest ladder-no-cheap-candidates
  (testing "when cheap_execution_candidates is nil/empty, ladder is just exec_model"
    (is (= ["em1"]
           (ladder/ladder-models "em1" nil "vm" nil)))
    (is (= ["em1"]
           (ladder/ladder-models "em1" [] "vm" nil)))))

(deftest ladder-no-cheap-candidates-with-escalation-override
  (testing "escalation override works even when cheap_candidates is empty"
    (is (= ["em1" "model-x"]
           (ladder/ladder-models "em1" [] "vm" ["model-x"])))))

(deftest ladder-verifier-is-nil
  (testing "when verification-model is nil, nothing is excluded"
    (is (= ["em1" "flash-a"]
           (ladder/ladder-models "em1" ["flash-a"] nil nil)))))

;; ------------------------------------------------------------ parse-retries

(deftest parse-retries-valid
  (testing "valid integer values in range 1-10"
    (is (= 1 (ladder/parse-retries 1)))
    (is (= 5 (ladder/parse-retries 5)))
    (is (= 10 (ladder/parse-retries 10)))
    (is (= 3 (ladder/parse-retries "3")))
    (is (= 10 (ladder/parse-retries "10")))))

(deftest parse-retries-below-minimum
  (testing "values below 1 are rejected"
    (is (thrown-with-msg? clojure.lang.ExceptionInfo #"must be at least 1"
          (ladder/parse-retries 0)))
    (is (thrown-with-msg? clojure.lang.ExceptionInfo #"must be at least 1"
          (ladder/parse-retries "0")))
    (is (thrown-with-msg? clojure.lang.ExceptionInfo #"must be at least 1"
          (ladder/parse-retries -1)))))

(deftest parse-retries-above-maximum
  (testing "values above 10 are rejected"
    (is (thrown-with-msg? clojure.lang.ExceptionInfo #"must be at most 10"
          (ladder/parse-retries 11)))
    (is (thrown-with-msg? clojure.lang.ExceptionInfo #"must be at most 10"
          (ladder/parse-retries "11")))
    (is (thrown-with-msg? clojure.lang.ExceptionInfo #"must be at most 10"
          (ladder/parse-retries 100)))))

(deftest parse-retries-non-integer
  (testing "non-integer values are rejected"
    (is (thrown-with-msg? clojure.lang.ExceptionInfo #"invalid int value"
          (ladder/parse-retries "x")))
    (is (thrown-with-msg? clojure.lang.ExceptionInfo #"invalid int value"
          (ladder/parse-retries "3.5")))
    (is (thrown-with-msg? clojure.lang.ExceptionInfo #"invalid int value"
          (ladder/parse-retries "")))))

;; ------------------------------------------------------------ parse-escalation-models

(deftest parse-escalation-models-splits-comma-list
  (testing "comma-separated string splits into seq"
    (is (= ["a" "b" "c"]
           (ladder/parse-escalation-models "a,b,c")))))

(deftest parse-escalation-models-blank-returns-nil
  (testing "blank string returns nil"
    (is (nil? (ladder/parse-escalation-models "")))
    (is (nil? (ladder/parse-escalation-models nil)))))

;; ------------------------------------------------------------ next-step

(deftest next-step-success-on-first-attempt
  (testing "success on first attempt — done"
    (let [state (ladder/initial-state 2 5)
          next (ladder/next-step state false)]
      (is (:done? next))
      (is (not (:exhausted? next))))))

(deftest next-step-retries-on-failure
  (testing "failure retries up to retries-per-model on same model"
    (let [state (ladder/initial-state 2 3)
          s1 (ladder/next-step state true)]
      (is (= 1 (:tries s1)))
      (is (= 0 (:model-index s1)))
      (is (not (:done? s1)))
      (is (not (:exhausted? s1)))
      (let [s2 (ladder/next-step s1 true)]
        (is (= 2 (:tries s2)))
        (is (= 0 (:model-index s2)))
        (is (not (:done? s2)))))))

(deftest next-step-escalates-after-exhausting-retries
  (testing "after N failures, escalates to next model"
    (let [state (ladder/initial-state 2 2)  ; 2 models, 2 retries each
          s1 (ladder/next-step state true)
          s2 (ladder/next-step s1 true)]
      (is (:escalated? s2))
      (is (= 1 (:model-index s2)))
      (is (= 0 (:tries s2)))
      (is (nil? (:done? s2)))
      (is (not (:exhausted? s2))))))

(deftest next-step-escalated-from-tracks-origin
  (testing "escalated-from records the original model index"
    (let [state (ladder/initial-state 3 2)
          s1 (ladder/next-step state true)
          s2 (ladder/next-step s1 true)]
      (is (= 0 (:escalated-from s2)))
      ;; escalate again
      (let [s3 (ladder/next-step s2 true)
            s4 (ladder/next-step s3 true)]
        (is (:escalated? s4))
        (is (= 0 (:escalated-from s4)) "escalated-from stays at the original index")))))

(deftest next-step-exhausted-after-all-models
  (testing "when all models are exhausted, node is done with exhausted? true"
    (let [state (ladder/initial-state 2 2)  ; 2 models, 2 retries each
          s1 (ladder/next-step state true)
          s2 (ladder/next-step s1 true)      ; escalates to model 1
          s3 (ladder/next-step s2 true)
          s4 (ladder/next-step s3 true)]     ; exhausted
      (is (:exhausted? s4))
      (is (:done? s4))
      (is (= 2 (:tries s4)) "tries counts the last model's failures"))))

(deftest next-step-success-on-escalated-model
  (testing "success on an escalated model records done"
    (let [state (ladder/initial-state 2 2)
          s1 (ladder/next-step state true)
          s2 (ladder/next-step s1 true)      ; escalates to model 1
          s3 (ladder/next-step s2 false)]    ; success on model 1
      (is (:done? s3))
      (is (not (:exhausted? s3))))))

(deftest next-step-success-on-first-model-after-retry
  (testing "success on retry (same model) works"
    (let [state (ladder/initial-state 2 5)
          s1 (ladder/next-step state true)
          s2 (ladder/next-step s1 false)]    ; success on retry
      (is (:done? s2))
      (is (= 0 (:model-index s2))))))

;; ------------------------------------------------------------ current-model

(deftest current-model-returns-correct-id
  (testing "current-model returns the model id at the current index"
    (let [ladder ["em1" "flash-a" "flash-b"]
          state (ladder/initial-state 3 5)]
      (is (= "em1" (ladder/current-model ladder state)))
      (let [s1 (ladder/next-step state true)
            s2 (ladder/next-step s1 true)
            s3 (ladder/next-step s2 true)
            s4 (ladder/next-step s3 true)
            s5 (ladder/next-step s4 true)]  ; 5 failures, escalates
        (is (= "flash-a" (ladder/current-model ladder s5)))))))

(deftest current-model-returns-last-model-when-exhausted
  (testing "current-model returns the last model tried even when exhausted"
    (let [ladder ["em1"]
          state (ladder/initial-state 1 2)
          s1 (ladder/next-step state true)
          s2 (ladder/next-step s1 true)]
      (is (:exhausted? s2))
      (is (= "em1" (ladder/current-model ladder s2))))))

;; ------------------------------------------------------------ attempt-number

(deftest attempt-number-starts-at-1
  (testing "attempt-number is 1-based"
    (let [state (ladder/initial-state 2 5)]
      (is (= 1 (ladder/attempt-number state)))
      (let [s1 (ladder/next-step state true)]
        (is (= 2 (ladder/attempt-number s1)))))))