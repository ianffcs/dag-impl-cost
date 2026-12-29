(ns impl-dag.call-identity-test
  (:require [clojure.test :refer [deftest is testing]]
            [impl-dag.call-identity :refer [call-metrics pinned-comparable?]]))

(def ok
  {:call-id "T/2" :attempt 2 :requested-model "m" :provider-model "m"
   :identity :reported :status 200 :usage {:input_tokens 10 :output_tokens 2}
   :elapsed-ms 40})

(def bad
  {:call-id "T/1" :attempt 1 :requested-model "m" :provider-model nil
   :identity :unknown :status 502 :usage {} :elapsed-ms 5})

(deftest test-empty-calls
  (testing "nil calls"
    (let [r (call-metrics nil)]
      (is (= "none" (get r "identity_status")))
      (is (= [] (get r "calls")))
      (is (nil? (get r "call_input_tokens")))
      (is (nil? (get r "call_output_tokens")))
      (is (false? (pinned-comparable? r)))))
  (testing "empty vector"
    (let [r (call-metrics [])]
      (is (= "none" (get r "identity_status")))
      (is (= [] (get r "calls")))
      (is (nil? (get r "call_input_tokens")))
      (is (nil? (get r "call_output_tokens")))
      (is (false? (pinned-comparable? r))))))

(deftest test-single-ok
  (let [r (call-metrics [ok])]
    (is (= "matched" (get r "identity_status")))
    (is (= 10 (get r "call_input_tokens")))
    (is (= 2 (get r "call_output_tokens")))
    (is (true? (pinned-comparable? r)))
    (is (= "reported" (get-in r ["calls" 0 "identity"])))))

(deftest test-bad-then-ok
  (let [r (call-metrics [bad ok])]
    (is (= "unknown" (get r "identity_status")))
    (is (= 10 (get r "call_input_tokens")))
    (is (= 2 (get r "call_output_tokens")))
    (is (= 2 (count (get r "calls"))))
    (is (= 502 (get-in r ["calls" 0 "status"])))
    (is (false? (pinned-comparable? r)))))

(deftest test-drift
  (testing "drift only"
    (let [r (call-metrics [(assoc ok :provider-model "x")])]
      (is (= "drift" (get r "identity_status")))
      (is (false? (pinned-comparable? r)))))
  (testing "drift with bad -> unknown beats drift"
    (let [r (call-metrics [(assoc ok :provider-model "x") bad])]
      (is (= "unknown" (get r "identity_status")))
      (is (false? (pinned-comparable? r))))))

(deftest test-partial-usage
  (testing "missing output tokens"
    (let [r (call-metrics [(assoc ok :usage {:input_tokens 10})])]
      (is (= 10 (get r "call_input_tokens")))
      (is (nil? (get r "call_output_tokens"))))))

(deftest test-bad-only
  (let [r (call-metrics [bad])]
    (is (nil? (get r "call_input_tokens")))
    (is (nil? (get r "call_output_tokens")))))
(deftest missing-identity-is-unknown-not-a-crash
  (let [r (call-metrics [{:call-id "T/1" :attempt 1 :requested-model "m" :status 502}])]
    (is (= "unknown" (get r "identity_status")))
    (is (nil? (get-in r ["calls" 0 "identity"])))))
