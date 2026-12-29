(ns impl-dag.node-status-test
  (:require [clojure.test :refer [deftest is testing]]
            [impl-dag.node-status :as sut]))

(deftest latest-attempts-lexicographic-timestamps
  (testing "timestamps '9' then '10' keep '9' (lexicographic: '9' > '10')"
    (let [manifest {"attempts" {"a1" {"node_id" "a" "state" "done" "started_at" "9"}
                                "a2" {"node_id" "a" "state" "done" "started_at" "10"}}}]
      (is (= "9" (get-in (sut/latest-attempts manifest) ["a" "started_at"]))))))

(deftest latest-attempts-equal-timestamps-keep-first
  (testing "equal started_at strings keep the first non-nil record"
    (let [manifest {"a1" {"node_id" "a" "state" "done" "started_at" "2026-01-01"}
                    "a2" {"node_id" "a" "state" "failed" "started_at" "2026-01-01"}}]
      (is (= "done" (get-in (sut/latest-attempts {"attempts" manifest}) ["a" "state"]))))))

(deftest latest-attempts-nil-vs-empty-timestamp
  (testing "nil and empty started_at strings tie, keeping the first non-nil record"
    (let [manifest {"a1" {"node_id" "a" "state" "done" "started_at" nil}
                    "a2" {"node_id" "a" "state" "failed" "started_at" ""}}]
      (is (= "done" (get-in (sut/latest-attempts {"attempts" manifest}) ["a" "state"]))))))

(deftest latest-attempts-missing-state
  (testing "missing state key => 'unknown' via status-for"
    (let [manifest {"a1" {"node_id" "a" "started_at" "2026-01-01"}}
          latest (sut/latest-attempts {"attempts" manifest})]
      (is (= "unknown" (sut/status-for #{} "a" (get latest "a") "planned"))))))

(deftest latest-attempts-explicit-nil-state
  (testing "explicit nil state stays nil"
    (let [manifest {"a1" {"node_id" "a" "state" nil "started_at" "2026-01-01"}}
          latest (sut/latest-attempts {"attempts" manifest})]
      (is (nil? (sut/status-for #{} "a" (get latest "a") "planned"))))))

(deftest status-for-accepted-key
  (testing "accepted key with nil value => 'done'"
    (is (= "done" (sut/status-for {"a" nil} "a" nil "planned")))))

(deftest status-for-no-attempt
  (testing "no attempt => caller fallback"
    (is (= "planned" (sut/status-for #{} "a" nil "planned")))
    (is (= "unknown" (sut/status-for #{} "a" nil "unknown")))))

(deftest status-for-accepted-id-without-attempt
  (testing "accepted ID without attempt => 'done'"
    (is (= "done" (sut/status-for {"a" "some-accepted-value"} "a" nil "planned")))))

(deftest latest-attempts-empty-manifest
  (testing "empty manifest returns empty map"
    (is (= {} (sut/latest-attempts {})))
    (is (= {} (sut/latest-attempts {"attempts" {}})))))

(deftest latest-attempts-multiple-nodes
  (testing "multiple nodes are tracked independently"
    (let [manifest {"a1" {"node_id" "a" "state" "done" "started_at" "1"}
                    "b1" {"node_id" "b" "state" "running" "started_at" "2"}
                    "a2" {"node_id" "a" "state" "failed" "started_at" "3"}}
          latest (sut/latest-attempts {"attempts" manifest})]
      (is (= "failed" (get-in latest ["a" "state"])))
      (is (= "running" (get-in latest ["b" "state"]))))))

(deftest status-for-explicit-nil-state
  (testing "explicit nil state => nil"
    (is (nil? (sut/status-for #{} "a" {"state" nil} "planned")))))

(deftest status-for-missing-state-key
  (testing "missing state key => 'unknown'"
    (is (= "unknown" (sut/status-for #{} "a" {"node_id" "a"} "planned")))))