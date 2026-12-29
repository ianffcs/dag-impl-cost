(ns impl-dag.failure-classification-test
  (:require [clojure.test :refer [deftest is testing]]
            [impl-dag.failure-classification :as classification]))

(def ^:private work {:work? true :infrastructure? false :judgment-unavailable? false})
(def ^:private infrastructure {:work? false :infrastructure? true :judgment-unavailable? false})

(deftest recorded-kind-decides-whatever-the-text-says
  (doseq [error ["" "gate failed" "auth timeout requires worktree" "worker timed out"
                 "completion check unavailable"]]
    (testing error
      (doseq [kind ["gate-failed" "completion-check" "undeclared-write" "attempts-exhausted"
                    "scope-violation"]]
        (is (= work (classification/classify {"error" error "error_kind" kind})) kind))
      (doseq [kind ["provider-billing" "provider/billing" "dispatcher-timeout" "dispatcher-crashed"
                    "envelope-failed" "gate-timeout" "some-future-kind"]]
        (is (= infrastructure (classification/classify {"error" error "error_kind" kind})) kind))
      (is (= (assoc infrastructure :judgment-unavailable? true)
             (classification/classify {"error" error "error_kind" "completion-unavailable"}))))))

(deftest text-decides-only-without-a-kind
  (doseq [[error expected]
          {"SWE task a exited 1; gate test failed" work
           "worker exited 127: sh: foo: command not found" (assoc work :infrastructure? true)
           "worker timed out" infrastructure
           "gate failed: assert timeout option requires integer" (assoc work :work? false)
           "SWE workspace left undeclared changes: a" (assoc work :work? false)
           "completion check unavailable for a: no adapter"
           (assoc work :work? false :judgment-unavailable? true)
           nil (assoc work :work? false)}]
    (is (= expected (classification/classify {"error" error})) error)))

(deftest recorded-kind-falls-back-to-the-matching-failed-attempt
  (let [failed (fn [error kind finished]
                 {"node_id" "a" "state" "failed" "error" error "error_kind" kind
                  "finished_at" finished})
        manifest {"attempts" {"1" (failed "x" "envelope-failed" "2026-01-01T00:00:00Z")
                              "2" (failed "x" "gate-failed" "2026-01-01T00:01:00Z")
                              "3" (failed "y" "provider-billing" "2026-01-01T00:02:00Z")}}
        kind #(classification/recorded-kind manifest %)]
    (is (= "gate-failed" (kind {"node_id" "a" "error" "x"})) "last matching attempt")
    (is (= "scope-violation" (kind {"node_id" "a" "error" "x" "error_kind" "scope-violation"})))
    (is (nil? (kind {"node_id" "a" "error" "z"})))
    (is (nil? (kind {"node_id" "b" "error" "x"})))
    (is (nil? (classification/recorded-kind {} {"node_id" "a" "error" "x"})))))
