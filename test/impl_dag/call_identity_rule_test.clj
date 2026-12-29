(ns impl-dag.call-identity-rule-test
  (:require [clojure.test :refer [deftest is]]
            [impl-dag.swe-dispatch :as dispatch]
            [impl-dag.single-task :as single]))

(def ok {:requested-model "a" :provider-model "a" :identity :reported})
(def missing (assoc ok :provider-model nil))
(def drift (assoc ok :provider-model "b"))
(def unknown (assoc ok :identity :unknown))

(deftest preserve-both-contracts
  (doseq [[calls selected http single-results]
          [[[] "a" "unknown" []]
           [[ok] "a" "matched" ["matched"]]
           [[missing] "a" "unknown" ["unknown"]]
           [[unknown] "a" "unknown" ["unknown"]]
           [[drift] "a" "drift" ["drift"]]
           [[ok] "b" "matched" ["drift"]]
           [[ok drift] "a" "drift" ["matched" "drift"]]
           [[unknown drift] "a" "unknown" ["unknown" "drift"]]
           [[ok missing] "a" "unknown" ["matched" "unknown"]]
           [[(dissoc ok :identity)] "a" "matched" ["matched"]]]]
    (is (= http (get (#'dispatch/http-call-metrics calls) "identity_status")))
    (is (= single-results (mapv #(#'single/call-identity (#'dispatch/wire-call %) selected) calls)))))

(deftest rule-is-not-restated
  (doseq [file ["src/impl_dag/swe.clj" "src/impl_dag/single_task.clj"]]
    (is (not (.contains (slurp file) "\"matched\"")))))
