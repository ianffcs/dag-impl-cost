(ns impl-dag.decision-registry-test
  (:require [clojure.java.io :as io]
            [clojure.test :refer [deftest is]]
            [impl-dag.decision-contract :as c]))

(deftest reject-before-adapter
  (let [asked (atom false)
        req (c/request "node_action" "fixture" 1000 {"id" "n"})
        bad (assoc req "decision_type" "unknown_future")]
    (is (thrown-with-msg? clojure.lang.ExceptionInfo #"Unregistered"
                          (c/adapt bad "fixture" "fixture" #(reset! asked %))))
    (is (false? @asked))
    (is (not (c/valid-result? bad (c/result req "fixture" "local" "timeout" 1 nil))))
    (is (thrown-with-msg? clojure.lang.ExceptionInfo #"digest mismatch"
                          (c/load-registry "{}" (slurp (io/resource "contracts/decision-registry.pin")))))))

(deftest existing-sites
  (is (= "303ec91fa6acf2b7d2f08cbba3404d4016c7308d3354d3d27166a72ef8e59088\n"
         (slurp (io/resource "contracts/decision-registry.pin"))))
  (let [entries (dissoc @c/registry "work_grouping")]
    (is (= 20 (count entries)))
    (doseq [[kind r] entries]
      (is (= "impl-dag" (r "owner")))
      (is (= "existing" (r "origin")))
      (is (contains? #{"propose" "act"} (r "authority")))
      (is (= kind (get (c/request kind "test" 20 {"id" "n"}) "decision_type"))))
    (is (= "act" (get-in entries ["node_action" "authority"])))
    (is (= "fixed or 3 if omitted" (get-in entries ["retry_budget" "unavailable"])))))
