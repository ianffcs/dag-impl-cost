(ns impl-dag.avoided-projection-test
  (:require [clojure.test :refer [deftest is testing]]
            [impl-dag.avoided-projection :as p]))

(def rows [{"model" "p" "effective" "2026-01-01" "input_per_million" 1 "output_per_million" 2}])

(def base {:idea "i" :node "n" :run "r1" :id "a1" :date "2026-03-01" :model "cheap" :role "exec"
           :fingerprint "fp" :identity-status "matched" :outcome :done :elapsed-ms 1000
           :input_tokens 1000000 :output_tokens 1000000 :cached_tokens 0 :cost_usd 0.5})

(def premium (assoc base :run "r2" :id "a2" :model "premium" :cost_usd 3.0
                    :outcome :failed :elapsed-ms 500))

(deftest single-attempt-row
  (let [[row :as rs] (p/project [base] rows "p")]
    (is (= 1 (count rs)))
    (is (= ["cheap"] (:models row)))
    (is (= 1 (:runs row)))
    (is (= 1 (:attempts row)))
    (is (= 1000000 (:input-tokens row)))
    (is (= 1000 (:elapsed-ms row)))
    (is (= 1000000.0 (:output-tokens-per-second row)))
    (is (== 2.5 (:avoided-usd (:repricing row))))
    (is (nil? (:matched row)))))

(deftest exact-duplicates-count-once
  (is (= (p/project [base] rows "p") (p/project [base base] rows "p"))))

(deftest matched-runs-kept-separate-from-repricing
  (let [[row] (p/project [base premium] rows "p")]
    (is (= 2 (:runs row)))
    (is (= 2 (:attempts row)))
    (is (= ["cheap" "premium"] (:models row)))
    (is (= [{:fingerprint "fp" :role "exec"
             :by-model [{:model "cheap" :runs 1 :done 1 :failed 0 :spend-usd 0.5 :elapsed-ms 1000}
                        {:model "premium" :runs 1 :done 0 :failed 1 :spend-usd 3.0 :elapsed-ms 500}]}]
           (:matched row)))))

(deftest insufficient-evidence-is-no-match
  (testing "drifted identity"
    (is (nil? (:matched (first (p/project [base (assoc premium :identity-status "drift")] rows "p"))))))
  (testing "missing fingerprint"
    (is (nil? (:matched (first (p/project [base (assoc premium :fingerprint nil)] rows "p")))))))

(deftest unknown-elapsed-stays-unknown
  (let [[row] (p/project [(assoc base :elapsed-ms nil)] rows "p")]
    (is (nil? (:elapsed-ms row)))
    (is (nil? (:output-tokens-per-second row)))))

(deftest rows-sorted-by-node
  (is (= ["a" "b"] (mapv :node (p/project [(assoc base :node "b") (assoc base :node "a" :id "a9")]
                                          rows "p")))))

(deftest no-attempts-no-rows
  (is (= [] (p/project [] rows "p"))))

(deftest matched-spend-says-when-it-is-a-bound
  (let [[row] (p/project [(assoc base :cost-upper-bound? true) premium] rows "p")]
    (is (= [["cheap" true] ["premium" nil]]
           (map (juxt :model :spend-upper-bound?) (:by-model (first (:matched row))))))))
