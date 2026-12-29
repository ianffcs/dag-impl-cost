(ns impl-dag.cost-view-test
  (:require [clojure.test :refer [deftest is testing]]
            [impl-dag.cost-view :as v]))

(def row {:idea "i" :node "n" :models ["a" "b"] :runs 2 :attempts 3
          :input-tokens 10 :output-tokens 2 :elapsed-ms 1500 :output-tokens-per-second 1.3333333333333333
          :repricing {:status :partial :actual-usd 0.5 :premium-usd 3.0 :avoided-usd 2.5
                      :coverage {:priced 1 :total 2} :unpriced [{:id "x" :reason :no-rate}]}
          :matched nil})

(deftest example-row
  (is (= ["Cost: i / n" "Models: a, b | runs 2 | attempts 3"
          "Tokens: in 10 out 2 | elapsed 1.5s | 1.33 tok/s"
          "Spend: $0.5000 | premium $3.0000 | avoided +$2.5000 (partial 1/2)" "Matched runs: none"]
         (v/cost-lines row))))

(deftest signed-usd
  (is (= "-$1.0000" (v/signed-usd -1)))
  (is (= "+$0.0000" (v/signed-usd 0)))
  (is (= "+$2.5000" (v/signed-usd 2.5)))
  (is (= "—" (v/signed-usd nil))))

(deftest unknowns-render-as-dash
  (testing "no elapsed, no throughput"
    (is (= "Tokens: in 10 out 2 | elapsed — | — tok/s"
           (nth (v/cost-lines (assoc row :elapsed-ms nil :output-tokens-per-second nil)) 2))))
  (testing "nothing priced"
    (is (= "Spend: $0.0000 | premium $0.0000 | avoided — (partial 0/1)"
           (nth (v/cost-lines (assoc row :repricing {:status :partial :actual-usd 0.0 :premium-usd 0.0
                                                     :avoided-usd nil :coverage {:priced 0 :total 1}}))
                3))))
  (testing "no models"
    (is (= "Models: — | runs 2 | attempts 3" (second (v/cost-lines (assoc row :models [])))))))

(deftest matched-groups
  (is (= "Matched abcdef01 exec: a $0.5000 1✓/0✗ 0.9s"
         (peek (v/cost-lines (assoc row :matched [{:fingerprint "abcdef0123" :role "exec"
                                                   :by-model [{:model "a" :runs 1 :done 1 :failed 0
                                                               :spend-usd 0.5 :elapsed-ms 900}]}]))))))

(deftest no-row
  (is (= ["Cost: no projection"] (v/cost-lines nil))))

(deftest bounds-are-shown-under-the-spend-line
  (let [lines (v/cost-lines
               (-> (assoc-in row [:repricing :bounds] {:actual :upper :premium :upper :avoided :unknown})
                   (assoc :matched [{:fingerprint "abcdef0123" :role "exec"
                                     :by-model [{:model "a" :done 1 :failed 0 :spend-usd 0.5
                                                 :spend-upper-bound? true :elapsed-ms 900}]}])))]
    (is (= (nth (v/cost-lines row) 3) (nth lines 3)))
    (is (= "Precision: spend upper_bound, premium upper_bound, avoided approximate" (nth lines 4)))
    (is (= "Matched abcdef01 exec: a ≤ $0.5000 1✓/0✗ 0.9s" (peek lines)))))
