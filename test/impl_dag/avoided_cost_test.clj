(ns impl-dag.avoided-cost-test
  (:require [clojure.test :refer [deftest is]]
            [impl-dag.avoided-cost :as cost]))
(deftest same-usage
  (let [call {:id "call-a" :input_tokens 1000000 :cached_tokens 500000 :output_tokens 1000000 :cost_usd 1.5}
        rates {:input_per_million 2 :cached_input_per_million 1 :output_per_million 4}
        result (cost/compare-calls [call call] rates)]
    (is (== 5.5 (:premium-usd result)))
    (is (== 4 (:avoided-usd result)))
    (is (nil? (:avoided-usd (cost/compare-calls [(dissoc call :cost_usd)] rates))))))

(deftest ambiguous-and-missing-evidence
  (let [call {:id "a" :input_tokens 10 :output_tokens 2 :cost_usd 1}
        rates {:input_per_million 0 :output_per_million 0}]
    (is (= -1.0 (:avoided-usd (cost/compare-calls [call] rates))))
    (doseq [calls [[] [(dissoc call :id)] [call (assoc call :cost_usd 2)]]]
      (is (= :partial (:status (cost/compare-calls calls rates)))))
    (is (nil? (:avoided-usd (cost/compare-calls [call] (assoc rates :cached_input_per_million 1)))))
    (is (nil? (:avoided-usd (cost/compare-calls [(assoc call :cached_tokens 11)] rates))))))

(def rows [{"model" "p" "effective" "2026-01-01" "input_per_million" 1 "output_per_million" 2}
           {"model" "p" "effective" "2026-06-01" "input_per_million" 10 "output_per_million" 20}])
(def call-a {:id "a" :date "2026-03-01" :status :done :cost_usd 0.5
             :input_tokens 1000000 :output_tokens 1000000 :cached_tokens 0})
(def call-b (assoc call-a :id "b" :date "2026-07-01" :status :failed))
(def shared {:id "s" :shared true :cost_usd 0.25})

(defn- price [calls] (cost/price-calls calls rows "p"))

(deftest price-calls-dated-dedupe-failed-shared
  (let [r (price [call-a call-a call-b shared])]
    (is (== 1.25 (:actual-usd r)))
    (is (== 33.25 (:premium-usd r)) "each call priced at the rate in force on its date; shared once")
    (is (== 32.0 (:avoided-usd r)))
    (is (= :complete (:status r)))
    (is (= {:priced 3 :total 3} (:coverage r)))
    (is (= [] (:unpriced r)))))

(deftest price-calls-conflicting-id
  (let [r (price [call-a (assoc call-a :cost_usd 9)])]
    (is (= [{:id "a" :reason :conflicting-id}] (:unpriced r)))
    (is (= :partial (:status r)))
    (is (== 0.0 (:actual-usd r)))
    (is (nil? (:avoided-usd r)))))

(deftest price-calls-unpriced-reasons
  (is (= [{:id "a" :reason :no-rate}] (:unpriced (price [(assoc call-a :date "2025-12-31")]))))
  (is (= [{:id "a" :reason :missing-cost}] (:unpriced (price [(dissoc call-a :cost_usd)]))))
  (is (= [{:id nil :reason :missing-id}] (:unpriced (price [(dissoc call-a :id)]))))
  (is (= [{:id "a" :reason :bad-usage}] (:unpriced (price [(dissoc call-a :output_tokens)]))))
  (is (= [{:id "s" :reason :missing-cost}] (:unpriced (price [(dissoc shared :cost_usd)])))))

(deftest price-calls-partial-coverage-keeps-totals
  (let [r (price [call-a (assoc call-b :date "2025-01-01")])]
    (is (= :partial (:status r)))
    (is (== 0.5 (:actual-usd r)))
    (is (== 3.0 (:premium-usd r)))
    (is (== 2.5 (:avoided-usd r)))
    (is (= {:priced 1 :total 2} (:coverage r)))))

(deftest price-calls-empty
  (let [r (price [])]
    (is (= :partial (:status r)))
    (is (== 0.0 (:actual-usd r)))
    (is (nil? (:avoided-usd r)))
    (is (= {:priced 0 :total 0} (:coverage r)))))

(deftest price-calls-unpriced-keep-input-order
  (let [ids (map #(str "c" %) (range 20))
        r (price (map #(assoc call-a :id % :date "2025-01-01") ids))]
    (is (= ids (map :id (:unpriced r))))))

(deftest usage-cost-prices-actual-and-reference-symmetrically
  (let [usage {:input_tokens 1000000 :cached_tokens 500000 :output_tokens 1000000}]
    (is (== 5.5 (cost/usage-cost usage {:input_per_million 2 :cached_input_per_million 1
                                        :output_per_million 4})))
    (is (== 6.0 (cost/usage-cost usage {:input_per_million 2 :output_per_million 4}))
        "no cached rate: cached tokens at the input rate (upper bound)")
    (is (nil? (cost/usage-cost (dissoc usage :output_tokens) {:input_per_million 2 :output_per_million 4})))
    (is (nil? (cost/usage-cost (assoc usage :cached_tokens 2000000)
                               {:input_per_million 2 :cached_input_per_million 1 :output_per_million 4})))))

(deftest price-calls-bounds-cover-priced-entries-only
  (let [bounded (assoc call-b :cost-upper-bound? true)]
    (is (= {:actual :upper :avoided :lower} (:bounds (price [call-a bounded]))))
    (let [r (price [call-a (assoc bounded :date "2025-01-01")])]
      (is (= [{:id "b" :reason :no-rate}] (:unpriced r)))
      (is (not (contains? r :bounds))))))

(deftest usage-cost-needs-a-cached-count-when-a-cached-rate-exists
  (let [usage {:input_tokens 1000000 :output_tokens 0}
        rates {:input_per_million 2 :output_per_million 4}]
    (is (nil? (cost/usage-cost usage (assoc rates :cached_input_per_million 1))))
    (is (== 2 (cost/usage-cost usage rates)))))
