(ns impl-dag.cost-accounting-test
  "OBS-12: cost accounting parity tests against the Python oracle contracts.

  Every test reads its expected values from the golden fixtures at
  test/fixtures/python-contracts/cost_accounting.json.
  These fixtures are derived from the Python oracle and verified by
  capture.py --check."
  (:require [observability.fakes :as fakes]
             [clojure.test :refer [deftest is testing]]
            [clojure.data.json :as json]
            [impl-dag.cost :as cost]))

(defn- load-fixture
  [name]
  (json/read-str (slurp (str "test/fixtures/python-contracts/" name ".json"))))

(def cost-fixture (delay (load-fixture "cost_accounting")))

;; ---------------------------------------------------------------------------
;; priced-metric
;; ---------------------------------------------------------------------------

(deftest priced-metric-fully-priced
  (testing "deepseek-v4-1-flash 1000/500/0 -> 0.00035"
    (let [prices (get @cost-fixture "pricing_sample")
          {:strs [input expected]} (first (get @cost-fixture "priced_metric_cases"))
          result (cost/priced-metric input prices)]
      (is (= expected result)))))

(deftest priced-metric-unknown-model
  (testing "unknown model yields cost_usd nil"
    (let [prices (get @cost-fixture "pricing_sample")
          {:strs [input expected]} (second (get @cost-fixture "priced_metric_cases"))
          result (cost/priced-metric input prices)]
      (is (= expected result)))))

(deftest priced-metric-null-tokens
  (testing "null tokens yield cost_usd nil — never zero"
    (let [prices (get @cost-fixture "pricing_sample")
          {:strs [input expected]} (nth (get @cost-fixture "priced_metric_cases") 2)
          result (cost/priced-metric input prices)]
      (is (= expected result)))))

(deftest priced-metric-does-not-mutate-input
  (let [original {"model" "m" "input_tokens" 1 "output_tokens" 1}
        result (cost/priced-metric original {"m" {"input_per_million" 1.0 "output_per_million" 2.0}})]
    (is (nil? (get original "cost_usd")))
    (is (some? (get result "cost_usd")))))

(deftest priced-metric-unpriced-cases
  (testing "unknown model"
    (is (nil? (:cost_usd (cost/priced-metric {"model" "unknown" "input_tokens" 1 "output_tokens" 1}
                                              {"m" {"input_per_million" 1.0 "output_per_million" 2.0}})))))
  (testing "null input tokens"
    (is (nil? (:cost_usd (cost/priced-metric {"model" "m" "input_tokens" nil "output_tokens" 1}
                                              {"m" {"input_per_million" 1.0 "output_per_million" 2.0}})))))
  (testing "missing input_tokens key"
    (is (nil? (:cost_usd (cost/priced-metric {"model" "m" "output_tokens" 1}
                                              {"m" {"input_per_million" 1.0 "output_per_million" 2.0}})))))
  (testing "string token value"
    (is (nil? (:cost_usd (cost/priced-metric {"model" "m" "input_tokens" "5" "output_tokens" 1}
                                              {"m" {"input_per_million" 1.0 "output_per_million" 2.0}})))))
  (testing "missing output rate"
    (is (nil? (:cost_usd (cost/priced-metric {"model" "m" "input_tokens" 1 "output_tokens" 1}
                                              {"m" {"input_per_million" 1.0}})))))
  (testing "string rate value"
    (is (nil? (:cost_usd (cost/priced-metric {"model" "m" "input_tokens" 1 "output_tokens" 1}
                                              {"m" {"input_per_million" "x" "output_per_million" 2}}))))))

;; ---------------------------------------------------------------------------
;; feature-cost-status
;; ---------------------------------------------------------------------------

(deftest feature-cost-status-measured
  (is (= "measured" (cost/feature-cost-status [0.1 0.2 0.3]))))

(deftest feature-cost-status-partial
  (is (= "partial" (cost/feature-cost-status [0.1 nil 0.3]))))

(deftest feature-cost-status-unavailable
  (is (= "unavailable" (cost/feature-cost-status [nil nil]))))

(deftest feature-cost-status-empty
  (is (= "unavailable" (cost/feature-cost-status []))))

;; ---------------------------------------------------------------------------
;; node-rollup
;; ---------------------------------------------------------------------------

(deftest node-rollup-single-item
  (let [metrics [{"node_id" "n1" "duration_seconds" 120 "cost_usd" 0.05}]]
    (is (= {:minutes 2.0 :cost_usd 0.05} (cost/node-rollup metrics "n1")))))

(deftest node-rollup-multiple-items
  (let [metrics [{"node_id" "n1" "duration_seconds" 60 "cost_usd" 0.02}
                 {"node_id" "n1" "duration_seconds" 120 "cost_usd" 0.04}]]
    (is (= {:minutes 3.0 :cost_usd 0.06} (cost/node-rollup metrics "n1")))))

(deftest node-rollup-missing-duration
  (let [metrics [{"node_id" "n1" "duration_seconds" nil "cost_usd" 0.05}]]
    (is (= {:minutes nil :cost_usd 0.05} (cost/node-rollup metrics "n1")))))

(deftest node-rollup-missing-cost
  (let [metrics [{"node_id" "n1" "duration_seconds" 60 "cost_usd" nil}]]
    (is (= {:minutes 1.0 :cost_usd nil} (cost/node-rollup metrics "n1")))))

(deftest node-rollup-no-matching-node
  (let [metrics [{"node_id" "n2" "duration_seconds" 60 "cost_usd" 0.01}]]
    (is (nil? (cost/node-rollup metrics "n1")))))

(deftest node-rollup-empty-metrics
  (is (nil? (cost/node-rollup [] "n1"))))

;; ---------------------------------------------------------------------------
;; node-measurements
;; ---------------------------------------------------------------------------

(deftest node-measurements-live-preferred
  (let [live [{"node_id" "n1" "duration_seconds" 60 "cost_usd" 0.01}]
        bets [{"node_id" "n1" "duration_seconds" 999 "cost_usd" 999}]]
    (is (= {"n1" {"minutes" 1.0 "cost_usd" 0.01}}
           (cost/node-measurements live bets)))))

(deftest node-measurements-falls-back-to-bets
  (let [live []
        bets [{"node_id" "n1" "duration_seconds" 60 "cost_usd" 0.01}]]
    (is (= {"n1" {"minutes" 1.0 "cost_usd" 0.01}}
           (cost/node-measurements live bets)))))

(deftest node-measurements-omits-unaccepted-live
  (let [live [{"node_id" "n1" "duration_seconds" 60 "cost_usd" 0.01 "accepted" false}]
        bets [{"node_id" "n1" "duration_seconds" 120 "cost_usd" 0.02}]]
    (is (= {"n1" {"minutes" 2.0 "cost_usd" 0.02}}
           (cost/node-measurements live bets)))))

(deftest node-measurements-omits-node-with-neither
  (is (= {} (cost/node-measurements [] []))))

;; ---------------------------------------------------------------------------
;; rollup-iterations
;; ---------------------------------------------------------------------------

(deftest rollup-iterations-all-actual
  (let [items [{:input_tokens 100 :output_tokens 50 :cost_usd 0.01 :usage_status "actual"}
               {:input_tokens 200 :output_tokens 100 :cost_usd 0.02 :usage_status "actual"}]
        result (cost/rollup-iterations items)]
    (is (= 2 (get result "iteration_count")))
    (is (= 300 (get result "input_tokens")))
    (is (= 150 (get result "output_tokens")))
    (is (= 0.03 (get result "cost_usd")))
    (is (= 0.03 (get result "actual_cost_usd")))
    (is (= 0 (get result "estimated_cost_usd")))
    (is (= "actual" (get result "cost_status")))
    (is (= 0 (get result "unpriced_stage_count")))))

(deftest rollup-iterations-partial
  (let [items [{:input_tokens 100 :output_tokens 50 :cost_usd 0.01 :usage_status "actual"}
               {:input_tokens 200 :output_tokens 100 :cost_usd nil :usage_status "actual"}]
        result (cost/rollup-iterations items)]
    (is (= 2 (get result "iteration_count")))
    (is (= 0.01 (get result "cost_usd")))
    (is (= "partial" (get result "cost_status")))
    (is (= 1 (get result "unpriced_stage_count")))))

(deftest rollup-iterations-estimated
  (let [items [{:input_tokens 100 :output_tokens 50 :cost_usd 0.01 :usage_status "estimated"}
               {:input_tokens 200 :output_tokens 100 :cost_usd 0.02 :usage_status "estimated"}]
        result (cost/rollup-iterations items)]
    (is (= "estimated" (get result "cost_status")))
    (is (= 0.03 (get result "estimated_cost_usd")))))

(deftest rollup-iterations-mixed
  (let [items [{:input_tokens 100 :output_tokens 50 :cost_usd 0.01 :usage_status "actual"}
               {:input_tokens 200 :output_tokens 100 :cost_usd 0.02 :usage_status "estimated"}]
        result (cost/rollup-iterations items)]
    (is (= "mixed" (get result "cost_status")))))

(deftest rollup-iterations-empty
  (let [result (cost/rollup-iterations [])]
    (is (= 0 (get result "iteration_count")))
    (is (nil? (get result "cost_usd")))
    (is (= "actual" (get result "cost_status")))))

;; ---------------------------------------------------------------------------
;; Constants
;; ---------------------------------------------------------------------------

(deftest cost-constants
  (is (= "unavailable" cost/COST_UNAVAILABLE))
  (is (= "estimated" cost/COST_ESTIMATED)))
(deftest py-sum-matches-python-builtin-sum
  (testing "float sums use Neumaier compensation like Python 3.12+ sum()"
    (is (= 0.312162245 (cost/py-sum [0.26108082 0.037772675 0.01330875])))
    (is (= 1.0 (cost/py-sum (repeat 10 0.1))))
    (is (not= 1.0 (reduce + (repeat 10 0.1))) "plain reduce + drifts"))
  (testing "integer sums stay exact integers; mixed sums become doubles"
    (is (= 3 (cost/py-sum [1 2])))
    (is (= 0 (cost/py-sum [])))
    (is (= 1.5 (cost/py-sum [1 0.5])))))

;; ---------------------------------------------------------------------------
;; pricing-table reads through the injected fs and env
;; ---------------------------------------------------------------------------

(deftest pricing-table-reads-injected-fs-at-env-path
  (let [fs (:filesystem (fakes/fake-filesystem))]
    (.write-atomic! fs "/etc/p.json" "{\"m\":{\"input_per_million\":1}}")
    (is (= {"m" {"input_per_million" 1}}
           (impl-dag.cost/pricing-table fs {"IMPL_DAG_PRICING" "/etc/p.json"})))
    (is (= {} (impl-dag.cost/pricing-table fs {"IMPL_DAG_PRICING" "/etc/missing.json"})))
    (.write-atomic! fs "/etc/bad.json" "not json")
    (is (= {} (impl-dag.cost/pricing-table fs {"IMPL_DAG_PRICING" "/etc/bad.json"})))))

(deftest format-instant-matches-python-isoformat
  (is (= "2026-11-15T02:17:24.271661+00:00"
         (impl-dag.cost/format-instant (java.time.Instant/parse "2026-11-15T02:17:24.271661Z")))))

;; ---------------------------------------------------------------------------
;; cached input
;; ---------------------------------------------------------------------------

(def ^:private cached-prices
  {"m" {"input_per_million" 1.0 "output_per_million" 2.0 "cached_input_per_million" 0.1}
   "no-rate" {"input_per_million" 1.0 "output_per_million" 2.0}})

(defn- priced [metric]
  (select-keys (cost/priced-metric (merge {"model" "m" "input_tokens" 1000000 "output_tokens" 100000} metric)
                                   cached-prices)
               ["cost_usd" "cost_precision"]))

(deftest cached-input-is-charged-at-the-cached-rate
  ;; 0.2M fresh at 1.0, 0.8M cached at 0.1, 0.1M output at 2.0
  (doseq [usage [{"cached_tokens" 800000}
                 {"cache_read_input_tokens" 800000 "total_tokens" 1100000}
                 {"prompt_tokens_details" {"cached_tokens" 800000}}
                 ;; a metrics file written before cached_tokens was recorded
                 {"generations" [{"input_tokens" 5 "cache_read_input_tokens" 1}
                                 {"input_tokens" 1000000 "output_tokens" 100000
                                  "cache_read_input_tokens" 800000 "total_tokens" 1100000}]}]]
    (let [r (priced usage)]
      (is (< (abs (- 0.48 (get r "cost_usd"))) 1e-12) (str usage))
      (is (not (contains? r "cost_precision"))))))

(deftest an-unknown-cached-count-or-rate-is-an-upper-bound
  (doseq [metric [{} {"generations" [{"input_tokens" 7 "cache_read_input_tokens" 3}]}
                  {"model" "no-rate" "cached_tokens" 800000}
                  {"model" "no-rate"}]]
    (is (= {"cost_usd" 1.2 "cost_precision" "upper_bound"} (priced metric)) (str metric)))
  (testing "nothing cached needs no cached rate"
    (is (= {"cost_usd" 1.2} (priced {"model" "no-rate" "cached_tokens" 0}))))
  (testing "more cached than sent cannot be read"
    (is (= {"cost_usd" nil} (priced {"cached_tokens" 1000001})))))

(deftest rollups-say-that-a-sum-is-an-upper-bound
  (let [exact {"node_id" "a" "duration_seconds" 60 "cost_usd" 1.0}
        bound (assoc exact "cost_usd" 2.0 "cost_precision" "upper_bound")]
    (is (= {"cost_usd" 3.0 "cost_status" "upper_bound" "cost_precision" "upper_bound"}
           (cost/actual-cost-summary [exact bound])))
    (is (= {"cost_usd" 2.0 "cost_status" "partial" "cost_precision" "upper_bound"}
           (cost/actual-cost-summary [bound {"cost_usd" nil}])))
    (is (= "upper_bound" (get (cost/whole-node-update [exact bound] "a" 1.0) "cost_status")))
    (is (= "upper_bound" (get-in (cost/node-measurements [exact bound] []) ["a" "cost_precision"])))
    (is (= {"cost_status" "upper_bound" "cost_precision" "upper_bound"}
           (select-keys (cost/combined-cost (cost/actual-cost-summary [bound])
                                            {"cost_usd" 1.0 "cost_status" "actual"})
                        ["cost_status" "cost_precision"])))))

;; ---- usage formats: is the cached part inside input_tokens, or beside it?

(def ^:private claude-usage
  "0.2M fresh and 0.8M read from the cache; nothing written to it."
  {"input_tokens" 200000 "cache_read_input_tokens" 800000 "cache_creation_input_tokens" 0
   "output_tokens" 100000})

(deftest usage-is-read-as-the-whole-input-and-its-cached-part
  (doseq [[usage expected]
          [;; Qwen CLI: total_tokens says that the cached part is inside
           [{"input_tokens" 100 "output_tokens" 5 "cache_read_input_tokens" 80 "total_tokens" 105}
            {"input_tokens" 100 "output_tokens" 5 "cached_tokens" 80}]
           ;; Anthropic: beside it, whether it is larger or smaller
           [{"input_tokens" 20 "output_tokens" 5 "cache_read_input_tokens" 80 "cache_creation_input_tokens" 0}
            {"input_tokens" 100 "output_tokens" 5 "cached_tokens" 80 "cache_write_tokens" 0}]
           [{"input_tokens" 80 "output_tokens" 5 "cache_read_input_tokens" 20 "cache_creation_input_tokens" 7}
            {"input_tokens" 107 "output_tokens" 5 "cached_tokens" 20 "cache_write_tokens" 7}]
           [{:input_tokens 20 :output_tokens 5 :cache_read_input_tokens 80 :total_tokens 105}
            {"input_tokens" 100 "output_tokens" 5 "cached_tokens" 80}]
           ;; OpenAI
           [{"prompt_tokens" 100 "completion_tokens" 5 "prompt_tokens_details" {"cached_tokens" 80}}
            {"input_tokens" 100 "output_tokens" 5 "cached_tokens" 80}]
           ;; nothing cached reads the same in every format
           [{"input_tokens" 100 "output_tokens" 5 "cache_read_input_tokens" 0}
            {"input_tokens" 100 "output_tokens" 5 "cached_tokens" 0}]
           [{"input_tokens" 100 "output_tokens" 5} {"input_tokens" 100 "output_tokens" 5}]
           ;; both names: the Anthropic fields still decide
           [{"input_tokens" 20 "output_tokens" 5 "cached_tokens" 80
             "cache_read_input_tokens" 80 "cache_creation_input_tokens" 0}
            {"input_tokens" 100 "output_tokens" 5 "cached_tokens" 80 "cache_write_tokens" 0}]
           ;; the format cannot be told, or the fields contradict each other
           [{"input_tokens" 100 "output_tokens" 5 "cache_read_input_tokens" 80} {"output_tokens" 5}]
           [{"input_tokens" 100 "output_tokens" 5 "cache_read_input_tokens" 80 "total_tokens" 999}
            {"output_tokens" 5}]
           [{"input_tokens" 100 "output_tokens" 5 "cache_read_input_tokens" 80
             "cache_creation_input_tokens" 7 "total_tokens" 105}
            {"output_tokens" 5}]
           [{} {}] [nil {}]]]
    (let [read-usage (resolve 'impl-dag.cost/read-usage)
          found (when read-usage (read-usage usage))]
      (is (= expected found) (str usage))
      (is (= expected (when read-usage (read-usage found))) "reading twice changes nothing"))))

(deftest a-claude-stage-is-charged-for-its-whole-input
  (testing "metrics written before the format was told apart hold it as the last generation"
    (is (= {"cost_usd" 0.48}
           (update (priced {"input_tokens" 200000 "generations" [claude-usage]})
                   "cost_usd" #(some-> % (* 1e6) Math/round (/ 1e6)))))
    (testing "fewer cached than fresh tokens were charged too little"
      (is (= {"cost_usd" 1.02}
             (update (priced {"input_tokens" 800000
                              "generations" [(assoc claude-usage "input_tokens" 800000 "cache_read_input_tokens" 200000)]})
                     "cost_usd" #(some-> % (* 1e6) Math/round (/ 1e6))))))))

(deftest cache-writes-have-no-known-price
  ;; dearer than plain input, so neither an exact cost nor an upper bound
  (is (= {"cost_usd" nil} (priced {"cached_tokens" 800000 "cache_write_tokens" 1})))
  (is (= {"cost_usd" nil}
         (priced {"input_tokens" 200000
                  "generations" [(assoc claude-usage "cache_creation_input_tokens" 1)]}))))

(deftest an-untold-usage-format-has-no-cost
  (is (= {"cost_usd" nil} (priced {"generations" [{"input_tokens" 1000000 "cache_read_input_tokens" 800000}]}))))
