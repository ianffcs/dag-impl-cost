(ns impl-dag.usage-readers-test
  "Every reader of token usage gets the whole input and its cached part,
  whichever format the agent reported."
  (:require [clojure.test :refer [deftest is testing]]
            [impl-dag.avoided-cost :as avoided]
            [impl-dag.manifest-attempts :as manifest-attempts]
            [impl-dag.single-task :as single-task]
            [impl-dag.swe-dispatch :as dispatch]))

(def ^:private anthropic
  {:input_tokens 20 :output_tokens 5 :cache_read_input_tokens 80 :cache_creation_input_tokens 7})
(def ^:private whole
  {"input_tokens" 107 "output_tokens" 5 "cached_tokens" 80 "cache_write_tokens" 7})
(def ^:private untold {:input_tokens 20 :output_tokens 5 :cache_read_input_tokens 80})

(deftest swe-evidence-usage
  (is (= (assoc whole "cost_usd" nil) (#'dispatch/usage-metrics {:usage anthropic})))
  (is (nil? (get (#'dispatch/usage-metrics {:usage untold}) "input_tokens"))))

(deftest swe-http-calls
  (let [totals (fn [& usages]
                 (select-keys (dispatch/http-call-metrics (map #(hash-map :usage %) usages))
                              ["call_input_tokens" "call_output_tokens" "call_cached_tokens" "call_cache_write_tokens"]))]
    (is (= {"call_input_tokens" 207 "call_output_tokens" 10 "call_cached_tokens" 90 "call_cache_write_tokens" 7}
           (totals anthropic {:prompt_tokens 100 :completion_tokens 5 :cached_tokens 10})))
    (testing "one unreadable call leaves the input total unknown, not short"
      (is (nil? (get (totals anthropic untold) "call_input_tokens"))))))

(deftest single-task-call
  (let [rates {"input_per_million" 1.0 "output_per_million" 2.0 "cached_input_per_million" 0.1}
        row (fn [usage] (single-task/normalize-call {"call_id" "c" "status" "answered" "requested_model" "m"
                                                     "provider_model" "m" "identity" "matched" "usage" usage} "m"))
        account (fn [usage] (single-task/account [(row usage)] {:actual-rates rates :reference-rates rates
                                                                :reference-model "m" :date "2026-12-24"}))]
    (is (= whole (select-keys (row anthropic) (keys whole))))
    (testing "a cache write has no known price"
      (is (re-find #"cache_write_rate_missing" (pr-str (account anthropic))))
      (is (not (re-find #"cache_write_rate_missing"
                        (pr-str (account (assoc anthropic :cache_creation_input_tokens 0)))))))))

(deftest manifest-attempt
  (let [prices {"m" {"input_per_million" 1.0 "output_per_million" 2.0 "cached_input_per_million" 0.1}}
        attempt (fn [metrics]
                  (first (manifest-attempts/attempts
                          {"feature_id" "f"
                           "attempts" {"a" {"id" "a" "node_id" "n" "model" "m" "stage" "exec" "state" "done"
                                            "started_at" "2026-12-01T13:15:02Z" "metrics" metrics}}}
                          prices)))]
    (is (= {:cost_usd nil :cache_write_tokens 7} (select-keys (attempt whole) [:cost_usd :cache_write_tokens])))
    (is (number? (:cost_usd (attempt (assoc whole "cache_write_tokens" 0)))))))

(deftest avoided-cost
  (let [usage {:input_tokens 107 :output_tokens 5 :cached_tokens 80}
        rates {:input_per_million 1.0 :output_per_million 2.0 :cached_input_per_million 0.1}]
    (is (number? (avoided/usage-cost usage rates)))
    (is (nil? (avoided/usage-cost (assoc usage :cache_write_tokens 7) rates)))))
