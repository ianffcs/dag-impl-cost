(ns impl-dag.balanced-routing-test
  "Offline tests for balanced multi-provider routing: policy eligibility
  across the full Small Router inventory, the explicit restrictive policy,
  cost-first balanced selection, and executor/verifier separation.  All
  inputs are in-memory maps; nothing fetches, executes, or calls a model."
  (:require [clojure.data.json :as json]
            [clojure.test :refer [deftest is testing]]
            [impl-dag.balanced-routing :as routing]
            [impl-dag.cost :as cost]
            [impl-dag.deepinfra-candidates :as deepinfra]
            [impl-dag.errors :as errors]
            [observability.io :as io]))

;; A mixed-provider inventory: DeepInfra models, one other provider, one
;; unpriced model, and a verifier on yet another provider.
(def ^:private inventory
  ["deepseek-v4-flash" "gemma-4-31b-it" "glm-5-1"
   "qwen3-cheap" "unpriced-local"])

(def ^:private pricing
  {"deepseek-v4-flash" {"input_per_million" 0.06 "output_per_million" 0.18 "provider" "deepinfra"}
   "gemma-4-31b-it" {"input_per_million" 0.13 "output_per_million" 0.38 "provider" "deepinfra"}
   "glm-5-1" {"input_per_million" 1.05 "output_per_million" 3.5 "provider" "deepinfra"}
   "qwen3-cheap" {"input_per_million" 0.02 "output_per_million" 0.06 "provider" "openrouter"}
   "verify-pro" {"input_per_million" 0.30 "output_per_million" 0.90 "provider" "vllm-local"}})

(deftest provider-policy-resolution
  (testing "unset env selects the balanced policy over the full inventory"
    (is (= {:name "balanced"} (routing/provider-policy {}))))
  (testing "restrictive policy is explicit"
    (is (= {:name "deepinfra"} (routing/provider-policy {"IMPL_DAG_PROVIDER_POLICY" "deepinfra"}))))
  (testing "unknown policy names fail closed"
    (let [error (try (routing/provider-policy {"IMPL_DAG_PROVIDER_POLICY" "anyscale"})
                     (catch clojure.lang.ExceptionInfo exc exc))]
      (is (errors/feature-run-error? error))
      (is (re-find #"IMPL_DAG_PROVIDER_POLICY must be one of" (ex-message error))))))

(deftest balanced-policy-keeps-the-full-inventory-eligible
  (let [eligible (routing/policy-eligible-models inventory pricing (routing/provider-policy {}))]
    (testing "every configured model is eligible, not only DeepInfra"
      (is (= (sort inventory) (seq eligible)))
      (is (some #{"qwen3-cheap"} eligible))
      (is (some #{"unpriced-local"} eligible)))))

(deftest restrictive-policy-matches-deepinfra-candidates-exactly
  (let [policy (routing/provider-policy {"IMPL_DAG_PROVIDER_POLICY" "deepinfra"})
        eligible (routing/policy-eligible-models inventory pricing policy)]
    (testing "only DeepInfra-routed models remain"
      (is (= ["deepseek-v4-flash" "gemma-4-31b-it" "glm-5-1"] eligible)))
    (testing "compatible with the existing deepinfra-candidates eligibility"
      (is (= (deepinfra/deepinfra-models inventory pricing) eligible)))))

(deftest balanced-selection-is-cost-first-by-default
  (let [ranked (routing/score-models {:models inventory :pricing pricing})]
    (testing "cheapest priced model wins"
      (is (= "qwen3-cheap" (-> ranked first :model))))
    (testing "unpriced models are worst, never free"
      (is (= 1.0 (get-in (last ranked) [:factors :cost]))))
    (testing "ranking is total and deterministic"
      (is (= (map :model ranked) (map :model (routing/score-models {:models inventory :pricing pricing}))))
      (is (apply < (map :score (butlast ranked)))))))

(deftest weights-rebalance-toward-history-and-time
  (let [model-stats {"glm-5-1" {"good_rate" 0.9 "median_duration_seconds" 60}
                     "deepseek-v4-flash" {"good_rate" 0.1 "median_duration_seconds" 240}
                     "gemma-4-31b-it" {"good_rate" 0.5 "median_duration_seconds" 120}}
        models ["deepseek-v4-flash" "gemma-4-31b-it" "glm-5-1"]]
    (testing "cost remains the default objective: without history the cheap model wins"
      (is (= "deepseek-v4-flash" (routing/select-execution-model {:models models :pricing pricing}))))
    (testing "with history, the balanced default still weighs verified outcomes"
      (let [opts {:models models :pricing pricing :model-stats model-stats}]
        (is (= "gemma-4-31b-it" (routing/select-execution-model opts)))
        (testing "history and time weights can outweigh the mid model's cost edge"
          (is (= "glm-5-1" (routing/select-execution-model
                            (assoc opts :weights {:cost 0.2 :history 1.0 :time 1.0})))))))
    (testing "extra factor maps (energy, capability, locality) participate"
      (let [opts {:models models
                  :pricing pricing
                  :model-stats model-stats
                  :weights {:cost 0.1 :energy 1.0 :locality 1.0 :capability 1.0 :history 0.0 :time 0.0}
                  :energy {"deepseek-v4-flash" 10.0 "gemma-4-31b-it" 1.0 "glm-5-1" 2.0}
                  :locality {"deepseek-v4-flash" 0.0 "gemma-4-31b-it" 1.0 "glm-5-1" 0.5}
                  :capability {"deepseek-v4-flash" 0.2 "gemma-4-31b-it" 0.8 "glm-5-1" 0.9}}]
        (is (= "gemma-4-31b-it" (routing/select-execution-model opts)))))))

(deftest verifier-model-is-never-ranked-and-shared-providers-are-penalized
  (let [pricing (assoc pricing "verify-sibling" {"input_per_million" 0.05 "output_per_million" 0.15
                                                 "provider" "vllm-local"})
        ranked (routing/score-models {:models (conj inventory "verify-pro" "verify-sibling")
                                      :pricing pricing
                                      :verifier-model "verify-pro"})]
    (testing "executor/verifier separation: the verifier model is excluded"
      (is (not (some #{"verify-pro"} (map :model ranked)))))
    (testing "models sharing the verifier's provider pay the verification factor"
      (let [by-model (into {} (map (juxt :model identity)) ranked)]
        (is (= 1.0 (get-in by-model ["verify-sibling" :factors :verification])))
        (is (zero? (get-in by-model ["qwen3-cheap" :factors :verification])))
        (is (zero? (get-in by-model ["deepseek-v4-flash" :factors :verification])))))
    (testing "independence predicate agrees with the separation"
      (is (routing/independent? "qwen3-cheap" ["deepseek-v4-flash"] pricing))
      (is (not (routing/independent? "gemma-4-31b-it" ["deepseek-v4-flash"] pricing)))
      (is (not (routing/independent? "verify-sibling" ["verify-pro" "deepseek-v4-flash"] pricing)))
      (is (not (routing/independent? "deepseek-v4-flash" ["deepseek-v4-flash"] pricing))))))

(deftest select-verification-model-prefers-an-independent-provider
  (let [opts {:models ["deepseek-v4-flash" "gemma-4-31b-it" "qwen3-cheap" "verify-pro"]
              :pricing pricing
              :exec-models ["deepseek-v4-flash" "gemma-4-31b-it"]}]
    (testing "cheapest model on a provider distinct from every execution model"
      (is (= "qwen3-cheap" (routing/select-verification-model opts))))
    (testing "execution models are never chosen as verifier"
      (is (not (contains? (set (:exec-models opts)) (routing/select-verification-model opts))))))
  (testing "falls back to the cheapest distinct model when every candidate shares a provider"
    (let [local-pricing {"a-exec" {"input_per_million" 0.1 "output_per_million" 0.1 "provider" "p1"}
                         "b-exec" {"input_per_million" 0.2 "output_per_million" 0.2 "provider" "p1"}
                         "c-cheap" {"input_per_million" 0.01 "output_per_million" 0.01 "provider" "p1"}}]
      (is (= "c-cheap" (routing/select-verification-model {:models ["a-exec" "b-exec" "c-cheap"]
                                                           :pricing local-pricing
                                                           :exec-models ["a-exec" "b-exec"]}))))))

(deftest input-validation
  (testing "blank or non-string model ids are rejected"
    (is (thrown? clojure.lang.ExceptionInfo (routing/score-models {:models ["ok" ""]})))
    (is (thrown? clojure.lang.ExceptionInfo (routing/score-models {:models [42]}))))
  (testing "empty inventory ranks empty and verification selection is nil"
    (is (empty? (routing/score-models {:models []})))
    (is (nil? (routing/select-verification-model {:models [] :exec-models []}))))
  (testing "unknown policy maps are rejected"
    (is (thrown? clojure.lang.ExceptionInfo
                 (routing/policy-eligible-models inventory pricing {:name "anyscale"})))))

(deftest balanced-ranking-consumes-the-pinned-snapshot-fixture
  "Ranking parity: balanced routing consumes the same pinned
  model_price_snapshot/v1 fixture (byte-identical to the OMH adapter's
  internal/pricing/testdata/snapshot.json) through the explicit
  :fetch-pricing/:clock ports.  The snapshot's priced model ranks first and
  the unknown-status model is never treated as free.  Hermetic: nothing
  fetches or executes."
  (let [fixture (json/read-str (slurp "test/fixtures/pricing/snapshot.json"))
        clock (reify io/Clock (now [_] (java.time.Instant/ofEpochSecond 1700000010)))
        system {:clock clock :fetch-pricing (constantly fixture)}
        snapshot-pricing (cost/system-pricing-table system)
        models ["a" "b"]
        eligible (routing/policy-eligible-models models snapshot-pricing (routing/provider-policy {}))
        ranked (routing/score-models {:models eligible :pricing snapshot-pricing})]
    (testing "the snapshot's priced model is the only priced entry, carrying provenance"
      (is (= #{"a"} (set (keys snapshot-pricing))))
      (is (= "router-config" (get-in snapshot-pricing ["a" "price_source"])))
      (is (= "438ba7819e176e19bc6257a162a7dc8cdb66b228149a0f0544842ee7e0932462"
             (:price-fingerprint (meta snapshot-pricing)))))
    (testing "both snapshot models stay policy-eligible under the balanced policy"
      (is (= ["a" "b"] eligible)))
    (testing "ranking parity: the priced model ranks best, the unknown model worst, never free"
      (is (= ["a" "b"] (mapv :model ranked)))
      (is (= "a" (routing/select-execution-model {:models eligible :pricing snapshot-pricing})))
      (is (= 1.0 (get-in (last ranked) [:factors :cost]))
          "the unknown-status model scores worst, never free"))))
