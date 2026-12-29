(ns impl-dag.manifest-attempts-test
  (:require [clojure.test :refer [deftest is testing]]
            [impl-dag.manifest-attempts :as ma]))

(def prices {"cheap" {"input_per_million" 0.1 "output_per_million" 0.2 "provider" "deepinfra"}
             "premium" {"input_per_million" 1.0 "output_per_million" 2.0}
             "note" "not a price entry"})

(def manifest
  {"feature_id" "feat-1"
   "attempts"
   {"b" {"id" "b" "node_id" "n1" "model" "cheap" "stage" "exec" "state" "done"
         "started_at" "2026-12-01T13:15:02.1Z"
         "metrics" {"duration_seconds" 2.5 "input_tokens" 1000000 "output_tokens" 1000000
                    "cost_usd" nil "identity_status" "matched" "fingerprint" "fp"}}
    "a" {"id" "a" "node_id" "n1" "model" "cheap" "stage" "exec" "state" "failed"
         "started_at" "2026-11-30T01:00:00Z"
         "metrics" {"duration_seconds" 1 "input_tokens" 10 "output_tokens" 5 "cost_usd" 0.25}}
    "c" {"id" "c" "node_id" "n2" "model" "cheap" "stage" "exec" "state" "running"
         "started_at" "2026-12-01T14:00:00Z" "metrics" {}}
    "d" {"id" "d" "node_id" "n2" "model" "unpriced" "stage" "exec" "state" "done"
         "started_at" "bad" "metrics" {"input_tokens" nil "output_tokens" true}}}})

(deftest attempts-map-manifest-fields
  (let [rows (ma/attempts manifest prices)
        by-id (into {} (map (juxt :id identity)) rows)]
    (testing "only finished attempts, sorted by id"
      (is (= ["a" "b" "d"] (mapv :id rows))))
    (testing "fields come from the manifest"
      (is (= {:idea "feat-1" :node "n1" :run "feat-1" :id "b" :date "2026-12-01" :model "cheap"
              :role "exec" :fingerprint "fp" :identity-status "matched" :outcome :done
              :elapsed-ms 2500 :input_tokens 1000000 :output_tokens 1000000 :cached_tokens nil
              :cost_usd 0.3 :cost-upper-bound? true}
             (get by-id "b"))))
    (testing "recorded cost wins over the pricing table"
      (is (= 0.25 (:cost_usd (get by-id "a"))))
      (is (= :failed (:outcome (get by-id "a")))))
    (testing "unknown stays nil: no tokens, no price, bad date, booleans"
      (is (= {:date nil :elapsed-ms nil :input_tokens nil :output_tokens nil :cost_usd nil}
             (select-keys (get by-id "d") [:date :elapsed-ms :input_tokens :output_tokens :cost_usd]))))))

(deftest run-id-wins-over-feature-id
  (is (= #{"run-9"} (set (map :run (ma/attempts (assoc manifest "run_id" "run-9") prices))))))

(deftest empty-manifest-has-no-attempts
  (is (= [] (ma/attempts {} prices)))
  (is (= [] (ma/projection {} prices "premium"))))

(deftest rate-rows-are-undated-and-skip-non-maps
  (is (= [{"model" "cheap" "effective" "1970-01-01" "input_per_million" 0.1 "output_per_million" 0.2}
          {"model" "premium" "effective" "1970-01-01" "input_per_million" 1.0 "output_per_million" 2.0}]
         (ma/rate-rows prices))))

(deftest projection-reprices-against-premium
  (let [[n1 n2] (ma/projection manifest prices "premium")]
    (is (= ["n1" "n2"] [(:node n1) (:node n2)]))
    (is (= 2 (:attempts n1)))
    (is (= 3500 (:elapsed-ms n1)))
    (is (= :complete (get-in n1 [:repricing :status])))
    (is (< (Math/abs (- 3.00002 (get-in n1 [:repricing :premium-usd]))) 1e-9))
    (testing "an unpriced attempt is reported, not guessed"
      (is (= :partial (get-in n2 [:repricing :status]))))))

(deftest projection-without-premium-model-is-unpriced
  (let [[n1] (ma/projection manifest prices nil)]
    (is (= :partial (get-in n1 [:repricing :status])))))

(defn- rates [input cached output]
  {"input_per_million" input "cached_input_per_million" cached "output_per_million" output})

(defn- reprice
  "Repricing of one attempt with 1M input tokens, `metrics` and no output, run on
  a model with rates `actual` and repriced on one with rates `premium`."
  [metrics actual premium]
  (-> {"feature_id" "f"
       "attempts" {"a" {"id" "a" "node_id" "n" "model" "run" "state" "done" "started_at" "2026-12-01"
                        "metrics" (merge {"input_tokens" 1000000 "output_tokens" 0} metrics)}}}
      (ma/projection {"run" actual "ref" premium} "ref")
      first :repricing))

(defn- priced? [expected bounds {:keys [actual-usd premium-usd avoided-usd status] :as row}]
  (and (= :complete status) (= bounds (:bounds row))
       (every? #(< (abs %) 1e-9) (map - expected [actual-usd premium-usd avoided-usd]))))

(def cached {"cached_tokens" 900000})
(def run-rates (rates 10 1 20))
(def ref-rates (rates 20 2 40))
(def both-bounded {:actual :upper :premium :upper :avoided :unknown})

(deftest repricing-a-cached-call-against-its-own-model-avoids-nothing
  (is (priced? [1.9 1.9 0.0] nil (reprice cached run-rates run-rates))))

(deftest cached-tokens-use-each-models-own-cached-rate
  (is (priced? [1.9 3.8 1.9] nil (reprice cached run-rates ref-rates)))
  (is (priced? [1.0 2.0 1.0] nil (reprice cached (rates 10 0 20) (rates 20 0 40)))))

(deftest a-missing-cached-rate-bounds-only-its-side
  (is (priced? [10.0 3.8 -6.2] {:actual :upper :avoided :lower}
               (reprice cached (rates 10 nil 20) ref-rates)))
  (is (priced? [1.9 20.0 18.1] {:premium :upper :avoided :upper}
               (reprice cached run-rates (rates 20 nil 40))))
  (is (priced? [10.0 20.0 10.0] both-bounded (reprice cached (rates 10 nil 20) (rates 20 nil 40)))))

(deftest an-old-attempt-without-a-cached-count-stays-priced
  (let [row (reprice {} run-rates ref-rates)]
    (is (priced? [10.0 20.0 10.0] both-bounded row))
    (is (= [{:priced 1 :total 1} []] ((juxt :coverage :unpriced) row))))
  (is (priced? [1.9 20.0 18.1] {:premium :upper :avoided :upper}
               (reprice {"cost_usd" 1.9} run-rates ref-rates))
      "a recorded cost is exact"))

(deftest nothing-cached-or-free-rates-are-exact
  (is (priced? [10.0 20.0 10.0] nil (reprice {"cached_tokens" 0} (rates 10 nil 20) (rates 20 nil 40))))
  (is (priced? [0.0 0.0 0.0] nil (reprice cached (rates 0 0 0) (rates 0 0 0)))))

(deftest an-impossible-cached-count-is-unpriced
  (doseq [[metrics reason] [[{} :missing-cost] [{"cost_usd" 1.9} :bad-usage]]
          :let [row (reprice (assoc metrics "cached_tokens" 1000001) run-rates ref-rates)]]
    (is (= [:partial nil [{:id "a" :reason reason}]] ((juxt :status :avoided-usd :unpriced) row)))))

(deftest rate-rows-keep-a-published-cached-rate
  (let [[a b] (ma/rate-rows {"a" run-rates "b" (rates 10 nil 20)})]
    (is (= 1 (get a "cached_input_per_million")))
    (is (not (contains? b "cached_input_per_million")))))
