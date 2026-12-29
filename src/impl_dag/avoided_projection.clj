(ns impl-dag.avoided-projection
  "Per-idea/per-node avoided-cost projection. Two separate answers per node:
  :repricing — what the same usage would have cost on the premium model (dated
  rates), and :matched — real runs of the same task fingerprint and role on
  different models, compared only when every attempt's identity is matched."
  (:require [impl-dag.avoided-cost :as avoided-cost]))

(defn- sum-or-nil
  "Sum of (f x) over xs; nil when any value is nil (unknown stays unknown)."
  [f xs]
  (let [vs (map f xs)]
    (when-not (some nil? vs) (reduce + 0 vs))))

(defn- throughput [output-tokens elapsed-ms]
  (when (and output-tokens elapsed-ms (pos? elapsed-ms))
    (/ output-tokens (/ elapsed-ms 1000.0))))

(defn- model-summary [model attempts]
  (cond-> {:model model
           :runs (count (distinct (map :run attempts)))
           :done (count (filter #(= :done (:outcome %)) attempts))
           :failed (count (filter #(= :failed (:outcome %)) attempts))
           :spend-usd (sum-or-nil :cost_usd attempts)
           :elapsed-ms (sum-or-nil :elapsed-ms attempts)}
    (some :cost-upper-bound? attempts) (assoc :spend-upper-bound? true)))

(defn- matched-runs
  "Real-run comparison by [fingerprint role]; nil when no group covers >= 2 models."
  [attempts]
  (let [groups (->> attempts
                    (filter #(and (some? (:fingerprint %)) (= "matched" (:identity-status %))))
                    (group-by (juxt :fingerprint :role)))
        kept (for [[[f r] g] (sort-by key groups)
                   :let [by-model (group-by :model g)]
                   :when (>= (count by-model) 2)]
               {:fingerprint f
                :role r
                :by-model (mapv (fn [[m ms]] (model-summary m ms)) (sort-by key by-model))})]
    (when (seq kept) (vec kept))))

(defn- project-node [[idea node] attempts rate-rows premium-model]
  (let [output (sum-or-nil :output_tokens attempts)
        elapsed (sum-or-nil :elapsed-ms attempts)]
    {:idea idea
     :node node
     :models (vec (sort (distinct (keep :model attempts))))
     :runs (count (distinct (map :run attempts)))
     :attempts (count (distinct (map :id attempts)))
     :input-tokens (sum-or-nil :input_tokens attempts)
     :output-tokens output
     :elapsed-ms elapsed
     :output-tokens-per-second (throughput output elapsed)
     :repricing (avoided-cost/price-calls attempts rate-rows premium-model)
     :matched (matched-runs attempts)}))

(defn project
  "Rows sorted by [:idea :node], one per distinct [:idea :node] in `attempts`.
  Exact duplicate attempts count once."
  [attempts rate-rows premium-model]
  (->> (distinct attempts)
       (group-by (juxt :idea :node))
       (sort-by key)
       (mapv (fn [[k g]] (project-node k g rate-rows premium-model)))))
