(ns impl-dag.manifest-attempts
  "Turn an adaptive run manifest (`.adaptive/manifest.json`, string keys) into
  the attempt maps `impl-dag.avoided-projection/project` consumes, and build
  the projection for one run. Pure: callers pass the parsed manifest and the
  pricing table.

  Honesty rules: unknown stays nil. A missing token count, duration, or price
  is never filled with an estimate. The task fingerprint comes only from the
  attempt's recorded metrics; it is not recomputed here because the manifest
  lacks the starting tree and CGE digest."
  (:require [impl-dag.avoided-projection :as projection]
            [impl-dag.cost :as cost]))

(def ^:private undated-effective
  "pricing.json carries no effective date, so its rates apply to every date."
  "1970-01-01")

(def ^:private outcomes {"done" :done "failed" :failed})

(defn- number-or-nil [x]
  (when (and (number? x) (not (instance? Boolean x))) x))

(defn- elapsed-ms [metrics]
  (some-> (number-or-nil (get metrics "duration_seconds")) (* 1000.0) Math/round long))

(defn- attempt-cost [attempt metrics prices]
  (if (number-or-nil (get metrics "cost_usd"))
    (select-keys metrics ["cost_usd" "cost_precision"])
    (cost/priced-metric (assoc (select-keys metrics ["input_tokens" "output_tokens"
                                                     "cached_tokens" "cache_write_tokens"])
                               "model" (get attempt "model"))
                        prices)))

(defn- attempt-row [manifest prices [id attempt]]
  (let [metrics (get attempt "metrics" {})
        started (get attempt "started_at")
        priced (attempt-cost attempt metrics prices)
        written (number-or-nil (get metrics "cache_write_tokens"))]
    (cond->
      {:idea (get manifest "feature_id")
       :node (get attempt "node_id")
       :run (or (get manifest "run_id") (get manifest "feature_id"))
       :id (or (get attempt "id") id)
       :date (when (and (string? started) (>= (count started) 10)) (subs started 0 10))
       :model (get attempt "model")
       :role (get attempt "stage")
       :fingerprint (get metrics "fingerprint")
       :identity-status (get metrics "identity_status")
       :outcome (outcomes (get attempt "state"))
       :elapsed-ms (elapsed-ms metrics)
       :input_tokens (number-or-nil (get metrics "input_tokens"))
       :output_tokens (number-or-nil (get metrics "output_tokens"))
       :cached_tokens (number-or-nil (get metrics "cached_tokens"))
       :cost_usd (get priced "cost_usd")}
      (cost/upper-bound? priced) (assoc :cost-upper-bound? true)
      written (assoc :cache_write_tokens written))))

(defn attempts
  "Finished (done or failed) attempts of `manifest` as projection attempt maps,
  sorted by attempt id. Running or abandoned attempts are left out because
  their usage is not final."
  [manifest prices]
  (->> (get manifest "attempts" {})
       (map #(attempt-row manifest prices %))
       (filter :outcome)
       (sort-by :id)
       vec))

(defn rate-rows
  "pricing.json (model -> {input_per_million output_per_million}) as dated rate
  rows. The table is undated, so every row is effective from 1970-01-01."
  [prices]
  (vec (for [[model entry] (sort-by key prices)
             :when (map? entry)
             :let [cached (number-or-nil (get entry "cached_input_per_million"))]]
         (cond-> {"model" model
                  "effective" undated-effective
                  "input_per_million" (get entry "input_per_million")
                  "output_per_million" (get entry "output_per_million")}
           cached (assoc "cached_input_per_million" cached)))))

(defn projection
  "Avoided-cost projection rows for one manifest. With no `premium-model`,
  repricing reports every attempt unpriced (:no-rate) rather than guessing."
  [manifest prices premium-model]
  (projection/project (attempts manifest prices) (rate-rows prices) premium-model))
