(ns impl-dag.balanced-routing
  "Balanced multi-provider execution-model selection for the cost-first flow.

  Every model in the full configured Small Router inventory is eligible by
  default (`IMPL_DAG_PROVIDER_POLICY` unset or `balanced`).  The historical
  DeepInfra-only restriction survives as an explicit restrictive policy
  (`IMPL_DAG_PROVIDER_POLICY=deepinfra`) for callers that require a single
  provider; it delegates to `impl-dag.deepinfra-candidates` so both agree on
  the eligible set.

  `score-models` ranks policy-eligible models by balancing expected total
  cost with time, energy, capability, locality, historical verified outcomes
  (ledger `model_stats` good rates), and independent verification (a model
  shares the verifier's provider is penalized; the verifier model itself is
  excluded, preserving the judgment contract rule that verification_model must
  differ from every execution model).  Cost is the default objective: its
  weight is 1.0 and the remaining factors are configurable tie-breakers.

  The scoring functions are pure. The CLI reads and writes one JSON document."
  (:require [clojure.data.json :as json]
            [clojure.string :as str]
            [impl-dag.deepinfra-candidates :as deepinfra]
            [impl-dag.errors :as errors]
            [impl-dag.model-assignment :as assignment]
            [impl-dag.settings :as settings]))

;; ---------------------------------------------------------------------------
;; Provider policies
;; ---------------------------------------------------------------------------

(def policy-names
  "Recognised provider policies.  `balanced` is the default and keeps the
  whole configured inventory eligible; `deepinfra` is the restrictive policy
  retained for callers that require it."
  #{"balanced" "deepinfra"})

(def setting-name "IMPL_DAG_PROVIDER_POLICY")

(defn provider-policy
  "Resolve the provider policy from `env` (or a map with a `:name`).
  Unset defaults to the balanced policy; unknown names are rejected."
  ([env] (provider-policy env nil))
  ([env override]
   (let [name (or override (settings/raw-setting env setting-name) "balanced")]
     (when-not (contains? policy-names name)
       (errors/throw-error
        (str setting-name " must be one of " (str/join ", " (sort policy-names))
             ", got " (settings/py-repr name))))
     {:name name})))

(defn policy-eligible-models
  "The policy-eligible subset of `models` (a pricing map scopes providers),
  preserving the caller's inventory order; ranking order is
  `score-models`' job.  `balanced` keeps the full configured inventory;
  `deepinfra` keeps exactly the models
  `impl-dag.deepinfra-candidates/deepinfra-models` admits."
  [models pricing policy]
  (let [policy (if (map? policy) policy {:name (str policy)})]
    (case (:name policy)
      "balanced" (vec (distinct models))
      "deepinfra" (let [eligible (set (deepinfra/deepinfra-models models pricing))]
                    (filterv eligible models))
      (errors/throw-error (str "unknown provider policy " (settings/py-repr (str (:name policy))))))))

;; ---------------------------------------------------------------------------
;; Model facts
;; ---------------------------------------------------------------------------

(defn provider-of
  "The provider for `model` id: the pricing entry's `provider`, else
  `deepinfra` when the id itself says so (mirroring deepinfra-candidates),
  else `unknown`."
  [model pricing]
  (assignment/provider-of model pricing))

(defn cost-rate
  "A comparable cost rate for `model`: input+output USD per million tokens,
  or nil when unpriced.  Cost-first selection treats unpriced models as
  worst, never as free."
  [model pricing]
  (assignment/cost-rate model pricing))

;; ---------------------------------------------------------------------------
;; Balanced scoring
;; ---------------------------------------------------------------------------

(def default-weights
  "Cost is the default objective; the remaining factors are tie-breakers."
  {:cost 1.0 :time 0.2 :energy 0.1 :capability 0.1 :locality 0.1
   :history 0.3 :verification 0.2})

(defn- normalize
  "Min-max normalize values in `xs` (numbers and nils) to [0,1]; nils map to
  `missing`; a constant column maps every present value to 0.0 so it cannot
  distort ranking."
  [xs missing]
  (let [present (filter number? xs)]
    (if (empty? present)
      (mapv (constantly missing) xs)
      (let [low (apply min present) high (apply max present)]
        (mapv (fn [x]
                (cond
                  (not (number? x)) missing
                  (= low high) 0.0
                  :else (/ (- (double x) low) (- (double high) low))))
              xs)))))

(defn- check-models! [models]
  (when-not (and (sequential? models) (every? #(and (string? %) (not (str/blank? %))) models))
    (errors/throw-error "balanced routing requires a sequence of non-blank model ids"))
  (vec models))

(defn score-models
  "Rank policy-eligible models by the balanced objective.

  Options:
    :models           model ids (required)
    :pricing          pricing table map (model -> rates/provider)
    :model-stats      ledger model_stats map (model -> {\"good_rate\" .. \"median_duration_seconds\" ..})
    :verifier-model   the routing's verification model (excluded from ranking)
    :weights          over `default-weights`; cost is the default objective
    :energy           optional {model -> relative kwh}
    :capability       optional {model -> 0..1}
    :locality         optional {model -> 0..1}; higher is more local

  Returns [{:model :provider :score :factors}] sorted best first (lower
  score is better), tie-broken by model id.  Missing cost data scores worst
  (1.0); missing data for every other factor is neutral (0.5)."
  [{:keys [models pricing model-stats verifier-model weights energy capability locality]}]
  (let [models (check-models! models)
        pricing (or pricing {})
        stats (or model-stats {})
        weights (merge default-weights weights)
        verifier-provider (when verifier-model (provider-of verifier-model pricing))
        raw-cost (mapv #(cost-rate % pricing) models)
        raw-time (mapv #(get-in stats [% "median_duration_seconds"]) models)
        raw-history (mapv #(get-in stats [% "good_rate"]) models)
        raw-energy (mapv #(get energy %) models)
        ;; capability and locality are higher-is-better, so they are inverted
        ;; like history; energy, time, and cost are lower-is-better.
        raw-capability (mapv #(when (number? %) (- 1.0 (double %))) (mapv #(get capability %) models))
        raw-locality (mapv #(when (number? %) (- 1.0 (double %))) (mapv #(get locality %) models))
        raw-verification (mapv #(if (and verifier-provider
                                         (= verifier-provider (provider-of % pricing)))
                                  1.0 0.0)
                               models)
        columns {:cost (normalize raw-cost 1.0)
                 :time (normalize raw-time 0.5)
                 :energy (normalize raw-energy 0.5)
                 :capability (normalize raw-capability 0.5)
                 :locality (normalize raw-locality 0.5)
                 :history (normalize (mapv #(when (number? %) (- 1.0 (double %))) raw-history) 0.5)
                 :verification raw-verification}
        factor-keys (keys default-weights)]
    (->> (assignment/compatible-models {:pins {:verification [verifier-model]}
                                        :rules [:verifier-differs-from-execution]}
                                       :execution models)
         (mapv (fn [model]
                 (let [idx (.indexOf models model)
                       factors (into {} (map (fn [k] [k (nth (get columns k) idx)])) factor-keys)
                       score (reduce (fn [total k] (+ total (* (double (get weights k)) (get factors k))))
                                     0.0 factor-keys)]
                   {:model model
                    :provider (provider-of model pricing)
                    :score score
                    :factors factors})))
         (sort-by (juxt :score :model))
         (vec))))

(defn select-execution-model
  "The best-ranked execution model under the balanced objective, or nil when
  no model is eligible.  The verifier model never wins, preserving the judgment
  contract's executor/verifier separation."
  [opts]
  (some-> (score-models opts) first :model))

;; ---------------------------------------------------------------------------
;; Independent verification
;; ---------------------------------------------------------------------------

(defn independent?
  "True when `verification-model` is routed independently of every execution
  model: it differs from each of them and shares no provider with them."
  [verification-model exec-models pricing]
  ;; A nil execution model has no provider and still throws, unless the
  ;; verifier is itself one of the execution models.
  (when-not (contains? (set exec-models) verification-model)
    (run! #(provider-of % pricing) exec-models))
  (empty? (assignment/conflicts
           {:pins {:execution exec-models :verification [verification-model]}
            :pricing pricing
            :rules [:verifier-differs-from-execution
                    :verifier-provider-differs-from-execution]})))

(defn select-verification-model
  "Choose an independent verification model: the cheapest model whose
  provider differs from every execution model's provider (independent
  verification).  Falls back to the cheapest model from any other provider
  distinct from the executions themselves; returns nil when `models` is
  empty.  Execution models are never chosen."
  [{:keys [models pricing exec-models]}]
  (let [models (check-models! models)
        choose (fn [rules]
                 (get-in (assignment/assign {:pins {:execution exec-models}
                                             :choose [:verification]
                                             :allowed {:verification models}
                                             :pricing pricing
                                             :rules rules})
                         [:assignment :verification]))]
    ;; A nil execution model has no provider and still throws.
    (run! #(provider-of % pricing) exec-models)
    (or (choose [:verifier-differs-from-execution
                 :verifier-provider-differs-from-execution])
        ;; Deliberate fallback: with no other provider available, accept the
        ;; cheapest distinct model on a shared one.
        (choose [:verifier-differs-from-execution]))))

(defn command
  "Score each job independently with the same pricing and history as the in-process API."
  ([args] (command nil args))
  ([_ args]
   (try
     (when-not (= args ["score"])
       (throw (ex-info "expected score" {})))
     (let [{:strs [jobs pricing model_stats]} (json/read-str (slurp *in*))]
       (when-not (and (map? jobs)
                      (every? #(and (vector? %) (every? string? %)) (vals jobs))
                      (or (nil? pricing) (map? pricing))
                      (or (nil? model_stats) (map? model_stats)))
         (throw (ex-info "expected model lists and optional rate and history maps" {})))
       (println (json/write-str
                 (update-vals jobs #(score-models {:models % :pricing pricing
                                                   :model-stats model_stats}))))
       0)
     (catch Exception _
       (binding [*out* *err*]
         (println "Usage: impl-dag balanced-routing score < jobs.json"))
       2))))
