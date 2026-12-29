(ns impl-dag.avoided-cost
  (:require [clojure.string :as str]
            [impl-dag.cost :as cost]
            [impl-dag.dated-rates :as dated-rates]))

(defn- amount? [x]
  (and (number? x) (Double/isFinite (double x)) (not (neg? x))))

(defn- reprice
  "{:usd :upper-bound?} for one call by the rule that prices actual spend
  (cost/price-usage), or nil when usage or rates are unusable."
  [{:keys [input_tokens output_tokens cached_tokens cache_write_tokens]}
   {:keys [input_per_million output_per_million cached_input_per_million]}]
  (let [count? #(and (integer? %) (amount? %))]
    (when (and (every? count? [input_tokens output_tokens])
               (every? amount? [input_per_million output_per_million])
               (or (nil? cached_tokens) (count? cached_tokens))
               (or (nil? cached_input_per_million) (amount? cached_input_per_million)))
      (let [priced (cost/price-usage
                    (cond-> {"input_tokens" input_tokens "output_tokens" output_tokens
                             "cached_tokens" cached_tokens}
                      cache_write_tokens (assoc "cache_write_tokens" cache_write_tokens))
                    {"input_per_million" input_per_million
                     "output_per_million" output_per_million
                     "cached_input_per_million" cached_input_per_million})]
        (when-let [usd (get priced "cost_usd")]
          {:usd usd :upper-bound? (cost/upper-bound? priced)})))))

(defn usage-cost
  "USD for one call's usage (:input_tokens :output_tokens :cached_tokens) at
  `rates` (:input_per_million :output_per_million :cached_input_per_million),
  or nil when usage or rates are incomplete.  The same formula prices actual
  and reference/premium usage, so both sides of a comparison stay symmetric.
  With no cached rate, cached tokens are charged at the input rate: an upper
  bound, which callers must not report as an exact point cost.  An unknown
  cached count is incomplete usage when a cached rate exists."
  [call rates]
  (when-not (and (nil? (:cached_tokens call)) (:cached_input_per_million rates))
    (:usd (reprice call rates))))

(defn compare-calls [calls rates]
  (let [unique-calls (distinct calls)
        ids (map :id unique-calls)
        identified? (and (seq ids) (every? some? ids) (= (count ids) (count (set ids))))
        total (fn [values] (when (and identified? (every? amount? values)) (reduce + values)))
        actual (total (map :cost_usd unique-calls))
        hypothetical (total (map #(usage-cost % rates) unique-calls))]
    {:status (if (and actual hypothetical) :complete :partial)
     :actual-usd actual :premium-usd hypothetical
     :avoided-usd (when (and actual hypothetical) (- hypothetical actual))}))

(defn- price-entry
  "[:priced {:actual :premium :actual-bound? :premium-bound?}] or [:unpriced reason] for one deduplicated entry."
  [entry rate-rows premium-model]
  (let [cost (:cost_usd entry)
        bound? (:cost-upper-bound? entry)
        priced (fn [usd usd-bound?]
                 [:priced {:actual cost :premium usd :actual-bound? bound? :premium-bound? usd-bound?}])]
    (cond
      (not (amount? cost)) [:unpriced :missing-cost]
      (:shared entry) (priced cost bound?)
      :else
      (if-let [row (dated-rates/rates-at rate-rows premium-model (:date entry))]
        (if-let [{:keys [usd upper-bound?]} (reprice entry (update-keys row keyword))]
          (priced usd upper-bound?)
          [:unpriced :bad-usage])
        [:unpriced :no-rate]))))

(defn- bounds
  "Which totals over `priced` are only bounds; nil when all are exact. Avoided is
  premium minus actual, so it has no known direction when both are upper bounds."
  [priced]
  (let [actual? (some :actual-bound? priced)
        premium? (some :premium-bound? priced)]
    (when (or actual? premium?)
      (cond-> {:avoided (cond (not premium?) :lower actual? :unknown :else :upper)}
        actual? (assoc :actual :upper)
        premium? (assoc :premium :upper)))))

(defn bounds-text
  "\"spend upper_bound, avoided lower_bound\" for price-calls' :bounds; nil without any."
  [bounds]
  (when (seq bounds)
    (str/join ", " (for [[k label] [[:actual "spend"] [:premium "premium"] [:avoided "avoided"]]
                         :when (k bounds)]
                     (str label " " ({:upper "upper_bound" :lower "lower_bound"} (k bounds) "approximate"))))))

(defn price-calls
  "Price `calls` against `premium-model` using the dated rate in force on each
  call's :date. Calls are deduplicated by :id (identical repeats count once,
  conflicting repeats are unpriced), failed calls count like done ones, and
  :shared entries add their cost once to both sides. Totals cover the priced
  entries only and are never nil; unpriced entries are listed with a reason.
  :bounds is present only when a priced entry is an upper bound on either side;
  :cost-upper-bound? marks such a :cost_usd."
  [calls rate-rows premium-model]
  (let [{id-less true with-id false} (group-by #(nil? (:id %)) calls)
        by-id (group-by :id with-id)
        results (concat
                 (for [id (distinct (map :id with-id)) ; first-appearance order
                       :let [g (by-id id)]]
                   (if (apply = g)
                     [id (price-entry (first g) rate-rows premium-model)]
                     [id [:unpriced :conflicting-id]]))
                 (for [_ id-less] [nil [:unpriced :missing-id]]))
        priced (keep (fn [[_ [kind p]]] (when (= :priced kind) p)) results)
        unpriced (vec (keep (fn [[id [kind reason]]]
                              (when (= :unpriced kind) {:id id :reason reason}))
                            results))
        actual (reduce + 0.0 (map :actual priced))
        hypothetical (reduce + 0.0 (map :premium priced))
        bounds (bounds priced)]
    (cond-> {:status (if (and (empty? unpriced) (seq priced)) :complete :partial)
             :actual-usd actual
             :premium-usd hypothetical
             :avoided-usd (when (seq priced) (- hypothetical actual))
             :coverage {:priced (count priced) :total (count results)}
             :unpriced unpriced}
      bounds (assoc :bounds bounds))))
