(ns impl-dag.cost
  "OBS-12: pure port of cost_accounting.py.

  Pricing, per-node cost and time rollups, and the cost-status vocabularies
  (feature: measured/partial/unavailable; Kimi iterations:
  actual/estimated/mixed/partial).  All functions are pure: they take maps
  and return maps, with no filesystem, environment, or network access.

  Architecture decision A8: `priced_metric` yields `cost_usd = nil` when any
  token count or rate is unknown — there is NO fallback to an estimated prior
  cost.  `feature_cost_status` returns `measured` (every stage priced),
  `partial` (some), or `unavailable` (none)."
  (:require [clojure.data.json :as json]
            [impl-dag.paths :as paths]
            [impl-dag.price-snapshot :as snapshot]
            [observability.io :as obs-io]))

;; ---------------------------------------------------------------------------
;; Constants
;; ---------------------------------------------------------------------------

(defn py-sum
  "Sum numbers exactly as Python 3.12+ builtin `sum` does: integers add
  exactly while every element is an integer; once a float appears the running
  total switches to doubles with Neumaier compensated summation.  Plain
  `reduce +` rounds after every step and can differ from the Python oracle in
  the last bit (e.g. 0.312162245 vs 0.31216224499999995)."
  [xs]
  (loop [xs (seq xs) int-total 0 float? false f 0.0 c 0.0]
    (if-not xs
      (if float? (if (and (not (zero? c)) (Double/isFinite c)) (+ f c) f) int-total)
      (let [x (first xs)]
        (if (and (not float?) (integer? x))
          (recur (next xs) (+' int-total x) false f c)
          (let [f (if float? f (double int-total))
                x (double x)
                t (+ f x)
                c (if (>= (Math/abs f) (Math/abs x)) (+ c (- f t) x) (+ c (- x t) f))]
            (recur (next xs) int-total true t c)))))))

(def COST_UNAVAILABLE "unavailable")
(def COST_ESTIMATED "estimated")

;; ---------------------------------------------------------------------------
;; Pricing table
;; ---------------------------------------------------------------------------

(defn pricing-table-path
  "Resolve the pricing JSON path from the injected `env` map:
  IMPL_DAG_PRICING, else `pricing.json` in the skill asset root."
  [env]
  (or (get env "IMPL_DAG_PRICING")
      (str (paths/skill-root env) java.io.File/separator "pricing.json")))

(defn pricing-table
  "Read pricing.json through the injected FileSystem `fs` and return a map from
  model-id to {input_per_million, output_per_million} and, when published,
  cached_input_per_million.  Returns {} when the
  file does not exist or cannot be parsed."
  [fs env]
  (try
    (let [text (obs-io/read-file fs (pricing-table-path env))
          data (when text (json/read-str text))]
      (if (map? data) data {}))
    (catch Exception _ {})))

(defn system-pricing-table
  "Use authoritative configured rates when the explicit port exists; failed live reads never fall back."
  [{:keys [fetch-pricing fs env clock]}]
  (if fetch-pricing
    (try (let [value (fetch-pricing)]
           (with-meta (snapshot/pricing value (.getEpochSecond ^java.time.Instant (obs-io/now clock)))
             {:price-fingerprint (get value "fingerprint")}))
         (catch Exception _ (with-meta {} {:price-fingerprint "unavailable"})))
    (pricing-table fs env)))

(defn format-instant
  "Python `datetime.isoformat()` for a UTC `instant`: microseconds and a
  `+00:00` offset, e.g. 2026-11-15T02:17:24.271661+00:00."
  [^java.time.Instant instant]
  (.format (java.time.OffsetDateTime/ofInstant instant java.time.ZoneOffset/UTC)
           (java.time.format.DateTimeFormatter/ofPattern "yyyy-MM-dd'T'HH:mm:ss.SSSSSSxxx")))

;; ---------------------------------------------------------------------------
;; Pricing
;; ---------------------------------------------------------------------------

(defn usage-number
  "First number under `ks` (keywords or their string names) in a usage map."
  [usage & ks]
  (when (map? usage)
    (some (fn [k] (let [v (or (get usage k) (get usage (name k)))]
                    (when (number? v) v)))
          ks)))

(defn- cached-inside?
  "Whether the cached tokens of `usage` are part of its input count (OpenAI,
  Qwen CLI) or come on top of it (Anthropic, so Claude Code).  Decided by what
  the usage states, never by comparing sizes; nil when it does not say or
  contradicts itself."
  [usage input output read written]
  (let [total (usage-number usage :total_tokens)
        anthropic? (some? (usage-number usage :cache_creation_input_tokens))]
    (cond
      (and total output) (cond (= total (+ input output)) (when-not anthropic? true)
                               (= total (+ input read written output)) false)
      anthropic? false
      (usage-number usage :prompt_tokens) true)))

(defn read-usage
  "The one reader of a usage map as an agent or endpoint reports it.  Returns
  what is known of `input_tokens` (always the whole input), `output_tokens`,
  `cached_tokens` (its part read from the cache) and `cache_write_tokens` (its
  part written to the cache).  When the format cannot be told, only
  `output_tokens` is returned, because either reading could be wrong.
  Reading a result again changes nothing."
  [usage]
  (let [input (usage-number usage :input_tokens :prompt_tokens)
        output (usage-number usage :output_tokens :completion_tokens)
        details (when (map? usage)
                  (or (get usage :prompt_tokens_details) (get usage "prompt_tokens_details")))
        stated (or (usage-number usage :cached_tokens :cached_input_tokens)
                   (usage-number details :cached_tokens))
        read (usage-number usage :cache_read_input_tokens)
        written (usage-number usage :cache_creation_input_tokens :cache_write_tokens)
        inside? (cond
                  (and (zero? (or read 0)) (zero? (or written 0))) true
                  (and input read) (cached-inside? usage input output read (or written 0))
                  ;; a count under its OpenAI name, as this reader returns it
                  (some? stated) true)
        cached (or stated read)]
    (cond-> {}
      (and input (some? inside?)) (assoc "input_tokens" (if inside? input (+ input read (or written 0))))
      output (assoc "output_tokens" output)
      (and cached (some? inside?)) (assoc "cached_tokens" cached)
      (and written (some? inside?)) (assoc "cache_write_tokens" written))))

(defn- metric-usage
  "Usage of a stage metric.  Metrics files written before `cached_tokens` was
  recorded hold the input as the agent reported it, and the whole usage as
  their last generation."
  [metric]
  (let [total (last (get metric "generations"))]
    (read-usage (if (and (not-any? #(contains? metric %) ["cached_tokens" "cache_write_tokens"])
                         (map? total)
                         (= (usage-number total :input_tokens :prompt_tokens) (get metric "input_tokens")))
                  total
                  metric))))

(def UPPER_BOUND "upper_bound")

(defn upper-bound?
  "True for a priced record whose cost is only an upper bound."
  [record]
  (= UPPER_BOUND (get record "cost_precision")))

(defn price-usage
  "Price `usage`, as read-usage returns it, at `price` ({input_per_million,
  output_per_million, cached_input_per_million}).  Returns `cost_usd`.  The cached part of the input is charged at the
  cached rate.  When that count or that rate is unknown the whole input is
  charged at the full rate and `cost_precision` is upper_bound.

  When any token count (input_tokens, output_tokens) or any rate is unknown
  (nil or not a number), cost_usd is nil — never an estimated prior cost
  (architecture decision A8).  That includes tokens written to the cache: they
  cost more than plain input and no price source states the rate, so the full
  rate would be neither exact nor an upper bound.  It is also nil when more
  tokens were cached than were sent, because such a usage cannot be read."
  [usage price]
  (let [tokens [(get usage "input_tokens") (get usage "output_tokens")]
        rates [(get price "input_per_million") (get price "output_per_million")]
        all-numbers? (fn [coll] (every? (fn [v] (and (some? v) (number? v) (not (instance? Boolean v)))) coll))
        cached (get usage "cached_tokens")
        cached-rate (get price "cached_input_per_million")
        exact? (and (some? cached) (or (zero? cached) (all-numbers? [cached-rate])))
        discounted (if (and exact? (pos? cached)) (double cached) 0.0)
        cost (when (and (all-numbers? tokens) (all-numbers? rates)
                        (zero? (get usage "cache_write_tokens" 0))
                        (or (nil? cached) (<= 0 cached (first tokens))))
               (/ (+ (* (- (double (first tokens)) discounted) (double (first rates)))
                     (* discounted (double (if (pos? discounted) cached-rate 0)))
                     (* (double (second tokens)) (double (second rates))))
                  1000000.0))]
    (cond-> {"cost_usd" cost}
      (and (some? cost) (not exact?)) (assoc "cost_precision" UPPER_BOUND))))

(defn priced-metric
  "`metric` with the price-usage result at its model's entry in `prices`."
  [metric prices]
  (merge metric (price-usage (metric-usage metric) (get prices (get metric "model") {}))))

;; ---------------------------------------------------------------------------
;; Feature and node rollups
;; ---------------------------------------------------------------------------

(defn feature-cost-status
  "measured when every cost is known, partial when some are, else unavailable."
  [costs]
  (let [known (filter some? costs)
        all (count costs)]
    (cond
      (zero? all) "unavailable"
      (= (count known) all) "measured"
      (pos? (count known)) "partial"
      :else "unavailable")))

(defn- metrics-cost-status
  "`feature-cost-status` of priced metrics; upper_bound instead of measured
  when any of them is only an upper bound."
  [metrics]
  (let [status (feature-cost-status (map #(get % "cost_usd") metrics))]
    (if (and (= "measured" status) (some upper-bound? metrics)) UPPER_BOUND status)))

(defn actual-cost-summary
  "Summarize known stage spend while preserving whether the total is complete
  (cost_status) and whether the known part is only an upper bound
  (cost_precision).
  This is shared by the report and ledger so their actual-cost evidence agrees."
  [metrics]
  (let [costs (map #(get % "cost_usd") metrics)
        known (filter some? costs)]
    (cond-> {"cost_usd" (when (seq known) (py-sum known))
             "cost_status" (metrics-cost-status metrics)}
      (some upper-bound? metrics) (assoc "cost_precision" UPPER_BOUND))))

(defn combined-cost
  "Combine actual stage spend with prior orchestration spend using the ledger
  status vocabulary. A known partial subtotal may be shown, but stays marked
  partial; missing amounts are never replaced with zero."
  [actual prior]
  (let [prior-cost (get prior "cost_usd")
        stage-cost (get actual "cost_usd")
        known? (and (number? prior-cost) (number? stage-cost))
        bound? (or (upper-bound? actual) (upper-bound? prior))
        status (if (and known? (contains? #{"measured" UPPER_BOUND} (get actual "cost_status")))
                 (case (get prior "cost_status")
                   "actual" (if bound? UPPER_BOUND "actual")
                   "estimated" "mixed"
                   "mixed" "mixed"
                   "partial")
                 "partial")]
    (cond-> {"stage_cost_usd" stage-cost "prior_cost_usd" prior-cost
             "cost_usd" (when known? (+ stage-cost prior-cost))
             "cost_status" status}
      bound? (assoc "cost_precision" UPPER_BOUND))))

(defn node-rollup
  "Minutes and USD summed over every stage of one node.

  cost_usd is None unless every stage of the node is priced.  Items need
  duration_seconds and cost_usd (a missing cost_usd counts as unpriced);
  returns nil when no item matches.  :upper-bound? is true when any of the
  priced stages is only an upper bound.

  Note: metrics maps have string keys (from JSON parsing), not keyword keys."
  [metrics node-id]
  (let [items (filter #(= (get % "node_id") node-id) metrics)]
    (when (seq items)
      (let [durations (map #(get % "duration_seconds") items)
            costs (map #(get % "cost_usd") items)
            all-durations? (every? some? durations)
            all-costs? (every? some? costs)]
        (cond-> {:minutes (if all-durations?
                            (/ (py-sum (map double durations)) 60.0)
                            nil)
                 :cost_usd (if all-costs?
                             (py-sum (map double costs))
                             nil)}
          (and all-costs? (some upper-bound? items)) (assoc :upper-bound? true))))))

(defn whole-node-update
  "Return cumulative node cost and signed deviation for the supplied priced
  attempt history. Unknown stage costs or a missing estimate suppress delta."
  [metrics node-id estimated-usd]
  (let [items (filter #(= node-id (get % "node_id")) metrics)
        rollup (node-rollup items node-id)
        status (metrics-cost-status items)
        actual (:cost_usd rollup)
        complete? (and (some? actual) (number? estimated-usd)
                       (not (instance? Boolean estimated-usd)))
        delta (when complete? (- (double actual) (double estimated-usd)))]
    {"node_id" node-id
     "cost_usd" actual
     "cost_status" status
     "estimated_cost_usd" estimated-usd
     "delta_usd" delta
     "deviation_status" (if complete? "available" "unavailable")}))

(defn node-measurements
  "{node_id: {:minutes ..., :cost_usd ...}} for the report.

  Returns string-keyed maps (\"minutes\", \"cost_usd\") matching the Python
  oracle format so downstream consumers (node-deviations, template) can use
  string key access throughout.

  A node uses its live stage metrics when it has any, else its recorded
  ledger bets; a node with neither is omitted.

  Note: metrics and bets maps have string keys (from JSON parsing)."
  [live-metrics recorded-bets]
  (let [accepted-live (remove #(false? (get % "accepted")) live-metrics)
        node-ids (set (map #(get % "node_id")
                           (filter #(get % "node_id") (concat live-metrics recorded-bets))))]
    (into {}
          (for [node-id (sort node-ids)
                :let [rollup (or (node-rollup accepted-live node-id)
                                 (node-rollup recorded-bets node-id))]
                :when rollup]
            [node-id (cond-> {"minutes" (some-> (:minutes rollup) double)
                              "cost_usd" (when (some? (:cost_usd rollup))
                                           (double (:cost_usd rollup)))}
                       (:upper-bound? rollup) (assoc "cost_precision" UPPER_BOUND))]))))

;; ---------------------------------------------------------------------------
;; Kimi iterations
;; ---------------------------------------------------------------------------

(defn is-number
  "True when `x` is a number but not a boolean."
  [x]
  (and (number? x) (not (instance? Boolean x))))

(defn rollup-iterations
  "Item totals and status for a list of Kimi iterations.

  Status is partial when any iteration is unpriced, else actual/estimated
  when all agree, else mixed."
  [iterations]
  (let [priced (filter #(is-number (:cost_usd %)) iterations)
        unpriced-count (- (count iterations) (count priced))
        cost-status (cond
                      (pos? unpriced-count) "partial"
                      (every? #(= "actual" (:usage_status %)) priced) "actual"
                      (every? #(= "estimated" (:usage_status %)) priced) "estimated"
                      :else "mixed")]
    {"iteration_count" (count iterations)
     "input_tokens" (reduce + (map :input_tokens iterations))
     "output_tokens" (reduce + (map :output_tokens iterations))
     "cost_usd" (when (seq priced)
                  (py-sum (map :cost_usd priced)))
     "actual_cost_usd" (py-sum (map :cost_usd (filter #(= "actual" (:usage_status %)) priced)))
     "estimated_cost_usd" (py-sum (map :cost_usd (filter #(= "estimated" (:usage_status %)) priced)))
     "cost_status" cost-status
     "unpriced_stage_count" unpriced-count}))
