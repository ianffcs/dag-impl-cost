(ns impl-dag.catalog
  "OBS-12: the `catalog` command handler.

  Mirrors ModelCatalog in model_catalog.py: fetches live model ids from the
  router, ranks them by profile (cost/fast), optionally filters by
  IMPL_DAG_MODELS, reads ledger history for model_stats, and prints the
  catalog JSON.

  The command prints a JSON document with keys:
    profile, candidates, catalog_size, history_size, model_stats, (optional) preferred"
  (:require [impl-dag.args :as cli-args]
            [impl-dag.judgment :as judgment]
            [clojure.data.json :as json]
            [clojure.string :as str]
            [impl-dag.errors :as errors]
            [impl-dag.cost :as cost]
            [impl-dag.ledger :as ledger]
            [impl-dag.run-history :as run-history]
            [impl-dag.model-facts :as model-facts]
            [impl-dag.settings :as settings]
            [observability.io :as obs-io]))

;; ---------------------------------------------------------------------------
;; Constants
;; ---------------------------------------------------------------------------

(def stage-tiers ["plan" "exec" "verify"])
(def fallback-models ["reasoning" "code"])

(defn response-data
  "Warn on v1 discovery drift before both router projections. Preserve raw entries."
  [payload]
  (when-let [warning (model-facts/catalog-warning payload)]
    (binding [*out* *err*] (println "model catalog v1 warning" (name warning))))
  (get payload "data"))

;; ---------------------------------------------------------------------------
;; model-score
;; ---------------------------------------------------------------------------

(defn- model-score
  "Lower is preferred.  Cost favours cheap tokens, fast favours quick ones.
  Mirrors model_catalog.model_score exactly."
  [model-id profile]
  (let [value (str/lower-case model-id)
        cost-token-scores {"cheap" -90, "flash" -55, "mini" -45,
                           "20b" -40, "30b" -35, "coder" -20,
                           "pro" 55, "large" 80, "max" 90, "ultra" 100}
        fast-token-scores {"fast" -95, "flash" -65, "lightning" -70,
                           "coder" -20, "pro" 25, "large" 70,
                           "max" 80, "ultra" 90}
        score (atom 0)]
    (when (= profile "cost")
      (when (= value "cheap") (swap! score + -120))
      (doseq [[token points] cost-token-scores]
        (when (str/includes? value token)
          (swap! score + points))))
    (when (= profile "fast")
      (when (= value "fast") (swap! score + -120))
      (doseq [[token points] fast-token-scores]
        (when (str/includes? value token)
          (swap! score + points))))
    (when (= value "code")
      (swap! score + -25))
    @score))

;; ---------------------------------------------------------------------------
;; shortlist
;; ---------------------------------------------------------------------------

(defn shortlist
  "Ranked models limited to shortlist-size, with fallback models appended.
  Mirrors model_catalog.shortlist."
  [models profile]
  (let [size (settings/shortlist-size {})
        ranked (into []
                     (take size)
                     (sort (fn [a b]
                             (let [sa (model-score a profile)
                                   sb (model-score b profile)]
                               (or (< sa sb)
                                   (and (= sa sb) (neg? (compare a b))))))
                           models))
        ranked-set (set ranked)]
    (reduce (fn [acc fb]
              (if (and (some #{fb} models) (not (contains? ranked-set fb)))
                (conj acc fb)
                acc))
            ranked
            fallback-models)))

;; ---------------------------------------------------------------------------
;; selectable
;; ---------------------------------------------------------------------------

(defn selectable
  "Fetched models, narrowed and ordered by IMPL_DAG_MODELS when set.
  Mirrors ModelCatalog.selectable: keeps the allowed list order, dropping
  any that are not in the fetched set."
  [fetch env]
  (let [all (fetch)
        allowed (settings/list-setting env "IMPL_DAG_MODELS")]
    (if (seq allowed)
      (let [models (set all)]
        (vec (filter #(contains? models %) allowed)))
      (vec all))))

;; ---------------------------------------------------------------------------
;; candidates
;; ---------------------------------------------------------------------------

(defn candidates
  "Candidates for a profile: what the planner is offered.
  Mirrors ModelCatalog.candidates."
  [fetch env profile]
  (let [models (selectable fetch env)
        allowed (settings/list-setting env "IMPL_DAG_MODELS")]
    (if (seq allowed)
      (into [] (take (settings/shortlist-size env) models))
      (shortlist models profile))))

;; ---------------------------------------------------------------------------
;; overview
;; ---------------------------------------------------------------------------

(defn overview
  "(selectable, candidates) from a single fetch.
  Mirrors ModelCatalog.overview."
  [fetch env profile]
  (let [models (selectable fetch env)
        allowed (settings/list-setting env "IMPL_DAG_MODELS")]
    (if (seq allowed)
      [models (into [] (take (settings/shortlist-size env) models))]
      [models (shortlist models profile)])))

;; ---------------------------------------------------------------------------
;; A8: fact-driven shortlist
;; ---------------------------------------------------------------------------

(defn fact-shortlist
  "Shortlist ranked from sourced facts (impl-dag.model-facts), not name tokens.

  Profile cost: key = [price-tier blended-rate id].  Tier 0 is a current price
  (producer-declared or fresh pinned), tier 1 a pinned price that is stale or
  of unknown age, tier 2 no price.  Unknown-priced models are RETAINED after
  every priced model, ordered by exact id; an unknown price is never treated
  as zero.  Profile fast: no latency fact exists, so models keep exact-id
  order rather than an invented speed ranking.  `models` are the authorized
  ids; ids without a fact rank as unknown.  The list is cut to
  IMPL_DAG_SHORTLIST_SIZE, then the legacy fallback models (reasoning, code)
  are appended when present, as in `shortlist`.  No capability filter is
  applied: no profile defines a required capability, so capabilities are
  reported, not used."
  [fact-map models profile env]
  (let [size (settings/shortlist-size env)
        key-fn (fn [id]
                 (let [f (get fact-map id)]
                   (if (= profile "cost")
                     [(if f (model-facts/price-tier f) 2)
                      (or (some-> f model-facts/blended-rate) 0.0)
                      id]
                     [0 0.0 id])))
        ranked (into [] (take size) (sort-by key-fn (distinct models)))
        ranked-set (set ranked)]
    (reduce (fn [acc fb]
              (if (and (some #{fb} models) (not (contains? ranked-set fb)))
                (conj acc fb)
                acc))
            ranked
            fallback-models)))

(defn fact-overview
  "{:selectable :candidates :basis :facts} from the authorized raw entries
  (see `impl-dag.model-facts/entries`), the pinned pricing table and `env`.
  `opts` {:now Instant}.  Basis:
    operator-list         IMPL_DAG_MODELS is set; its order is kept as is
    facts                 at least one authorized id has a price fact
    legacy-name-heuristic no price fact at all: the historical name ranking,
                          explicitly labelled as not fact-based"
  [raw-entries pinned env profile opts]
  (let [fact-map (model-facts/facts raw-entries pinned opts)
        all (vec (keys fact-map))
        allowed (settings/list-setting env "IMPL_DAG_MODELS")
        selectable (if (seq allowed)
                     (vec (filter (set all) allowed))
                     all)]
    (cond
      (seq allowed) {:selectable selectable
                     :candidates (into [] (take (settings/shortlist-size env)) selectable)
                     :basis "operator-list" :facts fact-map}
      (model-facts/any-price? fact-map)
      {:selectable selectable
       :candidates (fact-shortlist fact-map selectable profile env)
       :basis "facts" :facts fact-map}
      :else {:selectable selectable
             :candidates (shortlist selectable profile)
             :basis "legacy-name-heuristic" :facts fact-map})))

;; ---------------------------------------------------------------------------
;; preferred
;; ---------------------------------------------------------------------------

(defn preferred
  "Per-stage IMPL_DAG_{PLAN,EXEC,VERIFY}_MODELS that are set; not trimmed.
  Mirrors ModelCatalog.preferred."
  [env]
  (let [lists (reduce (fn [acc tier]
                        (let [key (str "IMPL_DAG_" (str/upper-case tier) "_MODELS")
                              vals (settings/list-setting env key)]
                          (if (seq vals)
                            (assoc acc tier vals)
                            acc)))
                      {}
                      stage-tiers)]
    (if (seq lists) lists {})))

;; ---------------------------------------------------------------------------
;; require-models
;; ---------------------------------------------------------------------------

(defn require-models
  "Raise a ModelCatalogError unless every id is fetched.
  Mirrors ModelCatalog.require."
  [fetch model-ids]
  (let [available (set (fetch))
        missing (sort (remove available (distinct model-ids)))]
    (when (seq missing)
      (throw (errors/feature-run-error
              (str "model ids absent from small-router: " (str/join ", " missing)))))))

;; ---------------------------------------------------------------------------
;; Command
;; ---------------------------------------------------------------------------

(defn run
  "Run the catalog command.  `args` is the argv after the command name.
  Returns an exit code."
  [system args]
  (let [profile (or (second (drop-while #(not= % "--profile") args)) "cost")
        fs (:fs system)
        env (:env system)
        fetch (:fetch system)
        fetch-facts (:fetch-facts system)
        ;; A8: one authorized listing carries ids and facts; the legacy ids-only
        ;; port is used only when no facts port is configured.
        facts-view (when fetch-facts
                     (fact-overview (fetch-facts)
                                    (cost/pricing-table fs env)
                                    env profile
                                    {:now (some-> (:clock system) obs-io/now)}))
        [sel cand] (if facts-view
                     [(:selectable facts-view) (:candidates facts-view)]
                     (overview fetch env profile))
        ledger-path (ledger/ledger-path env)
        history-entries (try (ledger/read-entries fs ledger-path) (catch Exception _ []))
        history-size (count history-entries)
        ;; Python: any ledger failure degrades to an empty history (exit 0).
        model-stats (try (run-history/model-stats [(run-history/ledger-entries-adapter history-entries)] {})
                         (catch Exception _ {}))
        pref (preferred env)
        result (cond-> {"profile" profile
                        "candidates" cand
                        "catalog_size" (count sel)
                        "history_size" history-size
                        "model_stats" model-stats}
                 (seq pref) (assoc "preferred" pref)
                 ;; A8: additive keys, only when the facts port produced the view.
                 facts-view (assoc "basis" (:basis facts-view)
                                   "candidate_facts"
                                   (into (sorted-map)
                                         (map (fn [id] [id (model-facts/summarize
                                                            (get (:facts facts-view) id))]))
                                         cand)))]
    (println (json/write-str result {:indent 2}))
    0))

(def ^:private cli-spec
  "argparse-equivalent options for `catalog`."
  {"--profile" {:required true :choices judgment/profiles}})

(defn command
  "CLI handler entry point: [system args] -> exit code.  Rejects unknown,
  missing-required, and out-of-choice arguments with exit 2, as argparse does."
  [system args]
  (run system (cli-args/canonical "catalog" cli-spec args)))
