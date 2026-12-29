(ns impl-dag.model-ladder
  "The model ladder: routing's router-served models grouped into price bands,
  cheapest first, and the rules for picking one and for moving up.

  Callers `build` a ladder and ask it questions: `tier-count`, `cheapest`,
  `tier-head`, `pick` (the seeded model for a tier and retry), `next-above`
  (the next model up) and `escalation-model` (the exec_model after a move to a
  tier).  How bands are stored is private to this namespace.

  Unknown prices are never free: they rank last.  The independent verifier and
  the elected revisor are never on a built ladder.  This namespace reads no
  store: the models a node already left, and their prices, are arguments."
  (:require [clojure.string :as str]
            [impl-dag.catalog :as catalog]
            [impl-dag.cost :as cost]
            [impl-dag.judgment :as judgment]))

(def default-split-model
  "The rewriter used when no routed model is known to be served."
  "kimi-k2-turbo")

;; ---------------------------------------------------------------------------
;; prices and bands

(defn cheap-candidate-models
  "The cheap candidate set for per-child re-routing: the distinct `exec_model`
  ids of `routing`'s decisions, cheapest first (a model's price is the lowest
  `cost_estimate.usd` any decision records for it; unknown prices are never
  free and rank last)."
  [routing]
  (->> (vals (get routing "decisions"))
       (keep (fn [decision]
               (when-let [model (judgment/exec-model decision)]
                 {:model model :usd (judgment/estimated-usd decision)})))
       (group-by :model)
       (map (fn [[model entries]]
              [model (or (transduce (keep :usd) min Double/MAX_VALUE entries)
                         Double/MAX_VALUE)]))
       (sort-by (fn [[_ usd]] usd))
       (mapv first)))

(defn rewriter-ladder
  "Return a vector of candidate rewriter models sorted by lowest cost.
   - Start from `cheap-candidate-models`, filtered to those in `catalog/selectable`.
   - An explicit `--split-model` (passed as `explicit`) goes first.
   - `cheapest-rewriter-model` becomes `(first (rewriter-ladder ...))`."
  [system routing explicit]
  (let [candidates (cheap-candidate-models routing)
        selectable (when (and (seq candidates) (:fetch system) (:env system))
                     (try (set (catalog/selectable (:fetch system) (:env system)))
                          (catch clojure.lang.ExceptionInfo _ nil)))
        ;; Only router-served ids qualify; an unreadable catalog yields none.
        served-vec (vec (filter #(contains? (or selectable #{}) %) candidates))]
    (if (and (string? explicit) (not (str/blank? explicit)))
      (into [explicit] (remove #(= % explicit) served-vec))
      served-vec)))

(defn price-bands
  "Group `priced` ([model price] pairs, price nil when unknown) into tiers of
  near-equal price, cheapest first.  A model joins the current band while its
  price is <= the band minimum * (1 + `band-pct`).  Unknown prices are never
  free: they form one last band."
  [priced band-pct]
  (let [known (sort-by second (filter (comp number? second) priced))
        unknown (mapv first (remove (comp number? second) priced))
        limit (fn [band-min] (* (double band-min) (+ 1.0 (double band-pct))))
        bands (reduce (fn [acc [model price]]
                        (let [{:keys [band-min]} (peek acc)]
                          (if (and band-min (<= (double price) (+ (limit band-min) 1e-12)))
                            (conj (pop acc) (update (peek acc) :models conj model))
                            (conj acc {:band-min price :models [model]}))))
                      [] known)]
    (cond-> (mapv :models bands)
      (seq unknown) (conj unknown))))

(defn- model-prices
  "[model price source] for each routing candidate.  Router snapshot pricing
  (input + output per million) wins when the system exposes it; otherwise the
  lowest `cost_estimate.usd` any decision records; otherwise unknown."
  [system routing candidates]
  (let [table (cond (:pricing-table system) ((:pricing-table system) system)
                    (:fetch-pricing system) (cost/system-pricing-table system)
                    :else {})
        estimates (into {} (keep (fn [decision]
                                   (when-let [model (judgment/exec-model decision)]
                                     (when-let [usd (judgment/estimated-usd decision)]
                                       [model usd]))))
                        (sort-by (comp - #(or (judgment/estimated-usd %) 0))
                                 (vals (get routing "decisions"))))
        num? #(and (number? %) (not (instance? Boolean %)))]
    (mapv (fn [model]
            (let [{in "input_per_million" out "output_per_million"} (get table model)]
              (cond (and (num? in) (num? out)) [model (+ (double in) (double out)) "snapshot"]
                    (num? (get estimates model)) [model (double (get estimates model)) "cost_estimate"]
                    :else [model nil "unknown"])))
          candidates)))

(defn rewriter-bands
  "Price bands of router-served rewriter candidates (see `price-bands`).
  Snapshot-priced models rank before estimate-only ones (the two scales are
  not comparable).  An explicit model pins tier 0 as a one-model band.
  Returns {:bands [[model ...] ...] :sources {model price-source}}."
  [system routing explicit band-pct]
  (let [decided (set (cheap-candidate-models routing))
        ;; The routing's cheap_execution_candidates join the ladder even when no
        ;; draft decision uses them yet (unknown estimate, ranked by snapshot).
        extra (into {} (comp (filter string?) (remove decided)
                             (map (fn [m] [m {"exec_model" m}])))
                    (get routing "cheap_execution_candidates"))
        served (rewriter-ladder system
                                (update routing "decisions"
                                        #(merge (into {} (map (fn [[m d]] [(str "candidate:" m) d])) extra) %))
                                nil)
        priced (model-prices system routing served)
        by-source (group-by #(nth % 2) priced)
        bands (into (price-bands (map pop (get by-source "snapshot")) band-pct)
                    (price-bands (map pop (concat (get by-source "cost_estimate")
                                                  (get by-source "unknown")))
                                 band-pct))
        explicit? (and (string? explicit) (not (str/blank? explicit)))
        bands (if explicit?
                (into [[explicit]] (keep #(not-empty (vec (remove #{explicit} %)))) bands)
                bands)]
    {:bands (vec bands)
     :sources (cond-> (into {} (map (fn [[m _ s]] [m s])) priced)
                explicit? (assoc explicit "explicit"))}))

(defn pick-from-band
  "Deterministically pick one model of `band` from `seed-key` (any value):
  the same key always picks the same member."
  [band seed-key]
  (let [seed (long (hash seed-key))]
    {:seed seed
     :chosen (when (seq band)
               (nth band (.nextInt (java.util.Random. seed) (count band))))}))

(defn cheapest-rewriter-model
  "Resolve the model for rephrasing, split proposals, and assessments.

  When `explicit` is non-blank, returns it.  Otherwise picks the cheapest id
  from `cheap-candidate-models` that is also present in `(catalog/selectable
  fetch env)`.  Falls back to `default-split-model` when no served candidate
  is selectable or the catalog cannot be read.  The catalog is only fetched
  when routing names at least one candidate.

  Delegates to `rewriter-ladder` and returns the first element."
  [system routing explicit]
  (or (first (rewriter-ladder system routing explicit))
      default-split-model))

;; ---------------------------------------------------------------------------
;; the ladder

(defn- with-left-prices
  "`routing` with a ladder-only decision for every price an escalation dropped,
  so a left model keeps its rank instead of turning unpriced, above the dearer
  ones.  For building bands; never persisted."
  [routing left-prices]
  (update routing "decisions" (fnil into {})
          (map (fn [[model usd]]
                 [(str "left:" model)
                  {"exec_model" model "cost_estimate" {"status" "estimated" "usd" usd}}]))
          left-prices))

(defn- without-models [excluded bands]
  (vec (keep #(not-empty (vec (remove excluded %))) bands)))

(defn- without-verifier
  "Ladder bands without the independent verifier and the elected revisor: exec
  must differ from both."
  [routing revisor bands]
  (without-models (set [(get routing "verification_model") revisor]) bands))

(defn build
  "The model ladder of `routing`.  Options:
    :pinned       operator's rewriter: a one-model tier 0, never an exec_model
    :price-band   band width (see `price-bands`)
    :revisor      elected revisor, kept off the ladder like the verifier
    :left-prices  {model usd} of prices that escalations dropped from routing"
  [system routing {:keys [pinned price-band revisor left-prices]}]
  (let [priced-routing (with-left-prices routing left-prices)
        {:keys [bands sources]} (rewriter-bands system priced-routing pinned price-band)
        bands (without-verifier routing revisor bands)]
    {:bands bands
     ;; A pinned rewriter is not part of the exec ladder.
     :exec-bands (if (and (string? pinned) (not (str/blank? pinned)))
                   (without-verifier routing revisor
                                     (:bands (rewriter-bands system priced-routing nil price-band)))
                   bands)
     :sources sources
     :price-band price-band}))

(defn tier-count
  "How many tiers `ladder` has."
  [ladder]
  (count (:bands ladder)))

(defn tier-head
  "First model of `tier`, or nil above the top."
  [ladder tier]
  (first (nth (:bands ladder) tier nil)))

(defn cheapest
  "First model of the lowest tier, or nil for an empty ladder."
  [ladder]
  (tier-head ladder 0))

(defn pick
  "The seeded pick for `node-id` at `tier` and retry `retries`, as the ledger's
  model_pick record; its \"chosen\" is the model.  Nil above the top tier."
  [ladder {:keys [salt node-id tier retries]}]
  (when (< tier (tier-count ladder))
    (let [band (nth (:bands ladder) tier)
          {:keys [seed chosen]} (pick-from-band band [salt node-id tier retries])]
      {"tier" tier "band" (vec band) "band_pct" (:price-band ladder)
       "seed" seed "chosen" chosen
       "price_source" (get (:sources ladder) chosen "unknown")})))

(defn- band-index
  "Index of the first band holding `model`, or nil."
  [bands model]
  (transduce (map-indexed vector)
             (completing (fn [_ [i band]] (when (some #{model} band) (reduced i))))
             nil
             bands))

(defn next-above
  "Head of the exec band above `current`, skipping the models in the set
  `left`; nil when `current` is on the top band or not on the ladder."
  [ladder current left]
  (let [bands (without-models (disj left current) (:exec-bands ladder))]
    (when-let [index (band-index bands current)]
      (first (nth bands (inc index) nil)))))

(defn escalation-model
  "The exec_model for a node moving to `next-tier`: that tier's head, or `from`
  when the move could lower the node or return it to a model in the set `left`."
  [ladder next-tier from left]
  (let [{:keys [bands exec-bands]} ladder
        to (tier-head ladder next-tier)
        from-band (band-index exec-bands from)
        to-band (band-index exec-bands to)]
    (if (and from-band to-band
             (>= to-band from-band)
             (not (left to))
             (not (some-> (band-index bands from) (>= next-tier))))
      to
      from)))
