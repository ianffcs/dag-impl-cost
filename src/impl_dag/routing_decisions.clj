(ns impl-dag.routing-decisions
  "Wiring glue between balanced routing, decision backends, and the durable
  decision documents the planner and runner leave behind.

  Three pure families live here:

    * Ranked payloads — `balanced-routing/score-models` output converted to
      JSON-friendly documents for planner and re-evaluation inputs, plus
      best-effort ranking helpers that read the injected fetch/fs seams.
    * Durable decision documents — planner, execution, dispatch and verifier
      decisions, each carrying a `confidence` level (the ledger sample-size
      rule: high >= 5, medium >= 3, else low) and an `evidence` list naming
      the facts behind the choice.
    * Freshness — a recorded input block (`decision_backend`,
      `provider_policy`, `model_fingerprint`) written with the planner
      decision, and pure comparisons used by `validate` and `run` to demand
      re-planning or a fresh approval after model, backend, or routing
      changes.

  No function here reads the process environment, network, or filesystem
  except through injected seams."
  (:require [clojure.string :as str]
            [impl-dag.balanced-routing :as balanced]
            [impl-dag.catalog :as catalog]
            [impl-dag.hashing :as hashing]
            [impl-dag.cost :as cost]
            [impl-dag.decision-backends :as decision-backends]
            [impl-dag.judgment :as judgment]
            [impl-dag.ledger :as ledger]
            [impl-dag.run-history :as run-history]
            [impl-dag.revisions :as revisions]
            [impl-dag.settings :as settings]))

;; ---------------------------------------------------------------------------
;; Ranked payloads
;; ---------------------------------------------------------------------------

(defn ranked-payload
  "The ranked candidates of `balanced-routing/score-models` as JSON-friendly
  maps: [{\"model\" \"provider\" \"score\" \"factors\" {factor value}}]."
  [ranked]
  (mapv (fn [{:keys [model provider score factors]}]
          {"model" model
           "provider" provider
           "score" score
           "factors" (into {} (map (fn [[k v]] [(name k) v])) factors)})
        ranked))

(defn historical-model-stats
  "Ledger model_stats map, degrading to {} on any ledger problem."
  [fs env]
  (try
    (run-history/model-stats [(run-history/ledger-adapter fs (ledger/ledger-path env))] {})
    (catch Exception _ {})))

(defn planner-ranking
  "Ranked policy-eligible candidates for planner inputs:
  {:policy policy :inventory observed-ids :ranked ranked}. Inventory is the
  full single catalog observation, before shortlist and policy filtering,
  retained for freshness comparisons with validate/run. The provider policy is resolved strictly
  (unknown `IMPL_DAG_PROVIDER_POLICY` names raise); the ranking itself is
  best-effort — fetch, pricing, and ledger failures yield an empty ranking so
  planning stays possible standalone."
  ([fetch env fs] (planner-ranking fetch env fs nil))
  ([fetch env fs system]
  (let [policy (balanced/provider-policy env)]
    (try
      (let [inventory (vec (fetch))
            models (catalog/selectable (constantly inventory) env)
            pricing (if system (cost/system-pricing-table system) (cost/pricing-table fs env))
            model-stats (historical-model-stats fs env)
            eligible (balanced/policy-eligible-models models pricing policy)]
        {:policy policy
         ;; Freshness binds the provider-policy-eligible subset of the SAME single
         ;; fetch, exactly what `current-input-block` fingerprints at validate/run.
         :inventory (vec (balanced/policy-eligible-models inventory pricing policy))
         :pricing pricing
         :model-stats model-stats
         :ranked (balanced/score-models {:models eligible
                                         :pricing pricing
                                         :model-stats model-stats})})
      (catch Exception _ {:policy policy :pricing {} :model-stats {} :ranked []})))))

(defn ranked-details
  "Ranked candidates with factor breakdowns for an explicit candidate list
  (re-evaluation and replan inputs).  `verifier-model` is excluded from the
  ranking, preserving executor/verifier independence.  Best-effort: any
  failure yields an empty ranking."
  ([fs env candidates verifier-model] (ranked-details fs env candidates verifier-model nil))
  ([fs env candidates verifier-model system]
  (try
    (balanced/score-models {:models (vec candidates)
                            :pricing (if system (cost/system-pricing-table system) (cost/pricing-table fs env))
                            :model-stats (historical-model-stats fs env)
                            :verifier-model verifier-model})
    (catch Exception _ []))))

;; ---------------------------------------------------------------------------
;; Freshness primitives
;; ---------------------------------------------------------------------------

(defn model-fingerprint
  "A stable fingerprint for a model inventory: SHA-256 hex of the sorted
  unique ids.  Empty inventories fingerprint the empty string."
  [models]
  (hashing/sha256-hex (str/join "\n" (sort (distinct (map str models))))))

(defn freshness-block
  "The recorded freshness inputs for a planner decision."
  [models backend policy]
  {"model_fingerprint" (model-fingerprint models)
   "decision_backend" (some-> backend name)
   "provider_policy" (some-> policy name)})

(defn current-input-block
  "The freshness inputs as they stand now.  `fetch` may be nil (offline
  validation): the model inventory is then skipped rather than fabricated."
  ([fetch env] (current-input-block fetch env nil))
  ([fetch env system]
   (let [policy (balanced/provider-policy env)
         pricing (if (:fetch-pricing system)
                   (cost/system-pricing-table system)
                   (cost/pricing-table (:fs system) env))]
     (merge {"decision_backend" (name (decision-backends/configured-backend env))
             "provider_policy" (:name policy)}
            (when fetch
              (try
                {"model_fingerprint" (model-fingerprint
                                      (balanced/policy-eligible-models (fetch) pricing policy))}
                (catch Exception _ {})))
            (when (:fetch-pricing system)
              {"price_fingerprint" (:price-fingerprint (meta (cost/system-pricing-table system)))})))))

;; ---------------------------------------------------------------------------
;; Durable decision documents
;; ---------------------------------------------------------------------------

(defn- priced-count
  "How many of `ranked` carry a known cost rate (unknown prices are never
  free: unpriced models rank worst)."
  [ranked pricing]
  (count (filter #(some? (balanced/cost-rate (:model %) pricing)) ranked)))

(defn planner-decision-document
  "The durable planner decision. Ranked candidates describe eligibility and
  fit; freshness binds the full inventory observed in that same fetch, matching
  validate/run. Legacy callers supplying only ranked candidates retain their
  previous behavior. Confidence and evidence describe the available history."
  [base {:keys [backend policy ranked model-stats pricing inventory]}]
  (let [ranked (vec ranked)
        models (or inventory (when (seq ranked) (mapv :model ranked)))
        model-stats (or model-stats {})
        stats-for (map #(get model-stats (:model %)) ranked)
        with-history (count (filter #(some? (get % "good_rate")) stats-for))
        sample (reduce + 0 (keep #(get % "bets") stats-for))
        priced (priced-count ranked (or pricing {}))
        evidence (cond-> [{"kind" "catalog"
                           "detail" (str (count ranked) " policy-eligible ranked models")}]
                   (pos? with-history)
                   (conj {"kind" "history"
                          "detail" (str with-history " models with verified ledger history")})
                   true
                   (conj {"kind" "pricing"
                          "detail" (str priced " of " (count ranked)
                                         " models priced; unpriced models score worst, never free")}))]
    (cond-> (assoc base
                   "confidence" (ledger/confidence sample)
                   "evidence" evidence)
      backend (assoc "decision_backend" (name backend))
      policy (assoc "provider_policy" (:name policy))
      (seq ranked) (assoc "ranked_candidates" (ranked-payload ranked))
      (some? models) (assoc "freshness" (freshness-block models
                                                       (some-> backend name)
                                                       (:name policy)))
      (:price-fingerprint (meta pricing))
      (assoc-in ["freshness" "price_fingerprint"] (:price-fingerprint (meta pricing))))))

(defn- model-evidence
  "Evidence rows and sample size for one routed model."
  [model-stats model]
  (let [stat (get (or model-stats {}) model)]
    (if-let [bets (get stat "bets")]
      {"evidence" [{"kind" "history"
                    "detail" (str model ": " bets " ledger bets, good_rate "
                                  (get stat "good_rate"))}]
       "sample" bets}
      {"evidence" [{"kind" "history"
                    "detail" (str "no verified ledger history for " model)}]
       "sample" 0})))

(defn execution-decision-document
  "The durable execution decision: per-node exec/plan models from the reviewed
  `routing`, each with a confidence level and evidence.  `routing` is a judgment contract
  Routing; `node-ids` are the dispatchable node ids; `model-stats` is the
  ledger summarize \"models\" map ({} when history is unavailable).  The
  effective dispatch tunables of each reviewed decision (effort, temperature,
  max_tokens, timeout_seconds) are retained verbatim."
  [routing node-ids model-stats]
  {"decisions"
   (into {}
         (for [node-id node-ids
               :let [d (judgment/decision routing node-id)
                     exec (judgment/exec-model d)
                     plan (when (judgment/needs-plan d) (judgment/plan-model d))
                     exec-evidence (model-evidence model-stats exec)
                     plan-evidence (when plan (model-evidence model-stats plan))
                     sample (+ (get exec-evidence "sample") (get plan-evidence "sample" 0))
                     tunables (judgment/validate-tunables node-id d)]]
           [node-id (cond-> {"exec_model" exec
                             "confidence" (ledger/confidence sample)
                             "evidence" (vec (get exec-evidence "evidence"))}
                      plan (assoc "plan_model" plan
                                  "evidence" (vec (concat (get exec-evidence "evidence")
                                                          (get plan-evidence "evidence"))))
                      (seq tunables) (merge tunables))]))
   "verification_model" (judgment/verification-model routing)})

(defn dispatch-decision-document
  "The durable dispatch decision: the dispatch mode from the reviewed routing
  plus the resolved worker count, with evidence naming each source."
  [mode workers]
  {"dispatch_mode" mode
   "workers" workers
   "confidence" "high"
   "evidence" [{"kind" "routing"
                "detail" (str "dispatch_mode " mode " from the reviewed routing document")}
               {"kind" "workers"
                "detail" (str "workers=" workers " from dispatch mode, --max-parallel, or MAX_PARALLEL settings")}]})

(defn verifier-decision-document
  "The durable verifier decision: the independent verification model, the
  `passed`/`failed` result, and the verdict evidence."
  [model result verdict]
  (let [evidence (cond-> [{"kind" "verdict"
                           "detail" (or (get verdict "evidence")
                                        (get verdict "error")
                                        "verdict unavailable")}]
                   (seq (get verdict "checks"))
                   (conj {"kind" "checks"
                          "detail" (str (count (get verdict "checks")) " native positive/negative checks")}))]
    {"verification_model" model
     "result" result
     "confidence" "high"
     "evidence" evidence}))

;; ---------------------------------------------------------------------------
;; Freshness comparisons
;; ---------------------------------------------------------------------------

(defn stale-inputs
  "The freshness fields that changed between the `recorded` block and the
  `current` one.  Fields absent from `current` (e.g. an inventory that could
  not be fetched offline) never compare stale."
  [recorded current]
  (let [changed (fn [field label fmt]
                  (when (and (some? (get current field))
                             (not= (get recorded field) (get current field)))
                    (str label " changed from " (fmt (get recorded field))
                         " to " (fmt (get current field)))))]
    (filterv some?
             [(changed "price_fingerprint" "price snapshot" settings/py-repr)
              (changed "decision_backend" "decision backend" settings/py-repr)
              (changed "provider_policy" "provider policy" settings/py-repr)
              (changed "model_fingerprint" "model inventory" (fn [v] (subs (str v) 0 (min 12 (count (str v))))))])))

(defn stale-input-problem
  "An error message when recorded planning decisions are stale, else nil."
  [recorded current]
  (let [changes (stale-inputs recorded current)]
    (when (seq changes)
      (str "planning decisions are stale: " (str/join "; " changes)
           "; re-run plan or record a fresh approval after model, backend, or routing changes"))))

(defn unbound-approval-problem
  "An error message when `review` does not name the digest it approves, else
  nil.  Needs no routing, so a caller can refuse before it spends anything."
  [review]
  (let [recorded (get review "digest")]
    (when-not (and (string? recorded) (not (str/blank? recorded)))
      (str "dag-review.json approval does not name the digest it approves; review dag.json with"
           " routing.json, then record the digest printed by `impl-dag adaptive digest"
           " --dag OUT_DIR/dag.json --routing OUT_DIR/routing.json` as \"digest\" in dag-review.json"))))

(defn approval-problem
  "Nil when the digest `review` records matches the current one; otherwise a
  message demanding a fresh approval.  A review that names no digest approves
  nothing, whatever else it records (the Python oracle accepts it).

  With the current `dag`/`routing` documents supplied, a recorded per-node
  approval map (`node_approvals`: node-id -> digest/decision/...) participates
  in the freshness comparison the same whole-document way: a whole-document
  accept approves every node, and when the whole-document digest has moved,
  every current node whose recorded approval digest still matches its content
  keeps its approval — only the changed or rephrased nodes are stale and
  demand a fresh approval for those nodes alone.  Reviews without a
  `node_approvals` map keep the legacy whole-document behavior exactly."
  ([review digest]
   (approval-problem review digest nil nil))
  ([review digest dag routing]
   (let [recorded (get review "digest")
         unbound (unbound-approval-problem review)
         legacy-stale (fn []
                        (str "dag-review.json approval is stale: it approves digest " recorded
                             " but the current DAG/routing digest is " digest
                             "; obtain a fresh approval after model, backend, or routing changes"))]
     (cond
       unbound
       unbound

       (= recorded digest)
       nil

       (or (nil? dag) (not (map? (get review "node_approvals"))))
       (legacy-stale)

       :else
       (let [recorded-nodes (get review "node_approvals")
             current (revisions/node-content-digests dag routing)
             reopened (sort (for [[node-id content-digest] current
                                  :let [approval (get recorded-nodes node-id)]
                                  :when (or (not (map? approval))
                                            (not= "accept" (get approval "decision"))
                                            (not= content-digest (get approval "digest")))]
                              node-id))]
         (when (seq reopened)
           (str "dag-review.json approval is stale for node(s): " (str/join ", " reopened)
                "; record a fresh approval for the changed node(s) — approvals of unchanged nodes still apply")))))))
