(ns impl-dag.breaking-gate
  "Candidate 3 (architecture review): the breaking task, always.

  A bounded, always-available breaking GATE between plan and activate: for
  every node of a DRAFT DAG + Routing, the gate asks the code-owned
  `node_action` question through the configured decision backend and drives
  the cheapest safe next action — route-cheap (the node is done for this
  pass, after its routing decision is verified to carry an eligible
  `exec_model`), refine-brief (record a node-scoped refinement through
  `impl-dag.brief-versions/append-node-refinement` with the clarity feedback
  as rationale, refresh the node's brief, re-ask; at most
  `:max-brief-revisions` per node; the Feature brief_versions chain is never
  touched), or
  split-node (reuse `impl-dag.auto-split`'s propose machinery and its
  deterministic `validate-children`; the accept/revise/reject judgment rides
  the `split_review` question via the backend, revision feedback feeds redos,
  capped at `:max-split-revisions`; on accept the new revision is built and
  activated only through `impl-dag.revisions`' public digest-bound API, then
  each child is gated in turn).

  The cheaper-or-justified rule.  Every iteration records the pure
  `impl-dag.draft-cost` figure of the current draft with its decision, under
  the additive \"brief_decisions\" manifest ledger (locked update!, the
  \"splits\" ledger pattern: node, action choice, confidence, rationale,
  draft-cost figure, and the revision digest when a split activated).  A
  revision that increases the recorded draft total must carry explicit
  evidence: its decision record carries `cost_before`/`cost_after`/
  `cost_increased`, and when the total increased the accepted split_review
  rationale is recorded as `justification`.  The gate records; it does not
  block on cost — deterministic validation, the digest-bound review, and the
  existing review path still govern what may activate.

  Fail closed, never invent: a backend that is unavailable, an unparsable or
  out-of-vocabulary answer, or a run of low-confidence judgments stops the
  node and reports it unresolved; a node is never assigned a judgment the
  backend did not make."
  (:require [clojure.data.json :as json]
            [clojure.string :as str]
            [impl-dag.auto-split :as auto-split]
            [impl-dag.brief-versions :as brief-versions]
            [impl-dag.decision-backends :as backends]
            [impl-dag.draft-cost :as draft-cost]
            [impl-dag.gate-decision :as gate-decision]
            [impl-dag.judgment :as judgment]
            [impl-dag.failure-classification :as failure-classification]
            [impl-dag.model-ladder :as model-ladder]
            [impl-dag.questions :as questions]
            [impl-dag.retry-budget-adapter :as retry-budget]
            [impl-dag.revisions :as revisions]
            [impl-dag.router-chat :as chat]
            [impl-dag.run-store :as store]
            [impl-dag.split-lineage :as sl]))

(def ^:private gate-defaults
  {:max-brief-revisions 4
   :max-split-revisions 2
   :max-low-confidence 2
   :low-confidence-threshold 0.5
   :max-node-actions 64
   :readiness-threshold 0.80
   :success-threshold 0.70
   :max-escalations 2
   :retries-per-tier nil
   :retry-budget-adapter false
   :price-band 0.10
   :low-confidence-policy "act"
   :shard-size 1})

(def default-split-model
  "The cheap planner router model the gate proposes with by default."
  model-ladder/default-split-model)

(defn config
  "Normalize gate options over the auto-split machinery config.  Options:
    :max-brief-revisions  brief-only revisions per node, default 4
    :max-split-revisions  decomposition proposal rounds per node, default 2
    :max-low-confidence   consecutive low-confidence judgments before stop, 2
    :low-confidence-threshold  a numeric confidence below this is low, 0.5
    :shard-size           nodes per parallel batch; the default 1 keeps the
                          gate's ordered-ask contract (serial); pass
                          :shard-size N to run N nodes per batch on a thread pool
    :low-confidence-policy  \"act\" (default): a numeric but low-confidence
                          judgment still rephrases or splits (Laya's leaning
                          picks which), charged to the retry budget so the
                          ladder escalates after it; \"defer\": stop the node
                          after :max-low-confidence such judgments.  A
                          missing confidence always defers (fail closed).
    :max-node-actions     global node_action ask cap, default 64; when
                          :retries-per-tier is set and no explicit cap is
                          given, raised to nodes x tiers x (retries + 1) so the
                          fixed ladder can actually be walked
    :retries-per-tier     fixed rephrase/split retries per ladder tier (1-10)
                          before escalating to the next, pricier tier; nil
                          (default) lets Laya's retry_budget answer pick 3-5
    :retry-budget-adapter  default false.  When true, that same answer passes
                          through impl-dag.retry-budget-adapter: strict
                          validation, a cap at the attempts the node has left,
                          and a replayable \"retry_budget_decision\" on the
                          ledger entry that fixed the budget.  It asks nothing
                          extra and a fixed :retries-per-tier still wins.
                          Turning it on needs a separate evaluation first
    :readiness-threshold  minimum brief_readiness confidence to consider ready, 0.80
    :success-threshold    minimum probability_success value to resolve, 0.70
    :assess-model         model for the assess-fn call, default resolved via model-ladder/cheapest-rewriter-model
    :assess-fn            injectable (fn [cfg node routing] -> probability map), default calls router-chat/ask-json!;
                          falls back to (get-in system [:gate-fns :assess-fn]) when not in options
    :rephrase-model       model for rephrasing briefs, default resolved via model-ladder/cheapest-rewriter-model
    :rephrase-fn          injectable (fn [cfg node feedback evidence] -> {\"brief\" s \"usage\" u \"model\" m})
                          default calls router-chat/ask-json! with the rephrase-model and a rephrase system prompt;
                          falls back to (get-in system [:gate-fns :rephrase-fn]) when not in options
    :price-band           rewriter price band, default 0.10: each ladder tier is
                          the models priced within this fraction of the
                          tier's cheapest; one is picked per node/tier/retry
                          from a seed (recorded as \"model_pick\")
    :confirm-threshold    when set, a low-confidence node_action is second-
                          opinioned once by the :confirm-model judge; the
                          judgment is accepted (route-cheap resolves, split
                          splits) only when the judge picks the same action
                          with probability >= this value.  Default nil (off)
    :confirm-model        judge model; default the tier's seeded band pick
                          (same as the rewriter); explicit pins tier 0
    :confirm-fn           injectable (fn [cfg node questions] -> {\"answers\" ..})
    :backend              decision backend keyword (default: configured)
    :split-model :url :api-key :http :propose-fn :route-fn :selector :system
                          auto-split propose/routing machinery options"
  [system options]
  (let [gate-fns (get system :gate-fns)
        options (merge gate-defaults
                       (when gate-fns
                         {:assess-fn (:assess-fn gate-fns)
                          :rephrase-fn (:rephrase-fn gate-fns)})
                       options)]
    (merge (auto-split/config (merge {:split-model (:split-model options)}
                                     (select-keys options [:url :api-key :http
                                                           :propose-fn :route-fn :selector
                                                           :max-children :max-children-explicit? :system])))
           options
           {:backend (or (:backend options)
                         (backends/configured-backend (:env system)))})))

;; ---------------------------------------------------------------------------
;; small helpers
;; ---------------------------------------------------------------------------

(def ^:private fallback-lock (Object.))

(defmacro ^:private with-gate-lock
  "Run body holding the per-run lock that serializes draft rewrites (a shared
  fallback lock when the config carries none)."
  [cfg & body]
  `(let [lock# (or (:gate-lock ~cfg) fallback-lock)]
     (locking lock# ~@body)))

(defn batch-nodes
  "Partition a seq of node IDs into shards of at most n each.
  Returns a vector of vectors."
  [ids n]
  (mapv vec (partition-all n ids)))

(defn- node-of [dag id]
  (some #(when (= id (get % "id")) %) (get dag "nodes")))

(defn- ledger-figure [figure]
  (when (map? figure)
    {"status" (some-> (:status figure) name)
     "total_usd" (:total-usd figure)
     "serial_minutes" (:serial-minutes figure)}))

(defn- cost-increased? [before after]
  (let [before (get before "total_usd")
        after (get after "total_usd")]
    (and (number? before) (number? after) (< (double before) (double after)))))

(defn- record-decision!
  "Append one decision to the additive ledger and count it."
  [system store state entry]
  (store/record-brief-decision! system store entry)
  (swap! state update :decisions inc)
  entry)

;; ---------------------------------------------------------------------------
;; threshold assessment
;; ---------------------------------------------------------------------------

(def ^:private assess-system-prompt
  "You estimate the probability that a cheap-tier model can complete a given
node brief and pass its test_command.  Reply with ONLY a JSON object:
{\"value\": 0.0 to 1.0, \"basis\": \"one-sentence rationale\"}.
0.0 = certain failure, 1.0 = certain success.  Consider the brief's
complexity, the test_command's scope, and whether a cheap model has enough
context to produce a correct implementation.")

(defn- default-assess-fn
  "Default :assess-fn: calls router-chat/ask-json! with the :assess-model and an
  assess system prompt asking for a JSON probability estimate."
  [cfg node _routing]
  (let [brief (or (get node "brief") "")
        user-content (json/write-str {"node_id" (get node "id")
                                      "brief" brief
                                      "test_command" (get node "test_command")
                                      "writes" (get node "writes")})
        result (chat/ask-json! cfg (:assess-model cfg) assess-system-prompt user-content)]
    {"value" (get-in result ["json" "value"])
     "basis" (get-in result ["json" "basis"])
     "usage" (get result "usage")
     "model" (get result "model")}))

;; ---------------------------------------------------------------------------
;; confirm: a cheap judge model second-opinions a low-confidence judgment
;; ---------------------------------------------------------------------------

(def ^:private confirm-system-prompt
  "You are a strict judge for one node of a code-task DAG.  Answer each
question by picking exactly one of its choices using the choice criteria,
and give the probability (0..1) that your choice is right.  Reply with ONLY
a JSON object: {\"<question_id>\": {\"choice\": str, \"probability\": number}}.")

(defn- default-confirm-fn
  "Default :confirm-fn: asks the :confirm-model (a band pick, like the
  rewriter) the same questions through router-chat/ask-json!."
  [cfg node questions]
  (let [user-content (json/write-str {"node" (select-keys node ["id" "writes" "test_command"])
                                      "brief" (or (get node "brief") "")
                                      "questions" questions})
        result (chat/ask-json! cfg (:confirm-model cfg) confirm-system-prompt user-content)]
    {"answers" (get result "json")
     "usage" (get result "usage")
     "model" (get result "model")}))

(defn- confirm-low-confidence
  "When :confirm-threshold is set, ask the confirm judge about node_action and
  return the ledger \"confirmation\" map ({\"agrees\" true} only when the judge
  picks `choice` with probability >= the threshold).  nil when disabled; a
  failing or malformed judge never confirms."
  [cfg node choice]
  (when-let [threshold (:confirm-threshold cfg)]
    (let [confirm-fn (or (:confirm-fn cfg) default-confirm-fn)
          result (try (confirm-fn cfg node (questions/node-action))
                      (catch Exception e {"error" (ex-message e)}))
          answer (get-in result ["answers" "node_action"])
          judged (when (map? answer) (get answer "choice"))
          p (when (map? answer) (get answer "probability"))]
      (cond-> {"model" (or (get result "model") (:confirm-model cfg))
               "choice" judged
               "probability" p
               "threshold" threshold
               "agrees" (gate-decision/confirms? cfg {"choice" judged "probability" p} choice)}
        (get result "usage") (assoc "usage" (get result "usage"))
        (get result "error") (assoc "error" (get result "error"))))))

;; ---------------------------------------------------------------------------
;; rephrase
;; ---------------------------------------------------------------------------

(def ^:private rephrase-system-prompt
  "You rewrite a node brief to resolve clarity feedback from a code review.
Keep the same single outcome and scope.  Keep it executable for its writes
and test_command.  The current brief was judged NOT ready to execute, so the
rewrite must differ materially: restate it as Outcome / Steps / Acceptance
checks (positive and negative, with exact commands and expected results) /
Non-goals, resolve ambiguous references, and drop redundant prose.  Never
return the brief unchanged.  Reply with ONLY a JSON object: {\"brief\": str}.")

(defn- default-rephrase-fn
  "Default :rephrase-fn: calls router-chat/ask-json! with the :rephrase-model and a
  rephrase system prompt asking for a JSON rewrite of the brief."
  [cfg node feedback evidence]
  (let [current-brief (or (get node "brief") "")
        user-content (json/write-str {"current_brief" current-brief
                                      "writes" (get node "writes")
                                      "test_command" (get node "test_command")
                                      "feedback" feedback
                                      "failure_evidence" (str evidence)})
        result (chat/ask-json! cfg (:rephrase-model cfg) rephrase-system-prompt user-content)]
    {"brief" (get-in result ["json" "brief"])
     "usage" (get result "usage")
     "model" (get result "model")}))

(defn- valid-rewrite? [current-brief new-text]
  (let [new-text (str/trim (str new-text))]
    (and (not (str/blank? new-text))
         (not= (str/trim current-brief) new-text)
         (<= (count new-text) (max (* 4 (count current-brief)) 8000)))))

(defn- resolve-rephrase-model
  "Resolve the :rephrase-model from config, defaulting to
  model-ladder/cheapest-rewriter-model."
  [cfg system routing]
  (let [explicit (:rephrase-model cfg)]
    (if (and (string? explicit) (not (str/blank? explicit)))
      explicit
      (model-ladder/cheapest-rewriter-model system routing nil))))

(defn- ensure-assessment!
  "Ensure the node's routing decision carries a current probability_success
  assessment.  If missing or the brief changed since it was scored, call
  :assess-fn, validate with judgment/valid-probability?, and store the
  result under routing decisions[node].assessment.  Split children are scored
  fresh (never inherit the parent's value).  Throws on invalid assessment."
  [_store cfg draft node-id]
  (let [decision (get-in @draft [:routing "decisions" node-id])
        brief (or (get (node-of (:dag @draft) node-id) "brief") "")
        brief-sha (hash brief)
        {:strs [assessment]} decision
        scored-brief-sha (get assessment "brief_sha")
        probability (get assessment "probability_success")]
    (when-not (and (some? probability) (= brief-sha scored-brief-sha))
      ;; need to (re-)assess
      (let [node (node-of (:dag @draft) node-id)
            assess-fn (or (:assess-fn cfg) default-assess-fn)
            {:strs [value basis model] :as raw} (assess-fn cfg node (:routing @draft))]
        (if (judgment/valid-probability? raw)
          (let [assessment {"probability_success" {"value" value "basis" basis}
                            "brief_sha" brief-sha
                            "model" model}]
            ;; serialized with split/refine draft rewrites when shards run in parallel
            (with-gate-lock cfg
              (swap! draft update :routing
                     assoc-in ["decisions" node-id "assessment"] assessment)))
          (throw (ex-info (str "invalid assessment for node " node-id
                               ": value must be a number in [0,1] with a non-blank basis")
                          {:node-id node-id})))))))

(defn- route-cheap!
  "The backend judged the node cheap-routable: verify the draft's routing
  decision actually carries an eligible exec_model and record it as
  evidence."
  [system store state draft entry node-id]
  (let [decision (get-in @draft [:routing "decisions" node-id])
        model (judgment/exec-model decision)]
    (if (and (string? model) (not (str/blank? model)))
      (do (record-decision! system store state (assoc entry "status" "resolved"
                                               "evidence" {"exec_model" model}))
          {:status :resolved})
      (let [reason "routing decision carries no eligible exec_model"]
        (record-decision! system store state (assoc entry "status" "unresolved" "reason" reason))
        {:status :unresolved :reason reason}))))

(defn- refresh-draft-brief!
  [draft node-id text]
  (swap! draft update :dag
         (fn [dag]
           (update dag "nodes"
                   (fn [nodes]
                     (mapv (fn [node]
                             (if (= node-id (get node "id"))
                               (assoc node "brief" text)
                               node))
                           nodes))))))

(defn- refine-brief!
  "Rephrase the node brief through the :rephrase-fn (default: router-chat/ask-json!
  with the rephrase-model), validate the rewrite, record a node-scoped
  refinement with the feedback as rationale, refresh the node's brief in the
  draft, and report :continue so the node is re-asked.  The Feature
  brief_versions chain is never touched.  An invalid rewrite or router
  exception leaves the node unresolved (fail closed)."
  [system store cfg draft counters* state entry node feedback evidence]
  (let [node-id (get node "id")
        cap-reason "brief revision limit reached"
        no-feedback "refine-brief judgment carried no clarity feedback"]
    (cond
      (>= (:brief @counters*) (:max-brief-revisions cfg))
      (do (record-decision! system store state (assoc entry "status" "unresolved" "reason" cap-reason))
          {:status :unresolved :reason cap-reason})

      (or (nil? feedback) (str/blank? feedback))
      (do (record-decision! system store state (assoc entry "status" "unresolved" "reason" no-feedback))
          {:status :unresolved :reason no-feedback})

      :else
      (try
        (let [current-text (or (get node "brief") "")
              rephrase-fn (or (:rephrase-fn cfg) default-rephrase-fn)
              {:strs [brief usage model]} (rephrase-fn cfg node feedback evidence)
              new-text brief]
          (if (valid-rewrite? current-text new-text)
            (let [new-text (str/trim new-text)]
              ;; Record node-scoped refinement; Feature chain untouched.
              (store/update! system store #(brief-versions/append-node-refinement % node-id new-text feedback))
              (refresh-draft-brief! draft node-id new-text)
              (swap! counters* update :brief inc)
              (record-decision! system store state (assoc entry "status" "resolved"
                                                   "rewrite_model" model
                                                   "rephrase_usage" usage))
              {:status :continue})
            (let [reason (cond
                           (str/blank? new-text) "rephrase returned blank brief"
                           (= (str/trim current-text) (str/trim new-text)) "rephrase returned unchanged brief"
                           :else "rephrase returned invalid brief")]
              (record-decision! system store state (assoc entry "status" "unresolved" "reason" reason))
              {:status :unresolved :reason reason})))
        (catch Exception e
          (record-decision! system store state (assoc entry "status" "unresolved"
                                               "reason" (ex-message e)))
          {:status :unresolved :reason (ex-message e)})))))

(defn- split-review-fn
  "The gate's auto-split `:review-fn`: the accept/revise/reject judgment
  rides the split_review question through the decision backend.  accept maps
  to the machinery's accept; revise maps to reject-with-feedback (the
  rationale feeds the redo); reject throws with the decision for the gate to
  record — a rejected split is not redone."
  [system cfg]
  (fn [_cfg {:strs [evidence children]}]
    (let [answers (questions/ask system (:backend cfg) (questions/split-review)
                                 {"task" "split_review"
                                  "parent" evidence
                                  "children" children})
          {:strs [split_review]} answers
          {:strs [confidence choice rationale] :as decision} split_review]
      (when (and (gate-decision/low-confidence? cfg confidence)
                 (not (and (= "accept-split" choice)
                           (gate-decision/act-on-low-confidence? cfg confidence))))
        (throw (ex-info "split review confidence is missing or below threshold"
                        {::reject-split true
                         :gate-action "split-node"
                         :decision decision
                         :low-confidence true})))
      (case choice
        "accept-split"
        {"decision" "accept" "reasons" [] "usage" nil "split_review" decision}

        "revise-split"
        {"decision" "reject"
         "reasons" (vec (filter string? [rationale]))
         "usage" nil
         "split_review" decision}

        "reject-split"
        (throw (ex-info "split rejected by the decision backend"
                        {::reject-split true
                         :gate-action "split-node"
                         :decision decision}))))))

(defn- accept-split!
  "Route the children, bind the review digest, and activate the new revision
  through impl-dag.revisions' public API only.  Records the cheaper-or-
  justified cost evidence and the split-lineage entry."
  [system store cfg draft state entry node children new-dag verdict attempts]
  (let [node-id (get node "id")
        before (get entry "draft_cost")
        {:strs [split_review]} verdict
        {:strs [choice confidence rationale]} split_review]
    (try
      (let [routing' (auto-split/route-children cfg (:routing @draft) node-id children)
            after (ledger-figure (draft-cost/draft-cost new-dag routing'))
            review {"decision" "accept"
                    "digest" (revisions/digest new-dag routing')
                    "breaking_gate" {"split_review" {"choice" choice
                                                     "confidence" confidence
                                                     "rationale" rationale}
                                     "proposals" (count attempts)}}
            parent (revisions/active-id (store/load-manifest system store))
            bundle (revisions/build-bundle new-dag routing' review parent)
            increased? (cost-increased? before after)
            ;; Persist before activation so a resumed run cannot lose its
            ;; completion obligation. Unactivated proposals stay inert.
            split-entry (sl/record! system store
                                    {"source" "breaking-gate"
                                     "parent" node-id
                                     "children" (mapv #(get % "id") children)
                                     "final" (sl/final-child children)
                                     "root" (sl/inherited-root (store/load-manifest system store) node)
                                     "revision_parent" parent
                                     "model" (:split-model cfg)
                                     "max_depth" (:max-split-depth cfg)
                                     "max_splits" (:max-splits cfg)})
            split-id (get split-entry "id")
            active (when-not (= false (:activate? cfg))
                     (revisions/activate! system store bundle parent "forward"))]
        (record-decision! system store state
                          (cond-> (assoc entry "status" "resolved"
                                         "revision" active
                                         "cost_before" (get before "total_usd")
                                         "cost_after" (get after "total_usd")
                                         "cost_increased" increased?
                                         "split_id" split-id)
                            increased? (assoc "justification" rationale)))
        (swap! draft assoc :dag new-dag :routing routing' :review review)
        {:status :split :children (mapv #(get % "id") children)})
      (catch Exception e
        (record-decision! system store state (assoc entry "status" "unresolved"
                                             "reason" (ex-message e)))
        {:status :unresolved :reason (ex-message e)}))))

(defn- split-node!
  "Drive one split-node action: propose/validate through the auto-split
  machinery, judge through split_review, activate on accept."
  [store system cfg draft state counters* entry node]
  (let [node-id (get node "id")
        cap-reason "decomposition revision limit reached"]
    (if (>= (:split @counters*) (:max-split-revisions cfg))
      (do (record-decision! system store state (assoc entry "status" "unresolved" "reason" cap-reason))
          {:status :unresolved :reason cap-reason})
      (try
        (swap! counters* update :split inc)
        (let [;; one decomposition action spends at most
              ;; :max-split-revisions proposal rounds (the first proposal
              ;; plus :max-split-revisions - 1 redos).
              cfg' (assoc cfg :max-redos (max 0 (dec (:max-split-revisions cfg)))
                          :review-fn (split-review-fn system cfg))
              event {"node_id" node-id "kind" "breaking-gate"}
              result (auto-split/propose-and-review cfg' {"dag" (:dag @draft)} node event [])]
          (if-let [{:keys [children dag verdict attempts selection]} (:ok result)]
            (accept-split! system store cfg' draft state
                           (merge entry (auto-split/selection-fields selection)) node children dag verdict attempts)
            (let [reason (str "no acceptable split: " (:failed result))
                  entry' (merge entry (auto-split/selection-fields (:selection result))
                                {"status" "unresolved" "reason" reason "attempts" (:attempts result)})]
              (record-decision! system store state entry')
              {:status :unresolved :reason reason})))
        (catch Exception e
          (let [data (ex-data e)
                entry' (cond-> (assoc entry "status" "unresolved"
                                      "reason" (ex-message e)
                                      "attempts" [])
                         (::reject-split data) (assoc "split_review" (:decision data)))]
            (record-decision! system store state entry')
            {:status :unresolved :reason (ex-message e)}))))))

;; ---------------------------------------------------------------------------
;; one node, bounded
;; ---------------------------------------------------------------------------

(defn- failure-evidence-for
  "The run's :failure-evidence when it concerns `node`, else nil."
  [cfg node]
  (when (or (nil? (:failure-node-id cfg))
            (= (get node "id") (:failure-node-id cfg)))
    (:failure-evidence cfg)))

(defn- ask-node-action!
  "Ask node_action and brief_readiness (strict) plus retry_budget (optional,
  lenient) in ONE questions/ask call."
  [system cfg brief node figure iteration]
  (questions/ask system (:backend cfg)
                 (merge (questions/node-action) (questions/brief-readiness))
                 (questions/retry-budget)
                 (cond-> {"node" (select-keys node ["id" "writes" "test_command"])
                          "brief" brief
                          "draft_cost" (ledger-figure figure)
                          "iteration" iteration}
                   (failure-evidence-for cfg node)
                   (assoc "failure_evidence" (failure-evidence-for cfg node)))))

(defn- parse-retry-budget
  "The tier's retry budget: a fixed :retries-per-tier wins; otherwise the
  retry_budget answer as 3, 4 or 5, falling back to 3 when the answer is
  missing, invalid, or below the low-confidence threshold."
  [cfg answers]
  (if-let [fixed (:retries-per-tier cfg)]
    (long fixed)
    (let [{:strs [choice confidence]} (get answers "retry_budget")]
      (if (and (contains? #{"3" "4" "5"} choice)
               (number? confidence)
               (not (gate-decision/low-confidence? cfg confidence)))
        (Long/parseLong choice)
        retry-budget/fallback-choice))))

(defn- retry-budget-facts
  "What the retry_budget/v1 request may know about `node`: its finished attempts
  and newest stored quote, and the rewrites it can still make at this tier within
  the revision caps and the gate's remaining asks."
  [manifest cfg node asks counters]
  (let [node-id (get node "id")
        outcomes (->> (get manifest "attempts")
                      (filter (fn [[_ attempt]] (and (= node-id (get attempt "node_id"))
                                                     (get attempt "finished_at"))))
                      (sort-by (fn [[id attempt]] [(str (get attempt "finished_at")) (str id)]))
                      (mapv (fn [[_ attempt]]
                              {"status" (get attempt "state")
                               "failure_class" (or (get attempt "error_kind")
                                                   (when (= "failed" (get attempt "state"))
                                                     "unknown"))})))
        evidence (failure-evidence-for cfg node)]
    {"revision" (revisions/active-id manifest)
     "failure_class" (or (get evidence "failure_kind")
                         (get (peek outcomes) "failure_class")
                         (when evidence "unknown"))
     "remaining_attempts" (max 0 (min (- (:max-node-actions cfg) asks)
                                      (+ (max 0 (- (:max-brief-revisions cfg) (:brief counters)))
                                         (max 0 (- (:max-split-revisions cfg) (:split counters))))))
     "outcomes" outcomes
     "evidence_coverage" (->> (get manifest "action_decisions")
                              (filter #(= node-id (get % "node_id")))
                              (keep #(get-in % ["quote" "evidence_coverage"]))
                              last)}))

(defn- timeout? [exception]
  (some #(or (instance? java.util.concurrent.TimeoutException %)
             (instance? java.net.SocketTimeoutException %)
             (instance? java.net.http.HttpTimeoutException %))
        (take-while some? (iterate ex-cause exception))))

(defn- ask-settling-budget!
  "Call `ask` once and settle the tier's retry budget from its answers through
  the adapter.  Returns [answers adapted].  A failed call still stops the node:
  the exception goes on, carrying the fallback record for the ledger."
  [cfg request ask]
  (let [adapt #(retry-budget/adapt
                (merge {:request request
                        :fixed (:retries-per-tier cfg)
                        :confidence-threshold (:low-confidence-threshold cfg)}
                       %))
        answers (try
                  (ask)
                  (catch Exception e
                    (let [rejection (if (timeout? e) "call-timed-out" "call-failed")]
                      (throw (ex-info (ex-message e)
                                      (assoc (ex-data e) ::retry-budget-record
                                             (:record (adapt {:rejection rejection})))
                                      e)))))]
    [answers (adapt {:response (retry-budget/live-answer->response
                                (get answers "retry_budget"))})]))

(defn- ladder-action-cap
  "The global node_action cap.  An explicit :max-node-actions option stands;
  with a fixed :retries-per-tier the default cap grows to cover every node
  walking every tier it may reach (each retry plus the resolving ask)."
  [cfg0 options node-count ladder]
  (let [base (:max-node-actions cfg0)
        retries (:retries-per-tier cfg0)]
    (if (or (contains? options :max-node-actions) (nil? retries))
      base
      (max base (* (max 1 node-count)
                   (min (model-ladder/tier-count ladder) (inc (:max-escalations cfg0)))
                   (inc retries))))))

;; ---------------------------------------------------------------------------
;; exhaustion ladder
;; ---------------------------------------------------------------------------

(def ^:private ledger-reasons
  "Ledger text for the gate decisions that stop, defer or escalate a node."
  {:low-confidence "low-confidence judgment"
   :repeated-low-confidence "repeated low-confidence judgments"
   :retry-budget-exhausted "retry budget exhausted"})

(defn- seed-tier-state
  "Rebuild a node's ladder position from its prior ledger entries, so failure
  rounds (continuation/propose re-entering the gate) keep counting against
  the same tier and budget."
  [prior]
  (let [tier (reduce max 0 (keep #(get % "tier") prior))
        at-tier (filter #(= tier (or (get % "tier") 0)) prior)]
    {:tier tier
     :retries (count (filter #(and (get % "retry") (not= "unresolved" (get % "status"))) at-tier))
     :budget (some #(get % "retry_budget")
                   (reverse (remove #(= "escalated" (get % "status")) at-tier)))}))

(defn- tier-cfg
  "Gate config for `tier` and retry `retries`: the rewriter, assessor and
  split proposer move to one seeded pick from the ladder's tier.  At tier 0 an
  operator-pinned role keeps its explicit model.  The pick is attached as
  :model-pick for the ledger."
  [cfg ladder tier node-id retries]
  (if-let [model-pick (model-ladder/pick ladder {:salt (:seed-salt cfg) :node-id node-id
                                                 :tier tier :retries retries})]
    (let [pinned (if (zero? tier) (:pinned-roles cfg) #{})
          role-model (fn [role] (if (contains? pinned role) (get cfg role) (get model-pick "chosen")))]
      (assoc cfg
             :rephrase-model (role-model :rephrase-model)
             :assess-model (role-model :assess-model)
             :split-model (role-model :split-model)
             :confirm-model (role-model :confirm-model)
             :model-pick model-pick))
    cfg))

(defn escalations-used
  "How many ledger entries moved `node-id` to a different exec_model."
  [ledger node-id]
  (transduce (comp (filter #(and (= node-id (get % "node"))
                                 (= "escalated" (get % "status"))
                                 (not= (get % "escalated_from") (get % "escalated_to"))))
                   (map (constantly 1)))
             +
             0
             ledger))

(defn- remember-price!
  "Keep, under the manifest's \"left_model_prices\", the price an escalation from
  `decision` to `to` is about to drop."
  [system store decision to]
  (let [model (get decision "exec_model")
        usd (judgment/estimated-usd decision)]
    (when (and model usd (not= to model))
      (store/update! system store (fn [manifest]
                             (update-in manifest ["left_model_prices" model] (fnil min usd) usd))))))

(defn- left-models
  "Models `node-id` was escalated away from.  They are never returned to."
  [ledger node-id]
  (into #{}
        (comp (filter #(and (= node-id (get % "node"))
                            (= "escalated" (get % "status"))
                            (not= (get % "escalated_from") (get % "escalated_to"))))
              (map #(get % "escalated_from")))
        ledger))

(defn- escalated-decision
  "Routing decision after an escalation to `to`.  A changed model drops the old
  model's price, which would otherwise be recorded as the new model's."
  [decision to]
  (cond-> (dissoc decision "assessment")
    (not= to (get decision "exec_model"))
    (assoc "exec_model" to
           "cost_estimate" {"status" "unavailable" "usd" nil "reason" "model escalated"})))

(defn- escalate-or-stop!
  "Apply the retry step that follows a retry.  :escalate moves the node one step
  up the ladder: rewriter goes to the next tier and exec_model to its head,
  unless that could lower the node (see model-ladder/escalation-model); revision counters and
  retries reset, the stale assessment is dropped, and the budget is re-asked
  on the next round.  :stop leaves the node unresolved for an exhausted budget;
  :keep-result lets the original `result` stand."
  [{:keys [system store draft state counters* node-tiers ladder]} node-id entry
   {:keys [action reason next-tier]} result]
  (let [{:keys [tier retries budget]} (get @node-tiers node-id)]
    (case action
      :escalate
      (let [decision (get-in @draft [:routing "decisions" node-id])
            from (or (get decision "exec_model")
                     (model-ladder/tier-head ladder tier))
            to (model-ladder/escalation-model
                ladder next-tier from
                (left-models (store/brief-decisions (store/load-manifest system store)) node-id))]
        (remember-price! system store decision to)
        (swap! draft update-in [:routing "decisions" node-id] escalated-decision to)
        (swap! node-tiers assoc node-id {:tier next-tier :retries 0 :budget nil})
        (swap! counters* assoc :brief 0 :split 0 :low 0)
        (record-decision! system store state
                          (-> entry
                              (dissoc "retry")
                              (assoc "action" "escalate" "status" "escalated"
                                     "tier" next-tier "retries_used" retries
                                     "previous_retry_budget" budget "retry_budget" nil
                                     "escalated_from" from "escalated_to" to
                                     "reason" (get ledger-reasons reason (:reason result)))))
        {:status :continue})
      :stop
      (let [reason (str (ledger-reasons reason) " at tier " tier)]
        (record-decision! system store state (-> entry (dissoc "retry")
                                          (assoc "status" "unresolved" "reason" reason
                                                 "retries_used" retries)))
        {:status :unresolved :reason reason})
      :keep-result result)))

(defn- retry!
  "Run one bounded rephrase or split retry. A resumed exhausted budget must
  escalate or stop before another rewrite or proposal is issued."
  [{:keys [store system cfg draft state counters* node-tiers ladder] :as context}
   node entry kind feedback]
  (with-gate-lock cfg
    (let [node-id (get node "id")
          next-step #(gate-decision/retry-step
                      {:status % :tier-state (get @node-tiers node-id)
                       :ladder-size (model-ladder/tier-count ladder)
                       :thresholds (select-keys cfg gate-decision/threshold-keys)})
          entry (assoc entry "retry" true)
          step (next-step nil)]
      (if (not= :attempt (:action step))
        (escalate-or-stop! context node-id entry step nil)
        (let [{:keys [status] :as result}
              (case kind
                :refine (refine-brief! system store cfg draft counters* state entry node
                                       feedback (:failure-evidence cfg))
                :split (split-node! store system cfg draft state counters* entry node))]
          (when (= :continue status)
            (swap! node-tiers update-in [node-id :retries] inc))
          ;; the rewrite's own ledger entry already carries the adapter record
          (escalate-or-stop! context node-id (dissoc entry retry-budget/record-key)
                             (next-step status) result))))))

;; ---------------------------------------------------------------------------
;; one round: gather facts, ask, decide, apply, record
;; ---------------------------------------------------------------------------

(defn- ask-round!
  "Spend one ask on the node: make its assessment current, put node_action,
  brief_readiness and the optional retry_budget in one call, and let the first
  ask at a tier fix that tier's retry budget (3-5, fallback 3).  `:adapted` is
  the retry-budget adapter's result when it ran."
  [{:keys [store system cfg draft state counters* node-tiers]} node figure]
  (let [node-id (get node "id")
        unbudgeted? #(nil? (:budget (get @node-tiers node-id)))]
    (when (>= (:asks @state) (:max-node-actions cfg))
      (throw (ex-info "gate iteration limit exhausted" {})))
    (swap! state update :asks inc)
    (ensure-assessment! store cfg draft node-id)
    (let [assessment (get-in @draft [:routing "decisions" node-id "assessment"])
          ask #(ask-node-action! system cfg (or (get node "brief") "") node figure
                                 (:iteration @counters*))
          [answers adapted]
          (if (and (:retry-budget-adapter cfg) (unbudgeted?))
            (ask-settling-budget!
             cfg
             (retry-budget/build-request
              (retry-budget-facts (store/load-manifest system store) cfg node
                                  (:asks @state) @counters*))
             ask)
            [(ask) nil])]
      (when (unbudgeted?)
        (swap! node-tiers assoc-in [node-id :budget]
               (if adapted (:choice adapted) (parse-retry-budget cfg answers))))
      {:answers answers :assessment assessment :adapted adapted})))

(defn- decide-with-judge
  "[decision confirmation]: decide, asking the confirm judge only when the
  decision calls for it."
  [cfg node facts]
  (let [decision (gate-decision/decide facts)]
    (if (= :ask-for-confirmation (:action decision))
      (let [choice (get-in facts [:answers "node_action" "choice"])
            confirmation (confirm-low-confidence cfg node choice)]
        [(gate-decision/decide (assoc facts :confirmation confirmation)) confirmation])
      [decision nil])))

(defn- round-entry
  "The ledger entry for one judged round, before its outcome is known."
  [entry-base cfg {:keys [tier retries budget]} {:keys [answers assessment adapted]}
   decision confirmation]
  (let [{:strs [choice confidence rationale]} (get answers "node_action")]
    (cond-> (assoc entry-base
                   "action" choice
                   "confidence" confidence
                   "rationale" rationale
                   "readiness" {"choice" (get-in answers ["brief_readiness" "choice"])
                                "confidence" (get-in answers ["brief_readiness" "confidence"])}
                   "probability_success" (get-in assessment ["probability_success" "value"])
                   "threshold_passed" (:threshold-passed? decision)
                   "rewrite_model" (or (get assessment "model") (:assess-model cfg))
                   "tier" tier
                   "retry_budget" budget
                   "retries_used" retries)
      adapted (assoc retry-budget/record-key (:record adapted))
      (:low-confidence? decision) (assoc "low_confidence" true)
      confirmation (assoc "confirmation" confirmation))))

(defn- apply-decision!
  "Carry out a gate decision and record it.  Returns the round's result."
  [{:keys [system store state draft counters*] :as context} node entry
   {:keys [action reason feedback]}]
  (let [deferral? (contains? #{:defer :stop} action)]
    (swap! counters* update :low (if deferral? inc (constantly 0)))
    (case action
      :route-cheap (route-cheap! system store state draft entry (get node "id"))
      (:refine :split) (retry! context node entry action feedback)
      :defer (do (record-decision! system store state (assoc entry "status" "deferred"
                                                      "reason" (ledger-reasons reason)))
                 {:status :continue})
      :stop (let [reason (ledger-reasons reason)]
              (record-decision! system store state (assoc entry "status" "unresolved" "reason" reason))
              {:status :unresolved :reason reason}))))

(defn- gate-round!
  "One round for one node: ask, decide, apply, record."
  [{:keys [cfg counters* node-tiers] :as context} node figure entry-base]
  (let [{:keys [answers assessment] :as round} (ask-round! context node figure)
        [decision confirmation]
        (decide-with-judge cfg node
                           {:answers answers
                            :probability (get-in assessment ["probability_success" "value"])
                            :basis (get-in assessment ["probability_success" "basis"])
                            :counters (select-keys @counters* [:brief :low])
                            :thresholds (select-keys cfg gate-decision/threshold-keys)})
        entry (round-entry entry-base cfg (get @node-tiers (get node "id")) round
                           decision confirmation)]
    (apply-decision! context node entry decision)))

(defn- fail-round!
  "Record a round that threw as unresolved; no judgment is invented for it."
  [system store state entry-base exception]
  (let [data (ex-data exception)
        reason (ex-message exception)]
    (record-decision! system store state
                      (cond-> (assoc entry-base
                                     "action" (or (get data :gate-action) "node_action")
                                     "status" "unresolved"
                                     "reason" reason)
                        (::reject-split data) (assoc "split_review" (:decision data))
                        (::retry-budget-record data)
                        (assoc retry-budget/record-key (::retry-budget-record data))))
    {:status :unresolved :reason reason}))

(defn- process-node!
  "Gate one node until it is resolved, split, or the limits are exhausted.
  Each round gathers the node's facts, asks, lets `impl-dag.gate-decision`
  name the next action, then applies and records it.  Never invents a
  judgment: backend failures, malformed answers, or repeated low confidence
  stop the node as unresolved."
  [store system cfg0 draft state node-id node-tiers ladder]
  (let [prior (filter #(= node-id (get % "node"))
                      (store/brief-decisions (store/load-manifest system store)))
        _ (when-not (contains? @node-tiers node-id)
            (swap! node-tiers assoc node-id (seed-tier-state prior)))
        seed-tier (:tier (get @node-tiers node-id))
        at-tier (filter #(= seed-tier (or (get % "tier") 0)) prior)
        counters* (atom {:brief (count (filter #(= "refine-brief" (get % "action")) at-tier))
                         :split (count (filter #(= "split-node" (get % "action")) at-tier))
                         :low 0 :iteration 1})]
    (loop []
      (if-let [node (node-of (:dag @draft) node-id)]
        (let [figure (draft-cost/draft-cost (:dag @draft) (:routing @draft))
              {:keys [tier retries]} (get @node-tiers node-id)
              cfg (tier-cfg cfg0 ladder tier node-id retries)
              context {:store store :system system :cfg cfg :draft draft :state state
                       :counters* counters* :node-tiers node-tiers :ladder ladder}
              entry-base (cond-> {"node" node-id
                                  "iteration" (:iteration @counters*)
                                  "draft_cost" (ledger-figure figure)}
                           (:model-pick cfg) (assoc "model_pick" (:model-pick cfg)))
              result (try
                       (gate-round! context node figure entry-base)
                       (catch Exception e
                         (fail-round! system store state entry-base e)))]
          (if (= :continue (:status result))
            (do (swap! counters* update :iteration inc) (recur))
            result))
        ;; replaced by an earlier split; its children are queued separately
        {:status :resolved}))))

;; ---------------------------------------------------------------------------
;; the bounded gate
;; ---------------------------------------------------------------------------

(defn- finish-summary [system store state draft start-time-ms shard-size]
  (let [unresolved (:unresolved @state)
        elapsed-ms (- (System/currentTimeMillis) start-time-ms)]
    (cond-> {"status" (if (empty? unresolved) "gated" "unresolved")
     "resolved" (vec (:resolved @state))
     "unresolved" (vec unresolved)
     "decisions" (:decisions @state)
     "asks" (:asks @state)
     "draft_cost" (ledger-figure (draft-cost/draft-cost (:dag @draft) (:routing @draft)))
     "draft_dag" (:dag @draft)
     "draft_routing" (:routing @draft)
     "draft_review" (:review @draft)
     "active_revision" (revisions/active-id (store/load-manifest system store))}
      ;; parallelism metrics only for the opt-in shard path; the default serial
      ;; summary is unchanged
      (> shard-size 1) (assoc :parallelism
                              {:concurrent-batches (:batches @state 0)
                               :ms-elapsed elapsed-ms
                               :nodes-processed (:decisions @state)}))))

(defn- build-ladder
  "The model ladder for `routing`, with the prices `manifest` kept for models
  that escalations left.  `pinned` is the operator's rewriter or nil."
  [system routing manifest cfg options pinned]
  (model-ladder/build system routing
                      {:pinned pinned
                       :price-band (:price-band cfg)
                       :revisor (:revisor-model options)
                       :left-prices (get manifest "left_model_prices")}))

(defn- stronger-model-may-help?
  "False for a provider or infrastructure failure."
  [manifest event]
  (let [kind (failure-classification/recorded-kind manifest event)]
    (not (:infrastructure? (failure-classification/classify
                            (assoc event "error_kind" kind))))))

(defn escalate-failed-node!
  "Move the failed node of `event` one price band up, for a node whose brief the
  gate accepted.  Records the ledger entry and returns the new routing, or nil
  when :max-escalations is spent, no higher band exists, or the failure is one
  a stronger model cannot fix."
  [store system options dag routing event]
  (let [cfg (config system options)
        node-id (get event "node_id")
        from (get-in routing ["decisions" node-id "exec_model"])
        manifest (store/load-manifest system store)
        ledger (store/brief-decisions manifest)]
    (when (and (node-of dag node-id)
               (< (escalations-used ledger node-id) (:max-escalations cfg))
               (stronger-model-may-help? manifest event))
      ;; No explicit model: a pinned rewriter is not part of the exec ladder.
      (when-let [to (model-ladder/next-above
                     (build-ladder system routing manifest cfg options nil)
                     from
                     (left-models ledger node-id))]
        (remember-price! system store (get-in routing ["decisions" node-id]) to)
        (store/record-brief-decision!
         system store {"node" node-id
                "action" "escalate"
                "status" "escalated"
                "source" "node-failure"
                "failure_key" (get event "failure_key")
                "escalated_from" from
                "escalated_to" to
                "reason" "node failed with an accepted brief"})
        (update-in routing ["decisions" node-id] escalated-decision to)))))

(defn run-gate!
  "Run the bounded breaking gate over a DRAFT `dag` + `routing` for the
  Feature run behind `store`.  Returns the JSON-friendly summary map; every
  decision is recorded in the manifest's additive \"brief_decisions\" ledger.
  Fails closed: with no usable decision backend every node is reported
  unresolved and nothing is proposed, refined, or activated."
  [store system dag routing options]
  (let [cfg0 (config system options)
        backend (:backend cfg0)
        manifest0 (store/load-manifest system store)
        adapter (backends/backend-adapter system backend)
        all-node-ids (mapv #(get % "id") (get dag "nodes"))
        node-ids (if (seq (:node-ids options))
                   (vec (filter (set (:node-ids options)) all-node-ids))
                   all-node-ids)
        draft (atom {:dag dag :routing routing})
        ;; Each ladder tier is a price band of router-served routing models;
        ;; an operator --split-model pins tier 0 as a one-model band.
        ladder (build-ladder system routing manifest0 cfg0 options (:split-model options))
        explicit? (fn [v] (and (string? v) (not (str/blank? v))))
        rephrase-model (let [explicit (:rephrase-model cfg0)]
                         (if (explicit? explicit)
                           explicit
                           (or (model-ladder/cheapest ladder) (resolve-rephrase-model cfg0 system routing))))
        assess-model (let [explicit (:assess-model cfg0)]
                       (if (explicit? explicit)
                         explicit
                         rephrase-model))
        cfg0 (assoc cfg0 :max-node-actions
                    (ladder-action-cap cfg0 options (count node-ids) ladder))
        cfg (assoc (auto-split/with-run-limits cfg0 manifest0)
                   :split-model (or (model-ladder/cheapest ladder) (:split-model cfg0))
                   :rephrase-model rephrase-model
                   :assess-model assess-model
                   :confirm-model (let [explicit (:confirm-model cfg0)]
                                    (if (explicit? explicit) explicit rephrase-model))
                   :pinned-roles (cond-> #{}
                                   (explicit? (:rephrase-model cfg0)) (conj :rephrase-model)
                                   (explicit? (:assess-model cfg0)) (conj :assess-model)
                                   (explicit? (:confirm-model cfg0)) (conj :confirm-model)
                                   (explicit? (:split-model options)) (conj :split-model))
                   :seed-salt (or (get manifest0 "feature_id") "")
                   :max-node-actions (max 0 (- (:max-node-actions cfg0)
                                               (count (store/brief-decisions manifest0)))))
        node-tiers (atom {})
        state (atom {:queue (into clojure.lang.PersistentQueue/EMPTY node-ids)
                     :resolved []
                     :unresolved []
                     :decisions 0
                     :asks 0
                     :batches 0})
        start-time (System/currentTimeMillis)
        shard-size (max 1 (long (or (:shard-size cfg0) 1)))
        ;; Serializes the shared-draft mutation sections (split/refine/
        ;; escalation rewrites) so a shard's backend asks run in parallel
        ;; while every draft rewrite and manifest activation stays ordered.
        cfg (assoc cfg :gate-lock (Object.))]
    (if (nil? adapter)
      (do (swap! state assoc :unresolved
                 (mapv (fn [node-id]
                         {"node" node-id
                          "reason" (ex-message (backends/unavailable-error backend))})
                       node-ids))
          (finish-summary system store state draft start-time shard-size))
      (loop []
        (let [queue (seq (:queue @state))]
          (if (empty? queue)
            (finish-summary system store state draft start-time shard-size)
            ;; budget before launch: the shard costs at least one ask per node
            ;; it launches, so the whole shard must fit the remaining cap;
            ;; past it every queued node is exhausted, in queue order,
            ;; without being asked.
            (let [remaining (- (:max-node-actions cfg) (:asks @state))
                  fit (max 0 (min shard-size (count queue) remaining))]
              (if (zero? fit)
                (do (swap! state (fn [st]
                                   (-> st
                                       (update :unresolved into (map #(hash-map "node" % "reason"
                                                                                "gate iteration limit exhausted")
                                                                     ;; serial: master's historical (reversed) order
                                                                     (if (= 1 shard-size) (reverse queue) queue)))
                                       (assoc :queue clojure.lang.PersistentQueue/EMPTY))))
                    (recur))
                (let [shard-ids (vec (take fit queue))
                      run-node (fn [id]
                                 (if (nil? (node-of (:dag @draft) id))
                                   {:node id :status :skip}
                                   (assoc (process-node! store system cfg draft state id node-tiers ladder)
                                          :node id)))
                      results (if (= 1 (count shard-ids))
                                ;; serial path: inline, no thread pool
                                [(run-node (first shard-ids))]
                                (let [pool (java.util.concurrent.Executors/newFixedThreadPool
                                            (count shard-ids))]
                                  (try
                                    (let [futures (mapv (fn [id]
                                                          (.submit pool
                                                                   ^java.util.concurrent.Callable
                                                                   (fn [] (run-node id))))
                                                        shard-ids)]
                                      (mapv #(.get ^java.util.concurrent.Future %) futures))
                                    (finally (.shutdown pool)))))]
                  ;; fold results sequentially in queue order so output is
                  ;; deterministic regardless of completion order.
                  (doseq [{:keys [node status reason children]} results]
                    (case status
                      :skip nil
                      :resolved (swap! state update :resolved conj node)
                      :split (do (swap! state update :resolved conj node)
                                 (swap! state update :queue into children))
                      (swap! state update :unresolved
                             conj {"node" node "reason" (or reason "unresolved")})))
                  ;; consume exactly the shard's owned ids from the queue head;
                  ;; children enqueued by the fold sit behind them and stay.
                  (swap! state (fn [st]
                                 (-> st
                                     (assoc :queue (into clojure.lang.PersistentQueue/EMPTY
                                                         (drop (count shard-ids) (:queue st))))
                                     (update :batches inc))))
                  (recur))))))))))

(defn run-gate-parallel!
  "Run the breaking gate with parallel node processing using shard-size
  (default 4).  Returns the same summary structure as run-gate! with
  parallelism metrics."
  [store system dag routing options]
  (run-gate! store system dag routing
             (assoc options :shard-size (or (:shard-size options) 4))))
