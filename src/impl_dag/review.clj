(ns impl-dag.review
  "Human review UI and durable draft handling for adaptive DAG revisions."
  (:require [clojure.data.json :as json]
            [clojure.java.io :as jio]
            [clojure.string :as str]
            [charm.message :as msg]
            [charm.program :as program]
            [impl-dag.balanced-routing :as balanced]
            [impl-dag.catalog :as catalog]
            [impl-dag.cost :as cost]
            [impl-dag.document :as document]
            [impl-dag.contract-versions :as versions]
            [impl-dag.errors :as errors]
            [impl-dag.feature :as feature]
            [impl-dag.judgment :as judgment]
            [impl-dag.manifest-attempts :as manifest-attempts]
            [impl-dag.multiverse :as multiverse]
            [impl-dag.multiverse-ui :as multiverse-ui]
            [impl-dag.prompts :as prompts]
            [impl-dag.report :as report]
            [impl-dag.revisions :as revisions]
            [impl-dag.roles :as roles]
            [impl-dag.routing-decisions :as routing-decisions]
            [impl-dag.run-store :as run-store]
            [impl-dag.runtime-control :as runtime-control]
            [impl-dag.stage :as stage]
            [impl-dag.validate :as validate]
            [observability.io :as io]))

(defn- fail [s] (errors/throw-error s))

(defn- read-json [system path]
  (let [raw (io/read-file (:fs system) path)]
    (when-not raw (fail (str "review input does not exist: " path)))
    (try (json/read-str (str/trim raw) :extra-data-fn json/on-extra-throw)
         (catch Exception e (fail (str "invalid JSON in " path ": " (ex-message e)))))))

(defn review-model
  "Build a deterministic, read-only DAG Multiverse and selected node details."
  ([dag routing selected] (review-model dag routing selected {}))
  ([dag routing selected {:keys [model-stats manifest evaluation-models controls collapsed alternatives node-measurements stale-nodes cost-projection]}]
   (let [[validated nodes] (document/validate-dag-document dag)
         top (multiverse/topology validated)
         ids (:ordered top)
         selected (if (some #{selected} ids) selected (first ids))
         node (get nodes selected)
         routes (if (map? routing) routing {})]
     {:dag validated :source-dag dag :dag-nodes nodes :routing routes :digest (revisions/digest dag routing)
      :ids ids :selected selected :node node :height 24 :width 180 :node-offset 0 :detail-offset 0
      :multiverse-topology top
      :multiverse (multiverse/view validated routes {:model-stats model-stats :controls controls :alternatives alternatives
                                                               :statuses (multiverse/node-statuses manifest)
                                                               :node-measurements node-measurements})
      :controls (merge multiverse/default-controls controls) :control-focus 0
      :collapsed (set collapsed) :view-tab :graph :graph-mode :acc :zoom 1.0
      :model-stats model-stats :manifest manifest :evaluation-models evaluation-models
      :alternatives alternatives :stale-nodes (set stale-nodes)
      :cost-projection (vec cost-projection)})))

(defn- safe-role-routes [system]
  (into {}
        (for [[role binding] (get-in system [:role-config :roles])
              :let [provider (get-in system [:role-config :providers (:provider binding)])]]
          [(name role) (select-keys (roles/route-summary-document role binding provider)
                                    ["provider" "model" "adapter"])])))

(defn- planning-config [routing node-id override]
  (let [decision (get-in routing ["decisions" node-id])]
    {:planner-model (or (judgment/plan-model decision) override)
     :cost-estimate (judgment/cost-estimate decision)}))

(defn- selected-model [model node-id]
  (let [next (review-model (or (:source-dag model) (:dag model)) (:routing model) node-id
                           (select-keys model [:model-stats :manifest :evaluation-models :controls :collapsed
                                               :cost-projection]))]
    (merge next
           (select-keys model [:pending-repair :planner-model-override :repair-changes
                               :view-tab :graph-mode :zoom :control-focus :help?
                               :candidates :stale-nodes :alternatives])
           (planning-config (:routing model) (:selected next) (:planner-model-override model)))))

(def ^:private picker-fields [:exec_model :plan_model :evaluation])

(defn- apply-model-choice [state]
  (let [model (:model state)
        field (nth picker-fields (:picker-field model 0))
        candidates (vec (:candidates model))
        candidate (get candidates (:picker-index model 0))
        selected (:selected model)
        verification-model (get-in model [:routing "verification_model"])]
    (cond
      (not candidate)
      (assoc state :message "No live policy-eligible model is available")

      ;; Executor/verifier independence: the independent verification model
      ;; must differ from every execution and plan model.
      (and (contains? #{:exec_model :plan_model} field)
           (= candidate verification-model))
      [(assoc state :message (str (name field) " cannot route " candidate
                                  ": it is the independent verification model")) nil]

      (= field :evaluation)
      [(assoc state :model (assoc-in model [:evaluation-models selected] candidate)
              :message (str "Evaluation model for " selected ": " candidate)) nil]

      :else
      (let [key (name field)
            previous (get-in model [:routing "decisions" selected key])
            routed (assoc-in model [:routing "decisions" selected key] candidate)
            refreshed (selected-model routed selected)
            refreshed (assoc refreshed :stale-nodes
                             (if (= previous candidate)
                               (disj (set (:stale-nodes model)) selected)
                               (conj (set (:stale-nodes model)) selected)))]
        [(assoc state :model refreshed :message
                (str (name field) " for " selected ": " candidate
                     (when-not (= previous candidate) "; re-evaluation required"))) nil]))))

(defn- add-alternative [state]
  (let [model (:model state)
        selected (:selected model)
        existing (set (concat (:ids model) (map #(get % "id") (:alternatives model))))
        index (inc (count (:alternatives model)))
        id (first (drop-while existing (map #(str selected "-alt-" %) (range index 1000))))
        node (assoc (get-in model [:dag-nodes selected]) "id" id)
        alternative {"id" id "parent" selected "node" node
                     "decision" (get-in model [:routing "decisions" selected])
                     "status" "draft"}]
    [(assoc state :model (update model :alternatives (fnil conj []) alternative)
            :message (str "Draft alternative " id " created; it cannot execute until selected and reviewed")) nil]))

(defn- repair-changes [before after]
  (let [by-id #(into {} (map (juxt (fn [node] (get node "id")) identity)) (get % "nodes"))
        old (by-id before)
        new (by-id after)]
    (for [id (sort (into (set (keys old)) (keys new)))
          :when (not= (get old id) (get new id))]
      (str (cond (not (contains? old id)) "added"
                 (not (contains? new id)) "removed"
                 :else "changed") " " id))))

(defn watch-model
  "Pure, read-only model of a run owned by another process, built from its
  manifest alone: the active revision's DAG and routing, run status, and the
  split ledger (each entry tagged with the revision that replaced its parent).
  Returns nil when the manifest has no active revision yet."
  ([manifest selected] (watch-model manifest selected {}))
  ([manifest selected {:keys [prices premium-model] :as cost-inputs}]
  (when-let [[bundle _] (revisions/checked-active manifest)]
    (let [revisions (get manifest "revisions")
          splits (mapv (fn [entry]
                         (assoc entry "revision"
                                (some #(when (= (get entry "revision_parent") (get % "parent"))
                                         (get % "id"))
                                      revisions)))
                       (get manifest "splits"))]
      (assoc (review-model (get bundle "dag") (get bundle "routing") selected
                           {:manifest manifest
                            :cost-projection (manifest-attempts/projection manifest (or prices {}) premium-model)})
             :cost-inputs cost-inputs
             :watch? true :run-id (or (get manifest "run_id") (get manifest "feature_id") "unknown")
             :runtime-control (runtime-control/snapshot manifest)
             :revision-id (get bundle "id") :splits splits
             :status :review)))))

(defn- carry-watch-view [fresh old]
  (merge fresh (select-keys old [:collapsed :view-tab :graph-mode :zoom :help?
                                 :node-offset :detail-offset :role-routes])))

(defn watch-refresh
  "Re-read the manifest through `read-manifest` (a no-arg fn) and rebuild the
  watch model, keeping the viewer's own navigation state.  A missing or
  unreadable manifest keeps the previous model."
  [model read-manifest]
  (let [manifest (try (read-manifest) (catch Exception _ nil))
        fresh (when manifest (watch-model manifest (:selected model) (:cost-inputs model)))]
    (if fresh
      (carry-watch-view fresh model)
      (assoc model :message "watch: waiting for run state; control status may be stale"))))

(defn- watch-poll-command []
  (program/cmd (fn [] (Thread/sleep 1000) {:type :watch-tick})))

(defn render-review
  "Render the selected DAG Multiverse node and its review state as plain text."
  [model]
  (multiverse-ui/render model))

(defn- render-tui
  "Terminal render (palette colours) for the interactive charm program."
  [model]
  (multiverse-ui/render-terminal model))

(defn- poll-pass-command []
  (program/cmd (fn [] (Thread/sleep 250) {:type :pass-poll})))

(defn- apply-review-action
  "Dispatch a review-mode action from the keymap table."
  [state binding]
  (let [model (:model state)]
    (case (:action binding)
      :pick-model
      (if (seq (:candidates model))
        [(assoc state :status :model-picker :model (assoc model :picker-field 0 :picker-index 0)) nil]
        [(assoc state :message "No live policy-eligible models available") nil])
      :replan [(assoc state :status :confirm-replan) nil]
      :reevaluate [(assoc state :status :confirm-reevaluate) nil]
      :add-alternative (add-alternative state)
      :forward [(assoc state :status :confirm-forward) nil]
      :backward [(assoc state :status :confirm-backward) nil]
      :approve (if (seq (:stale-nodes model))
                 [(assoc state :message (str "Re-evaluation required: "
                                             (str/join ", " (sort (:stale-nodes model))))) nil]
                 [(assoc state :status :approve) program/quit-cmd])
      :reject [(assoc state :status :reject) program/quit-cmd])))

(defn update-review
  "Charm update function; navigation is pure and paid/run actions are explicit states."
  [state event]
  (let [status (:status state)
        model (:model state)
        binding (multiverse-ui/match-binding event)]
    (cond
      (and binding (= :quit (:action binding))) [state program/quit-cmd]

      ;; Watch mode is strictly read-only: only navigation and the timer work.
      (:watch? model)
      (cond
        (= :watch-tick (:type event))
        [(update state :model watch-refresh (:watch-read state)) (watch-poll-command)]
        (and binding (not (:watch? binding)))
        [(assoc state :message "watch (read-only): controls belong to the OMH session; approving and paid actions are disabled") nil]
        :else (if-let [next-model (multiverse-ui/update-ui model event)]
                [(assoc state :model next-model) nil]
                [state nil]))

      (= :pass-poll (:type event))
      (let [future (get-in state [:model :pass-future])
            done? (or (nil? future) (future-done? future))
            pass-id (get-in state [:model :pass-id])
            pass (get-in state [:model :manifest "passes" pass-id])
            terminal (get pass "state")]
        (if done?
          [(assoc state :status :review
                  :message (str "Pass " pass-id " " (or terminal "completed")
                                (when (get pass "error") (str ": " (get pass "error"))))) nil]
          [(assoc state :message (str "Pass " pass-id " is running")) (poll-pass-command)]))
      (= status :pass-running) [state nil]

      (= status :model-picker)
      (cond
        (msg/key-match? event :escape) [(assoc state :status :review) nil]
        (or (msg/key-match? event :left) (msg/key-match? event :right) (msg/key-match? event :tab))
        [(update-in state [:model :picker-field] #(mod (inc (or % 0)) (count picker-fields))) nil]
        (or (msg/key-match? event :up) (msg/key-match? event "k"))
        [(update-in state [:model :picker-index] #(max 0 (dec (or % 0)))) nil]
        (or (msg/key-match? event :down) (msg/key-match? event "j"))
        [(update-in state [:model :picker-index] #(min (dec (count (:candidates model))) (inc (or % 0)))) nil]
        (or (msg/key-match? event :enter) (msg/key-match? event "c")) (apply-model-choice state)
        :else [state nil])

      (and (= status :plan-proposal) (msg/key-match? event "c")) [(assoc state :status :accept-plan) program/quit-cmd]
      (and (= status :plan-proposal) (msg/key-match? event "d")) [(assoc state :status :discard-plan) program/quit-cmd]
      (= status :plan-proposal) [state nil]
      (and (= status :evaluation-proposal) (msg/key-match? event "c")) [(assoc state :status :accept-evaluation) program/quit-cmd]
      (and (= status :evaluation-proposal) (msg/key-match? event "d")) [(assoc state :status :discard-evaluation) program/quit-cmd]
      (= status :evaluation-proposal) [state nil]

      (and (= status :confirm-replan) (msg/key-match? event "c")) [(assoc state :status :replan) program/quit-cmd]
      (and (= status :confirm-reevaluate) (msg/key-match? event "c")) [(assoc state :status :reevaluate) program/quit-cmd]
      (and (= status :confirm-forward) (msg/key-match? event "c")) [(assoc state :status :forward) program/quit-cmd]
      (and (= status :confirm-backward) (msg/key-match? event "c")) [(assoc state :status :backward) program/quit-cmd]
      (contains? #{:confirm-replan :confirm-reevaluate :confirm-forward :confirm-backward} status)
      (if (msg/key-match? event :escape) [(assoc state :status :review) nil] [state nil])

      (and binding (contains? (:contexts binding) :review))
      (apply-review-action state binding)
      :else (if-let [next-model (multiverse-ui/update-ui model event)]
              [(assoc state :model next-model :status :review :message nil) nil]
              [state nil]))))

(defn- source-bundle [system arg-map manifest]
  (let [active (revisions/checked-active manifest)
        pending (get manifest "pending_repair")
        repair? (and pending (get arg-map "--pending-repair"))
        proposal (when repair? (get pending "proposal"))
        saved-path (str (get arg-map "--out-dir") "/.adaptive/review-draft.json")
        saved (when (and repair? (io/exists? (:fs system) saved-path))
                (read-json system saved-path))
        resumable (when (and saved (= (get pending "id") (get saved "pending_repair_id"))) saved)
        dag-path (get arg-map "--dag")
        routing-path (get arg-map "--routing")
        supplied (when dag-path (read-json system dag-path))
        draft (or resumable
                  (when (and (map? supplied) (map? (get supplied "dag"))
                             (not routing-path)) supplied))
        dag (cond draft (get draft "dag")
                  dag-path supplied
                  proposal (get proposal "dag")
                  :else (get-in active [0 "dag"]))
        routing (cond routing-path (read-json system routing-path)
                      draft (get draft "routing")
                      proposal (get proposal "routing")
                      :else (get-in active [0 "routing"]))
        parent (cond draft (get draft "parent") repair? (get pending "expected_parent")
                     :else (revisions/active-id manifest))]
    (when-not (and dag routing)
      (fail "review requires --dag and --routing or an active reviewed revision"))
    (when (and draft (not= (get draft "digest") (revisions/digest dag routing)))
      (fail "review draft digest does not match its DAG and routing"))
    {:manifest manifest :out-dir (get arg-map "--out-dir") :dag dag :routing routing :draft draft
     :evaluation-models (get draft "evaluation_models")
     :controls (get draft "controls") :collapsed (get draft "collapsed")
     :alternatives (get draft "alternatives")
     :stale-nodes (set (get draft "stale_nodes"))
     :parent parent :selected-node (when draft (get draft "selected_node"))
     :pending (when repair? pending) :base-dag (get-in active [0 "dag"])}))

(defn- read-only-manifest [system out-dir]
  (let [root (io/canonical-path (:fs system) out-dir)
        path (str root "/.adaptive/manifest.json")]
    (when-let [raw (io/read-file (:fs system) path)]
      (try (json/read-str (str/trim raw) :extra-data-fn json/on-extra-throw)
           (catch Exception exc (fail (str "invalid adaptive manifest: " (ex-message exc))))))))

(defn- live-candidates [system routing]
  (try
    (let [models (catalog/selectable (:fetch system) (:env system))]
      (if (= "fast" (get routing "profile"))
        models
        ;; Cost-first review used to hardcode DeepInfra as the only possible
        ;; execution provider.  The balanced policy keeps the full configured
        ;; inventory eligible; IMPL_DAG_PROVIDER_POLICY=deepinfra retains the
        ;; explicit restrictive policy for callers that require it.
        (balanced/policy-eligible-models models
                                         (cost/system-pricing-table system)
                                         (balanced/provider-policy (:env system)))))
    (catch Exception _ [])))

(defn- cost-inputs
  "Pricing table and premium model for the Cost tab projection. The premium
  model comes from IMPL_DAG_PREMIUM_MODEL, else routing's premium_model; with
  neither, repricing is reported unpriced instead of guessed."
  [system routing]
  {:prices (cost/system-pricing-table system)
   :premium-model (or (not-empty (get (:env system) "IMPL_DAG_PREMIUM_MODEL"))
                      (get routing "premium_model"))})

(defn- source-cost-projection [system source]
  (when-let [manifest (:manifest source)]
    (let [{:keys [prices premium-model]} (cost-inputs system (:routing source))]
      (manifest-attempts/projection manifest prices premium-model))))

(defn- model-from-source [system source selected]
  (let [measurements (try
                       (get (report/render-report (:fs system) (:out-dir source)
                                                  (get-in source [:routing "profile"] "cost")
                                                  :env (:env system) :clock (:clock system))
                            "node_measurements")
                       (catch Exception _ {}))]
    (selected-model
     (review-model (:dag source) (:routing source) selected
                   {:model-stats (routing-decisions/historical-model-stats (:fs system) (:env system))
                    :manifest (:manifest source)
                    :evaluation-models (:evaluation-models source)
                    :controls (:controls source) :collapsed (:collapsed source)
                    :alternatives (:alternatives source) :node-measurements measurements
                    :stale-nodes (:stale-nodes source)
                    :cost-projection (source-cost-projection system source)})
     selected)))

(defn- print-review! [system arg-map]
  (let [out-dir (get arg-map "--out-dir")
        manifest (read-only-manifest system out-dir)
        pending (get manifest "pending_repair")
        repair? (get arg-map "--pending-repair")
        _ (when (and repair? (not pending))
            (fail "--pending-repair requested but no pending repair exists"))
        _ (when (and repair? (or (get arg-map "--dag") (get arg-map "--routing")))
            (fail "--pending-repair cannot be combined with --dag or --routing"))
        source (source-bundle system arg-map manifest)
        {:keys [dag base-dag]} source
        model (assoc (model-from-source system source (get arg-map "--node"))
                     :height (+ 10000 (count (get dag "nodes"))))
        draft-path (str (io/canonical-path (:fs system) out-dir) "/.adaptive/review-draft.json")]
    (println (render-review (assoc model :role-routes (safe-role-routes system)
                                        :pending-repair (when repair? pending)
                                        :repair-changes (when repair? (repair-changes base-dag dag)))))
    (println (str "Draft path: " draft-path))
    0))

(defn- semantic-review [system arg-map pending digest]
  (if-let [supplied (get arg-map "--review")]
    (versions/check! :review (read-json system supplied))
    (let [default-path (str (get arg-map "--out-dir") "/dag-review.json")
          fallback (when (io/exists? (:fs system) default-path)
                     (versions/check! :review (read-json system default-path)))
          embedded (get-in pending ["proposal" "review"])]
      (some #(when (and (= digest (get % "digest")) (= "accept" (get % "decision"))) %)
            [fallback embedded]))))

(defn- record-node-approvals
  "Additively record the per-node approval map for the content being
  approved: node-id -> {\"digest\" (per-node content digest over the node's
  brief plus its route decision) \"decision\" \"confidence\" \"rationale\"},
  copied from the accepted review.  Every existing review key — the
  whole-document digest binding included — is preserved."
  [review dag routing]
  (assoc review "node_approvals"
         (into {}
               (for [node (get dag "nodes")
                     :let [id (get node "id")]]
                 [id {"digest" (revisions/node-content-digest node (get-in routing ["decisions" id]))
                      "decision" (get review "decision")
                      "confidence" (get review "confidence")
                      "rationale" (get review "rationale")}]))))

(defn- activate-draft! [system arg-map store {:keys [dag routing parent pending]}]
  (let [review (semantic-review system arg-map pending (revisions/digest dag routing))
        _ (when-not review
            (fail "approval requires a matching accepted review at OUT_DIR/dag-review.json or --review"))
        review (record-node-approvals review dag routing)
        bundle (revisions/build-bundle dag routing review parent)
        activated (if pending
                    (revisions/activate! system store bundle parent "backward"
                                         (get pending "reservation_id")
                                         (get pending "action_decision_id")
                                         {:resolve-pending-repair-id (get pending "id")})
                    (revisions/activate! system store bundle parent))]
    ;; Record the per-node approvals alongside the whole-document digest
    ;; binding in the run's approval document, so later refinements can carry
    ;; the still-matching nodes instead of voiding the whole review.
    (feature/write-json system (str (get arg-map "--out-dir") "/dag-review.json")
                 (versions/emit :review review))
    activated))

(defn- ranked-input-line
  "The ranked-candidates prompt line for planner and re-evaluation inputs:
  live candidates with balanced scores and factor breakdowns, best first.
  Falls back to ranking the flat candidate list when the source carries no
  ranking (direct invocation in tests)."
  [system source]
  (let [ranked (or (:ranked source)
                   (routing-decisions/ranked-details (:fs system) (:env system)
                                                     (:candidates source)
                                                     (get-in source [:routing "verification_model"]) system))]
    (str "\nRanked candidates with factor breakdowns: "
         (json/write-str (routing-decisions/ranked-payload ranked)))))

(defn- run-replan! [system arg-map store source node-id]
  (let [node (some #(when (= node-id (get % "id")) %) (get-in source [:dag "nodes"]))
        decision (get-in source [:routing "decisions" node-id])
        model (:planner-model (planning-config (:routing source) node-id
                                               (get arg-map "--planner-model")))]
    (when-not node (fail (str "cannot replan unknown node " node-id)))
    (when-not (and (string? model) (not (str/blank? model)))
      (fail (str "node " node-id " has no planner model; pass --planner-model")))
    (let [dir (str (:root store) "/replans/" (java.util.UUID/randomUUID))
          _ (.mkdirs (jio/file dir))
          plan-path (str dir "/plan.md")
          common (prompts/node-common (str "review-" (subs (revisions/digest (:dag source) (:routing source)) 0 12))
                                      (get (:dag source) "task" "")
                                      "Planning only. Future dependency outputs are not available yet."
                                      node-id (get node "brief" "") (get node "writes" []) [])
          feedback (get arg-map "--feedback")
          prompt (str (prompts/node-plan-prompt common plan-path)
                      "\nExplicitly confirmed planner model: " model ".\n"
                      "Estimated cost information: " (json/write-str (or (judgment/cost-estimate decision) {})) ".\n"
                      (ranked-input-line system source)
                      "\n"
                      (when (and (string? feedback) (not (str/blank? feedback)))
                        (str "Reviewer feedback: " feedback "\n")))]
      (stage/run-stage (stage/system-agent system) prompt model
                       (str dir "/plan.json") (str dir "/plan.log") (str dir "/planning-done.md")
                       {:result-path (str dir "/plan-result.md")})
      (let [plan (slurp plan-path)
            _ (when (str/blank? plan) (fail "planner returned an empty plan"))
            dag (update (:dag source) "nodes"
                        (fn [nodes] (mapv #(if (= node-id (get % "id"))
                                              (assoc % "implementation_plan" plan) %) nodes)))]
        (assoc source :dag dag :selected-node node-id
               :plan-before (get node "implementation_plan") :plan-after plan)))))

(defn- valid-evaluation! [system source node-id decision]
  (let [routing (assoc-in (:routing source) ["decisions" node-id] decision)
        nodes (keys (second (document/validate-dag-document (:dag source))))
        parsed (judgment/parse-routing routing nodes)]
    (validate/require-models (:fetch system) (:models parsed))
    (let [energy (get decision "energy_estimate")]
      (doseq [field ["probability_success" "subtree_probability_success" "subtree_probability_verified"]]
        (let [raw (get-in decision ["assessment" field])]
          (when (some? raw)
            (when-not (judgment/valid-probability? raw)
              (fail (str field " needs a value from 0 to 1 and a basis"))))))
      (when (and (= "estimated" (get energy "status"))
                 (not (and (number? (get energy "kwh")) (not (neg? (get energy "kwh")))
                           (not (str/blank? (str (get energy "basis" "")))))))
        (fail "estimated energy needs non-negative kwh and a basis")))
    routing))

(defn- run-reevaluation! [system arg-map store source node-id]
  (let [node (get (second (document/validate-dag-document (:dag source))) node-id)
        decision (get-in source [:routing "decisions" node-id])
        model (or (get-in source [:evaluation-models node-id])
                  (get arg-map "--planner-model") (judgment/plan-model decision) (judgment/exec-model decision))]
    (when-not (and node model (not (str/blank? model)))
      (fail (str "node " node-id " has no re-evaluation model; choose one with M")))
    (let [dir (str (:root store) "/reevaluations/" (java.util.UUID/randomUUID))
          _ (.mkdirs (jio/file dir))
          decision-path (str dir "/decision.json")
          common (prompts/node-common (str "review-" (subs (revisions/digest (:dag source) (:routing source)) 0 12))
                                      (get (:dag source) "task" "")
                                      "Evaluation only. Future dependency outputs are not available yet."
                                      node-id (get node "brief" "") (get node "writes" []) [])
          prompt (str (prompts/node-reevaluation-prompt common decision-path)
                      "\nCurrent decision: " (json/write-str decision)
                      "\nExplicitly confirmed evaluation model: " model
                      "\nLive policy-eligible candidates: " (json/write-str (vec (:candidates source)))
                      (ranked-input-line system source))
          _ (stage/run-stage (stage/system-agent system) prompt model
                             (str dir "/evaluation.json") (str dir "/evaluation.log")
                             (str dir "/evaluation-done.md") {:result-path (str dir "/evaluation-result.md")})
          proposed (try (json/read-str (slurp decision-path) :extra-data-fn json/on-extra-throw)
                        (catch Exception exc (fail (str "invalid re-evaluation JSON: " (ex-message exc)))))
          routing (valid-evaluation! system source node-id proposed)]
      (assoc source :routing routing :selected-node node-id
             :evaluation-before decision :evaluation-after proposed))))

(defn- run-program!
  "One charm program for interactive review and read-only watch: shared
  update loop, view assembly and colour handling.  `refresh` re-reads the
  model on :pass-poll events; `view-extra` (:pending-repair) is merged into
  the viewed model.  Returns the final state."
  [state refresh view-extra]
  (let [latest (atom state)
        watch? (get-in state [:model :watch?])
        poll (if watch? (watch-poll-command) (poll-pass-command))
        init (if (or watch? (= :pass-running (:status state))) [state poll] state)]
    (program/run {:init init
                  :update (fn [s event]
                            (let [s (if (and refresh (= :pass-poll (:type event)))
                                      (update s :model refresh)
                                      s)
                                  [next cmd] (update-review s event)]
                              (reset! latest next)
                              [next cmd]))
                  :view #(render-tui (assoc (:model %)
                                            :role-routes (get-in state [:model :role-routes])
                                            :status (:status %)
                                            :message (:message %)
                                            :pending-repair (:pending-repair view-extra)))
                  :mouse :cell})
    @latest))

(defn- yolo-activate! [system store source pending]
  (let [bundle (revisions/authorize-yolo (:dag source) (:routing source) (:parent source))]
    (if pending
      (revisions/activate! system store bundle (:parent source) "backward"
                           (get pending "reservation_id") (get pending "action_decision_id")
                           {:yolo? true :resolve-pending-repair-id (get pending "id")})
      (revisions/activate! system store bundle (:parent source) "forward" nil nil {:yolo? true}))))

(defn- refresh-review-model [system source model]
  (let [manifest (read-only-manifest system (get source :out-dir))
        fresh (model-from-source system (assoc source :manifest manifest) (:selected model))]
    (merge fresh
           (select-keys model [:collapsed :controls :control-focus :view-tab :graph-mode :zoom :help?
                               :alternatives :evaluation-models :candidates :pass-future :pass-id
                               :pending-repair :planner-model-override :draft-path :review-status]))))

(defn- proposal-outcome [system pending current result selected candidate proposal-status accept-status label]
  (if (instance? Exception candidate)
    {:source current :state (assoc result :status :review
                                   :message (str label ": " (ex-message candidate)))}
    (let [proposal-model (assoc (model-from-source system candidate selected)
                                :evaluation-before (:evaluation-before candidate)
                                :evaluation-after (:evaluation-after candidate)
                                :plan-before (:plan-before candidate)
                                :plan-after (:plan-after candidate)
                                :pending-repair pending)
          proposal (run-program! {:model proposal-model :status proposal-status} nil
                                 {:pending-repair pending})]
      (if (= accept-status (:status proposal))
        (let [next-model (selected-model (model-from-source system candidate selected) selected)
              next-model (update next-model :stale-nodes disj selected)]
          {:source candidate :state {:model next-model :status :review}})
        {:source current :state (assoc result :status :review
                                       :message (str label "; current draft retained."))}))))

(defn- watch-state
  "Initial state for watch mode, or a failure when the run has no active revision."
  [system out-dir arg-map]
  (let [read-manifest #(read-only-manifest system out-dir)
        manifest (read-manifest)
        model (or (watch-model manifest (get arg-map "--node")
                               (cost-inputs system (get-in (revisions/checked-active manifest) [0 "routing"])))
                  (fail "watch requires a run with an active revision"))]
    {:model (assoc model :role-routes (safe-role-routes system))
     :status :review :watch-read read-manifest}))

(defn- watch! [system arg-map]
  (let [out-dir (get arg-map "--out-dir")
        state (watch-state system out-dir arg-map)]
    (when-not (System/console)
      (fail "watch needs a TTY; use --print for plain output"))
    (run-program! state nil {})
    0))

(defn command
  "Review entrypoint; returns an exit code. `start-pass!` starts a confirmed
  pass: (start-pass! system arg-map source direction)."
  [system arg-map start-pass!]
  (when (and (get arg-map "--print") (get arg-map "--yolo"))
    (fail "--print and --yolo cannot be combined"))
  (when (and (get arg-map "--watch") (or (get arg-map "--yolo") (get arg-map "--pending-repair")))
    (fail "--watch is read-only and cannot be combined with --yolo or --pending-repair"))
  (cond
    (get arg-map "--watch") (watch! system arg-map)
    (get arg-map "--print")
    (print-review! system arg-map)
    :else
    (let [out-dir (get arg-map "--out-dir")
          read-manifest (read-only-manifest system out-dir)
          pending (get read-manifest "pending_repair")
          _ (when (and (get arg-map "--pending-repair") (not pending))
              (fail "--pending-repair requested but no pending repair exists"))
          _ (when (and (get arg-map "--pending-repair")
                       (or (get arg-map "--dag") (get arg-map "--routing")))
              (fail "--pending-repair cannot be combined with --dag or --routing"))
          store (run-store/run-store system out-dir)
        source (source-bundle system arg-map (run-store/load-manifest system store))
        selected (or (get arg-map "--node") (:selected-node source)
                     (get-in pending ["event" "node_id"]))
        candidates (live-candidates system (:routing source))
        ranked (routing-decisions/ranked-details (:fs system) (:env system)
                                                 candidates (get-in source [:routing "verification_model"]) system)
        source (assoc source :candidates candidates :ranked ranked)
        model (selected-model
               (assoc (model-from-source system source selected)
                      :candidates candidates
                      :alternatives (:alternatives source)
                      :planner-model-override (get arg-map "--planner-model")
                      :pending-repair pending
                      :repair-changes (when pending (repair-changes (:base-dag source) (:dag source))))
               selected)
        draft-path (str (:root store) "/review-draft.json")
        pending (:pending source)
        state {:model (assoc model :role-routes (safe-role-routes system)
                             :pending-repair pending
                             :planner-model-override (get arg-map "--planner-model"))
               :status (if pending :repair-pending :review)}
        save-draft! (fn [source selected model]
                      (feature/write-json system draft-path
                                   {"schema_version" 1 "dag" (:dag source) "routing" (:routing source)
                                    "digest" (revisions/digest (:dag source) (:routing source))
                                    "parent" (:parent source) "selected_node" selected
                                    "evaluation_models" (:evaluation-models model)
                                    "controls" (:controls model) "collapsed" (vec (sort (:collapsed model)))
                                    "alternatives" (:alternatives model)
                                    "stale_nodes" (vec (sort (:stale-nodes model)))
                                    "graph_mode" (:graph-mode model) "view_tab" (:view-tab model)
                                    "zoom" (:zoom model)
                                    "pending_repair_id" (some-> pending (get "id"))}))]
    (cond
      (get arg-map "--yolo")
      (do (run-store/with-run-owner system out-dir
            #(yolo-activate! system store source pending))
          0)

      (not (System/console))
      (fail "interactive review needs a TTY; use --print for plain output")

      :else
      (loop [source source state state]
        (let [digest (revisions/digest (:dag source) (:routing source))
              review (try (semantic-review system arg-map pending digest) (catch Exception _ nil))
              result (run-program! (update state :model assoc
                                             :draft-path draft-path
                                             :review-status (if (and (= digest (get review "digest"))
                                                                     (= "accept" (get review "decision")))
                                                              "accepted" "waiting for matching review"))
                                     #(refresh-review-model system source %)
                                     {:pending-repair pending})
              result-model (:model result)
              selected (:selected result-model)
              current (assoc source
                             :dag (or (:source-dag result-model) (:dag result-model))
                             :routing (:routing result-model) :selected-node selected
                             :evaluation-models (:evaluation-models result-model)
                             :controls (:controls result-model) :collapsed (:collapsed result-model)
                             :alternatives (:alternatives result-model))
              _ (save-draft! current selected result-model)]
          (case (:status result)
            :replan (let [{next-source :source next-state :state}
                          (proposal-outcome system pending current result selected
                                            (try (run-replan! system arg-map store current selected)
                                                 (catch Exception exc exc))
                                            :plan-proposal :accept-plan "Replan failed or was discarded")]
                      (recur next-source next-state))
            :reevaluate (let [{next-source :source next-state :state}
                              (proposal-outcome system pending current result selected
                                                (try (run-reevaluation! system arg-map store current selected)
                                                     (catch Exception exc exc))
                                                :evaluation-proposal :accept-evaluation
                                                "Re-evaluation failed or was discarded")]
                          (recur next-source next-state))
            :forward (let [launched (try (start-pass! system arg-map current "forward")
                                         (catch Exception exc exc))]
                       (if (instance? Exception launched)
                         (recur current (assoc result :status :review :message (ex-message launched)))
                         (recur current {:model (assoc result-model :pass-future (:future launched)
                                                       :pass-id (get-in launched [:record "id"])
                                                       :manifest (read-only-manifest system out-dir))
                                         :status :pass-running})))
            :backward (let [launched (try (start-pass! system arg-map current "backward")
                                          (catch Exception exc exc))]
                        (if (instance? Exception launched)
                          (recur current (assoc result :status :review :message (ex-message launched)))
                          (recur current {:model (assoc result-model :pass-future (:future launched)
                                                        :pass-id (get-in launched [:record "id"])
                                                        :manifest (read-only-manifest system out-dir))
                                          :status :pass-running})))
            :approve (let [problem (try (run-store/with-run-owner system out-dir
                                          #(activate-draft! system arg-map store (assoc current :pending pending)))
                                        nil (catch Exception exc (ex-message exc)))]
                       (if problem
                         (recur current (assoc result :status :review :message problem))
                         0))
            :reject (do (when pending
                          (run-store/with-run-owner system out-dir
                            #(run-store/reject-pending-repair! system store (get pending "id")
                                                               (get arg-map "--reason" "rejected by reviewer"))))
                        0)
            0)))))))
