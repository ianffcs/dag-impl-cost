(ns impl-dag.action-decision
  "Pure core of the adaptive action decision.

  Data in, selection and explicit effect data out. Nothing here reads a store,
  clock, uuid source, filesystem or manager: the runner shell interprets the
  returned effects, supplies ids/timestamps as arguments, and performs the
  manager call and the manifest append. Recorded inputs replay identically."
  (:require [impl-dag.probabilistic-cost :as probabilistic-cost]))

(def ^:const max-manager-actions 8)

(defn evidence-rows
  "Normalize persisted `action_decisions` into selector evidence: only rows with
  `executed_at` and a passed/failed `verification` count."
  [decisions]
  (vec (keep (fn [decision]
               (when (and (get decision "executed_at")
                          (#{"passed" "failed"} (get decision "verification")))
                 {:action (keyword (get decision "action"))
                  :scope (get decision "scope")
                  :failure-type (keyword (get decision "failure_type"))
                  :verification (keyword (get decision "verification"))
                  :cost-usd (get decision "observed_cost_usd")}))
             decisions)))

(defn candidate-rows
  "Selector candidates: policy entry for each action merged with its context.
  A redispatch price comes only from `prepare`'s :action-costs, never from the
  policy entry."
  [policy scope failure-type actions]
  (mapv (fn [action]
          (merge (dissoc (get-in policy [:actions action] {}) :redispatch-cost-usd)
                 {:scope (or scope "unknown")
                  :failure-type failure-type
                  :action action :eligible? true}))
        actions))

(defn- manager-effect
  [{:keys [revision node-id failure-type candidates decisions attempt-count max-attempts]}]
  {:effect :manager/recommend :role "manager"
   :request {:revision-id revision :node-id node-id
             :failure-type (name failure-type)
             :candidates (mapv name candidates)}
   :authorize {:revision-id revision :max-actions max-manager-actions
               :action-count (count (filter #(get % "manager_action") decisions))
               :allowed-kinds (set (map name candidates)) :allowed-nodes #{node-id}
               :attempt-count attempt-count :max-attempts max-attempts}})

(defn prepare
  "Select the deterministic cost action and describe the effects needed next.

  `input` keys: :policy (non-nil), :scope, :failure-type, :candidates (action
  keywords), :revision, :node-id, :failure-key, :decisions (persisted
  `action_decisions`), :evidence (caller-supplied rows, kept first),
  :manager? (a manager callback exists), :manager-route, :attempt-count and
  :max-attempts (passed to manager authorization verbatim), and optional
  :action-costs (action -> cost keys merged into that candidate's row; the
  :repair entry is `{:redispatch-cost-usd :redispatched}`).

  Returns {:model-selection :selection-inputs :effects :state}; :effects holds
  at most one {:effect :manager/recommend ...} request. :selection-inputs holds
  the exact {:evidence :candidates :policy} behind :model-selection, so the
  caller can freeze a quote from them."
  [{:keys [policy scope failure-type candidates decisions evidence manager? action-costs]
    :as input}]
  (let [candidates (vec candidates)
        evidence (into (vec evidence) (evidence-rows decisions))
        rows (into [] (map #(merge % (get action-costs (:action %))))
                   (candidate-rows policy scope failure-type candidates))]
    {:model-selection (probabilistic-cost/select-action-with-coverage evidence rows policy)
     :selection-inputs {:evidence evidence :candidates rows :policy policy}
     :effects (if (and manager? (seq candidates))
                [(manager-effect (assoc input :candidates candidates
                                        :decisions (or decisions [])))]
                [])
     :state (cond-> {:revision (:revision input) :node-id (:node-id input)
                     :scope (or scope "unknown") :failure-type failure-type
                     :failure-key (:failure-key input) :manager-route (:manager-route input)
                     :evidence evidence}
              (:repair action-costs) (assoc :repair-price (:repair action-costs)))}))

(def ^:private conflict-data
  {:error :manager-conflicts-with-cost-policy
   :message "manager action conflicts with deterministic cost policy"})

(defn conflict
  "Nil, or conflict data when an authorized manager action's kind differs from
  the deterministic cost selection (a :stop selection always conflicts)."
  [{:keys [model-selection]} manager-action]
  (when (and manager-action
             (not= (:kind manager-action) (name (:action model-selection))))
    conflict-data))

(defn settle
  "Build the decision entry and the explicit manifest-append effect.

  `outcome` supplies :manager-action (nil or the authorized action map),
  :decision-id and :recorded-at (strings minted by the caller), and optionally
  :quote, a JSON-friendly quote document stored under `quote`. On conflict
  returns {:conflict ... :effects []} with no entry."
  [{:keys [model-selection state] :as prepared}
   {:keys [manager-action decision-id recorded-at] quoted :quote}]
  (if-let [c (conflict prepared manager-action)]
    {:conflict c :effects []}
    (let [selected (cond-> (probabilistic-cost/without-coverage model-selection)
                     manager-action (assoc :action (keyword (:kind manager-action))))
          document (cond-> (probabilistic-cost/decision-document selected)
                     manager-action (assoc "manager_action" (:kind manager-action)
                                           "manager_role" "manager"
                                           "manager_route" (:manager-route state)))
          entry (cond-> (assoc document
                               "revision_id" (:revision state) "node_id" (:node-id state)
                               "scope" (:scope state)
                               "failure_type" (name (:failure-type state))
                               "decision_id" decision-id "recorded_at" recorded-at)
                  (:failure-key state) (assoc "failure_key" (:failure-key state))
                  (:repair-price state)
                  (assoc "repair_estimate"
                         {"redispatch_cost_usd" (:redispatch-cost-usd (:repair-price state))
                          "redispatched" (:redispatched (:repair-price state))})
                  quoted (assoc "quote" quoted))]
      {:selected (assoc selected :decision-id decision-id)
       :entry entry
       :effects [{:effect :manifest/append :key "action_decisions" :value entry}]
       :conflict nil})))

(defn replay
  "Deterministically re-run a recorded decision:
  {:input <prepare input> :manager-action :decision-id :recorded-at :quote}.
  :quote is absent for decisions recorded without one.
  Returns {:prepared-effects :conflict :settled}; :settled is nil on conflict."
  [{:keys [input manager-action decision-id recorded-at] quoted :quote}]
  (let [prepared (prepare input)
        c (conflict prepared manager-action)]
    {:prepared-effects (:effects prepared)
     :conflict c
     :settled (when-not c
                (settle prepared {:manager-action manager-action
                                  :decision-id decision-id :recorded-at recorded-at
                                  :quote quoted}))}))
