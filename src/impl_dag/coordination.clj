(ns impl-dag.coordination
  "Policy boundary for coordinating a durable Feature run.

  This namespace proposes work through injected planner and manager callbacks.
  It does not dispatch agents itself: callers validate the returned action and
  use the existing scheduler, run store, revision manager, and outbox."
  (:require [impl-dag.revisions :as revisions]
            [impl-dag.roles :as role-config]))

(def roles
  (set (keys role-config/coordination-role-names)))

(defn role-context
  "Build a secret-free, role-scoped context from existing durable evidence.

  `evidence` accepts :feature, :dag, :routing, :review, :artifacts, and
  :history. History and artifacts should be already loaded from durable
  Feature/run-store records by the system-owning caller.

  Node 3 extension: manager role retains bounded redacted fields
  :revision-id :node-id :failure-type :candidates :election-route."
  [role evidence]
  (when-not (contains? roles role)
    (throw (ex-info (str "unsupported coordination role: " role)
                    {:coordination/error :role})))
  (let [canonical-role (role-config/coordination-role role)
        manifest (or (:manifest evidence) {})
        active (first (revisions/active manifest))
        safe-feature (select-keys (or (:feature evidence) {})
                                  ["id" "run_id" "user_id" "task" "classification"])
        common (cond-> {:role role :feature safe-feature
                        :artifacts (vec (:artifacts evidence))
                        :history (vec (:history evidence))}
                 active (assoc :revision (select-keys active ["id" "digest" "parent" "dag" "routing" "review"])))]
    (case canonical-role
      :planner (merge common (select-keys evidence [:dag :routing :review]))
      :manager (merge common
                       {:attempts (vals (get manifest "attempts" {}))
                        :passes (vals (get manifest "passes" {}))
                        :accepted (get manifest "accepted" {})
                        :limits (get manifest "directional_limits" {})}
                       ;; Node 3: retain bounded redacted fields
                       (select-keys evidence [:revision-id :node-id :failure-type :candidates :election-route]))
      :worker (merge common (select-keys evidence [:node :dependencies]))
      :analyst (merge common {:attempts (vals (get manifest "attempts" {}))
                                :passes (vals (get manifest "passes" {}))})
      :reporter (merge common {:attempts (vals (get manifest "attempts" {}))
                              :passes (vals (get manifest "passes" {}))})
      :independent-verifier (merge common {:accepted (get manifest "accepted" {})
                                :verification (get manifest "verification" {})}))))

(defn recommend
  "Invoke a role's injected recommendation callback with its scoped context.
  Callback output is advisory and must be passed through `authorize-action`."
  [role callback evidence]
  (when-not (ifn? callback)
    (throw (ex-info (str "missing callback for coordination role " role)
                    {:coordination/error :callback :role role})))
  (callback (role-context role evidence)))

(defn authorize-action
  "Validate an advisory manager action against deterministic caller policy.

  `policy` requires :revision-id and :max-actions; optional :allowed-nodes,
  :allowed-kinds and :attempt-count enforce existing bounds. Returns the action
  only after checking its shape, revision binding, permissions, and cap."
  [policy action]
  (let [{expected-revision :revision-id max-actions :max-actions action-count :action-count
         allowed-nodes :allowed-nodes allowed-kinds :allowed-kinds
         attempt-count :attempt-count max-attempts :max-attempts} policy
        {:keys [kind revision-id node-id]} action]
    (when-not (and (map? action) (string? kind) (seq kind)
                   (string? revision-id) (= revision-id expected-revision))
      (throw (ex-info "manager action is malformed or bound to a stale revision"
                      {:coordination/error :stale-or-malformed})))
    (when (and allowed-kinds (not (contains? (set allowed-kinds) kind)))
      (throw (ex-info "manager action kind is not authorized"
                      {:coordination/error :authorization :kind kind})))
    (when (and node-id allowed-nodes (not (contains? (set allowed-nodes) node-id)))
      (throw (ex-info "manager action node is not authorized"
                      {:coordination/error :authorization :node-id node-id})))
    (when-not (and (integer? max-actions) (pos? max-actions)
                   (integer? (or action-count 0)) (< (or action-count 0) max-actions))
      (throw (ex-info "coordination action cap reached"
                      {:coordination/error :action-cap :max-actions max-actions})))
    (when (and max-attempts (>= (or attempt-count 0) max-attempts))
      (throw (ex-info "coordination attempt cap reached"
                      {:coordination/error :attempt-cap :max-attempts max-attempts})))
    action))

(defn activate-proposal!
  "Activate an authorized review bundle through the existing CAS revision API.
  The system is the one the RunStore captured when it was opened."
  [store bundle policy]
  (authorize-action policy {:kind "activate-revision"
                            :revision-id (:revision-id policy)})
  (when-not (= (:revision-id policy) (get bundle "parent"))
    (throw (ex-info "revision proposal parent is stale"
                    {:coordination/error :stale-parent})))
  (revisions/activate! (:system store) store bundle (:revision-id policy) "forward" nil nil
                       (select-keys policy [:yolo? :resolve-pending-repair-id])))

;; ---------------------------------------------------------------------------
;; Node 4: merger-dependency-handoff extensions
;; ---------------------------------------------------------------------------

(defn dependency-handoff-with-advisory-evidence
  "Extend handoff with advisory evidence for dependency reconciliation.

  Provides advisory layer without replacement worker. Intercepts no merger
  consumer and adds bounded advisory dependency-evidence reconciliation at
  accepted-dependency handoff BEFORE dependent runner dispatch."
  [_store node-id evidence coordinator-context]
  ;; Validate evidence is well-formed
  (when (and (map? evidence)
             (contains? evidence :revision-id)
             (contains? evidence :node-id))
    ;; Return advisory context with bounded evidence
    {:status :advisory
     :node-id node-id
     :evidence (select-keys evidence [:revision-id :node-id :attempt-id :artifact-id
                                      :fingerprint :elected-capability
                                      :adapter-invocation])
     :coordinator-context coordinator-context}))
