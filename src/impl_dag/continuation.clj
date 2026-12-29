(ns impl-dag.continuation
  "Prepare and continue a Feature run's executable revision.

  This module owns the gate-to-revision continuation boundary and the
  failure-to-next-revision transition: backward-round admission, authorization
  and activation through revisions' public, digest-bound API. Dispatch,
  diagnosis and verification remain owned by the runner."
  (:require [impl-dag.action-decision :as action-decision]
            [impl-dag.auto-split :as auto-split]
            [impl-dag.breaking-gate :as breaking-gate]
            [impl-dag.coordination :as coordination]
            [impl-dag.errors :as errors]
            [impl-dag.execution-identity :as execution-identity]
            [impl-dag.failure-classification :as failure-classification]
            [impl-dag.quote :as quote]
            [impl-dag.repair-cost :as repair-cost]
            [impl-dag.revisions :as revisions]
            [impl-dag.run-store :as store]
            [observability.io :as io]))

(declare prepare-gated!)

(defn prepare!
  "Gate `dag` + `routing` before execution, then activate a changed candidate.

  With `:yolo? true`, a changed, fully gated candidate receives a digest-bound
  YOLO authorization and is activated through `revisions/activate!`. Without
  YOLO, an explicit digest-bound review may be supplied as `:review`; absent
  one, changed content is returned unresolved for the caller's review flow.
  An already-active digest is resumed without a duplicate activation.

  Returns a map whose `:status` is `:ready` or `:unresolved`."
  [system run-store dag routing options]
  (let [manifest (store/load-manifest system run-store)
        active (revisions/active-bundle system run-store)
        accepted (get manifest "accepted" {})
        bypass-reason (cond
                        (and active
                             (= (revisions/digest dag routing) (get active "id"))
                             (store/verification-fresh? system run-store manifest
                                                        (get active "id") accepted))
                        :fresh-verification
                        (seq (store/unresolved-attempts manifest)) :unresolved-attempts
                        (get manifest "pending_repair") :pending-repair)]
    (if bypass-reason
      (if active
        {:status :ready
         :dag (get active "dag")
         :routing (get active "routing")
         :revision (get active "id")
         :bundle active
         :bypass-reason bypass-reason}
        {:status :unresolved
         :unresolved [{"reason" (str "cannot continue with " (name bypass-reason)
                                     " before an active revision exists")}]
         :bypass-reason bypass-reason})
      (prepare-gated! system run-store dag routing options))))

(defn- prepare-gated!
  [system run-store dag routing options]
  (let [parent (revisions/active-id (store/load-manifest system run-store))
        summary (breaking-gate/run-gate! run-store system dag routing
                                         (assoc options :activate? false))
        draft-dag (get summary "draft_dag" dag)
        draft-routing (get summary "draft_routing" routing)
        candidate-digest (revisions/digest draft-dag draft-routing)
        active-digest (revisions/active-id (store/load-manifest system run-store))
        gate-result {:dag draft-dag :routing draft-routing :gate summary}]
    (cond
      (not= "gated" (get summary "status"))
      (merge {:status :unresolved :unresolved (get summary "unresolved")} gate-result)

      (= candidate-digest active-digest)
      (merge {:status :ready :revision active-digest :bundle (revisions/active-bundle system run-store)}
             gate-result)

      :else
      (let [bundle (cond
                     (true? (:yolo? options))
                     (revisions/authorize-yolo draft-dag draft-routing parent)

                     (:review options)
                     (revisions/build-bundle draft-dag draft-routing (:review options) parent)

                     (= candidate-digest (get-in summary ["draft_review" "digest"]))
                     (revisions/build-bundle draft-dag draft-routing
                                              (get summary "draft_review") parent)

                     :else nil)]
        (if-not bundle
          (merge {:status :unresolved
                  :unresolved [{"reason" "changed gated draft requires digest-bound review"}]}
                 gate-result)
          (let [revision (revisions/activate! system run-store bundle parent "forward"
                                              nil nil {:yolo? (true? (:yolo? options))})]
            (merge {:status :ready :revision revision :bundle bundle} gate-result)))))))

(defn- gated-fallback [system run-store event proposal cfg]
  (when (and (map? proposal)
             (map? (get proposal "dag"))
             (map? (get proposal "routing")))
    (let [dag (get proposal "dag")
          routing (get proposal "routing")
          evidence (select-keys event ["node_id" "kind" "error" "failure_kind"
                                       "missing_obligation" "exit_code" "test_command"])
          summary (breaking-gate/run-gate!
                   run-store system dag routing
                   (merge cfg {:activate? false :failure-evidence evidence}))]
      (when (= "gated" (get summary "status"))
        {"dag" (get summary "draft_dag" dag)
         "routing" (get summary "draft_routing" routing)
         "parent" (get proposal "parent")
         "review" (get summary "draft_review")
         "proposal_source" "breaking-gate-fallback"}))))

(defn- same-work?
  "Whether the draft would execute and verify exactly what `dag` + `routing` do."
  [dag routing draft-dag draft-routing]
  (and (= (execution-identity/execution-identities dag routing)
          (execution-identity/execution-identities draft-dag draft-routing))
       (= (dissoc dag "nodes") (dissoc draft-dag "nodes"))
       (= (get routing "verification_model") (get draft-routing "verification_model"))))

(defn propose
  "Propose a failure continuation without activating it.

  The breaking gate sees only the failed node and receives its failure
  evidence. When it accepts the brief and leaves that node's execution identity
  unchanged, the node first moves to the next model on the price ladder.
  Otherwise a gated candidate that would do different work is returned as a
  runner proposal. If the gate leaves the work the same, `fallback` is called as the existing
  auto-split proposer, preserving its eligibility and repair-budget policy.
  `fallback` may be an `auto-split/make-proposer` function or nil."
  [system run-store event bundle cfg fallback]
  (let [node-id (get event "node_id")
        verification? (= "verification_rejected" (get event "kind"))
        splittable? (auto-split/splittable-failure? event)
        dag (get bundle "dag")
        routing (get bundle "routing")
        known-node? (some #(= node-id (get % "id")) (get dag "nodes"))]
    (when (or verification? (and splittable? (string? node-id) known-node?))
      (let [evidence (if verification?
                       (select-keys event ["kind" "verdict" "failure_key"])
                       (select-keys event ["node_id" "kind" "error" "failure_kind"
                                           "missing_obligation" "exit_code" "test_command"]))
            summary (breaking-gate/run-gate!
                     run-store system dag routing
                     (cond-> (merge cfg {:activate? false :failure-evidence evidence})
                       (not verification?)
                       (assoc :node-ids [node-id] :failure-node-id node-id)))
            draft-dag (get summary "draft_dag" dag)
            draft-routing (get summary "draft_routing" routing)
            ;; A new assessment alone is not a change worth another run.
            unchanged? (same-work? dag routing draft-dag draft-routing)
            ;; A delay: escalating writes the ledger, so only force it in order.
            escalated (delay
                        (when (and (not verification?)
                                   (= "gated" (get summary "status"))
                                   (= (get (execution-identity/execution-identities dag routing)
                                           node-id)
                                      (get (execution-identity/execution-identities
                                            draft-dag draft-routing)
                                           node-id)))
                          (breaking-gate/escalate-failed-node!
                           run-store system cfg draft-dag draft-routing event)))]
        (cond
          ;; Same work would only re-verify the rejected outputs.
          (and verification? unchanged?)
          nil

          @escalated
          {"dag" draft-dag "routing" @escalated "parent" (get bundle "id")
           "review" (get summary "draft_review") "proposal_source" "model-escalation"}

          (and (= "gated" (get summary "status")) (not unchanged?))
          {"dag" draft-dag "routing" draft-routing "parent" (get bundle "id")
           "review" (get summary "draft_review") "proposal_source" "breaking-gate"}

          (and (not verification?) (= "gated" (get summary "status")) unchanged? fallback)
          (gated-fallback system run-store event
                          (fallback event bundle (store/load-manifest system run-store)) cfg)

          :else nil)))))

(defn make-proposer
  "Build the runner proposer using the breaking gate and optional split fallback."
  [system run-store cfg fallback]
  (fn [event bundle _manifest]
    (propose system run-store event bundle cfg fallback)))

;; ---------------------------------------------------------------------------
;; Continuation and dispatch policy
;;
;; One place decides whether a run may continue after a failure, which
;; proposer answers the runner, which executor is wrapped by the split
;; completion check, and the repair budget.  Callers translate a `:stop`
;; into their own refusal; the runner keeps dispatch.  Admission and the
;; repair-capable guard are applied by `next-revision!` below.

(def ^:private unsafe-executor-message
  (str "--auto-split with --executor-swe requires --swe-mode http: the subagent "
       "lane does not roll back a failed node's writes, so a split could "
       "start from a dirty tree"))

(defn- stop [reason message]
  {:status :stop :reason reason :message message})

(defn authorize
  "Return nil when the requested continuation is authorized, else a
  `{:status :stop :reason kw :message s}` refusal.  Pure: safe to call before
  any run state is prepared.

  Options: `:yolo?`, `:review-repairs?`, `:auto-split?` (split recovery
  requested), `:swe?` (non-isolated worker), `:repair-safe?` (that worker
  rolls back a failed node's writes), or :recovery-capability :attempt-receipt
  for workers whose failed attempts the runner must check individually."
  [{:keys [yolo? review-repairs? auto-split? swe? repair-safe? recovery-capability]}]
  (cond
    (and yolo? review-repairs?)
    (stop :conflicting-authorization "--review-repairs and --yolo cannot be combined")

    (and auto-split? (not yolo?) (not review-repairs?))
    (stop :missing-authorization
          "--auto-split requires --yolo (activate automatically) or --review-repairs (stop for human review)")

    (and (or auto-split? yolo?) swe? (not (true? repair-safe?))
         (not= :attempt-receipt recovery-capability))
    (stop :unsafe-executor unsafe-executor-message)))

(defn- proposal-price
  "`repair-cost/redispatch-cost` of a proposal document against the active
  revision, or nil when its parent is another revision or its content is
  already in history.  Validates the content but activates nothing."
  [manifest proposal]
  (let [active (revisions/active-entry manifest)
        parent (get active "id")]
    (when (or (not (contains? proposal "parent"))
              (= parent (get proposal "parent")))
      (let [candidate (revisions/authorize-yolo (get proposal "dag")
                                                (get proposal "routing") parent)]
        ;; A repeated id would match this revision's failed attempts and drop
        ;; them from the price; activation refuses it anyway.
        (when-not (some #(= (get candidate "id") (get % "id")) (get manifest "revisions"))
          (repair-cost/redispatch-cost manifest active candidate))))))

(defn policy
  "Compose the runner's continuation options.

  Returns `{:status :ok :executor :proposer :repair-available? :repair-cost
  :max-repairs}` or a `:stop` refusal from `authorize`.  `(repair-cost manifest)`
  prices the next queued proposal without consuming it, nil when there is none
  or it cannot be priced.  Queued `:proposals` (paths read once with
  `:read-proposal`) are answered first, then gated recovery (`:yolo?`) with
  the auto-split fallback when `:split-cfg` is present.  The split budget is
  the default repair budget; an explicit `:max-repairs` wins."
  [system run-store {:keys [yolo? split-cfg executor proposals read-proposal
                            continuation-cfg max-repairs] :as opts}]
  (or (authorize (assoc opts :auto-split? (boolean split-cfg)))
      (let [queue (atom (seq (map (fn [path] (delay (read-proposal path))) proposals)))
            auto (when split-cfg (auto-split/make-proposer system run-store split-cfg))
            recover (if yolo?
                      (make-proposer system run-store continuation-cfg auto)
                      auto)]
        {:status :ok
         :executor (cond-> executor
                     split-cfg (auto-split/wrap-executor system run-store split-cfg))
         :proposer (fn [event bundle snapshot]
                     (if-let [queued (first @queue)]
                       (do (swap! queue next)
                           @queued)
                       (when recover (recover event bundle snapshot))))
         :repair-available? (fn [& _] (boolean (or split-cfg (seq @queue))))
         :repair-cost (fn [manifest]
                        (when-let [queued (first @queue)]
                          ;; Unpriceable falls back to the static price;
                          ;; the proposer reports the real error.
                          (try (proposal-price manifest @queued)
                               (catch Exception _ nil))))
         :max-repairs (or max-repairs (if split-cfg (:max-splits split-cfg) 2))})))

;; ---------------------------------------------------------------------------
;; Failure to next revision: admission, authorization and activation.

(defn- decision-quote
  "Quote document of the selection in `prepared`, from its exact inputs."
  [{:keys [model-selection selection-inputs]} extra]
  (let [{:keys [evidence candidates policy]} selection-inputs]
    (quote/quote-document
     (quote/build-quote evidence candidates policy model-selection extra))))

(defn- action-decision! [{:keys [system store opts]} revision node-id failure-type candidates failure-key]
  (when-let [policy (:action-policy opts)]
    (let [manifest (store/load-manifest system store)
          repair-price (when-let [price (and (some #{:repair} candidates)
                                             (:repair-cost opts))]
                         (price manifest))
          prepared (action-decision/prepare
                    (cond-> {:policy policy :scope (:action-scope opts)
                             :failure-type failure-type :candidates candidates
                             :revision revision :node-id node-id :failure-key failure-key
                             :decisions (get manifest "action_decisions" [])
                             :evidence (:action-evidence opts)
                             :manager? (boolean (:manager-recommender opts))
                             :manager-route (:manager-route opts)
                             :attempt-count (count (get manifest "attempts"))
                             :max-attempts (get-in manifest ["adaptive_limits" "max_total_attempts"] 32)}
                      repair-price (assoc :action-costs {:repair repair-price})))
          manager-action
          (when-let [{:keys [request authorize]}
                     (first (filter #(= :manager/recommend (:effect %)) (:effects prepared)))]
            (coordination/authorize-action
             authorize
             (coordination/recommend "manager" (:manager-recommender opts)
                                     (assoc request :manifest manifest))))
          _ (when-let [conflict (action-decision/conflict prepared manager-action)]
              (errors/throw-error (:message conflict)))
          decision-id (str (io/next-uuid (get-in store [:system :uuids])))
          recorded-at (str (io/now (get-in store [:system :clock])))
          settled (action-decision/settle
                   prepared
                   {:manager-action manager-action :decision-id decision-id
                    :recorded-at recorded-at
                    :quote (decision-quote
                            prepared
                            {:created-at recorded-at
                             :price-observation-id (:price-observation-id opts)})})]
      (doseq [{:keys [effect key value]} (:effects settled)]
        (case effect
          :manifest/append (store/update! system store #(update % key (fnil conj []) value))
          (errors/throw-error (str "unknown action decision effect: " effect))))
      (:selected settled))))

(defn- repair-capable?
  "Repair/split requires isolation, an explicit generic safety claim, or a
   per-attempt recovery receipt capability. Receipt capability alone is not proof."
  [opts]
  (boolean (or (:isolated? opts) (true? (:repair-safe? opts))
               (= :attempt-receipt (:executor-recovery-capability opts)))))

(defn- attempt-recovery-eligible? [{:keys [system store opts]} revision node-id]
  (if (= :attempt-receipt (:executor-recovery-capability opts))
    (let [manifest (store/load-manifest system store)
          attempt-id (get-in manifest ["recovery_attempts" revision node-id])]
      (true? (get-in manifest ["attempts" attempt-id "recovery_eligibility" "eligible"])))
    (repair-capable? opts)))

(defn- repair-available? [{:keys [system store opts]} revision node-id]
  (let [manifest (store/load-manifest system store)]
    (and (:proposer opts) (attempt-recovery-eligible? {:system system :store store :opts opts} revision node-id)
       (store/backward-round-available? manifest (:max-repairs opts))
       (try
         (if-let [available (:repair-available? opts)]
           (boolean (available {:revision-id revision :node-id node-id
                                :manifest manifest}))
           true)
         (catch Exception _ false)))))

(defn- repair-budget-exhausted? [{:keys [system store opts]}]
  (not (store/backward-round-available? (store/load-manifest system store) (:max-repairs opts))))

(defn- propose!
  "Admit one backward round for `event` and apply its proposal.  Returns an
  `:activated` or `:awaiting-review` outcome, nil when nothing is proposed."
  [{:keys [system store opts]} event bundle decision-id]
  (let [{:keys [proposer max-repairs review-repairs? yolo?]} opts
        key (get event "failure_key")]
    (when (and proposer (attempt-recovery-eligible? {:system system :store store :opts opts}
                                                     (get bundle "id") (get event "node_id"))
               (string? key) (seq key))
      (let [{:keys [admitted? manifest]} (store/admit-backward-round! system store key max-repairs)]
        (when admitted?
          (let [proposal (proposer event bundle manifest)
                revision (get bundle "id")]
            ;; Persist admission before proposal work; activation binds any
            ;; selected policy decision atomically with the revision change.
            (when proposal
              (when-not (= revision (revisions/active-id (store/load-manifest system store)))
                (errors/throw-error "active revision changed before repair activation"))
              (when (and (contains? proposal "parent")
                         (not= revision (get proposal "parent")))
                (errors/throw-error "repair proposal parent does not match active revision"))
              (when (or review-repairs? yolo?)
                (let [candidate (revisions/authorize-yolo (get proposal "dag")
                                                          (get proposal "routing") revision)]
                  (doseq [key ["id" "digest"]
                          :when (and (contains? proposal key)
                                     (not= (get candidate key) (get proposal key)))]
                    (errors/throw-error "repair proposal digest does not match its content"))))
              (cond
                review-repairs?
                (let [pending {"id" (str (io/next-uuid (get-in store [:system :uuids])))
                               "proposal" proposal "event" event
                               "expected_parent" revision "reservation_id" key
                               "action_decision_id" decision-id}]
                  (store/persist-pending-repair! system store pending)
                  {:status :awaiting-review :pending-repair pending})
                yolo?
                {:status :activated
                 :revision (revisions/activate! system store
                                                (revisions/authorize-yolo (get proposal "dag")
                                                                          (get proposal "routing") revision)
                                                revision "backward" key decision-id {:yolo? true})}
                :else
                {:status :activated
                 :revision (revisions/activate! system store proposal revision "backward" key decision-id)}))))))))

(defn- previously-selected-repair? [system store revision node-id failure-key]
  (some (fn [decision]
          (when (and (= revision (get decision "revision_id"))
                     (= node-id (get decision "node_id"))
                     (= failure-key (get decision "failure_key"))
                     (= "repair" (get decision "action"))
                     (nil? (get decision "executed_at"))
                     (nil? (get decision "verification")))
            (get decision "decision_id")))
        (reverse (get (store/load-manifest system store) "action_decisions" []))))

(defn- propose-adaptively! [{:keys [system store opts] :as context} event bundle]
  (let [revision (get bundle "id")
        node-id (get event "node_id")
        policy (:action-policy opts)]
    (cond
      (nil? policy) (propose! context event bundle nil)
      (previously-selected-repair? system store revision node-id (get event "failure_key"))
      (propose! context event bundle
                (previously-selected-repair? system store revision node-id (get event "failure_key")))
      (repair-available? context revision node-id)
      (let [decision (action-decision! context revision node-id
                                       (if (= "verification_rejected" (get event "kind"))
                                         :verification :implementation)
                                       [:repair] (get event "failure_key"))]
        (when (= :repair (:action decision))
          (propose! context event bundle (:decision-id decision))))
      (or (get (store/load-manifest system store) "directional_stop")
          (repair-budget-exhausted? context))
      (propose! context event bundle nil)
      :else
      (do
        (action-decision! context revision node-id :implementation []
                          (get event "failure_key"))
        nil))))

(defn next-revision!
  "Move the active revision `bundle` past failure `events`: the failure events
  in DAG order, or one verification_rejected event.  `context` is
  `{:system injected-system :store run-store :opts run-options}`.

  Returns `{:status :activated :revision id}`,
  `{:status :awaiting-review :pending-repair persisted-map}`, or
  `{:status :declined}` (no proposer, ineligible worker, duplicate key, spent
  budget, policy stop, or nil proposal).  Events are tried in order until one
  yields an outcome: a declined or rejected repair for one failed node must not
  end the run while another failed node could still be repaired.  Refusals
  (race, parent, digest, paused, activation) throw."
  [context bundle events]
  (or (some #(propose-adaptively! context % bundle) events)
      {:status :declined}))

(defn retry-decision!
  "Record and return the Cost policy decision (`:action`, `:decision-id`) for a
  retryable failure of `node-id`, offering repair only when one is available.
  Nil without an `:action-policy`.  Refusals throw."
  [context revision node-id failure-key]
  (action-decision! context revision node-id :transient
                    (cond-> [:retry]
                      (repair-available? context revision node-id) (conj :repair))
                    failure-key))

(defn- missing-judgment?
  "Whether a node of the active revision last failed because no judgment model
  answered.  A failure the node or the plan has since moved past does not count."
  [manifest]
  (let [active (get manifest "active_revision")]
    (->> (get manifest "attempts")
         (filter (fn [[_ attempt]]
                   (= active (or (get attempt "revision_id") active))))
         (group-by (fn [[id attempt]] (get attempt "node_id" id)))
         vals
         (map (fn [attempts]
                (last (sort-by #(str (get % "started_at")) (map val attempts)))))
         (some #(and (= "failed" (get % "state"))
                     (:judgment-unavailable? (failure-classification/classify %)))))))

(defn stop-reason
  "Classify a runner result into one explicit stop reason, nil when done.
  A stopped run never reads like acceptance."
  [result]
  (let [status (get result "status")]
    (cond
      (= "done" status) nil
      (= "awaiting_repair_review" status) :awaiting-review
      (= "interrupted" status) :cancelled
      (= "stale" status) :stale
      (get result "budget_stop") :budget-exhausted
      (get result "policy_stop") :policy-stop
      (missing-judgment? (get result "manifest")) :missing-judgment
      :else :failed)))
