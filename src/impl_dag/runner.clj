(ns impl-dag.runner
  "Execute a reviewed adaptive revision under the durable coordinator lock."
  (:refer-clojure :exclude [run!])
  (:require [clojure.data.json :as json]
            [clojure.walk :as walk]
            [impl-dag.adaptive-facts :as facts]
            [impl-dag.continuation :as continuation]
            [impl-dag.errors :as errors]
            [impl-dag.executor :as executor]
            [impl-dag.failure-classification :as failure-classification]
            [impl-dag.feature :as feature]
            [impl-dag.judgment :as judgment]
            [impl-dag.observability :as obs]

            [impl-dag.redispatch-plan :as redispatch-plan]
            [impl-dag.revisions :as revisions]
            [impl-dag.run-lifecycle :as run-lifecycle]
            [impl-dag.run-store :as store]
            [impl-dag.verified-cost :as verified-cost]
            [impl-dag.runtime-control :as runtime-control]
            [impl-dag.scheduler :as scheduler]
            [impl-dag.settings :as settings]
            [impl-dag.speculation :as speculation]
            [observability.events :as events]
            [observability.io :as io]))

(defn retryable-error
  "Mark a transient worker failure as eligible for retry when isolated."
  ([message] (retryable-error message nil))
  ([message metrics] (ex-info message {:retryable true :metrics metrics})))

(defn- nodes [bundle]
  (get-in bundle ["dag" "nodes"]))

(defn diagnose
  "Identify a failed node, its affected descendants, and their dependency edges."
  [bundle failed-node]
  (let [nodes (nodes bundle)]
    (when-not (some #(= failed-node (get % "id")) nodes)
      (errors/throw-error (str "unknown failed node: " failed-node)))
    (let [affected
          (loop [affected #{failed-node}]
            (let [more (into affected
                             (keep (fn [node]
                                     (when (some affected (get node "deps"))
                                       (get node "id"))))
                             nodes)]
              (if (= affected more) more (recur more))))
          affected-nodes (filter #(affected (get % "id")) nodes)]
      {"causes" [failed-node]
       "affected" (mapv #(get % "id") affected-nodes)
       "edges" (vec (for [node affected-nodes
                          dep (get node "deps")
                          :when (affected dep)]
                      [dep (get node "id")]))})))

(defn- attempt-ids [records]
  (into {} (map (fn [[node record]] [node (get record "attempt_id")])) records))

(defn- record-for [store attempt]
  (let [{:strs [id model artifacts artifact_hashes]} attempt
        directory (store/attempt-dir store id)]
    {"attempt_id" id "model" model
     "artifact_hashes" artifact_hashes
     "artifacts" (into {} (map (fn [[label path]] [label (str directory "/" path)])) artifacts)}))

(defn- active-dispatch
  "Accepted records and seeded failures for the active revision, from one
  Redispatch plan over artifact-validated attempts."
  [system store manifest bundle]
  (let [attempts (store/accepted-attempts system store (get bundle "id") manifest)
        {:keys [carried seeded-failed]} (redispatch-plan/active-plan manifest bundle attempts)]
    {:accepted (into {} (map (fn [[id _]] [id (record-for store (get attempts id))])) carried)
     :seeded-failed seeded-failed}))

(defn- accepted-records [system store manifest bundle]
  (:accepted (active-dispatch system store manifest bundle)))

(defn- publish-attempt-facts! [{:keys [system store opts]} id]
  (when (:outbox-dir opts)
    (obs/telemetry-isolated
      (facts/reconcile! system opts
                        (-> (store/load-manifest system store)
                            (update "attempts" select-keys [id])
                            (dissoc "diagnoses"))))))

(defn- begin! [{:keys [store opts] :as context} node revision inputs model stage
              & [action-decision-id]]
  (loop []
    (runtime-control/await-runnable! (:system context) store)
    (let [admission-guard
          (fn [manifest]
            (runtime-control/guard-admission! manifest)
            (let [accepted (get manifest "accepted")]
              (when (and (= "verify" stage) (not= accepted (get inputs "accepted")))
                (errors/throw-error "verification inputs are no longer current"))
              (doseq [[dep id] (or (get inputs "dependencies") (get inputs "accepted"))]
                (when-not (= id (get accepted dep))
                  (errors/throw-error (str "dependency " dep " is no longer the accepted attempt")))
                (store/validate-artifacts (:system context) store (get-in manifest ["attempts" id]) true))))
          attempt (try
                    (store/begin-attempt! (:system context) store node revision inputs model
                                          {:stage stage :max-total-attempts (:max-total-attempts opts)
                                           :admission-guard admission-guard
                                           :action-decision-id action-decision-id})
                    (catch clojure.lang.ExceptionInfo error
                      (if (:runtime-control/paused (ex-data error))
                        ::paused
                        (throw error))))]
      (if (= ::paused attempt)
        (recur)
        (do
          (publish-attempt-facts! context (get attempt "id"))
          attempt)))))

(defn- fail-attempt! [{:keys [store] :as context} id error]
  (let [current (get-in (store/load-manifest (:system context) store) ["attempts" id])
        attempt-receipt? (= :attempt-receipt (get-in context [:opts :executor-recovery-capability]))
        receipt (when attempt-receipt?
                  (or (:recovery-eligibility (ex-data error))
                      {"eligible" false "reason" "missing-safe-attempt-receipt"}))]
    (when (= "running" (get current "state"))
      (store/finish-attempt! (:system context) store id
                             (if (instance? InterruptedException error) "interrupted" "failed")
                             {:error (ex-message error) :metrics (:metrics (ex-data error))}))
    (when receipt
      (store/update! (:system context) store
                     (fn [manifest]
                       (-> manifest
                           (assoc-in ["attempts" id "recovery_eligibility"]
                                     (select-keys receipt ["eligible" "reason"]))
                           (assoc-in ["recovery_attempts" (get current "revision_id")
                                      (get current "node_id")] id)))))
    (publish-attempt-facts! context id)))

(defn- attempt-completed! [{:keys [system store opts]} id]
  (when-let [publish (:on-attempt-complete opts)]
    (let [manifest (store/load-manifest system store)]
      (try
        (publish (get-in manifest ["attempts" id]) manifest)
        (catch Exception _ nil)))))

(defn- load-feature-for-telemetry
  "Read the feature record leniently for runner-side telemetry: only the
  identity fields are needed, so the strict `feature/load-feature` contract
  (done_documentation etc.) must not gate terminal-fact emission.  Returns nil
  when feature.json is missing or has no id."
  [system out-dir]
  (try
    (let [feature (feature/read-json system (feature/feature-path out-dir) false)]
      (when (and (map? feature) (string? (get feature "id")) (seq (get feature "id")))
        feature))
    (catch Exception _ nil)))

(defn- settle-run-terminal!
  "P02/C01: run-lifecycle-owned terminal transition for the adaptive lane.
  `status` is one of the terminal kinds run-lifecycle owns (done, failed,
  interrupted, cancelled): transition the feature status and emit the one
  idempotent run:<fid>:<suffix> fact through the injected :outbox-dir.
  Telemetry-isolated and skipped when no outbox or no projectable feature."
  [{:keys [system store opts]} status]
  (when (:outbox-dir opts)
    (obs/telemetry-isolated
      (let [fs (:fs system)
            out-dir (:out-dir store)]
        (when-let [feature (load-feature-for-telemetry system out-dir)]
          (run-lifecycle/set-run-status-with-events! system fs out-dir feature status
                                                     {:outbox-dir (:outbox-dir opts)}))))))

(defn- emit-run-terminal!
  "P02/C01: exactly one terminal lifecycle fact (run:<fid>:completed|failed)
  follows all stage/attempt facts when a run finishes done or failed."
  [context result]
  (when (contains? #{"done" "failed"} (get result "status"))
    (settle-run-terminal! context (get result "status"))))

(defn- reconcile-interrupted!
  "P02/C01 recovery: a previous process died leaving attempts running.  Settle
  each still-running attempt as interrupted, publish its attempt facts, then
  transition the run to interrupted (one idempotent run:<fid>:interrupted
  fact) so no run remains falsely running.  Never redispatches work."
  [context _manifest unresolved]
  (let [store (:store context)]
    (doseq [attempt unresolved
            :when (= "running" (get attempt "state"))
            :let [id (get attempt "id")]]
      (store/finish-attempt! (:system context) store id "interrupted"
                             {:error "process exited before the attempt finished"})
      (publish-attempt-facts! context id))
    (settle-run-terminal! context "interrupted")
    {"status" "interrupted"
     "manifest" (store/load-manifest (:system context) store)
     "unresolved" (mapv #(get % "id") unresolved)}))

(defn- attempt-node! [{:keys [store opts] :as context} node dependencies revision model]
  (let [{:keys [executor isolated? max-attempts]} opts
        inputs {"dependencies" (attempt-ids dependencies)}]
    (loop [remaining max-attempts retry-decision nil]
      (let [attempt (begin! context (get node "id") revision inputs model "exec"
                            (when (= :retry (:action retry-decision))
                              (:decision-id retry-decision)))
            id (get attempt "id")
            result
            (try
              (store/execute-attempt!
               (:system context) store attempt
               (fn [dir] (executor (assoc node "model" model
                                           "attempt_id" id "revision_id" revision
                                           "receipt_required" (boolean (:require-execution-receipt? opts)))
                                   dependencies dir))
               {:settle (fn [_ result]
                          {:metrics (get result "metrics")
                           :artifacts (get result "artifacts")
                           :execution-receipt (or (:receipt result)
                                                  (get result "execution_receipt"))})})
              (attempt-completed! context id)
              (store/accept-attempt! (:system context) store id revision inputs)
              (publish-attempt-facts! context id)
              {:record (record-for store (get-in (store/load-manifest (:system context) store) ["attempts" id]))}
              (catch Exception error
                (fail-attempt! context id error)
                (attempt-completed! context id)
                {:error error}))]
        (if-let [error (:error result)]
          (let [retry-eligible? (and isolated? (:retryable (ex-data error)) (> remaining 1))
                decision (when retry-eligible?
                           (continuation/retry-decision!
                            context revision (get node "id")
                            (revisions/sha256-hex (str (get node "id") (char 0) (ex-message error)))))]
            (if (and retry-eligible?
                     (or (nil? decision) (= :retry (:action decision))))
              (recur (dec remaining) decision)
              (throw error)))
          (:record result))))))

(defn- run-forward! [{:keys [system store opts] :as context} seeded-failed bundle routing accepted]
  (let [by-id (into {} (map (juxt #(get % "id") identity)) (nodes bundle))
        results (atom accepted)
        failures (atom {})
        worker-cap (if (= "parallel" (judgment/dispatch-mode routing))
                     (or (:workers opts)
                         (settings/max-parallel (:env system) (or (judgment/profile routing) "cost")))
                     1)
        _ (when-not (pos-int? worker-cap)
            (errors/throw-error "adaptive worker limit must be a positive integer"))
        candidates (atom {})
        candidate-seen (atom #{})
        blocked-candidates (atom #{})
        admitted-work (atom 0)
        candidate-dispatch
        (fn [{:keys [pending running states slots]}]
          (when (and (runtime-control/admission-allowed? system store)
                     (:candidate-worker opts) (:isolated? opts)
                     (:candidate-assumptions-fn opts) (pos? slots))
            (let [current (store/load-manifest system store)
                  rate-slots (max 0 (- (runtime-control/effective-in-flight-limit current worker-cap)
                                       @admitted-work))
                  limit (get-in current ["adaptive_limits" "max_total_attempts"]
                                (:max-total-attempts opts))
                  spare (max 0 (- limit (count (get current "attempts"))
                                  (count pending) 1))
                  specs (when (pos? spare)
                          (try
                            ((:candidate-assumptions-fn opts)
                             {:manifest current :bundle bundle :accepted @results
                              :pending pending :running running :states states :slots slots})
                            (catch Exception _ [])))
                  remaining (volatile! (min slots spare rate-slots))]
              (->> specs
                   (keep (fn [{:strs [node_id assumptions]}]
                           (let [id node_id
                                 node (get by-id id)
                                 deps (set (get node "deps"))
                                 assumptions (or assumptions {})
                                 assumed-ids (into {} (map (fn [[dep a]] [dep (get a "attempt_id")])
                                                            assumptions))
                                 current (store/load-manifest system store)
                                 valid? (and (pos? @remaining) (contains? pending id)
                                             (not (contains? @candidate-seen id))
                                             (map? node) (= deps (set (keys assumptions)))
                                             (some (fn [[dep aid]]
                                                     (and (contains? running dep)
                                                          (= aid (get-in current ["attempts" aid "id"]))
                                                          (= dep (get-in current ["attempts" aid "node_id"]))
                                                          (= "running" (get-in current ["attempts" aid "state"]))))
                                                   assumed-ids)
                                             (every? (fn [[dep aid]]
                                                       (or (= aid (get-in @results [dep "attempt_id"]))
                                                           (= "running" (get-in current ["attempts" aid "state"]))))
                                                     assumed-ids))]
                             (when valid?
                               (vswap! remaining dec)
                               (swap! admitted-work inc)
                               (swap! candidate-seen conj id)
                               (let [job (future
                                           (try
                                             (let [attempt-id
                                                   (speculation/launch!
                                                    system store (:candidate-worker opts) id assumptions
                                                    {:revision-id (get bundle "id")
                                                     :max-total-attempts (:max-total-attempts opts)
                                                     :admission-guard
                                                     (fn [latest]
                                                       (runtime-control/guard-admission! latest)
                                                       (let [ceiling (get-in latest ["adaptive_limits" "max_total_attempts"]
                                                                            (:max-total-attempts opts))
                                                             pending-needed (count pending)]
                                                         (when (> (+ (count (get latest "attempts")) 1
                                                                     pending-needed 1) ceiling)
                                                           (errors/throw-error "no spare attempt capacity for speculative candidate"))))})]
                                               (attempt-completed! context attempt-id)
                                               (publish-attempt-facts! context attempt-id)
                                               attempt-id)
                                             (catch Exception _ nil)
                                             (finally (swap! admitted-work dec))))]
                                 (swap! candidates assoc id job)
                                 job)))))
                   vec))))
        run-node (fn [id]
                   (let [{:strs [deps] :as node} (get by-id id)
                         model (judgment/exec-model (judgment/decision routing id))
                         candidate-attempt (when-let [candidate (get @candidates id)] @candidate)
                         promoted (when candidate-attempt
                                    (try
                                      (let [settled (speculation/promote! system store candidate-attempt)]
                                        (when (get settled "promoted") candidate-attempt))
                                      (catch Exception _
                                        (try (speculation/reject! system store candidate-attempt
                                                                  "promotion failed; ordinary execution resumed")
                                             (catch Exception _ nil))
                                        nil)))
                         result (if promoted
                                  (record-for store (get-in (store/load-manifest system store)
                                                            ["attempts" promoted]))
                                  (attempt-node! context node (select-keys @results deps)
                                                 (get bundle "id") model))]
                     (swap! results assoc id result)
                     id))
        on-state (fn [id state extra]
                   (when (= state "failed") (swap! failures assoc id (:error extra)))
                   (when (and (= state "blocked") (contains? @candidates id))
                     (swap! blocked-candidates conj id)))
        scheduler-on-state (fn [id state extra]
                             (cond
                               (= state "running") (swap! admitted-work inc)
                               (contains? #{"done" "failed"} state) (swap! admitted-work dec))
                             (on-state id state extra))
        workers (min worker-cap (max 1 (count by-id)))
        scheduler-opts (cond-> {:completed accepted
                                :failed seeded-failed
                                :on-progress (:on-progress opts)
                                :admission-allowed?
                                (fn [_]
                                  (let [current (store/load-manifest system store)]
                                    (and (not (runtime-control/pause-requested? current))
                                         (< @admitted-work
                                            (runtime-control/effective-in-flight-limit current worker-cap)))))
                                :await-admission! #(runtime-control/await-runnable! system store)}
                         (and (> workers 1) (:candidate-worker opts) (:isolated? opts)
                              (:candidate-assumptions-fn opts))
                         (assoc :on-schedule candidate-dispatch))
        counts (scheduler/run-dag by-id run-node workers scheduler-on-state scheduler-opts)]
    (doseq [id @blocked-candidates
            :let [attempt-id @(get @candidates id)]
            :when attempt-id]
      (speculation/reject! system store attempt-id "dependency failed before candidate promotion"))
    (when (and (seq @candidate-seen) (:outbox-dir opts))
      (obs/telemetry-isolated
        (facts/reconcile! system opts (store/load-manifest system store))))
    [counts @failures]))

(defn- failure-event [manifest bundle id error]
  (let [event {"kind" "failed" "node_id" id "error" error
               "diagnosis" (diagnose bundle id)
               ;; Node and error only: runs on disk are deduplicated by it.
               "failure_key" (revisions/sha256-hex (str id (char 0) error))}
        error-kind (failure-classification/recorded-kind manifest event)]
    (cond-> event
      error-kind (assoc "error_kind" error-kind))))

(defn- record-diagnoses! [{:keys [system store opts]} bundle routing failures]
  (let [revision (get bundle "id")
        time (str (io/now (:clock system)))
        manifest (store/load-manifest system store)
        diagnoses (for [node (nodes bundle)
                        :let [id (get node "id")]
                        :when (contains? failures id)]
                    (assoc (failure-event manifest bundle id (get failures id))
                           "revision_id" revision
                           "model" (judgment/exec-model (judgment/decision routing id))
                           "occurred_at" time))
        recorded (store/update! system store
                                (fn [manifest]
                                  (let [existing (get manifest "diagnoses" [])
                                        known (into #{} (map (juxt #(get % "revision_id")
                                                                   #(get % "failure_key"))) existing)]
                                    (assoc manifest "diagnoses"
                                           (into existing
                                                 (remove #(known [(get % "revision_id")
                                                                  (get % "failure_key")]))
                                                 diagnoses)))))]
    (facts/reconcile! system opts recorded)
    (vec diagnoses)))

(defn- record-action-outcome-in-manifest
  [manifest revision verification-state accepted verifier-attempt-id ledger-reader]
  (if-not (#{"passed" "rejected" "failed"} verification-state)
    manifest
    (let [decisions (get manifest "action_decisions" [])
          pending (keep-indexed
                   (fn [index decision]
                     (when (and (= revision (get decision "executed_revision_id"))
                                (get decision "executed_at")
                                (contains? #{"retry" "repair"} (get decision "action"))
                                (or (not= "retry" (get decision "action"))
                                    (= (get decision "execution_id")
                                       (or (get-in accepted [(get decision "node_id") "attempt_id"])
                                           (get accepted (get decision "node_id")))))
                                (nil? (get decision "verification")))
                       index)) decisions)
          candidate-ids (mapv #(get-in decisions [% "decision_id"]) pending)
          reason (case (count pending)
                   0 "no executed action decision matched this revision"
                   1 "verification attributed to the unique executed action decision"
                   "multiple executed action decisions matched this revision")
          manifest (if (seq decisions)
                     (assoc-in manifest ["action_attribution" verifier-attempt-id]
                               {"revision_id" revision
                                "verifier_attempt_id" verifier-attempt-id
                                "reason" reason
                                "verification_state" verification-state
                                "decision_ids" candidate-ids})
                     manifest)]
      (if (and (seq decisions) (= 1 (count pending)))
        (let [index (first pending)
              decision (get decisions index)
              execution-id (get decision "execution_id")
              attempt (get-in manifest ["attempts" execution-id])
              receipt (get attempt "execution_receipt")
              identity {:node-id (get decision "node_id")
                        :revision-id revision
                        :attempt-id execution-id}
              request-ids (when (= "passed" verification-state)
                            (verified-cost/receipt-request-ids receipt identity))
              previously-used-ids (into #{}
                                        (mapcat #(get % "verified_request_ids" []))
                                        (filter #(number? (get % "observed_cost_usd")) decisions))
              duplicate-attribution? (some previously-used-ids request-ids)
              ledger-records (when (and request-ids (not duplicate-attribution?))
                               (try (ledger-reader request-ids)
                                    (catch Exception _ [])))
              settlement (cond
                           duplicate-attribution?
                           {:status :mismatch :cost-usd nil
                            :errors [{:kind :duplicate-request-attribution}]}
                           receipt
                           (verified-cost/settle-receipt
                            receipt identity verification-state (or ledger-records []))
                           :else
                           {:status (if (= "passed" verification-state) :unavailable :unverified)
                            :cost-usd nil})
              outcome (cond-> (assoc decision
                                     "verification" (if (= verification-state "passed") "passed" "failed")
                                     "verified_cost_status" (name (:status settlement)))
                        (:receipt-id settlement) (assoc "receipt_id" (:receipt-id settlement))
                        (some? (:cost-usd settlement))
                        (assoc "observed_cost_usd" (:cost-usd settlement)
                               "verified_request_ids" request-ids))]
          (assoc-in manifest ["action_decisions" index] outcome))
        manifest))))

(defn- verify! [{:keys [system store opts] :as context} bundle routing accepted]
  (let [expected (attempt-ids accepted)
        revision (get bundle "id")
        model (judgment/verification-model routing)
        attempt (begin! context "__verification__" revision {"accepted" expected} model "verify")
        id (get attempt "id")
        outbox (:outbox-dir opts)
        [parsed finished]
        (try
          (let [path (store/attempt-dir store id)
                verdict ((:verifier opts) bundle accepted path)
                parsed (try
                         (judgment/parse-verdict verdict)
                         (catch Exception error
                           (errors/throw-error (str "verifier returned an invalid verdict: " (ex-message error))
                                               {:metrics (get verdict "metrics")})))]
            (feature/write-json system (str path "/verdict.json") verdict)
            (let [artifacts {"verdict" "verdict.json"}
                  hashes (store/fingerprint-artifacts system store (assoc attempt "artifacts" artifacts))
                  finished (store/finish-attempt! system store id "done"
                                                  {:metrics (get verdict "metrics")
                                                   :artifacts artifacts :artifact-hashes hashes})]
              [parsed finished]))
          (catch Exception error
            (fail-attempt! context id error)
            (let [failed (get-in (store/load-manifest system store) ["attempts" id])]
              (facts/write-terminal! system outbox failed "failed"
                                     {"revision_id" revision "error" (events/truncate-error (ex-message error))})
              (publish-attempt-facts! context id))
            (throw error)))
        ;; an issue is a defect of the change, so it rejects as in `run`
        passed? (and (:implemented parsed) (empty? (:issues parsed)))
        verdict-state (if passed? "passed" "rejected")
        ledger-reader (fn [request-ids]
                        (if-let [reader (:verified-cost-ledger-reader opts)]
                          (reader request-ids)
                          (verified-cost/read-ledger-records
                           (or (System/getenv "SMALL_ROUTER_STATE_DIR")
                               (str (System/getProperty "user.home")
                                    "/.local/state/small-router"))
                           request-ids)))
                           next
        (store/update! system store
                       (fn [manifest]
                         (when (and (store/verification-binding-current? manifest revision expected)
                                    (= expected (attempt-ids (accepted-records system store manifest bundle))))
                           (store/validate-artifacts system store (get-in manifest ["attempts" id]) true)
                           (-> manifest
                               (assoc "verification"
                                      (assoc (:raw parsed) "state" verdict-state "revision_id" revision
                                             "accepted" expected "attempt_id" id "model" model))
                               (record-action-outcome-in-manifest revision verdict-state expected id
                                                                   ledger-reader)))))
        verification (get next "verification")
        recorded? (= id (get verification "attempt_id"))
        [suffix payload] (cond
                           (not recorded?) ["stale" {}]
                           passed? ["passed" {"evidence" (:evidence parsed)}]
                           :else ["failed" {"error" "verifier rejected implementation"}])]
    (facts/write-terminal! system outbox finished suffix (assoc payload "revision_id" revision))
    (publish-attempt-facts! context id)
    (if recorded?
      verification
      {"state" "stale" "attempt_id" id "revision_id" revision})))

(defn- persist-limits! [system store opts]
  (get (store/update!
        system store
        (fn [manifest]
          (let [saved-repairs (get-in manifest ["directional_limits" "max_backward_rounds"])
                prior (get manifest "adaptive_limits" {})
                requested-repairs (if (:max-repairs-explicit? opts)
                                    (:max-repairs opts)
                                    (or saved-repairs (:max-repairs opts)))
                repairs (reduce min requested-repairs
                                (keep identity [saved-repairs (get prior "max_repairs")]))
                attempts (min (:max-total-attempts opts)
                              (get prior "max_total_attempts" (:max-total-attempts opts)))]
            (-> manifest
                (assoc-in ["directional_limits" "max_backward_rounds"] repairs)
                (assoc "adaptive_limits"
                       (assoc prior "max_repairs" repairs "max_total_attempts" attempts))))))
       "adaptive_limits"))

(defn- verification-event [verification]
  ;; Preserve Python's ASCII-escaped, sorted digest for persisted failure keys.
  (let [fields ["implemented" "evidence" "issues"]
        identity (walk/postwalk #(if (map? %) (into (sorted-map) %) %)
                                (zipmap fields (map verification fields)))]
    {"kind" "verification_rejected" "verdict" verification
     "failure_key" (revisions/sha256-hex (json/write-str identity :escape-unicode true :escape-slash false))}))

(defn- awaiting-review [system store {:keys [pending-repair]}]
  {"status" "awaiting_repair_review" "pending_repair" pending-repair
   "manifest" (store/load-manifest system store)})

(defn- execute! [{:keys [system store opts] :as context}]
  (let [initial (store/load-manifest system store)
        running (seq (store/unresolved-attempts initial))]
    (facts/reconcile! system opts initial)
    (cond
      (get initial "pending_repair")
      {"status" "awaiting_repair_review" "manifest" initial
       "pending_repair" (get initial "pending_repair")}

      running
      (reconcile-interrupted! {:system system :store store :opts opts} initial running)

      :else
      (loop []
        (runtime-control/await-runnable! system store)
        (let [manifest (store/load-manifest system store)
              [bundle routing] (or (revisions/checked-active manifest)
                                   (errors/throw-error "no active reviewed revision"))
              revision (get bundle "id")
              {:keys [accepted seeded-failed]} (active-dispatch system store manifest bundle)
              expected (attempt-ids accepted)]
          (if (not= expected (get manifest "accepted"))
            (do (store/update! system store
                               (fn [current]
                                 (when (store/verification-binding-current? current revision (get manifest "accepted"))
                                   (assoc current "accepted" expected))))
                (recur))
            (if (and (= (count accepted) (count (nodes bundle)))
                     (store/verification-fresh? system store manifest revision expected))
              {"status" "done" "manifest" manifest}
              (let [[counts failures] (run-forward! context seeded-failed bundle routing accepted)
                    _ (runtime-control/await-runnable! system store)
                    current (store/load-manifest system store)
                    accepted (accepted-records system store current bundle)
                    result (fn [status]
                             (let [latest (store/load-manifest system store)
                                   latest-decision (last (filter #(= revision (get % "revision_id"))
                                                                 (get latest "action_decisions" [])))
                                   policy-stop (when (= "stop" (get latest-decision "action"))
                                                 latest-decision)]
                               (cond-> {"status" status "manifest" latest "counts" counts}
                                 (get latest "directional_stop")
                                 (assoc "budget_stop" (get latest "directional_stop"))
                                 policy-stop
                                 (assoc "policy_stop" policy-stop))))]
                (cond
                  (not= revision (revisions/active-id current))
                  (result "stale")

                  (seq failures)
                  (let [events (record-diagnoses! context bundle routing failures)
                        outcome (continuation/next-revision! context bundle events)]
                    (case (:status outcome)
                      :activated (recur)
                      :awaiting-review (awaiting-review system store outcome)
                      :declined (result "failed")))

                  (not= (count accepted) (count (nodes bundle)))
                  (result "failed")

                  :else
                  (let [verification (verify! context bundle routing accepted)]
                    (case (get verification "state")
                      "passed" (let [current (store/load-manifest system store)]
                                 (if (store/verification-fresh? system store current revision (attempt-ids accepted))
                                   (result "done")
                                   (result "stale")))
                      "stale" (result "stale")
                      "rejected" (let [outcome (continuation/next-revision!
                                                 context bundle [(verification-event verification)])]
                                   (case (:status outcome)
                                     :activated (recur)
                                     :awaiting-review (awaiting-review system store outcome)
                                     :declined (result "rejected"))))))))))))))

(defn run!
  "Execute the active review using executor (node, inputs, dir) and independent
  verifier (bundle, accepted, dir). Return a string-keyed status document.
  Optional before-run (store) may supply identity/outbox overrides after
  obtaining the owner lock. after-run (result) may project and replace the result."
  [system store options]
  (let [executor-recovery-capability (:recovery-capability (meta (:executor options)))
        opts (merge {:max-repairs 2 :max-attempts 2 :max-total-attempts 32
                     :max-repairs-explicit? (contains? options :max-repairs)
                     :on-progress scheduler/print-progress} options)
        {:keys [executor verifier max-repairs max-attempts max-total-attempts workers
                before-run after-run]} opts]
    (when-not (and (ifn? executor) (ifn? verifier))
      (errors/throw-error "adaptive run requires an executor and an independent verifier"))
    (when-not (and (integer? max-repairs) (<= 0 max-repairs)
                   (every? pos-int? [max-attempts max-total-attempts])
                   (or (nil? workers) (pos-int? workers)))
      (errors/throw-error "repair limit must be non-negative and attempt/worker limits positive"))
    (store/with-owner
      system store
      (fn []
        (let [existing-pending (get (store/load-manifest system store) "pending_repair")
              opts (-> (if existing-pending
                 opts
                 (merge (assoc opts :isolated? (or (executor/isolated? executor)
                                                   (true? (:isolated (meta executor))))
                               :repair-safe? (:repair-safe? (meta executor)))
                        options
                        (when before-run (before-run store))))
               (assoc :executor-recovery-capability executor-recovery-capability))
              limits (persist-limits! system store opts)
              result (execute! {:system system :store store
                                :opts (assoc opts :max-repairs (get limits "max_repairs")
                                                  :max-total-attempts (get limits "max_total_attempts"))})]
          (if (or existing-pending (= "awaiting_repair_review" (get result "status")))
            result
            (do (emit-run-terminal! {:system system :store store :opts opts} result)
                (or (when after-run (after-run result)) result))))))))
