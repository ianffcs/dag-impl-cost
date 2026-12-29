(ns impl-dag.adaptive-run
  "Adaptive run preparation: standalone and model-assisted run contexts and
   the shared runner options, with their continuation, candidate, cost-policy
   and standalone-option helpers. Run contexts use :adaptive-run namespaced
   keys internally and are converted to the runner's option keys only at the
   runner boundary. Command dispatch and review/Ralph orchestration stay in
   impl-dag.adaptive-cli; worker construction lives in impl-dag.worker-config."
  (:require [clojure.data.json :as json]
            [clojure.string :as str]
            [impl-dag.continuation :as continuation]
            [impl-dag.decision-backends :as decision-backends]
            [impl-dag.errors :as errors]
            [impl-dag.feature :as feature]
            [impl-dag.observability :as observability]
            [impl-dag.revisions :as revisions]
            [impl-dag.role-election :as role-election]
            [impl-dag.roles :as roles]
            [impl-dag.router-client :as router]
            [impl-dag.run-lifecycle :as run-lifecycle]
            [impl-dag.run-store :as run-store]
            [impl-dag.worker-config :as worker-config]
            [observability.io :as io]
            [observability.intake :as local-consumer]))

(defn- fail [message]
  (throw (errors/feature-run-error message)))

(defn- read-json [system path]
  (let [content (io/read-file (:fs system) path)]
    (when (nil? content)
      (fail (str "cannot read JSON " path ": file does not exist")))
    (try
      (-> content
          str/trim
          (json/read-str :extra-data-fn json/on-extra-throw))
      (catch Exception exc
        (fail (str "cannot read JSON " path ": " (ex-message exc)))))))

(defn parse-int [arg-map flag default]
  (if-let [raw (get arg-map flag)]
    (try (Long/parseLong raw)
         (catch NumberFormatException _ (fail (str "argument " flag " must be an integer"))))
    default))

(def ^:private default-retries-per-tier
  "Rephrase/split retries a node gets on each model tier before the gate
  escalates to the next, pricier tier."
  5)

(defn parse-retries-per-tier
  "--retries-per-tier: an integer in [1, 10] (default 5), or \"laya\" to let
  the retry_budget judgment pick 3-5 per tier."
  [arg-map]
  (let [raw (get arg-map "--retries-per-tier")]
    (cond
      (nil? raw) default-retries-per-tier
      (= "laya" (str/lower-case raw)) nil
      :else (let [n (parse-int arg-map "--retries-per-tier" nil)]
              (when-not (<= 1 n 10)
                (fail (str "argument --retries-per-tier must be an integer in [1, 10] or laya, got: "
                           (pr-str raw))))
              n))))

(defn retry-ladder-options
  "The gate's per-tier retry ladder.  A fixed budget also lifts the default
  brief-revision cap to match, so every retry on a tier may be a rephrase.
  --retry-budget-adapter is off by default and only constrains the judged budget
  (--retries-per-tier laya); see `breaking-gate/config` before turning it on."
  [arg-map]
  (let [retries (parse-retries-per-tier arg-map)]
    (cond-> {:retries-per-tier retries
             :max-brief-revisions (parse-int arg-map "--max-brief-revisions" (or retries 2))}
      (get arg-map "--retry-budget-adapter") (assoc :retry-budget-adapter true))))

(defn parse-threshold [arg-map flag]
  (when-let [raw (get arg-map flag)]
    (let [n (try (Double/parseDouble raw)
                 (catch NumberFormatException _ (fail (str "argument " flag " must be a number, got: "
                                                          (pr-str raw)))))]
      (when-not (and (Double/isFinite n) (<= 0 n 1))
        (fail (str "argument " flag " must be in [0, 1], got: " (pr-str raw))))
      n)))

(defn- project-result! [system out-dir store result]
  (let [manifest (run-store/load-manifest system store)]
    (feature/project-adaptive system out-dir manifest (get result "status") (:clock system))
    (assoc result "manifest" manifest)))

(defn after-run!
  "Adaptive after-run hook (P02/P06): project the legacy documents for the
  terminal result, then invoke the local DB intake once so local Postgres
  converges before the command returns when configured."
  [system out-dir store result]
  (project-result! system out-dir store result)
  (local-consumer/run-intake! system out-dir)
  result)

(defn before-run!
  "Adaptive before-run hook (P01/C04): project the active revision's legacy
  documents, then establish durable run identity through the same lifecycle
  ownership as the legacy run lane — `run-lifecycle/ensure-run-identity!` with
  the feature's stored user_id/request_id.  The file-only identity map is
  authoritative when no DB repository is present; existing conflict rules
  reject without overwriting run/user identity.  Identity is durable before
  any fact is emitted; the returned :identity feeds every adaptive fact."
  [system out-dir store]
  (let [manifest (run-store/load-manifest system store)
        _ (when-not (revisions/checked-active manifest)
            (fail "adaptive run requires an active reviewed revision"))
        feature (feature/begin-adaptive system out-dir manifest (:clock system))
        feature (run-lifecycle/ensure-run-identity! system (:fs system) out-dir feature {})]
    (run-store/update! system store #(assoc % "feature_id" (get feature "id")))
    {:outbox-dir (observability/outbox-dir-for-feature
                  out-dir :explicit-outbox-dir (get (:env system) "OBS_OUTBOX_DIR"))
     :identity {:run-id (get feature "run_id") :user-id (get feature "user_id")}}))

(defn- policy-keys [m]
  (update-keys m #(-> % (str/replace "_" "-") keyword)))

(defn- cost-policy-options [system path]
  (when path
    (let [document (read-json system path)
          _ (when-not (map? document) (fail "cost policy must be an object"))
          {:keys [scope policy evidence]} (policy-keys document)]
      (when-not (and (string? scope) (not (str/blank? scope))
                     (map? policy) (or (nil? evidence) (vector? evidence)))
        (fail "cost policy requires a scope string, policy object and optional evidence array"))
      (let [policy (policy-keys policy)
            actions (get policy :actions {})]
        (when-not (and (map? actions)
                       (every? #(and (contains? #{"retry" "repair"} (key %)) (map? (val %))) actions))
          (fail "cost policy actions must be retry or repair objects"))
        {:action-scope scope
         :action-policy (assoc policy :actions
                               (->> actions
                                    (map (fn [[action entry]]
                                           [(keyword action) (policy-keys entry)]))
                                    (into {})))
         :action-evidence (mapv (fn [row]
                                  (when-not (and (map? row) (string? (get row "action"))
                                                 (string? (get row "failure_type")))
                                    (fail "cost policy evidence requires action and failure_type strings"))
                                  (-> (policy-keys row)
                                      (update :action keyword)
                                      (update :failure-type keyword)))
                                evidence)}))))

(defn- read-candidates [system path]
  (let [specs (read-json system path)]
    (when-not (and (vector? specs)
                   (every? #(and (map? %)
                                 (string? (get % "node_id"))
                                 (not (str/blank? (get % "node_id")))
                                 (map? (get % "assumptions")))
                           specs))
      (fail "candidates must be an array of node_id and assumptions objects"))
    specs))

(defn system-with-judgment-command
  "Install the --judgment-command decision adapter when the flag is present and
  no adapter is registered yet under the CONFIGURED decision backend's name (one JSON request on stdin, one JSON
  answer object on stdout).  The same construction backs the auto-split
  completion check and the breaking gate."
  [system arg-map]
  (let [argv (some-> (get arg-map "--judgment-command") (str/split #"\s+"))
        backend-name (name (decision-backends/configured-backend (:env system)))]
    (if (and argv (not (get-in system [:decision-backends backend-name])))
      (assoc-in system [:decision-backends backend-name]
                ((requiring-resolve 'impl-dag.auto-split/command-judgment-adapter) system argv))
      system)))

(defn split-child-options
  "An absent flag is a baseline, not an explicit ceiling. Enable the shared
  selector when a real configured decision adapter exists."
  [system arg-map]
  (let [backend (decision-backends/configured-backend (:env system))
        explicit? (contains? arg-map "--max-children")
        children (when explicit? (parse-int arg-map "--max-children" 6))
        _ (when (and explicit? (< children 2))
            (fail "--max-children must be at least 2"))]
    (cond-> {:judgment-backend backend}
      explicit? (assoc :max-children children)
      (decision-backends/backend-adapter system backend)
      (assoc :selector ((requiring-resolve 'impl-dag.auto-split/default-selector) system backend)))))

(defn auto-split-config
  "Build recovery options. Configured adapters select child count and route
  children; absent adapters preserve the legacy six-child upper bound."
  [system arg-map]
  (when (or (get arg-map "--auto-split") (get arg-map "--yolo"))
    (when-let [refusal (continuation/authorize {:auto-split? true
                                               :yolo? (boolean (get arg-map "--yolo"))
                                               :review-repairs? (boolean (get arg-map "--review-repairs"))})]
      (fail (:message refusal)))
    (let [system (system-with-judgment-command system arg-map)
          backend (decision-backends/configured-backend (:env system))
          route-fn (when (decision-backends/backend-adapter system backend)
                     ((requiring-resolve 'impl-dag.auto-split/backend-route-fn) system backend))]
      ((requiring-resolve 'impl-dag.auto-split/config)
       (merge
        (cond-> {:max-splits (parse-int arg-map "--max-splits" 3)
                 :max-split-depth (parse-int arg-map "--max-split-depth" 2)
                 :max-redos (parse-int arg-map "--max-split-redos" 1)
                 :url (router/base-url (:env system))
                 :api-key (router/token (:env system))
                 :http (:http system)
                 :repo-dir (or (get arg-map "--swe-worktree") (get arg-map "--swe-repo"))
                 :system system}
          (get arg-map "--split-model") (assoc :split-model (get arg-map "--split-model"))
          (get arg-map "--split-review-model") (assoc :review-model (get arg-map "--split-review-model"))
          route-fn (assoc :route-fn route-fn))
        (split-child-options system arg-map))))))

(defn- continuation-options [arg-map split-cfg]
  (merge split-cfg
         (cond-> (merge {:yolo? true
                         :max-split-revisions (parse-int arg-map "--max-split-revisions" 2)}
                        (retry-ladder-options arg-map))
           (get arg-map "--readiness-threshold")
           (assoc :readiness-threshold (parse-threshold arg-map "--readiness-threshold"))
           (get arg-map "--success-threshold")
           (assoc :success-threshold (parse-threshold arg-map "--success-threshold"))
           (get arg-map "--max-escalations")
           (assoc :max-escalations (parse-int arg-map "--max-escalations" 2)))))

(defn- prepare-yolo! [system store out-dir options]
  (run-store/with-run-owner
   system out-dir
   (fn []
     (let [active (first (revisions/checked-active (run-store/load-manifest system store)))
           dag (or (get active "dag") (read-json system (feature/dag-path out-dir)))
           routing (or (get active "routing") (read-json system (feature/routing-path out-dir)))
           prepared (continuation/prepare! system store dag routing options)]
       (when-not (= :ready (:status prepared))
         (fail (str "yolo continuation unresolved: "
                    (json/write-str (or (:gate prepared) (:unresolved prepared))))))
       prepared))))

(defn- continuation-request [arg-map]
  {:yolo? (boolean (get arg-map "--yolo"))
   :review-repairs? (boolean (get arg-map "--review-repairs"))})

(def ^:private standalone-forbidden-flags
  "Model-service and non-isolated flags refused by `adaptive run --standalone`."
  {"--executor-swe" "SWE execution"
   "--verifier-router" "Small Router verification"
   "--auto-split" "model-driven auto-split recovery"
   "--yolo" "yolo auto-approval"
   "--ralph" "the Ralph model loop"
   "--judgment-command" "judgment-command model recovery"
   "--split-model" "model-selected split routing"
   "--split-review-model" "model-reviewed split routing"
   "--max-children" "model-selected split child count"
   "--max-brief-revisions" "model-backed brief recovery"
   "--max-split-revisions" "model-backed split recovery"
   "--max-splits" "model-backed split recovery"
   "--max-split-depth" "model-backed split recovery"
   "--max-split-redos" "model-backed split recovery"
   "--readiness-threshold" "model-backed readiness assessment"
   "--success-threshold" "model-backed success assessment"
   "--max-escalations" "model-backed escalation"
   "--retries-per-tier" "model-backed retry ladder"
   "--retry-budget-adapter" "model-backed retry budgeting"
   "--verifier-temperature" "router verifier sampling"
   "--verifier-max-tokens" "router verifier token limit"})

(defn- standalone-incompatible-options [arg-map]
  (let [named (for [[flag reason] standalone-forbidden-flags
                    :when (get arg-map flag)]
                [flag reason])
        prefixed (for [[flag value] arg-map
                       :when (and (string? flag) value
                                  (or (str/starts-with? flag "--swe-")
                                      (str/starts-with? flag "--ralph-")))]
                   [flag (if (str/starts-with? flag "--swe-")
                           "SWE options"
                           "the Ralph model loop")])]
    (sort-by first (concat named prefixed))))

(defn- validate-standalone-options! [arg-map]
  (when-let [[flag reason] (first (standalone-incompatible-options arg-map))]
    (fail (str "argument " flag " (" reason ") is incompatible with --standalone")))
  (when-not (worker-config/configured-worker? arg-map "executor")
    (fail "--standalone requires a generic executor worker (--executor-script or --executor-argv)"))
  (when-not (worker-config/configured-worker? arg-map "verifier")
    (fail "--standalone requires a generic verifier worker (--verifier-script or --verifier-argv)")))

(defn- max-repairs-option [arg-map]
  (when (contains? arg-map "--max-repairs")
    (parse-int arg-map "--max-repairs" nil)))

(defn model-assisted-run-context
  "Election-gated execution context for ordinary `adaptive run`."
  [system arg-map]
  (when-let [refusal (continuation/authorize (continuation-request arg-map))]
    (fail (:message refusal)))
  (when (and (get arg-map "--verifier-router") (worker-config/configured-worker? arg-map "verifier"))
    (fail "--verifier-router cannot be combined with --verifier-script or --verifier-argv"))
  (let [system (system-with-judgment-command system arg-map)
        split-cfg (auto-split-config system arg-map)
        out-dir (get arg-map "--out-dir")
        candidate-path (get arg-map "--candidates")
        _ (when candidate-path (read-candidates system candidate-path))
        store (run-store/run-store system out-dir)
        active (first (revisions/checked-active (run-store/load-manifest system store)))
        draft-routing (or (get active "routing") (read-json system (feature/routing-path out-dir)))
        ;; Per-DAG role election: mandatory startup gate that elects
        ;; breaking_planning, manager, merger, revisor models via Laya.
        ;; The elected breaking_planning model is injected into blank
        ;; exec_model fields in the routing decisions so every DAG node
        ;; carries a model from role election even when the draft routing
        ;; has no per-node decision.
        {:keys [election]} (role-election/start!
                            system "adapt" out-dir
                            {:load-routing (constantly draft-routing)
                             :fill-blank-models? true})
        breaking-planning-model (get-in election [:breaking_planning :model])
        manager-binding (get-in system [:role-config :roles :manager])
        manager-provider (get-in system [:role-config :providers (:provider manager-binding)])
        manager-route (when manager-binding
                        (select-keys (roles/route-summary-document :manager manager-binding manager-provider)
                                     ["role" "provider" "adapter" "model"]))
        selected (worker-config/selected-executor system arg-map)
        request (assoc (continuation-request arg-map)
                       :split-cfg split-cfg
                       :swe? (boolean (get arg-map "--executor-swe"))
                       :recovery-capability (:recovery-capability (meta (:executor selected))))
        _ (when-let [refusal (continuation/authorize
                              (assoc request :auto-split? (boolean split-cfg)))]
            (fail (:message refusal)))
        continuation-cfg (assoc (continuation-options arg-map split-cfg)
                                :revisor-model (get-in election [:revisor :model]))
        _ (when (get arg-map "--yolo")
            (prepare-yolo! system store out-dir continuation-cfg))
        policy (continuation/policy
                system store
                (assoc request
                       :executor (worker-config/with-reviewed-tunables
                                   (:executor selected)
                                   (:raw (second (revisions/checked-active (run-store/load-manifest system store))))
                                   breaking-planning-model)
                       :continuation-cfg continuation-cfg
                       :proposals (get arg-map "--proposal")
                       :read-proposal #(read-json system %)
                       :max-repairs (max-repairs-option arg-map)))
        _ (when (= :stop (:status policy)) (fail (:message policy)))]
    {:adaptive-run/system system
     :adaptive-run/out-dir out-dir
     :adaptive-run/store store
     :adaptive-run/candidate-path candidate-path
     :adaptive-run/candidate-worker (:candidate-worker selected)
     :adaptive-run/request request
     :adaptive-run/split-cfg split-cfg
     :adaptive-run/policy policy
     :adaptive-run/election election
     :adaptive-run/breaking-planning-model breaking-planning-model
     :adaptive-run/manager-route manager-route
     :adaptive-run/manager-recommender (:manager-recommender system)
     :adaptive-run/verify-execute! (:execute! (worker-config/selected-verify system arg-map))}))

(defn standalone-run-context
  "Generic-worker execution context for `adaptive run --standalone`: routing
  model fields are identity labels only, and no role election, model catalog,
  facts, or decision backend port is initialized or consulted."
  [system arg-map]
  (validate-standalone-options! arg-map)
  (let [standalone-system (dissoc system :fetch :fetch-facts :fetch-pricing)
        out-dir (get arg-map "--out-dir")
        candidate-path (get arg-map "--candidates")
        _ (when candidate-path (read-candidates system candidate-path))
        store (run-store/run-store standalone-system out-dir)
        [_ parsed-routing] (or (revisions/checked-active (run-store/load-manifest standalone-system store))
                               (fail "adaptive run requires an active reviewed revision"))
        exec-worker (worker-config/worker-executor standalone-system arg-map "executor")
        {:keys [execute!]} (worker-config/selected-verify standalone-system arg-map)
        request (continuation-request arg-map)
        _ (when-let [refusal (continuation/authorize request)]
            (fail (:message refusal)))
        policy (continuation/policy
                standalone-system store
                {:yolo? false
                 :review-repairs? (:review-repairs? request)
                 :split-cfg nil
                 :executor (worker-config/with-reviewed-tunables (worker-config/json-worker exec-worker) (:raw parsed-routing) nil)
                 :proposals (get arg-map "--proposal")
                 :read-proposal #(read-json system %)
                 :max-repairs (max-repairs-option arg-map)})
        _ (when (= :stop (:status policy)) (fail (:message policy)))]
    {:adaptive-run/system standalone-system
     :adaptive-run/out-dir out-dir
     :adaptive-run/store store
     :adaptive-run/candidate-path candidate-path
     :adaptive-run/candidate-worker exec-worker
     :adaptive-run/request request
     :adaptive-run/split-cfg nil
     :adaptive-run/policy policy
     :adaptive-run/election nil
     :adaptive-run/breaking-planning-model nil
     :adaptive-run/manager-route nil
     :adaptive-run/manager-recommender nil
     :adaptive-run/verify-execute! execute!}))

(defn runner-run-options
  "Shared `runner/run!` options built from a run context."
  [{:adaptive-run/keys [system out-dir store candidate-path candidate-worker request policy
                        election breaking-planning-model manager-route manager-recommender
                        verify-execute!]} arg-map]
  (merge (cost-policy-options system (get arg-map "--cost-policy"))
         (when candidate-path
           {:candidate-assumptions-fn (fn [_] (read-candidates system candidate-path))
            :candidate-worker candidate-worker})
         {:executor (:executor policy)
          :require-execution-receipt? (boolean (get arg-map "--executor-swe"))
          :review-repairs? (:review-repairs? request)
          :role-election election
          :breaking-planning-model breaking-planning-model
          :yolo? (:yolo? request)
          :verifier (worker-config/verifier-fn verify-execute! system)
          :manager-recommender manager-recommender
          :manager-route manager-route
          :proposer (:proposer policy)
          :repair-available? (:repair-available? policy)
          :repair-cost (:repair-cost policy)
          :max-repairs (:max-repairs policy)
          :max-repairs-explicit? (contains? arg-map "--max-repairs")
          :max-attempts (parse-int arg-map "--max-attempts" 2)
          :max-total-attempts (parse-int arg-map "--max-total-attempts" 32)
          :workers (parse-int arg-map "--workers" nil)
          :before-run (fn [store] (before-run! system out-dir store))
          :on-attempt-complete
          (fn [attempt manifest]
            (let [node-id (get attempt "node_id")
                  active (revisions/checked-active manifest)]
              (when (and active (not= "__verification__" node-id))
                (run-lifecycle/publish-node-cost! system (:fs system) out-dir manifest
                                                  (second active) node-id (get attempt "id")))))
          :after-run #(after-run! system out-dir store %)
          :on-progress (fn [line _failed?] (binding [*out* *err*] (println line)))}))
