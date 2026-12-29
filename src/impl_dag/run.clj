(ns impl-dag.run
  "OBS-14: the `run` command (impl_dag.py cmd_run:245-594).

  Python symbol -> Clojure: cmd_run -> `run`/`command`; nested set_state ->
  `set-state!`; set_verification -> `set-verification!`; run_node ->
  `run-node`; final verification block -> `verify!`; resume seeding ->
  `resumable`.  The agent is `(impl-dag.stage/system-agent system)`.

  Divergences from the oracle (reported in the OBS-14 handback):
    - Resume requires the done doc to be CURRENT: non-empty, the node's
      exec result file present, and the doc not older than dag.json.  Python
      only checks `is_file`.
    - plan_model is also forbidden from equalling verification_model (Python
      and judgment/validate-routing only check exec models); enforced before any
      dispatch.
    - A verdict with implemented=true but a non-empty issues list is a
      rejection (Python accepts it).
    - A verdict with implemented=true is refused when a gate the runner
      observed for any node (exec stage exit, declared writes) failed or is
      missing; the refusal names the node and gate.
    - Failed node status carries `failure_kind` (infrastructure|stage).
    - Adaptive-manifest JSON errors use Clojure's parser message text.

  Routing decisions wired in here (see `impl-dag.routing-decisions`):
    - Before dispatch, the review must name the current DAG/routing digest
      (Python also accepts one without a digest), and a planner decision that
      recorded its inputs (decision backend, provider policy, model inventory
      fingerprint) must still match — otherwise a fresh approval / re-plan is
      demanded.
    - Durable `execution-decision.json`, `dispatch-decision.json`, and
      `verifier-decision.json` documents are written with confidence and
      evidence.

  Execution-time retry ladder (feat-20261207):
    - On exec-stage failure (StageError) retry up to N attempts on the current
      model, then escalate to the next model in the ladder.
    - Plan stage is NOT part of the ladder and runs only once on the original
      model.
    - InterruptedException is NOT retried.
    - CLI flags: `--retries-per-model` (1-10, default 5),
      `--escalation-models` (comma-separated override)."
  (:require [clojure.data.json :as json]
            [clojure.java.io :as jio]
            [clojure.string :as str]
            [impl-dag.args :as cli-args]
            [impl-dag.check-runs :as check-runs]
            [impl-dag.document :as document]
            [impl-dag.errors :as errors]
            [impl-dag.exec-ladder :as exec-ladder]
            [impl-dag.feature :as feature]
            [impl-dag.judgment :as judgment]
            [impl-dag.observability :as obs]
            [impl-dag.output-lock :as output-lock]
            [impl-dag.plan :as plan]
            [impl-dag.preflight :as preflight]
            [impl-dag.prompts :as prompts]
            [impl-dag.node-audit :as node-audit]
            [impl-dag.render :as render]
            [impl-dag.report :as report]
            [impl-dag.revisions :as revisions]
            [impl-dag.routing-decisions :as routing-decisions]
            [impl-dag.role-election :as role-election]
            [impl-dag.run-lifecycle :as run-lifecycle]
            [impl-dag.scheduler :as scheduler]
            [impl-dag.settings :as settings]
            [impl-dag.stage :as stage]
            [impl-dag.validate :as validate]
            [impl-dag.write-paths :as write-paths]
            [observability.io :as io]
            [observability.intake :as local-consumer]))

(def ^:private cli-spec
  {"--profile" {:required true :choices judgment/profiles}
   "--out-dir" {:required true}
   "--routing" {:required true}
   "--max-parallel" {}
   "--user-id" {}
   "--request-id" {}
   "--retries-per-model" {}
   "--escalation-models" {}})

(defn- derr [msg] (document/dag-error msg))

(defn- nonblank-file?
  [fs path]
  (and (io/exists? fs path)
       (not (str/blank? (or (io/read-file fs path) "")))))

(defn resumable
  "Node ids whose prior status is done AND whose done document is current:
  non-empty, exec result present, not older than dag.json, and not older than
  any dependency's (current) done document."
  [system out-dir nodes]
  (let [fs (:fs system)
        prior (get (feature/read-json system (feature/status-path out-dir) false) "nodes" {})
        dag-mtime (io/last-modified fs (feature/dag-path out-dir))]
    (letfn [(mtime [id] (io/last-modified fs (feature/done-doc-path out-dir id)))
            (current? [id]
              (and (= "done" (get-in prior [id "state"]))
                   (nonblank-file? fs (feature/done-doc-path out-dir id))
                   (io/exists? fs (feature/exec-result-path out-dir id))
                   (>= (mtime id) dag-mtime)
                   ;; a node is stale when a dependency is stale or newer
                   (every? (fn [dep] (and (current? dep) (>= (mtime id) (mtime dep))))
                           (get-in nodes [id "deps"]))))]
      (into {}
            (for [id (keys nodes) :when (current? id)]
              [id (feature/exec-result-path out-dir id)])))))

(defn- check-adaptive! [fs out-dir]
  (let [path (feature/adaptive-manifest-path out-dir)]
    (when (io/exists? fs path)
      (let [manifest (try (json/read-str (io/read-file fs path))
                          (catch Exception exc
                            (throw (derr (str "invalid adaptive manifest " path ": " (ex-message exc))))))]
        (when (revisions/active-id manifest)
          (throw (derr "this run has an active adaptive revision; use `impl_dag.py adaptive run`")))))))

(defn- check-independent-verifier!
  "Verifier must differ from every exec AND plan model; enforced pre-dispatch."
  [routing nodes]
  (let [v (judgment/verification-model routing)
        used (for [id (keys nodes)
                   :let [d (judgment/decision routing id)]
                   m [(judgment/exec-model d) (when (judgment/needs-plan d) (judgment/plan-model d))]
                   :when m] m)]
    (when (some #{v} used)
      (throw (derr "verification_model must differ from every execution model")))))

(def ^:private passed-gates
  [{:gate "exec-stage" :status "passed"} {:gate "declared-writes" :status "passed"}])

(defn- resumed-gates
  "The observed gates of a node an earlier run finished: the exec exit code that
  run recorded, and its declared writes checked again now."
  [system out-dir worktree node-id node]
  (let [metrics (try (feature/read-json system (str (feature/node-dir out-dir node-id) "/exec.metrics.json") false)
                     (catch Exception _ nil))
        exit (when (map? metrics) (get metrics "exit_code"))]
    [(cond
       (not (integer? exit))
       {:gate "exec-stage" :status "missing" :detail "no recorded exit code"}
       (and (zero? exit) (nil? (get metrics "failure_kind")))
       {:gate "exec-stage" :status "passed"}
       :else
       {:gate "exec-stage" :status "failed" :detail (str "recorded exit " exit)})
     (try (node-audit/audit-node-writes system worktree node-id (get node "writes"))
          {:gate "declared-writes" :status "passed"}
          (catch clojure.lang.ExceptionInfo exc
            {:gate "declared-writes" :status "failed" :detail (ex-message exc)}))]))

(defn- observed-gate-problem
  "Nil when every node's observed gates passed, else a message naming each
  node and gate that did not."
  [observed]
  (let [problems (for [[node-id gates] observed
                       {:keys [gate status detail]} gates
                       :when (not= "passed" status)]
                   (str "node " node-id " " gate " " status " (" detail ")"))]
    (when (seq problems)
      (str "independent verifier claimed success against controller-observed gates: "
           (str/join "; " problems)
           "; delete that node's done.md to run it again"))))

(defn- verify!
  "Final independent verification.  Returns the passing parsed verdict or
  throws a DagError."
  [ctx]
  (let [{:keys [agent out-dir worktree feature dag nodes routing fs system]} ctx
        verdict-path (feature/verdict-path out-dir)
        feature-doc (get feature "done_documentation")
        ;; Read before the verifier starts, so it cannot change them.
        observed (vec (for [[id node] nodes]
                        [id (or (get (:observed-gates ctx) id) (resumed-gates (:system ctx) out-dir worktree id node))]))
        prompt (prompts/verifier-prompt
                (get feature "id") (get dag "task" "") (feature/dag-path out-dir)
                (mapv #(feature/exec-result-path out-dir %) (keys nodes))
                (mapv #(feature/done-doc-path out-dir %) (keys nodes))
                verdict-path feature-doc observed)]
    ;; Prior verifier files are never acceptable evidence.
    (io/delete! fs verdict-path)
    (io/delete! fs feature-doc)
    (let [ok? (atom false)]
      (try
        (stage/run-stage agent prompt (judgment/verification-model routing)
                         (feature/stage-json-path out-dir "verification")
                         (feature/stage-log-path out-dir "verification")
                         (feature/verification-done-path out-dir))
        (reset! ok? true)
        (finally
          (when-not @ok? ((:emit-verification-metric ctx) "failure"))))
      (let [verdict (feature/read-json system verdict-path false)
            parsed (try (judgment/parse-verdict (or verdict {}))
                        (catch clojure.lang.ExceptionInfo _ nil))
            fail! (fn [msg] ((:emit-verification-metric ctx) "failure") (throw (derr msg)))]
        (when (or (nil? parsed) (not (true? (:implemented parsed))) (seq (:issues parsed)))
          (fail! (str "independent verifier rejected or could not prove implementation; see " verdict-path)))
        (when-let [problem (observed-gate-problem observed)]
          (fail! problem))
        ;; OBS-14 wave 3: a passing verdict must carry native positive and
        ;; negative check evidence (deliberate divergence from the Python oracle).
        (let [checks (try (judgment/parse-verdict-checks (:raw parsed))
                          (catch Exception e
                            (fail! (str "independent verifier verdict lacks valid check evidence ("
                                        (ex-message e) "); see " verdict-path))))
              session-path (feature/stage-json-path out-dir "verification")
              check-runs (check-runs/compare-checks
                          (try (feature/read-json system session-path false) (catch Exception _ nil))
                          checks [verdict-path feature-doc (feature/verification-done-path out-dir)])]
          (when-let [missing (seq (check-runs/never-ran check-runs))]
            (fail! (str "independent verifier listed checks that it never ran: " (str/join "; " missing)
                        "; see " session-path)))
          (when-not (and (io/exists? fs feature-doc)
                         (str/includes? (or (io/read-file fs feature-doc) "")
                                        (str (get feature "id"))))
            (fail! (str "verifier did not create feature done-documentation with its ID: " feature-doc)))
          ((:emit-verification-metric ctx) "success")
          (assoc parsed :checks checks :check-runs check-runs))))))

;; Gate results the HTML report reads (`<gate>-result.json`).  `failures` is a
;; seq of {"node" id "error" msg & extra}; the file lists every offending node.
(defn- record-gate!
  [system out-dir gate failures]
  (feature/write-json
   system (str out-dir java.io.File/separator gate "-result.json")
   (if (empty? failures)
     {"status" "passed"}
     (cond-> {"status" "failed"
              "nodes" (vec (distinct (keep #(get % "node") failures)))
              "error" (str/join "; " (distinct (map #(get % "error") failures)))}
       (some #(get % "paths") failures)
       (assoc "paths" (vec (distinct (mapcat #(get % "paths") failures))))))))

(defn- wave-failure-entries
  "Failure entries for a wave write-scope error message: one per node named in
  it (\"node X wrote outside ...\" or \"a/b overlap on ...\" pairs)."
  [msg]
  (let [ids (distinct (concat (map second (re-seq #"(?:^|; )node (\S+) wrote outside" msg))
                              (mapcat (fn [[_ l r]] [l r])
                                      (re-seq #"(?:: |; )(\S+?)/(\S+?) overlap on" msg))))]
    (if (seq ids)
      (map (fn [id] {"node" id "error" msg}) ids)
      [{"error" msg}])))

(defn- missing-writes
  [fs worktree node-id writes]
  (vec (remove #(io/exists? fs (write-paths/resolve-write worktree node-id %)) writes)))

(defn- check-dispatchable!
  "Throw unless this accepted run may dispatch its first node."
  [{:keys [fs env] :as system} {:keys [out-dir profile routing-file routing nodes review]}]
  (let [raw-dag (feature/read-json system (feature/dag-path out-dir) false)]
    (when-let [problem (routing-decisions/approval-problem
                        review (revisions/digest raw-dag (:raw routing)) raw-dag (:raw routing))]
      (throw (derr problem))))
  (let [recorded (get (feature/read-json system (feature/planner-decision-path out-dir) false) "freshness")]
    (when (map? recorded)
      (when-let [problem (routing-decisions/stale-input-problem
                          recorded (routing-decisions/current-input-block (:fetch system) env system))]
        (throw (derr problem)))))
  ;; Token-free preflight before any dispatch: required artifacts, model
  ;; eligibility, dirty worktree vs planned writes, revision integrity,
  ;; evidence of already-run nodes.  A failure aborts the run here.
  ;; Skipped when any node already has output: a resumed run's own
  ;; earlier writes are dirty by design and would trip the dirty-worktree
  ;; check; the original run was gated before it dispatched.
  (when-not (some #(io/exists? fs (feature/exec-result-path out-dir %)) (keys nodes))
    (preflight/gate! system out-dir profile routing-file nil)))

(defn- run-unlocked
  [system args]
  (let [fs (:fs system)
        env (:env system)
        profile (cli-args/value-after args "--profile")
        out-dir (plan/real-path (cli-args/value-after args "--out-dir"))
        worktree (write-paths/worktree system)
        ;; Forced by the start gate below, after the model snapshot and before
        ;; any ask: an unaccepted DAG never costs an election.
        accepted (delay
                   (check-adaptive! fs out-dir)
                   (let [[dag nodes] (document/load-dag system out-dir)
                         review (feature/read-json system (feature/review-path out-dir) false)]
                     (when (not= "accept" (get review "decision"))
                       (throw (derr "DAG requires an accepted Judgment semantic review in dag-review.json")))
                     (when-let [problem (routing-decisions/unbound-approval-problem review)]
                       (throw (derr problem)))
                     {:dag dag :nodes nodes :review review
                      :feature0 (feature/load-feature system out-dir)}))
        routing-arg (cli-args/value-after args "--routing")
        routing-file (if (.isAbsolute (jio/file routing-arg)) routing-arg
                         (str (jio/file out-dir routing-arg)))
        {:keys [routing]}
        (role-election/start!
         system "run" out-dir
         {:before-ask (fn [_] @accepted)
          :load-routing (fn [eligible]
                          (let [{:keys [nodes]} @accepted]
                            (doto (validate/load-routing (assoc system :fetch (constantly eligible))
                                          nodes routing-file)
                              (check-independent-verifier! nodes))))})
        {:keys [dag nodes review feature0]} @accepted
        _ (write-paths/check-writes! worktree nodes)
        ;; Freshness: the approval's digest must match the current DAG/routing,
        ;; and recorded planning inputs (backend, policy, model inventory) must
        ;; still hold; otherwise demand re-planning or a fresh approval before
        ;; any dispatch.  A recorded per-node approval map is
        ;; honored the same whole-document way: unchanged nodes keep their
        ;; recorded approvals, and only changed or rephrased nodes demand a
        ;; fresh approval for those nodes alone.
        _ (check-dispatchable! system {:out-dir out-dir :profile profile :routing-file routing-file
                                       :routing routing :nodes nodes :review review})
        mode (judgment/dispatch-mode routing)
        max-parallel (some-> (cli-args/value-after args "--max-parallel")
                             (#(or (parse-long %)
                                   (errors/throw-error
                                    (str "impl-dag run: error: argument --max-parallel: invalid int value: '" % "'")))))
        workers (if (= mode "serial") 1
                    (or max-parallel (settings/max-parallel env profile)))
        _ (when (< workers 1) (throw (derr "max_parallel must be positive")))
        ;; Durable execution and dispatch decisions, recorded before any node
        ;; dispatch, each with a confidence level and its evidence.
        model-stats (routing-decisions/historical-model-stats fs env)
        _ (feature/write-json system (feature/execution-decision-path out-dir)
                              (routing-decisions/execution-decision-document routing (sort (keys nodes)) model-stats))
        _ (feature/write-json system (feature/dispatch-decision-path out-dir)
                              (routing-decisions/dispatch-decision-document mode workers))
        completed (resumable system out-dir nodes)
        states (atom (into {} (for [id (keys nodes)]
                                [id (if (contains? completed id)
                                      {"state" "done" "result" (get completed id)}
                                      {"state" "pending"})])))
        verification (atom {"state" "pending" "model" (judgment/verification-model routing)})
        save-status! (fn []
                       (feature/write-json system (feature/status-path out-dir)
                                           (feature/status-document (get feature0 "id") profile routing
                                                                    @states @verification)))
        set-verification! (fn [state & {:as extra}]
                            (reset! verification
                                    (merge {"state" state "model" (judgment/verification-model routing)}
                                           (update-keys (or extra {}) name)))
                            (save-status!))
        agent (stage/system-agent system)
        retries-per-model (if-let [v (cli-args/value-after args "--retries-per-model")]
                            (exec-ladder/parse-retries v)
                            5)
        escalation-models (some-> (cli-args/value-after args "--escalation-models")
                                  exec-ladder/parse-escalation-models)
        failure-kinds (atom {})
        observed-gates (atom {})
        scope-failures (atom [])
        verdict-failures (atom [])
        ;; Record a gate's failures (all nodes seen so far) then rethrow.
        gate-failed! (fn [gate failures entry exc]
                       (locking failures
                         (record-gate! system out-dir gate (swap! failures conj entry)))
                       (throw exc))
        ;; The write-scope audit ran: record its outcome so far (passed unless
        ;; another node already failed), even if a later check fails the run.
        scope-audited! (fn []
                         (locking scope-failures
                           (record-gate! system out-dir "write-scope" @scope-failures)))
        begun (run-lifecycle/begin-run! system fs out-dir feature0
                                        {:user-id (cli-args/value-after args "--user-id") :request-id (cli-args/value-after args "--request-id")
                                         :profile profile :dispatch-mode mode :nodes nodes})
        feature-state (atom (:feature begun))
        run-start (:run-start begun)
        emit-metric! (fn [node stage-name status]
                       (run-lifecycle/emit-stage-metric! system fs out-dir @feature-state node stage-name status))
        stage! (fn [node stage-name f]
                 (let [ok? (atom false)]
                   (try (let [r (f)] (reset! ok? true) r)
                        (finally
                          (emit-metric! node stage-name (if @ok? "success" "failure"))
                          (let [metrics (feature/stage-metrics system (feature/node-dir out-dir node))
                                metric (last (filter #(= stage-name (get % "stage")) metrics))]
                            (run-lifecycle/publish-node-cost! system fs out-dir nil routing node
                                                              (str stage-name ":" (or (get metric "attempt") "unknown"))))))))
        run-node
        (fn [node-id]
          (let [node (get nodes node-id)
                nd (feature/node-dir out-dir node-id)
                d (judgment/decision routing node-id)
                exec-model (judgment/exec-model d)
                started (System/nanoTime)
                ;; Retry ladder config (flags parsed once, before any node starts)
                routing-raw (:raw routing)
                cheap-candidates (get routing-raw "cheap_execution_candidates")
                verifier (judgment/verification-model routing)
                ladder (exec-ladder/ladder-models exec-model cheap-candidates verifier
                                                  escalation-models)
                ladder-state (atom (exec-ladder/initial-state (count ladder)
                                                              retries-per-model))
                actual-model (atom exec-model)
                total-attempts (atom 0)
                last-failure (atom nil)]
            (try
              (io/mkdirs! fs nd)
              (io/write-atomic! fs (feature/brief-path out-dir node-id)
                                (str (get node "brief") "\n"))
              (try
                (let [f @feature-state]
                  (obs/emit-node-event
                   fs (obs/outbox-dir-for-feature out-dir :explicit-outbox-dir (get f "outbox_dir"))
                   (get f "id") node-id (get f "run_id") (get f "user_id") "started"
                   {"node_id" node-id "model" exec-model}))
                (catch Exception _ nil))
              (let [common (prompts/node-common
                            (get @feature-state "id") (get dag "task" "")
                            (get @feature-state "done_documentation") node-id
                            (get node "brief") (get node "writes")
                            (mapv #(feature/exec-result-path out-dir %) (get node "deps"))
                            (feature/node-verdict-path out-dir node-id))
                    exec-json (feature/stage-json-path nd "exec")
                    exec-log (feature/stage-log-path nd "exec")
                    done (feature/done-doc-path out-dir node-id)]
                ;; Plan stage: NOT part of the ladder, runs once on the original model
                (when (judgment/needs-plan d)
                  (let [plan-path (feature/plan-doc-path out-dir node-id)]
                    ;; a stale plan must not satisfy "planner did not create"
                    (io/delete! fs plan-path)
                    (stage! node-id "plan"
                            #(stage/run-stage agent (prompts/node-plan-prompt common plan-path)
                                              (judgment/plan-model d)
                                              (feature/stage-json-path nd "plan")
                                              (feature/stage-log-path nd "plan")
                                              (feature/planning-done-path nd)
                                              {:result-path (feature/plan-result-path out-dir node-id)}))
                    (when-not (io/exists? fs plan-path)
                      (throw (derr (str "planner did not create " plan-path))))))
                ;; Exec stage: retry ladder
                (let [exec-prompt (if (judgment/needs-plan d)
                                   (prompts/node-exec-prompt common (feature/plan-doc-path out-dir node-id))
                                   (prompts/node-direct-prompt common))
                      resume (when (judgment/needs-plan d)
                               (let [plan-result (try (stage/last-json (feature/stage-json-path nd "plan"))
                                                      (catch Exception _ nil))]
                                 (errors/blank->nil (get plan-result "session_id"))))]
                  (loop []
                    (let [model (exec-ladder/current-model ladder @ladder-state)]
                      (reset! actual-model (or model exec-model))
                      (let [prompt (if-let [fail @last-failure]
                                    (str exec-prompt "\n\n"
                                         "### Previous attempt failure\n\n"
                                         "The previous attempt on this node failed. "
                                         "Failure kind: " (some-> (:failure-kind fail) name) "\n"
                                         "Failure reason: " (some-> (:failure-reason fail) name) "\n"
                                         "Attempt: " (:attempt fail) "\n"
                                         "Model: " (:model fail) "\n\n"
                                         (exec-ladder/retry-guidance (:failure-reason fail)))
                                    exec-prompt)
                            result (try
                                    (swap! total-attempts inc)
                                    (stage! node-id "exec"
                                            #(stage/run-stage agent prompt model exec-json exec-log done
                                                              (when (and resume (= model exec-model)) {:resume resume})))
                                    :success
                                    (catch InterruptedException t
                                      (throw t))
                                    (catch clojure.lang.ExceptionInfo exc
                                      (if (stage/stage-error? exc)
                                        (let [ed (ex-data exc)
                                              failure-kind (:failure-kind ed)
                                              failure-reason (:failure-reason ed)]
                                          (reset! last-failure {:failure-kind failure-kind
                                                                :failure-reason failure-reason
                                                                :attempt (:attempt ed)
                                                                :model model})
                                          (when (= :stop (exec-ladder/failure-strategy failure-reason))
                                            (throw exc))
                                          (swap! ladder-state exec-ladder/next-step true)
                                          (let [s @ladder-state]
                                            (if (:exhausted? s)
                                              (throw exc)
                                              (do
                                                (when (:escalated? s)
                                                  (reset! actual-model (exec-ladder/current-model ladder s)))
                                                :retry))))
                                        (throw exc))))]
                        (when (= result :retry)
                          (recur)))))))
              ;; Self-verification after execution (impl_dag.py
              ;; _repair_self_verification): every declared write must exist and
              ;; the node must leave a structured verdict with positive evidence.
              (try (node-audit/audit-node-writes system worktree node-id (get node "writes"))
                   (catch clojure.lang.ExceptionInfo exc
                     (gate-failed! "write-scope" scope-failures
                                   {"node" node-id "error" (ex-message exc)
                                    "paths" (missing-writes fs worktree node-id (get node "writes"))}
                                   exc)))
              (scope-audited!)
              (try (node-audit/check-node-verdict system out-dir node-id)
                   (catch clojure.lang.ExceptionInfo exc
                     (gate-failed! "verdict-gate" verdict-failures
                                   {"node" node-id "error" (ex-message exc)} exc)))
              (swap! observed-gates assoc node-id passed-gates)
              (let [final-model @actual-model
                    s @ladder-state
                    ladder-extra {"model" final-model
                                  "attempts" @total-attempts}
                    ladder-extra (if-let [ef (:escalated-from s)]
                                   (assoc ladder-extra "escalated_from"
                                          (get ladder ef final-model))
                                   ladder-extra)]
                ;; Store ladder info in states so save-status! picks it up
                (swap! states update node-id merge ladder-extra)
                (run-lifecycle/emit-node-completed! system fs out-dir @feature-state node-id
                                                    {:model final-model
                                                     :duration-seconds (/ (- (System/nanoTime) started) 1e9)})
                (save-status!)
                (feature/exec-result-path out-dir node-id))
              (catch Exception exc
                (let [s @ladder-state
                      ladder-extra {"model" @actual-model
                                    "attempts" @total-attempts}
                      ladder-extra (if-let [ef (:escalated-from s)]
                                     (assoc ladder-extra "escalated_from"
                                            (get ladder ef @actual-model))
                                     ladder-extra)]
                  (swap! states update node-id merge ladder-extra
                         (when-let [reason (:failure-reason (ex-data exc))]
                           {"failure_reason" (name reason)
                            "retry_strategy" (if (= :stop (exec-ladder/failure-strategy reason))
                                               "stop" "exhausted")}))
                  (swap! failure-kinds assoc node-id
                         (some-> (:failure-kind (ex-data exc)) name))
                  (run-lifecycle/emit-node-failed! system fs @feature-state node-id
                                                   {:model @actual-model :error (ex-message exc) :out-dir out-dir})
                  (throw exc))))))
        fail-before-verification!
        (fn [exc]
          (set-verification! "failed" :error (ex-message exc))
          (reset! feature-state
                  (run-lifecycle/finish-run! system fs out-dir @feature-state "failed"
                                             {:run-start run-start :error (ex-message exc)}))
          (throw exc))
        on-state (fn [id state extra]
                   (swap! states update id merge
                          (merge {"state" state}
                                 (update-keys extra name)
                                 (when (and (= state "failed") (get @failure-kinds id))
                                   {"failure_kind" (get @failure-kinds id)})))
                   (save-status!))]
    (save-status!)
    (let [counts (scheduler/run-dag nodes run-node workers on-state
                                    {:running-extra (fn [id] {:model (judgment/exec-model (judgment/decision routing id))})
                                     :completed completed})
          clean? (and (zero? (:failed counts)) (zero? (:blocked counts)))
          ctx {:agent agent :out-dir out-dir :worktree worktree :feature @feature-state :dag dag :nodes nodes
               :routing routing :fs fs :system system :observed-gates @observed-gates
               :emit-verification-metric #(emit-metric! "verification" "verification" %)}
          vevent! (fn [suffix payload]
                    (try
                      (let [f @feature-state]
                        (obs/emit-verification-event
                         fs (obs/outbox-dir-for-feature out-dir :explicit-outbox-dir (get f "outbox_dir"))
                         (get f "id") "verification-attempt-1"
                         (get f "run_id") (get f "user_id") suffix payload))
                      (catch Exception _ nil)))]
      (when (and clean? (= mode "parallel"))
        ;; Wave-level write-scope audit (parallel only), before verification.
        (try (node-audit/audit-wave-write-scopes system worktree (keys nodes) nodes)
             (catch Exception exc
               (record-gate! system out-dir "write-scope"
                             (swap! scope-failures into
                                    (wave-failure-entries (ex-message exc))))
               (fail-before-verification! exc))))
      (when (and clean? (= mode "parallel")) (scope-audited!))
      (when clean?
        ;; Gate: every node needs a structured verdict with positive evidence.
        (try (node-audit/check-all-node-verdicts system out-dir (keys nodes))
             (catch Exception exc
               (record-gate! system out-dir "verdict-gate"
                             (swap! verdict-failures conj {"error" (ex-message exc)}))
               (fail-before-verification! exc)))
        (record-gate! system out-dir "verdict-gate" []))
      (if clean?
        (do
          (reset! feature-state (feature/set-status system out-dir @feature-state "verifying"))
          (set-verification! "running")
          (try
            (let [parsed (verify! ctx)]
              (feature/write-json system (feature/verifier-decision-path out-dir)
                                  (routing-decisions/verifier-decision-document
                                   (judgment/verification-model routing) "passed" (:raw parsed)))
              (apply set-verification! "passed" :evidence (:evidence parsed) :checks (:checks parsed)
                   :check_runs (:check-runs parsed)
       (when (seq (:remarks parsed)) [:remarks (:remarks parsed)]))
              (reset! feature-state
                      (run-lifecycle/finish-run! system fs out-dir @feature-state "done" {:run-start run-start}))
              (vevent! "passed" {"evidence" (:evidence parsed) "checks" (:checks parsed)})
              (println (str "verification: passed with " (judgment/verification-model routing)
                      "; listed commands " (get-in parsed [:check-runs "status"]) " against its log"))
              (println (str "Feature done documentation: " (get @feature-state "done_documentation"))))
            (catch Exception exc
              (feature/write-json system (feature/verifier-decision-path out-dir)
                                  (routing-decisions/verifier-decision-document
                                   (judgment/verification-model routing) "failed" {"error" (ex-message exc)}))
              (set-verification! "failed" :error (ex-message exc))
              (reset! feature-state
                      (run-lifecycle/finish-run! system fs out-dir @feature-state "failed"
                                                 {:run-start run-start :error (ex-message exc)}))
              (vevent! "failed" {"error" (ex-message exc)})
              (binding [*out* *err*] (println (str "verification failed: " (ex-message exc)))))))
        (reset! feature-state
                (run-lifecycle/finish-run! system fs out-dir @feature-state "failed" {:run-start run-start})))
      (let [rep (report/render-report fs out-dir profile :env env :clock (:clock system) :worktree worktree)
            html (render/render-html fs out-dir rep :env env)]
        (println (str "dispatch: " mode " (judgment); done=" (:done counts) " failed=" (:failed counts)
                      " blocked=" (:blocked counts)))
        (println (str "status: " (feature/status-path out-dir)))
        (println (str "HTML: " html)))
      (local-consumer/run-intake! system out-dir)
      (when (or (not clean?) (not= "passed" (get @verification "state")))
        (throw (derr "DAG did not complete with passing independent verification")))
      0)))

(defn run
  "Run the legacy DAG command while holding the feature-output lock shared
  with ledger writeback, so its final status/docs cannot race recording."
  [system args]
  (let [out-dir (or (cli-args/value-after args "--out-dir") (System/getProperty "user.dir"))]
    (output-lock/with-output-lock system out-dir
      #(run-unlocked system args))))

(defn command
  "CLI handler: [system args] -> exit code."
  [system args]
  (run system (cli-args/canonical "run" cli-spec args)))
