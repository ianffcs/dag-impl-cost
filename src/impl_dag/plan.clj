(ns impl-dag.plan
  "OBS-14: the `plan` command (impl_dag.py cmd_plan:183-216, read_task).

  Python symbol -> Clojure: cmd_plan -> `run`/`command`; read_task ->
  `read-task`.  The planner is an agent stage (`impl-dag.stage/run-stage`);
  the agent is `(:agent system)` when injected (tests), else the Qwen process
  adapter built from the system (`impl-dag.stage/system-agent`).

  Decision inputs: the budget recommendation is invoked through the
  configured decision backend (`IMPL_DAG_DECISION_BACKEND`, default `judgment`)
  via `impl-dag.decision-backends`, so an explicitly configured Kev/Jev/
  OpenJev backend without a real injected adapter fails with the explicit
  unavailable error instead of falling back silently.  A `--judgment-budget-
  decision` file overrides every backend.  The default (unset) backend keeps
  the historical optional behavior: no recommender means deterministic
  defaults, so standalone planning needs no judgment-model server.

  The planner prompt and the durable planner decision carry the live ranked
  candidates with factor breakdowns (`impl-dag.routing-decisions`), plus a
  freshness block later validated before `validate`/`run`.

  Brief versioning (Candidate 1): the brief is a versioned document owned by
  `impl-dag.brief-versions`, durable as the additive manifest key
  \"brief_versions\".  A rephrased task with the same feature identity
  appends brief version n+1 and re-derives budgets against the versioned
  brief identity instead of hard-erroring with \"planning brief changed\";
  an identical task keeps the pre-versioning behavior byte-for-byte.
  Refusing to overwrite an existing dag.json or to plan over an active
  adaptive revision is unchanged, so a version transition can only happen
  while the run is still being planned.

  Divergence: argparse's mutually exclusive required group --task/--task-file
  is enforced here (impl-dag.args has no groups) with argparse wording."
  (:require [clojure.java.io :as jio]
            [clojure.string :as str]
            [impl-dag.args :as cli-args]
            [impl-dag.budget-sizing :as budget-sizing]
            [impl-dag.brief-versions :as brief-versions]
            [impl-dag.decision-backends :as decision-backends]
            [impl-dag.document :as document]
            [impl-dag.errors :as errors]
            [impl-dag.feature :as feature]
            [impl-dag.judgment :as judgment]
            [impl-dag.prompts :as prompts]
            [impl-dag.report :as report]
            [impl-dag.render :as render]
            [impl-dag.revisions :as revisions]
            [impl-dag.roles :as roles]
            [impl-dag.routing-decisions :as routing-decisions]
            [impl-dag.role-election :as role-election]
            [impl-dag.run-store :as run-store]
            [impl-dag.stage :as stage]
            [impl-dag.settings :as settings]
            [impl-dag.validate :as validate]
            [observability.events :as events]
            [observability.io :as io])
  (:import [java.nio.file Paths]))

(def ^:private cli-spec
  {"--profile" {:required true :choices judgment/profiles}
   "--model" {:required true}
   "--strategy" {:required true :choices (vec (keys judgment/strategies))}
   "--out-dir" {:required true}
   "--task" {}
   "--task-file" {}
   "--judgment-budget-decision" {}
   "--max-forward-rounds" {}
   "--max-backward-rounds" {}})

(defn- round-ceiling [args flag default]
  (if-let [raw (cli-args/value-after args flag)]
    (let [n (parse-long raw)]
      (when-not (and n (<= 0 n))
        (errors/throw-error (str flag " must be a non-negative integer")))
      n)
    default))

(defn- decision-adapter
  "The injected adapter for the configured decision backend.  An explicitly
  selected backend (`IMPL_DAG_DECISION_BACKEND` set) requires a real adapter:
  Kev/Jev/OpenJev without one raise the explicit unavailable error.  The
  default (unset) `judgment` backend keeps the historical optional behavior — no
  recommender means deterministic budget defaults, so standalone planning
  needs no judgment-model server, local or remote."
  [system backend env]
  (if (some? (settings/raw-setting env decision-backends/setting-name))
    (decision-backends/require-backend system backend)
    (decision-backends/backend-adapter system backend)))

(defn read-task
  "Task text: --task-file contents (stripped) or --task (stripped); empty
  raises `task is empty` (impl_dag.py read_task)."
  [args]
  (let [file (cli-args/value-after args "--task-file")
        task (if file
               (try (str/trim (slurp file))
                    (catch java.io.IOException exc
                      (throw (document/dag-error
                              (str "cannot read task file: " (or (ex-message exc) (str exc)))))))
               (str/trim (str (cli-args/value-after args "--task"))))]
    (when (str/blank? task)
      (throw (document/dag-error "task is empty")))
    task))

(defn real-path
  "Path.resolve(): absolute, symlinks resolved when the path exists."
  [p]
  (let [f (jio/file p)]
    (if (.exists f)
      (str (.toRealPath (.toPath f) (make-array java.nio.file.LinkOption 0)))
      (str (.normalize (.toAbsolutePath (Paths/get (str p) (make-array String 0))))))))

(defn- plan-under-owner
  [system args fs out-dir profile model strategy task]
  (let [dag-path (feature/dag-path out-dir)]
    (when (io/exists? fs dag-path)
      (throw (document/dag-error
              (str "refusing to overwrite existing " dag-path "; use a new output directory"))))
    (let [store (run-store/run-store system out-dir)
          manifest (run-store/load-manifest system store)
          _ (when (revisions/active-id manifest)
              (errors/throw-error "this output directory already has an active adaptive revision"))
          existing (feature/read-json system (feature/feature-path out-dir) false)
          feature-id (or (get manifest "feature_id") (get existing "id")
                         (feature/new-feature-id-with-clock (:clock system) task))
          decision-path (cli-args/value-after args "--judgment-budget-decision")
          backend (decision-backends/configured-backend (:env system))
          recommend (if decision-path
                      (fn [_] (feature/read-json system decision-path true))
                      (decision-adapter system backend (:env system)))
          ranking (routing-decisions/planner-ranking (:fetch system) (:env system) fs system)
          ceilings {:forward-rounds (round-ceiling args "--max-forward-rounds" 8)
                    :backward-rounds (round-ceiling args "--max-backward-rounds" 8)
                    :forward-nodes (or (settings/int-setting (:env system) "IMPL_DAG_MAX_NODES") 64)}
          saved (some-> (get manifest "adaptive_budget") (update-keys keyword))
          chain (brief-versions/from-manifest manifest)
          _ (when (and chain (not= feature-id (brief-versions/chain-feature-id chain)))
              (errors/throw-error
               (str "brief version chain belongs to feature "
                    (brief-versions/chain-feature-id chain)
                    "; refusing to plan feature " feature-id)))
          prior-text (or (some-> chain brief-versions/current-text) (get existing "task"))
          rephrased? (and (some? prior-text) (not= prior-text task))
          chain' (cond
                   (not rephrased?) nil
                   chain (brief-versions/append-version chain task nil)
                   (get existing "task")
                   (brief-versions/append-version
                    (brief-versions/new-chain feature-id (get existing "task")) task nil)
                   :else nil)
          _ (when (and (not rephrased?) saved (not= (:brief-id saved) (budget-sizing/brief-id task)))
              (errors/throw-error "planning brief changed; use a new output directory"))
          budget (if (and (not rephrased?) saved)
                   saved
                   (budget-sizing/size-budgets
                    (cond-> {:brief task :ceilings ceilings :recommend recommend}
                      chain' (assoc :brief-version (brief-versions/current-version chain')))))
          _ (run-store/update! system store #(cond-> (assoc % "adaptive_budget" budget "feature_id" feature-id)
                                        chain' (assoc "brief_versions" chain')))
          limits (run-store/initialize-directional-limits!
                  system store {:max-forward-rounds (min (:forward-rounds budget) (:forward-rounds ceilings))
                         :max-backward-rounds (min (:backward-rounds budget) (:backward-rounds ceilings))
                         :max-nodes (min (:forward-node-cap budget) (:forward-nodes ceilings))})
          _ (when (zero? (get limits "max_nodes"))
              (errors/throw-error "forward node budget exhausted before planning"))
          reservation-id (str "plan:" (:brief-id budget) ":"
                              (count (get-in manifest ["directional_usage" "forward"])))
          reserved (run-store/reserve-directional-round! system store "forward" reservation-id)
          _ (when (= reservation-id (get-in reserved ["directional_stop" "reservation_id"]))
              (errors/throw-error "forward decomposition budget exhausted before planning"))
          node-cap (get limits "max_nodes")
          feature-doc (feature/feature-done-path out-dir feature-id)
          prediction (feature/read-json system (feature/prediction-path out-dir) false)]
      (feature/write-json system (feature/feature-path out-dir)
                          (array-map "id" feature-id
                                     "task" task
                                     "status" "planned"
                                     "profile" profile
                                     "created_at" (events/format-instant (io/now (:clock system)))
                                     "prediction" prediction
                                     "adaptive_budget" budget
                                     "done_documentation" feature-doc))
      (let [done-path (feature/planning-done-path out-dir)
            prompt (prompts/planner-prompt feature-id feature-doc strategy
                                           (cond-> (get judgment/strategies strategy)
                                             (or recommend (< node-cap 64)) (str "\nThe DAG may contain at most "
                                                            node-cap " nodes."))
                                           dag-path task (:ranked ranking))
          configured? (not (str/blank? (get-in system [:env "IMPL_DAG_AGENT_CONFIG"])))
          role-config (if configured?
                        (:role-config system)
                        (assoc-in (:role-config system) [:roles :planner :model] model))
          resolved (roles/resolve-role system role-config :planner)
          role-route (:route resolved)
          agent (if (= :qwen-cli (:adapter role-route))
                  (:invoke resolved)
                  (fn [prompt _model resume json-path log-path]
                    ((:invoke resolved) {:prompt prompt :resume resume
                                         :json-path json-path :log-path log-path})))]
        (stage/run-stage agent prompt model
                         (feature/stage-json-path out-dir "planner")
                         (feature/stage-log-path out-dir "planner")
                         done-path)
        (let [[raw-dag _] (document/load-dag system out-dir)
              [dag nodes] (document/validate-dag-document raw-dag node-cap)]
          (feature/write-json system (feature/planner-decision-path out-dir)
                              (routing-decisions/planner-decision-document
                               (array-map "profile" profile "model" model "strategy" strategy
                                          "role" (name (:role role-route))
                                          "provider" (:provider role-route)
                                          "provider_adapter" (name (:adapter role-route))
                                          "feature_id" feature-id "done" done-path
                                          "source" "judgment")
                               {:backend backend
                                :policy (:policy ranking)
                                :ranked (:ranked ranking)
                                :model-stats (:model-stats ranking)
                                :pricing (:pricing ranking)
                                :inventory (:inventory ranking)}))
          (let [rep (report/render-report fs out-dir profile :env (:env system) :clock (:clock system))
                html (render/render-html fs out-dir rep :env (:env system))]
            (println (str "Feature: " feature-id))
            (println (str "Planner route: " (name (:role role-route)) " via " (:provider role-route)
                          " (" (:model role-route) ")"))
            (println (str "DAG ready: " dag-path " (" (count nodes) " nodes; task: "
                          (or (get dag "task") "") ")"))
            (println (str "Planning documentation: " done-path))
            (println (str "HTML: " html))))))
    0))

(defn run
  [system args]
  (let [fs (:fs system)
        profile (cli-args/value-after args "--profile")
        model (if (str/blank? (get-in system [:env "IMPL_DAG_AGENT_CONFIG"]))
                (cli-args/value-after args "--model")
                (get-in system [:role-config :roles :planner :model]))
        strategy (cli-args/value-after args "--strategy")
        task (read-task args)
        raw (cli-args/value-after args "--out-dir")
        planner-provider (get-in system [:role-config :roles :planner :provider])
        {snapshot-system :system}
        (role-election/start!
         system "plan" raw
         {:before-ask (fn [{:keys [fetch]}]
                        (when (= :qwen-cli (get-in system [:role-config :providers planner-provider :adapter]))
                          (validate/require-models fetch [model]))
                        (run-store/ensure-run-dir! system raw))})
        out-dir (real-path raw)]
    (run-store/with-run-owner
     snapshot-system out-dir
     #(plan-under-owner snapshot-system args fs out-dir profile model strategy task))))

(defn- check-task-group! [args]
  (let [task? (some #{"--task"} args)
        file? (some #{"--task-file"} args)]
    (cond
      (and task? file?)
      (errors/throw-error "impl-dag plan: error: argument --task-file: not allowed with argument --task")
      (not (or task? file?))
      (errors/throw-error "impl-dag plan: error: one of the arguments --task --task-file is required"))))

(defn command
  "CLI handler: [system args] -> exit code."
  [system args]
  (let [canon (cli-args/canonical "plan" cli-spec args)]
    (check-task-group! canon)
    (run system canon)))
