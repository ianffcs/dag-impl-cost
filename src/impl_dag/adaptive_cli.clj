(ns impl-dag.adaptive-cli
  "Reviewed adaptive DAG execution and speculation commands: command dispatch
  plus graph, review, Ralph, and result orchestration.  Worker construction
  lives in impl-dag.worker-config and run preparation (run contexts and
  runner options) in impl-dag.adaptive-run."
  (:require [clojure.data.json :as json]
            [clojure.string :as str]
            [impl-dag.args :as args]
            [impl-dag.artifact-gc :as artifact-gc]
            [impl-dag.breaking-gate :as breaking-gate]
            [impl-dag.continuation :as continuation]
            [impl-dag.errors :as errors]
            [impl-dag.router-client :as router]
            [impl-dag.executor :as executor]
            [impl-dag.feature :as feature]
            [impl-dag.graph :as graph]
            [impl-dag.ralph :as ralph]
            [impl-dag.render :as render]
            [impl-dag.revisions :as revisions]
            [impl-dag.run-store :as run-store]
            [impl-dag.runner :as runner]
            [impl-dag.runtime-control :as runtime-control]
            [impl-dag.stage :as stage]
            [impl-dag.speculation :as speculation]
            [impl-dag.worker-config :as worker-config]
            [impl-dag.adaptive-run :as adaptive-run]
            [observability.io :as io]))

(def actions #{"digest" "activate" "bind" "review" "split" "run" "graph" "status" "projection"
               "gc" "speculate" "promote" "reject" "control" "gate" "ralph"})

(def usage
  (str "usage: impl_dag.py adaptive {" (str/join "," (sort actions)) "} ...\n"))

(def ^:private worker-spec {"--executor-script" {} "--executor-argv" {} "--timeout" {}
                            "--executor-swe" {:flag true}
                            "--swe-worktree" {} "--swe-repo" {} "--swe-dispatcher" {}
                            "--swe-test-command" {} "--swe-profile" {}
                            "--swe-mode" {} "--swe-backend" {}
                            "--swe-artifacts-dir" {} "--swe-run-index" {} "--swe-routes" {}
                            "--swe-model-aliases" {} "--swe-effort" {}
                            "--swe-temperature" {} "--swe-max-tokens" {} "--swe-max-attempts" {}
                            "--verifier-router" {:flag true}
                            "--verifier-temperature" {} "--verifier-max-tokens" {}})

(def ^:private specs
  {"digest" {"--dag" {:required true} "--routing" {:required true}}
   "activate" {"--out-dir" {:required true} "--dag" {:required true}
               "--routing" {:required true} "--review" {:required true} "--parent" {}}
   "bind" {"--out-dir" {:required true} "--session" {:required true}}
   "review" (merge worker-spec
                   {"--out-dir" {:required true}
                    "--dag" {} "--routing" {} "--review" {} "--planner-model" {} "--feedback" {}
                    "--reason" {} "--node" {} "--verifier-script" {} "--verifier-argv" {}
                    "--verifier-timeout" {}
                    "--pending-repair" {:flag true} "--print" {:flag true} "--yolo" {:flag true}
                    "--watch" {:flag true}})
   "split" {"--dag" {:required true} "--node" {:required true}
            "--children" {:required true} "--output" {:required true}
            "--max-depth" {}}
   "status" {"--out-dir" {:required true}}
   "projection" {"--out-dir" {:required true}}
   "control" {"--out-dir" {:required true} "--request" {:required true}}
   "gc" {"--out-dir" {:required true} "--grace-seconds" {} "--apply" {:flag true}}
   "run" (merge worker-spec
                {"--out-dir" {:required true}
                 "--standalone" {:flag true}
                 "--verifier-script" {} "--verifier-argv" {}
                 "--verifier-timeout" {} "--proposal" {:repeat true}
                 "--max-repairs" {} "--max-attempts" {} "--max-total-attempts" {}
                 "--workers" {} "--cost-policy" {} "--candidates" {}
                 "--review-repairs" {:flag true} "--yolo" {:flag true}
                 "--auto-split" {:flag true} "--split-model" {} "--split-review-model" {}
                 "--max-splits" {} "--max-split-depth" {} "--max-split-redos" {}
                 "--max-children" {} "--max-brief-revisions" {} "--max-split-revisions" {}
                 "--judgment-command" {}
                 "--readiness-threshold" {} "--success-threshold" {}
                 "--max-escalations" {} "--retries-per-tier" {}
                 "--retry-budget-adapter" {:flag true}
                 "--ralph" {:flag true} "--ralph-max-iterations" {}
                 "--ralph-agent-argv" {} "--ralph-models" {}
                 "--ralph-retries-per-model" {} "--ralph-timeout" {}})
   "graph" (merge worker-spec {"--out-dir" {:required true}
                                "--verifier-script" {} "--verifier-argv" {}
                                "--verifier-timeout" {}})
   "speculate" (merge worker-spec {"--out-dir" {:required true}
                                   "--node" {:required true}
                                   "--assumptions" {:required true} "--revision" {}})
   "promote" (merge worker-spec {"--out-dir" {:required true} "--attempt" {:required true}})
   "reject" (merge worker-spec {"--out-dir" {:required true} "--attempt" {:required true}
                                "--reason" {}})
   ;; Candidate 3: the bounded breaking gate between plan and activate.
   ;; It only proposes/activates digest-bound revisions; deterministic
   ;; validation and the existing review path still govern.
   "gate" {"--out-dir" {:required true}
           "--dag" {} "--routing" {}
           "--max-brief-revisions" {} "--max-split-revisions" {}
           "--max-children" {}
           "--split-model" {} "--judgment-command" {}
           "--readiness-threshold" {} "--success-threshold" {}
           "--max-escalations" {} "--price-band" {}
           "--confirm-threshold" {} "--confirm-model" {}
           "--retries-per-tier" {} "--retry-budget-adapter" {:flag true}}
   ;; Post-DAG Ralph loop: fresh-context agent iterations over a prd.json
   ;; built from the DAG until every story passes (snarktank/ralph).
   "ralph" {"--out-dir" {:required true} "--repo" {}
            "--ralph-max-iterations" {} "--ralph-agent-argv" {}
            "--ralph-models" {} "--ralph-retries-per-model" {}
            "--ralph-timeout" {}}})

(defn parse-graph-args [argv]
  (let [parsed (args/parse "adaptive graph" (get specs "graph") argv)]
    ;; An unset opt-in --verifier-router stays absent (graph consumers read it
    ;; with `get`), so the parsed map keeps its pre-router shape.
    (cond-> parsed
      (false? (get parsed "--verifier-router")) (dissoc "--verifier-router"))))


(defn- fail [message]
  (throw (errors/feature-run-error message)))

(defn- parse-command-args [action argv]
  (args/parse (str "adaptive " action) (get specs action) argv))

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

(defn- json-path [system arg-map flag]
  (read-json system (get arg-map flag)))

(defn- emit! [value]
  (println (json/write-str value {:indent 2})))

(defn- command-gc [system arg-map]
  (let [raw (get arg-map "--grace-seconds" "86400")
        grace (try (Double/parseDouble raw)
                   (catch NumberFormatException _
                     (fail "argument --grace-seconds must be a number")))]
    (when-not (and (Double/isFinite grace) (not (neg? grace)))
      (fail "argument --grace-seconds must be finite and non-negative"))
    (emit! (artifact-gc/collect! (run-store/run-store system (get arg-map "--out-dir"))
                                {:grace-seconds grace :dry-run? (not (get arg-map "--apply"))}))
    0))

(defn- graph-options [system app exec-worker verify-execute! verify-worker]
  (let [active-routing (fn []
                         (:raw (second (revisions/checked-active
                                        (run-store/load-manifest system (:store app))))))]
    {:system system
     :executor (fn [node inputs model work]
                 (let [direction (get work "direction")
                       manifest (run-store/load-manifest system (:store app))
                       markdown (get-in manifest
                                        ["passes" (get work "pass_id") "markdown" direction
                                         (get node "id") "content"])
                       attempt-dir (run-store/attempt-dir (:store app) (get work "id"))
                       node (-> node
                                (merge (worker-config/reviewed-tunables (active-routing) (get node "id")))
                                (assoc "model" model "markdown" markdown))
                       result (if (= direction "forward")
                                (exec-worker node inputs attempt-dir)
                                (if verify-worker
                                  (executor/execute verify-worker node inputs attempt-dir)
                                  (fail (str "backward passes execute nodes with the isolated verifier worker;"
                                             " --verifier-router only verifies the completed pass"
                                             " (use --verifier-script/--verifier-argv for backward work)"))))]
                   (assoc result :state "done")))
   :distill (fn [node-id outcome markdown]
              (let [attempt-id (get outcome "attempt_id")
                    attempt-dir (if attempt-id
                                  (run-store/attempt-dir (:store app) attempt-id)
                                  (str (:attempts-dir (:store app)) "/distill-" node-id))]
                ((requiring-resolve 'impl-dag.pass-worker/distill)
                 system (stage/system-agent system) {:node node-id :outcome outcome :model (get outcome "model")
                                     :evidence (or (get outcome "evidence") [])
                                     :markdown markdown}
                 attempt-dir)))
   :verifier (fn [revision outcomes]
               (let [attempt-id (str (java.util.UUID/randomUUID))
                     attempt-dir (str (:attempts-dir (:store app)) "/" attempt-id)]
                 (io/mkdirs! (:fs system) attempt-dir)
                 (let [verdict ((worker-config/verifier-fn verify-execute! system) revision outcomes attempt-dir)]
                   {:passed (true? (get verdict "implemented")) :verdict verdict})))}))

(defn serve-graph!
  "Start the graph UI over loopback using adaptive run worker configuration."
  [system arg-map graph-path]
  (let [out-dir (get arg-map "--out-dir")
        exec-worker (:executor (worker-config/selected-executor system arg-map))
        {:keys [execute! worker]} (worker-config/selected-verify system arg-map)
        app (graph/application system out-dir)
        html (or (io/read-file (:fs system) graph-path)
                 (fail "graph HTML is missing; render the graph first"))]
    (graph/serve! app html (graph-options system app exec-worker execute! worker))))

(defn start-review-pass!
  "Start a confirmed reviewed pass through the same application as adaptive graph."
  [system arg-map source direction]
  (let [out-dir (get arg-map "--out-dir")
        app (graph/application system out-dir)
        manifest (run-store/load-manifest system (:store app))
        [revision _] (revisions/checked-active manifest)
        _ (when-not revision (fail "a pass requires an active reviewed revision"))
        _ (when (not= (revisions/digest (:dag source) (:routing source)) (get revision "digest"))
            (fail "the reviewed revision changed; reopen review before starting a pass"))
        nodes (get-in revision ["dag" "nodes"])
        settings (into {} (for [node nodes
                                :let [id (get node "id")]]
                            [id {direction (or (get-in manifest ["graph_settings" direction id])
                                               {"model" nil "retries" 1})}]))
        exec-worker (:executor (worker-config/selected-executor system arg-map))
        {:keys [execute! worker]} (worker-config/selected-verify system arg-map)
        launched (graph/launch-pass! app {"direction" direction "revision_id" (get revision "id")
                                          "settings" settings}
                                     (graph-options system app exec-worker execute! worker))]
    launched))

(def before-run!
  "Adaptive before-run hook; see impl-dag.adaptive-run/before-run!."
  adaptive-run/before-run!)

(def after-run!
  "Adaptive after-run hook; see impl-dag.adaptive-run/after-run!."
  adaptive-run/after-run!)

(defn- ralph-models
  "--ralph-models (comma-separated, cheapest first), else the gate's
  cheapest-first rewriter ladder for the active routing."
  [system arg-map routing]
  (if-let [raw (get arg-map "--ralph-models")]
    (vec (remove str/blank? (map str/trim (str/split raw #","))))
    ((requiring-resolve 'impl-dag.model-ladder/rewriter-ladder) system routing nil)))

(defn- ralph-loop!
  "Build the Ralph PRD from the active revision and run the loop."
  [system arg-map out-dir]
  (let [out-dir (.getAbsolutePath (java.io.File. ^String out-dir))
        store (run-store/run-store system out-dir)
        manifest (run-store/load-manifest system store)
        [bundle routing] (or (revisions/checked-active manifest)
                             (fail "ralph needs an active reviewed revision"))
        accepted (set (keys (run-store/accepted-attempts system store (get bundle "id") manifest)))
        doc (ralph/prd {:project (or (get manifest "feature_id") (get manifest "run_id"))
                        :branch (str "ralph/" (.getName (java.io.File. out-dir)))
                        :description (str "Remaining work for DAG revision " (get bundle "id"))}
                       (get bundle "dag") accepted)
        prepared (ralph/prepare! system out-dir doc)
        timeout (get arg-map "--ralph-timeout")]
    (ralph/run-loop! system prepared
                     {:repo (or (get arg-map "--repo") (get arg-map "--swe-worktree")
                                (get arg-map "--swe-repo") (get-in system [:env "PWD"]))
                      :models (ralph-models system arg-map routing)
                      :agent-argv (some-> (get arg-map "--ralph-agent-argv") json/read-str)
                      :retries-per-model (adaptive-run/parse-int arg-map "--ralph-retries-per-model" nil)
                      :max-iterations (adaptive-run/parse-int arg-map "--ralph-max-iterations" nil)
                      :timeout-ms (some-> timeout stage/parse-duration-ms)})))

(defn- command-ralph [system arg-map]
  (let [result (ralph-loop! system arg-map (get arg-map "--out-dir"))]
    (emit! result)
    (if (= "complete" (get result "status")) 0 2)))

(defn- command-gate
  "The bounded breaking gate between plan and activate: run node_action /
  refine-brief / split-node over the planned DAG + Routing until every node
  has a cheap route or the limits are exhausted.  The draft documents come
  from --dag/--routing or from the out-dir's dag.json/routing.json; every
  decision is recorded in the manifest's \"brief_decisions\" ledger.  Exit 0
  when every node gated, 2 otherwise."
  [system arg-map]
  (let [out-dir (get arg-map "--out-dir")
        system (adaptive-run/system-with-judgment-command system arg-map)
        store (run-store/run-store system out-dir)
        dag (if-let [path (get arg-map "--dag")]
              (read-json system path)
              (read-json system (feature/dag-path out-dir)))
        routing (if-let [path (get arg-map "--routing")]
                  (read-json system path)
                  (read-json system (feature/routing-path out-dir)))
        summary (breaking-gate/run-gate!
                 store system dag routing
                 (merge (adaptive-run/split-child-options system arg-map)
                        (adaptive-run/retry-ladder-options arg-map)
                  (cond-> {:url (router/base-url (:env system))
                           :api-key (router/token (:env system))
                           :http (:http system)
                           :system system
                           :max-split-revisions (adaptive-run/parse-int arg-map "--max-split-revisions" 2)}
                    (get arg-map "--split-model") (assoc :split-model (get arg-map "--split-model"))
                    (get arg-map "--readiness-threshold") (assoc :readiness-threshold
                                                                 (adaptive-run/parse-threshold arg-map "--readiness-threshold"))
                    (get arg-map "--success-threshold") (assoc :success-threshold
                                                               (adaptive-run/parse-threshold arg-map "--success-threshold"))
                    (get arg-map "--max-escalations")
                    (assoc :max-escalations (adaptive-run/parse-int arg-map "--max-escalations" 2))
                    (get arg-map "--price-band")
                    (assoc :price-band (adaptive-run/parse-threshold arg-map "--price-band"))
                    (get arg-map "--confirm-threshold")
                    (assoc :confirm-threshold (adaptive-run/parse-threshold arg-map "--confirm-threshold"))
                    (get arg-map "--confirm-model")
                    (assoc :confirm-model (get arg-map "--confirm-model")))))]
    (emit! summary)
    (if (= "gated" (get summary "status")) 0 2)))

(defn- command-review [system options]
  ((requiring-resolve 'impl-dag.review/command) system options start-review-pass!))

(defn- report-run-result! [context arg-map result]
  (let [{:adaptive-run/keys [system out-dir store split-cfg]} context]
    (if (= "awaiting_repair_review" (get result "status"))
      (if (System/console)
        (do (command-review system {"--out-dir" out-dir "--pending-repair" true})
            3)
        (do (emit! (assoc result "review_argv"
                          ["adaptive" "review" "--out-dir" out-dir "--pending-repair"]))
            3))
      (let [reason (continuation/stop-reason result)
            result (cond-> result
                     reason (assoc "stop_reason" (name reason))
                     split-cfg (assoc "splits"
                                      ((requiring-resolve 'impl-dag.auto-split/summary)
                                       (run-store/load-manifest system store))))
            result (cond-> result
                     (and (get arg-map "--ralph") (= "done" (get result "status")))
                     (assoc "ralph" (ralph-loop! system arg-map out-dir)))]
        (emit! result)
        (if (and (= "done" (get result "status"))
                 (or (nil? (get result "ralph"))
                     (= "complete" (get-in result ["ralph" "status"]))))
          0 2)))))

(defn- command-run [system arg-map]
  (let [context (if (get arg-map "--standalone")
                  (adaptive-run/standalone-run-context system arg-map)
                  (adaptive-run/model-assisted-run-context system arg-map))
        {:adaptive-run/keys [system store]} context
        result (runner/run! system store (adaptive-run/runner-run-options context arg-map))]
    (report-run-result! context arg-map result)))

(defn- command-speculate [system arg-map]
  (when (get arg-map "--executor-swe")
    (fail "SWE execution is non-isolated and cannot speculate"))
  (when (get arg-map "--verifier-router")
    (fail "--verifier-router is not supported for speculate; speculation lanes are settled by run"))
  (let [store (run-store/run-store system (get arg-map "--out-dir"))
        worker (worker-config/worker-executor system arg-map "executor")]
    (emit! (speculation/launch! system store worker (get arg-map "--node")
                                (json-path system arg-map "--assumptions")
                                {:revision-id (get arg-map "--revision")}))
    0))

(defn- command-graph [system arg-map]
  (let [target (render/render-graph system (get arg-map "--out-dir"))]
    (with-open [server (serve-graph! system arg-map target)]
      (emit! {"status" "serving" "graph" target
              "url" (str "http://127.0.0.1:" (:port server)
                         "#session=" (:session-secret server))})
      (flush)
      @(promise))
    0))

(defn- command-settle [system action arg-map]
  (let [out-dir (get arg-map "--out-dir")
        store (run-store/run-store system out-dir)
        attempt (get arg-map "--attempt")
        promote? (= "promote" action)
        result (if promote?
                 (speculation/promote! system store attempt)
                 (speculation/reject! system store attempt (get arg-map "--reason" "rejected")))
        promoted? (true? (get result "promoted"))]
    (when promoted?
      (run-store/with-owner
        system
        store
        (fn []
          (let [manifest (run-store/load-manifest system store)]
            (when (revisions/active-id manifest)
              (let [feature (feature/project-adaptive system out-dir manifest nil (:clock system))]
                (run-store/update! system store #(assoc % "feature_id" (get feature "id")))))))))
    (emit! result)
    (if (and promote? (not promoted?)) 2 0)))

(defn dispatch
  "Execute an adaptive action; returns the process exit code."
  [system action argv]
  (if-not (contains? actions action)
    (fail (str "unknown adaptive command: " action))
    (if-not (contains? specs action)
      (fail (str "adaptive " action " is not implemented yet"))
      (let [arg-map (parse-command-args action argv)]
        (case action
          "digest" (do (emit! {"digest" (revisions/digest (json-path system arg-map "--dag")
                                                         (json-path system arg-map "--routing"))}) 0)
          "activate" (let [store (run-store/run-store system (get arg-map "--out-dir"))]
                       (run-store/with-owner
                        system
                        store
                        (fn []
                          (let [manifest (run-store/load-manifest system store)
                                parent (if (contains? arg-map "--parent")
                                         (get arg-map "--parent")
                                         (revisions/active-id manifest))
                                bundle (revisions/build-bundle
                                        (json-path system arg-map "--dag")
                                        (json-path system arg-map "--routing")
                                        (json-path system arg-map "--review") parent)
                                active (revisions/activate! system store bundle parent)]
                            (emit! {"active_revision" active "status" "active"})
                            0))))
          "review" (command-review system arg-map)
          "split" (let [children-doc (json-path system arg-map "--children")
                        children (if (map? children-doc) (get children-doc "children") children-doc)
                        max-depth (adaptive-run/parse-int arg-map "--max-depth" 8)
                        proposed (revisions/split-dag (json-path system arg-map "--dag")
                                                      (get arg-map "--node") children
                                                      {:max-depth max-depth
                                                       :env (:env system)})]
                    (feature/write-json system (get arg-map "--output") proposed)
                    (emit! {"status" "proposed" "dag" (get arg-map "--output")}) 0)
          "status" (do (emit! (run-store/load-manifest
                               system
                               (run-store/run-store system (get arg-map "--out-dir")))) 0)
          "control" (do (emit! (runtime-control/command! system (get arg-map "--out-dir")
                                                          (json-path system arg-map "--request"))) 0)
          "projection" ((requiring-resolve 'impl-dag.projection/command) system arg-map)
          "bind" ((requiring-resolve 'impl-dag.omh-binding/command) system arg-map)
          "run" (command-run system arg-map)
          "graph" (command-graph system arg-map)
          "gc" (command-gc system arg-map)
          "gate" (command-gate system arg-map)
          "ralph" (command-ralph system arg-map)
          "speculate" (command-speculate system arg-map)
          ("promote" "reject") (command-settle system action arg-map))))))

(defn command
  "CLI handler suitable for `impl-dag.cli`: [system args] -> exit code."
  [system argv]
  (cond
    (contains? #{"--help" "-h"} (first argv))
    (do (.write *out* usage) (.flush *out*) 0)

    (empty? argv)
    (fail "adaptive command is required; use --help to list actions")

    :else
    (dispatch system (first argv) (subvec (vec argv) 1))))
