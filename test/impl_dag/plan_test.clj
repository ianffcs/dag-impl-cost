(ns impl-dag.plan-test
  "OBS-14 wave 2: the `plan` command (impl_dag.py cmd_plan) via ScriptedAgent,
  plus test_characterise_cmd_plan_prompt."
  (:require [clojure.data.json :as json]
            [clojure.java.io :as io]
            [clojure.string :as str]
            [clojure.test :refer [deftest is testing]]
            [impl-dag.cli :as cli]
            [impl-dag.plan :as plan]
            [impl-dag.prompts :as prompts]
            [impl-dag.brief-versions :as brief-versions]
            [impl-dag.budget-sizing :as budget-sizing]
            [impl-dag.judgment :as judgment]
            [impl-dag.routing-decisions :as routing-decisions]
            [impl-dag.run-store :as run-store]
            [impl-dag.scripted-agent :as sa :refer [scripted-agent temp-dir]]
            [impl-dag.system :as system]))

(defn- rj [p] (json/read-str (slurp p)))

(defn- sys-with [agent]
  (merge (system/make-system {:env {} :fetch (fn [] sa/default-models)}) {:agent agent}))

(defn- planner-script [dag]
  (fn [call]
    {:writes {(str (.getParent (io/file (:json-path call))) "/dag.json") (json/write-str dag)}}))

(defn- invoke [system argv]
  (let [out (java.io.StringWriter.) err (java.io.StringWriter.)]
    (binding [*out* out *err* err]
      (try {:exit (plan/command system argv) :out (str out) :err (str err)}
           (catch clojure.lang.ExceptionInfo e {:error (ex-message e) :out (str out)})))))

(def ^:private dag {"task" "T" "nodes" [(sa/node "a") (sa/node "b" :deps ["a"])]})

(defn- args [dir & more]
  (into ["--profile" "cost" "--model" "pm" "--strategy" "single-node" "--out-dir" dir] more))

(deftest cmd-plan-happy-path-and-prompt-characterisation
  (let [dir (str (temp-dir) "/out")
        {:keys [agent calls]} (scripted-agent {"planner" (planner-script dag)})
        strategy (first (keys judgment/strategies))
        system (sys-with agent)
        r (invoke system ["--profile" "cost" "--model" "pm" "--strategy" strategy
                          "--out-dir" dir "--task" "  build it  "])
        feat (rj (str dir "/feature.json"))
        call (first @calls)
        ranking (routing-decisions/planner-ranking (:fetch system) (:env system) (:fs system))]
    (is (= 0 (:exit r)) (str r))
    (is (= "planned" (get feat "status")))
    (is (= "build it" (get feat "task")) "task is stripped")
    (is (= "cost" (get feat "profile")))
    (is (= (str dir "/" (get feat "id") "-done.md") (get feat "done_documentation"))
        "feature done doc path under out dir")
    (is (= [["out" "planner" "pm"]] (sa/call-summary calls)))
    (is (= (str (prompts/planner-prompt (get feat "id") (get feat "done_documentation") strategy
                                        (get judgment/strategies strategy) (str dir "/dag.json") "build it"
                                        (:ranked ranking))
                (prompts/done-doc-suffix (str dir "/planning-done.md")))
           (:prompt call))
        "planner prompt is exactly planner-prompt (with ranked candidates) + done-doc suffix")
    (is (str/includes? (:prompt call) "LIVE RANKED MODEL CANDIDATES")
        "planner input carries the ranked candidates with factor breakdowns")
    (let [decision (rj (str dir "/planner-decision.json"))]
      (is (= {"profile" "cost" "model" "pm" "strategy" strategy "feature_id" (get feat "id")
              "role" "planner" "provider" "qwen-cli" "provider_adapter" "qwen-cli"
              "source" "judgment"}
             (select-keys decision ["profile" "model" "strategy" "feature_id" "role"
                                    "provider" "provider_adapter" "source"])))
      (is (= "judgment" (get decision "decision_backend")))
      (is (= "balanced" (get decision "provider_policy")))
      (is (= (routing-decisions/ranked-payload (:ranked ranking))
             (get decision "ranked_candidates")))
      (is (= (routing-decisions/freshness-block (mapv :model (:ranked ranking)) "judgment" "balanced")
             (get decision "freshness")))
      (is (contains? decision "confidence"))
      (is (seq (get decision "evidence")) "planner decision carries evidence"))
    (is (.isFile (io/file dir "dag/index.html")))
    (is (str/includes? (:out r) (str "Feature: " (get feat "id"))))
    (is (str/includes? (:out r) "Planner route: planner via qwen-cli (pm)"))
    (is (str/includes? (:out r) (str "DAG ready: " dir "/dag.json (2 nodes; task: T)")))
    (is (str/includes? (:out r) "Planning documentation: "))
    (is (str/includes? (:out r) "HTML: "))))

(deftest configured-planner-provider-is-used-and-secret-is-not-persisted
  (let [dir (str (temp-dir) "/alternate-out")
        {:keys [agent]} (scripted-agent {"planner" (planner-script dag)})
        seen (atom nil)
        config (json/write-str
                {"providers" {"alternate" {"adapter" "fake"
                                            "models" ["alternate-model"]
                                            "capabilities" ["agent/infer" "agent/plan"]
                                            "credential_ref" "env:PLANNER_TOKEN"}}
                 "roles" {"planner" {"provider" "alternate" "model" "alternate-model"
                                     "capabilities" ["agent/plan"] "tools" []}}})
        sys (system/make-system
             {:env {"IMPL_DAG_AGENT_CONFIG" config "PLANNER_TOKEN" "credential-value"}
              :fetch (fn [] sa/default-models)
              :credential (fn [ref] (is (= "env:PLANNER_TOKEN" ref)) "credential-value")
              :adapters {:fake (fn [request]
                                 (reset! seen request)
                                 (agent (:prompt request) (:model request) (:resume request)
                                        (:json-path request) (:log-path request)))}})
        result (invoke sys (args dir "--task" "alternate planning"))
        decision (rj (str dir "/planner-decision.json"))]
    (is (= 0 (:exit result)) (str result))
    (is (= "alternate-model" (:model @seen)))
    (is (= "credential-value" (:credential @seen)))
    (is (= "alternate" (get decision "provider")))
    (is (.contains (:out result) "Planner route: planner via alternate (alternate-model)"))
    (is (not (.contains (slurp (str dir "/planner-decision.json")) "credential-value")))
    (is (not (.contains (:out result) "credential-value")))))

(deftest cmd-plan-errors
  (testing "unknown model fails before any agent call"
    (let [{:keys [agent calls]} (scripted-agent)
          r (invoke (sys-with agent) ["--profile" "cost" "--model" "zz" "--strategy" "single-node"
                                      "--out-dir" (str (temp-dir) "/o") "--task" "x"])]
      (is (str/includes? (:error r) "model ids absent from small-router: zz"))
      (is (empty? @calls))))
  (testing "empty task"
    (let [{:keys [agent calls]} (scripted-agent)
          r (invoke (sys-with agent) (conj (args (str (temp-dir) "/o")) "--task" "   "))]
      (is (= "task is empty" (:error r)))
      (is (empty? @calls))))
  (testing "unreadable task file"
    (let [r (invoke (sys-with (:agent (scripted-agent)))
                    (conj (args (str (temp-dir) "/o")) "--task-file" "/nonexistent/t.txt"))]
      (is (str/starts-with? (:error r) "cannot read task file: "))))
  (testing "task-file contents are used"
    (let [d (temp-dir) f (str d "/t.txt") _ (spit f "from file\n")
          out (str d "/o")
          {:keys [agent]} (scripted-agent {"planner" (planner-script dag)})
          r (invoke (sys-with agent) (conj (args out) "--task-file" f))]
      (is (= 0 (:exit r)))
      (is (= "from file" (get (rj (str out "/feature.json")) "task")))))
  (testing "refuses to overwrite an existing dag.json"
    (let [d (temp-dir) _ (spit (str d "/dag.json") "{}")
          {:keys [agent calls]} (scripted-agent)
          r (invoke (sys-with agent) (conj (args d) "--task" "x"))]
      (is (str/includes? (:error r) (str "refusing to overwrite existing " d "/dag.json; use a new output directory")))
      (is (empty? @calls))))
  (testing "task / task-file group is enforced"
    (let [sys (sys-with (:agent (scripted-agent)))]
      (is (str/includes? (:error (invoke sys (args (str (temp-dir) "/o"))))
                         "one of the arguments --task --task-file is required"))
      (is (str/includes? (:error (invoke sys (conj (args (str (temp-dir) "/o")) "--task" "a" "--task-file" "b")))
                         "not allowed with argument --task")))))

(deftest cmd-plan-planner-failure-exit-2
  (let [{:keys [agent]} (scripted-agent {"planner" {:exit-code 1}})
        err (java.io.StringWriter.)
        code (binding [*out* (java.io.StringWriter.) *err* err]
               (cli/main (into ["plan"] (conj (args (str (temp-dir) "/o")) "--task" "x"))
                         (sys-with agent)))]
    (is (= 2 code))
    (is (str/includes? (str err) "ERROR: Qwen stage failed with model pm"))))

;; ---------------------------------------------------------------------------
;; Candidate 1: the brief is a versioned document
;; ---------------------------------------------------------------------------

(defn- fail-then-succeed-planner
  "Planner script that fails (exit 1, no dag.json) for the first `n` plan
  invocations, then writes the DAG and succeeds."
  [n]
  (fn [call]
    (if (<= (:number call) n)
      {:exit-code 1}
      {:writes {(str (.getParent (io/file (:json-path call))) "/dag.json")
                (json/write-str dag)}})))

(deftest cmd-plan-rephrased-brief-records-a-new-version
  (testing "a rephrased task appends brief v2 instead of evicting the run"
    (let [dir (str (temp-dir) "/rephrase")
          {:keys [agent calls]} (scripted-agent {"planner" (fail-then-succeed-planner 1)})
          system (sys-with agent)
          task-v1 "build the API"
          task-v2 "build the REST API with tests"
          r1 (invoke system (conj (args dir) "--task" task-v1))
          _ (is (some? (:error r1)) "first plan fails at the planner, before any dag.json")
          manifest-v1 (rj (str dir "/.adaptive/manifest.json"))
          _ (is (nil? (get manifest-v1 "brief_versions")))
          r2 (invoke system (conj (args dir) "--task" task-v2))
          feat (rj (str dir "/feature.json"))
          manifest (rj (str dir "/.adaptive/manifest.json"))
          chain (get manifest "brief_versions")]
      (is (= 0 (:exit r2)) (str r2))
      (is (not= (get-in manifest-v1 ["adaptive_budget" "brief-id"])
                (get-in manifest ["adaptive_budget" "brief-id"]))
          "the brief identity changed, so the pre-versioning plan hard-errored at this exact re-plan")
      (is (= {"feature_id" (get feat "id")
              "versions" [{"version" 1 "text" task-v1 "rationale" nil}
                          {"version" 2 "text" task-v2 "rationale" nil}]
              "current" 2}
             chain)
          "rephrase appended v2 and bumped the current pointer")
      (is (= {"version" 1 "text" task-v1 "rationale" nil} (first (get chain "versions")))
          "v1 is preserved byte-for-byte (append-only)")
      (is (= (budget-sizing/brief-id task-v2)
             (get-in manifest ["adaptive_budget" "brief-id"]))
          "budgets re-derived against the new exact brief")
      (is (= 2 (get-in manifest ["adaptive_budget" "brief-version"]))
          "the fresh budgets bind to the versioned brief identity")
      (is (= 2 (get-in feat ["adaptive_budget" "brief-version"])))
      (is (= task-v2 (get feat "task")))
      (is (= (get feat "id") (get manifest "feature_id"))
          "same Feature run, same feature identity")
      (is (.isFile (io/file dir "dag.json")) "planning continued in the same output directory")
      (is (str/includes? (:prompt (last @calls)) task-v2)
          "the planner prompt carries the current brief text"))))

(deftest cmd-plan-identical-brief-replan-is-unchanged
  (testing "re-planning the identical brief keeps every persisted key set byte-identical"
    (let [dir (str (temp-dir) "/same-brief")
          {:keys [agent]} (scripted-agent {"planner" (fail-then-succeed-planner 1)})
          system (sys-with agent)
          task "build the API"
          r1 (invoke system (conj (args dir) "--task" task))
          _ (is (some? (:error r1)))
          r2 (invoke system (conj (args dir) "--task" task))
          feat (rj (str dir "/feature.json"))
          manifest (rj (str dir "/.adaptive/manifest.json"))]
      (is (= 0 (:exit r2)) (str r2))
      (is (nil? (get manifest "brief_versions"))
          "no version chain is persisted without a rephrase")
      (is (= #{"schema_version" "feature_id" "active_revision" "revisions" "attempts"
                "passes" "accepted" "directional_limits" "directional_usage" "verification"
                "adaptive_budget"}
             (set (keys manifest)))
          "manifest key set is identical to the pre-versioning plan")
      (is (= #{"id" "task" "status" "profile" "created_at" "prediction"
                "adaptive_budget" "done_documentation"}
             (set (keys feat)))
          "feature.json key set is identical to the pre-versioning plan")
      (is (= #{"forward-rounds" "backward-rounds" "forward-node-cap" "brief-id" "source"}
             (set (keys (get feat "adaptive_budget"))))
          "persisted budget key set is identical to the pre-versioning plan")
      (is (= (budget-sizing/brief-id task)
             (get-in manifest ["adaptive_budget" "brief-id"])
             (get-in feat ["adaptive_budget" "brief-id"]))))))

(deftest cmd-plan-brief-versions-persist-across-replans
  (testing "the chain survives re-plans and keeps appending on later rephrases"
    (let [dir (str (temp-dir) "/chain-persists")
          decision-file (str dir "-budget-decision.json")
          _ (spit decision-file (json/write-str {"forward_rounds" 8
                                                 "backward_rounds" 8
                                                 "forward_nodes" 8}))
          args-with-decision #(into (args % "--judgment-budget-decision" decision-file) %2)
          {:keys [agent]} (scripted-agent {"planner" (fail-then-succeed-planner 3)})
          system (sys-with agent)
          task-v1 "build the API"
          task-v2 "build the REST API"
          task-v3 "build the REST API with load tests"
          r1 (invoke system (args-with-decision dir ["--task" task-v1]))
          _ (is (some? (:error r1)))
          r2 (invoke system (args-with-decision dir ["--task" task-v2]))
          _ (is (some? (:error r2)))
          manifest-v2 (rj (str dir "/.adaptive/manifest.json"))
          chain-v2 (get manifest-v2 "brief_versions")
          _ (is (= 2 (get chain-v2 "current")))
          r3 (invoke system (args-with-decision dir ["--task" task-v2]))
          _ (is (some? (:error r3)) "identical re-plan still fails at the scripted planner")
          manifest-v3 (rj (str dir "/.adaptive/manifest.json"))]
      (is (= chain-v2 (get manifest-v3 "brief_versions"))
          "the recorded chain is unchanged across a same-brief re-plan")
      (is (= (budget-sizing/brief-id task-v2)
             (get-in manifest-v3 ["adaptive_budget" "brief-id"]))
          "the v2 budgets were reused, not re-derived")
      (is (= 2 (get-in manifest-v3 ["adaptive_budget" "brief-version"])))
      (let [r4 (invoke system (args-with-decision dir ["--task" task-v3]))
            feat (rj (str dir "/feature.json"))
            manifest (rj (str dir "/.adaptive/manifest.json"))
            chain (get manifest "brief_versions")]
        (is (= 0 (:exit r4)) (str r4))
        (is (= 3 (get chain "current"))
            "a later rephrase appends v3 on top of the persisted chain")
        (is (= [task-v1 task-v2 task-v3] (mapv #(get % "text") (get chain "versions"))))
        (is (= (budget-sizing/brief-id task-v3)
               (get-in manifest ["adaptive_budget" "brief-id"])))
        (is (= 3 (get-in manifest ["adaptive_budget" "brief-version"])))
        (is (= task-v3 (get feat "task")))
        (is (.isFile (io/file dir "dag.json")))))))

(deftest cmd-plan-refuses-brief-chain-of-a-different-feature
  (testing "a version chain belongs to one feature identity"
    (let [dir (str (temp-dir) "/other-feature")
          {:keys [agent calls]} (scripted-agent {"planner" {:exit-code 1}})
          system (sys-with agent)
          r1 (invoke system (conj (args dir) "--task" "build the API"))
          _ (is (some? (:error r1)))
          store (run-store/run-store system dir)
          _ (run-store/update! system store #(assoc % "brief_versions"
                                             (brief-versions/new-chain "feat-other" "build the API")))
          r2 (invoke system (conj (args dir) "--task" "build the better API"))]
      (is (str/includes? (:error r2) "brief version chain belongs to feature feat-other")
          "a different feature cannot append to this run's chain")
      (is (= 1 (count @calls)) "the planner was never invoked"))))

;; ---------------------------------------------------------------------------
;; Scope ownership coherence: gate-to-replan, rephrase, absent-history,
;; malformed chain
;; ---------------------------------------------------------------------------

(deftest cmd-plan-after-breaking-gate-refine-preserves-feature-chain
  (testing "after breaking gate refines a node (node_history), replanning with
            the same Feature task preserves the Feature brief_versions chain
            and the node_history as distinct scopes"
    (let [dir (str (temp-dir) "/gate-replan")
          {:keys [agent]} (scripted-agent {"planner" (fail-then-succeed-planner 1)})
          system (sys-with agent)
          task "build the API"
          r1 (invoke system (conj (args dir) "--task" task))
          _ (is (some? (:error r1)) "first plan fails at the planner")
          ;; Simulate breaking gate refinement: write node_history into manifest
          store (run-store/run-store system dir)
          _ (run-store/update! system store
                               #(brief-versions/append-node-refinement
                                 % "node-a" "refined brief" "clarity feedback"))
          manifest-before (run-store/load-manifest system store)
          _ (is (nil? (get manifest-before "brief_versions"))
              "no Feature chain before replan (no rephrase happened)")
          _ (is (some? (get manifest-before "node_history"))
              "node_history is present after gate refine")
          ;; Replan with the same task
          r2 (invoke system (conj (args dir) "--task" task))
          manifest-after (rj (str dir "/.adaptive/manifest.json"))]
      (is (= 0 (:exit r2)) (str r2))
      (is (nil? (get manifest-after "brief_versions"))
          "Feature chain is not created by replan with same task")
      (is (= (get manifest-before "node_history")
             (get manifest-after "node_history"))
          "node_history is preserved across replan")
      (is (= (get-in manifest-before ["adaptive_budget" "brief-id"])
             (get-in manifest-after ["adaptive_budget" "brief-id"]))
          "budgets are reused (same brief, no rephrase)")
      (is (= task (get (rj (str dir "/feature.json")) "task"))
          "feature task is unchanged"))))

(deftest cmd-plan-rephrase-after-gate-refine-appends-version
  (testing "after breaking gate refines a node, replanning with a genuinely
            changed task appends a Feature version and re-derives budgets"
    (let [dir (str (temp-dir) "/gate-rephrase")
          {:keys [agent]} (scripted-agent {"planner" (fail-then-succeed-planner 1)})
          system (sys-with agent)
          task-v1 "build the API"
          task-v2 "build the REST API with tests"
          r1 (invoke system (conj (args dir) "--task" task-v1))
          _ (is (some? (:error r1)) "first plan fails")
          ;; Simulate breaking gate refinement
          store (run-store/run-store system dir)
          _ (run-store/update! system store
                               #(brief-versions/append-node-refinement
                                 % "node-a" "refined brief" "clarity feedback"))
          ;; Replan with changed task
          r2 (invoke system (conj (args dir) "--task" task-v2))
          feat (rj (str dir "/feature.json"))
          manifest (rj (str dir "/.adaptive/manifest.json"))
          chain (get manifest "brief_versions")]
      (is (= 0 (:exit r2)) (str r2))
      (is (= {"feature_id" (get feat "id")
              "versions" [{"version" 1 "text" task-v1 "rationale" nil}
                          {"version" 2 "text" task-v2 "rationale" nil}]
              "current" 2}
             chain)
          "rephrase appended v2 even with node_history present")
      (is (= [{"version" 1 "text" "refined brief" "rationale" "clarity feedback"}]
             (brief-versions/node-history-records manifest "node-a"))
          "node_history is preserved alongside the Feature chain")
      (is (= (budget-sizing/brief-id task-v2)
             (get-in manifest ["adaptive_budget" "brief-id"]))
          "budgets re-derived for the new brief")
      (is (= 2 (get-in manifest ["adaptive_budget" "brief-version"]))
          "fresh budgets bind to version 2")
      (is (= task-v2 (get feat "task"))))))

(deftest cmd-plan-absent-history-compatibility
  (testing "a run that predates brief versioning (no brief_versions key) still
            works: identical brief reuses budgets"
    (let [dir (str (temp-dir) "/absent-history")
          {:keys [agent]} (scripted-agent {"planner" (planner-script dag)})
          system (sys-with agent)
          task "build the API"
          store (run-store/run-store system dir)
          _ (run-store/update! system store #(dissoc % "brief_versions"))
          r1 (invoke system (conj (args dir) "--task" task))
          manifest (rj (str dir "/.adaptive/manifest.json"))]
      (is (= 0 (:exit r1)) (str r1))
      (is (nil? (get manifest "brief_versions"))
          "no brief_versions key is added for a pre-versioning run")
      (is (= (budget-sizing/brief-id task)
             (get-in manifest ["adaptive_budget" "brief-id"]))
          "budgets are created normally"))))

(deftest cmd-plan-absent-history-rephrase-creates-chain
  (testing "a run that predates brief versioning with a genuinely changed task
            creates a brief_versions chain (the versioning system handles it)"
    (let [dir (str (temp-dir) "/absent-history-rephrase")
          {:keys [agent]} (scripted-agent {"planner" (fail-then-succeed-planner 1)})
          system (sys-with agent)
          task-v1 "build the API"
          task-v2 "build the REST API"
          store (run-store/run-store system dir)
          _ (run-store/update! system store #(dissoc % "brief_versions"))
          r1 (invoke system (conj (args dir) "--task" task-v1))
          _ (is (some? (:error r1)) "first plan fails at the planner, before dag.json")
          r2 (invoke system (conj (args dir) "--task" task-v2))
          manifest (rj (str dir "/.adaptive/manifest.json"))
          chain (get manifest "brief_versions")]
      (is (= 0 (:exit r2)) (str r2))
      (is (some? chain) "a brief_versions chain is created")
      (is (= 2 (get chain "current"))
          "the chain has two versions (v1 from feature.json, v2 from rephrase)")
      (is (= task-v1 (get-in chain ["versions" 0 "text"]))
          "v1 is the original feature.json task")
      (is (= task-v2 (get-in chain ["versions" 1 "text"]))
          "v2 is the rephrased task"))))

(deftest cmd-plan-malformed-chain-is-a-hard-error
  (testing "a manifest with a malformed brief_versions chain is a hard error,
            never planned against"
    (let [dir (str (temp-dir) "/malformed-chain")
          {:keys [agent calls]} (scripted-agent {"planner" {:exit-code 1}})
          system (sys-with agent)
          r1 (invoke system (conj (args dir) "--task" "build the API"))
          _ (is (some? (:error r1)))
          store (run-store/run-store system dir)
          _ (run-store/update! system store #(assoc % "brief_versions"
                                             {"feature_id" "feat-1"
                                              "versions" [{"version" 1 "text" "v1"}]
                                              "current" 99}))
          r2 (invoke system (conj (args dir) "--task" "build the better API"))]
      (is (str/includes? (:error r2) "invalid brief version chain")
          "malformed chain is a hard error")
      (is (= 1 (count @calls)) "planner was never invoked"))))
