(ns impl-dag.feature-run-test
  "OBS-13: Clojure port of the feature_run cases in tests/test_feature_run.py
  (read-only Python oracle).  Case-to-test mapping:

    test_stage_metrics_attributes_nodes        stage-metrics-attributes-nodes
    test_read_json_contract                    read-json-contract
    test_artifact_path_accessors               artifact-path-accessors
    test_status_document_shape                 status-document-shape
    test_write_json_format                     write-json-format
    test_adaptive_manifest_path                adaptive-manifest-path
    test_begin_adaptive_marks_running_...      begin-adaptive-marks-running-and-projects-documents
    test_project_adaptive_done_...             project-adaptive-done-publishes-verdict-and-done-documents
    test_project_adaptive_failed_...           project-adaptive-failed-marks-unaccepted-nodes-failed
    test_project_adaptive_refresh_...          project-adaptive-refresh-keeps-feature-status
    test_project_adaptive_requires_active_...  project-adaptive-requires-active-revision

  Not ported here (owners wait for later items):
    test_record_feature_* (bet_ledger)                         -> OBS-18
    test_render_report_injects_payload (render_report)         -> OBS-14
    test_stage_metrics_include_attempt_history_... (RunStore)  -> OBS-15"
  (:require [clojure.data.json :as json]
            [clojure.string :as str]
            [clojure.test :refer [deftest is]]
            [impl-dag.contract-versions :as versions]
            [impl-dag.feature :as feature]
            [impl-dag.revisions :as revisions]
            [impl-dag.judgment :as judgment]
            [observability.fakes :as fakes]
            [observability.io :as io]))

(def out "/tmp/feature-run-test/out")

(defn- make-fs [] (:filesystem (fakes/fake-filesystem)))

(defn- put! [system path value]
  (io/mkdirs! (:fs system) (.getParent (java.io.File. ^String path)))
  (feature/write-json system path value))

(defn- metric [model stage seconds]
  {"model" model "stage" stage "duration_seconds" seconds
   "input_tokens" 1000 "output_tokens" 500 "exit_code" 0})

(defn- run-fs []
  (let [system {:fs (make-fs)}]
    (put! system (str out "/a/plan.metrics.json") (metric "planner-m" "plan" 60))
    (put! system (str out "/a/exec.metrics.json") (metric "exec-m" "exec" 120))
    (put! system (str out "/b/exec.metrics.json") (metric "exec-m" "exec" 30))
    (put! system (str out "/verification.metrics.json") (metric "ver" "verification" 6))
    (:fs system)))

(deftest stage-metrics-attributes-nodes
  (let [got (mapv (juxt #(get % "stage") #(get % "node_id")) (feature/stage-metrics {:fs (run-fs)} out))]
    (is (= [["exec" "a"] ["plan" "a"] ["exec" "b"] ["verification" nil]]
           ;; Python os.walk order is directory-then-file; compare as a set plus
           ;; the per-node attribution rule.
           (let [order {["exec" "a"] 0 ["plan" "a"] 1 ["exec" "b"] 2 ["verification" nil] 3}]
             (vec (sort-by order got)))))))

(deftest read-json-contract
  (let [system {:fs (make-fs)}
        missing "/tmp/feature-run-test/nope.json"
        bad "/tmp/feature-run-test/bad.json"]
    (is (nil? (feature/read-json system missing false)))
    (is (thrown-with-msg? clojure.lang.ExceptionInfo #"nope\.json" (feature/read-json system missing)))
    (io/mkdirs! (:fs system) "/tmp/feature-run-test")
    (io/write-atomic! (:fs system) bad "{not json")
    (doseq [required [true false]]
      (is (thrown-with-msg? clojure.lang.ExceptionInfo #"bad\.json" (feature/read-json system bad required))))))

(deftest artifact-path-accessors
  (let [root "/tmp/r"
        node (feature/node-dir root "a")]
    (is (= "/tmp/r/dag" (feature/report-dir root)))
    (is (= "/tmp/r/a/brief.md" (feature/brief-path root "a")))
    (is (= "/tmp/r/a/plan.md" (feature/plan-doc-path root "a")))
    (is (= "/tmp/r/a/plan-result.md" (feature/plan-result-path root "a")))
    (is (= "/tmp/r/planning-done.md" (feature/planning-done-path root)))
    (is (= "/tmp/r/a/planning-done.md" (feature/planning-done-path "/tmp/r/a")))
    (is (= "/tmp/r/verification-done.md" (feature/verification-done-path root)))
    (is (= "/tmp/r/a/plan.json" (feature/stage-json-path node "plan")))
    (is (= "/tmp/r/a/plan.log" (feature/stage-log-path node "plan")))))

(deftest status-document-shape
  (let [routing (judgment/routing {"dispatch_mode" "serial" "dispatch_decision" "why-x"} nil)
        doc (feature/status-document "feat-1" "cost" routing {"a" {"state" "done"}} {"state" "pending"})]
    (is (= {"feature_id" "feat-1" "profile" "cost" "dispatch_mode" "serial"
            "dispatch_decision" "why-x" "nodes" {"a" {"state" "done"}}
            "verification" {"state" "pending"}}
           doc))))

(deftest write-json-format
  (let [system {:fs (make-fs)}]
    (io/mkdirs! (:fs system) "/tmp/feature-run-test")
    (feature/write-json system "/tmp/feature-run-test/x.json" {"a" [1]})
    (is (= "{\n  \"a\": [\n    1\n  ]\n}\n" (io/read-file (:fs system) "/tmp/feature-run-test/x.json")))))

(deftest adaptive-manifest-path
  (is (= "/tmp/r/.adaptive/manifest.json" (feature/adaptive-manifest-path "/tmp/r"))))

(defn- adaptive-manifest
  ([] (adaptive-manifest ["a"] nil))
  ([accepted verification]
   (let [est {"status" "estimated" "usd" 0.5 "basis" "t"}
         dec {"needs_plan" false "exec_model" "m" "time_estimates" {"cost" 5 "fast" 5} "cost_estimate" est}]
     {"schema_version" 1
      "active_revision" "rev-1"
      "revisions" [{"id" "rev-1"
                    "dag" {"task" "do it"
                           "nodes" [{"id" "a" "brief" "A" "deps" [] "writes" ["x"]}
                                    {"id" "b" "brief" "B" "deps" ["a"] "writes" ["y"]}]}
                    "routing" {"dispatch_mode" "serial" "verification_model" "ver" "profile" "cost"
                               "decisions" {"a" dec "b" dec}}
                    "review" {"decision" "accept"}}]
      "attempts" {}
      "accepted" (into {} (map (fn [n] [n (str "att-" n)])) accepted)
      "verification" (or verification {})})))

(defn- rj [system path] (json/read-str (io/read-file (:fs system) path)))

(deftest projection-versions-preserve-only-equivalent-approvals
  (let [system {:fs (make-fs)} manifest (adaptive-manifest [] nil)
        revision (first (get manifest "revisions"))
        digest (revisions/digest (get revision "dag") (get revision "routing"))
        paths (mapv #(% out) [feature/dag-path feature/routing-path feature/review-path])]
    (feature/begin-adaptive system out manifest)
    (is (every? #(not (contains? (rj system %) "version")) paths))
    (binding [versions/*write-v1* true] (feature/begin-adaptive system out manifest))
    (let [[dag routing review] (mapv #(feature/read-json system %) paths)]
      (is (= [1 1 1] (mapv #(get % "version") [dag routing review])))
      (is (= digest (revisions/digest dag routing)))
      (is (not= digest (revisions/digest (assoc-in dag ["nodes" 0 "version"] 2) routing)))
      (is (not= digest (revisions/digest dag (assoc-in routing ["decisions" "a" "exec_model"] "x"))))
      (doseq [path paths]
        (put! system path {"version" 2})
        (is (= :unsupported-contract-version
               (try (feature/read-json system path) nil
                    (catch clojure.lang.ExceptionInfo e (:error-kind (ex-data e))))))))))

(deftest begin-adaptive-marks-running-and-projects-documents
  (let [system {:fs (make-fs)}
        f (feature/begin-adaptive system out (adaptive-manifest [] nil))
        saved (rj system (feature/feature-path out))]
    (is (= saved f))
    (is (= "running" (get saved "status")))
    (is (not (contains? saved "completed_at")))
    (is (= "do it" (get saved "task")))
    (is (= "do it" (get (rj system (feature/dag-path out)) "task")))
    (is (= "accept" (get (rj system (feature/review-path out)) "decision")))
    (is (= "rev-1" (get (rj system (feature/planner-decision-path out)) "revision_id")))
    (is (= #{"pending"} (set (map #(get % "state") (vals (get (rj system (feature/status-path out)) "nodes"))))))))

(deftest project-adaptive-done-publishes-verdict-and-done-documents
  (let [system {:fs (make-fs)}
        verification {"state" "passed" "implemented" true "evidence" "ok" "issues" []}
        _ (feature/begin-adaptive system out (adaptive-manifest [] nil))
        f (feature/project-adaptive system out (adaptive-manifest ["a" "b"] verification) "done")
        status (rj system (feature/status-path out))]
    (is (= "done" (get f "status")))
    (is (contains? f "completed_at"))
    (is (contains? f "started_at"))
    (is (= {"state" "done" "attempt_id" "att-a"} (get-in status ["nodes" "a"])))
    (is (= "ver" (get-in status ["verification" "model"])))
    (is (= "passed" (get-in status ["verification" "state"])))
    (is (= {"implemented" true "evidence" "ok" "issues" []} (rj system (feature/verdict-path out))))
    (is (str/includes? (io/read-file (:fs system) (feature/verification-done-path out))
                       "Independent verification evidence: ok"))
    (is (str/includes? (io/read-file (:fs system) (get f "done_documentation")) "rev-1"))))

(deftest project-adaptive-failed-marks-unaccepted-nodes-failed
  (let [system {:fs (make-fs)}
        f (feature/project-adaptive system out (adaptive-manifest) "failed")
        status (rj system (feature/status-path out))]
    (is (= {"state" "failed"} (get-in status ["nodes" "b"])))
    (is (= "failed" (get f "status")))
    (is (not (contains? f "completed_at")))
    (is (not (io/exists? (:fs system) (feature/verification-done-path out))))))

(deftest project-adaptive-refresh-keeps-feature-status
  (let [system {:fs (make-fs)}
        _ (feature/begin-adaptive system out (adaptive-manifest [] nil))
        before (rj system (feature/feature-path out))
        _ (feature/project-adaptive system out (adaptive-manifest ["a"] nil))
        status (rj system (feature/status-path out))]
    (is (= before (rj system (feature/feature-path out))))
    (is (= "done" (get-in status ["nodes" "a" "state"])))
    (is (= "pending" (get-in status ["nodes" "b" "state"])))))

(deftest project-adaptive-requires-active-revision
  (let [m (assoc (adaptive-manifest) "active_revision" nil)]
    (is (thrown? clojure.lang.ExceptionInfo (feature/project-adaptive {:fs (make-fs)} out m)))))

(deftest project-adaptive-publishes-verifier-remarks
  (let [system {:fs (make-fs)}
        verification {"state" "passed" "implemented" true "evidence" "ok" "issues" [] "remarks" ["known flake"]}]
    (feature/begin-adaptive system out (adaptive-manifest [] nil))
    (feature/project-adaptive system out (adaptive-manifest ["a" "b"] verification) "done")
    (is (= ["known flake"] (get (rj system (feature/verdict-path out)) "remarks")))))
