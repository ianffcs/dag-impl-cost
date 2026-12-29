(ns ^{:clj-kondo/config '{:lint-as {impl-dag.auto-split-swe-test/with-dir clojure.core/fn}}} impl-dag.auto-split-swe-test
  "--auto-split with SWE: the HTTP executor advertises per-attempt recovery
  receipt capability, but only a clean, contained failed attempt may split."
  (:require [clojure.edn :as edn]
            [clojure.java.io :as io]
            [clojure.test :refer [deftest is]]
            [impl-dag.adaptive-cli :as adaptive-cli]
            [impl-dag.adaptive-fixtures :as fx]
            [impl-dag.auto-split :as auto]
            [impl-dag.revisions :as revisions]
            [impl-dag.run-store :as store]
            [impl-dag.runner :as runner]
            [impl-dag.swe :as swe]
            [impl-dag.swe-test :as receipt-fixtures]))

(defmacro ^:private with-dir [[sym] & body]
  `(fx/with-temp-dir (fn [~sym] ~@body)))

(def ^:private dispatcher-dir
  (let [dir (.toFile (java.nio.file.Files/createTempDirectory
                      "auto-split-swe-dispatcher" (make-array java.nio.file.attribute.FileAttribute 0)))]
    (spit (java.io.File. dir "bb.edn") "{}")
    (.deleteOnExit (java.io.File. dir "bb.edn"))
    (.deleteOnExit dir)
    (str dir)))

(def ^:private aliases {"exec-0" "kimi-0" "exec-1" "kimi-1" "exec-2" "kimi-2"
                        "cheap-planner" "kimi-planner"})

(defn- halves [node]
  (let [id (get node "id")]
    [{"id" (str id "-a") "brief" (str "first half of " id) "writes" (get node "writes")
      "deps" [] "test_command" "t-a"}
     {"id" (str id "-b") "brief" (str "second half of " id) "writes" (get node "writes")
      "deps" [(str id "-a")] "test_command" (get node "test_command")}]))

(defn- swe-run
  "Run parent -> after through the real SWE executor (HTTP lane).  The fake
  process fails the parent with exit 1 and succeeds for everything else.
  `run-opts` are merged into the runner options after the executor-derived ones."
  [dir worktree run-opts]
  (let [parent-result (get run-opts :fake-parent-result {:exit 1 :stdout "" :stderr "gate failed"})
        stage-writes (get run-opts :fake-stage-writes {})
        live-before (get run-opts :fake-live-before {})
        live-writes (get run-opts :fake-live-writes {})
        move-file! (:fake-move-file! run-opts)
        runner-opts (apply dissoc run-opts [:fake-parent-result :fake-stage-writes :fake-live-before
                                            :fake-live-writes :fake-move-file! :seed-safe-recovery?])
        s (store/run-store (fx/make-system) dir)
        _ (doseq [[path content] live-before]
            (let [file (io/file worktree path)]
              (.mkdirs (.getParentFile file))
              (spit file content)))
        dag {"nodes" [{"id" "parent" "deps" [] "writes" ["src"] "brief" "Implement the widget"
                       "test_command" "t-parent"}
                      {"id" "after" "deps" ["parent"] "writes" ["docs"] "brief" "document it"}]}
        _ (revisions/activate! (:system s) s (fx/reviewed dag (fx/routing-for "parent" "after")) nil)
        spawned (atom [])
        proposals (atom [])
        judgment (atom [])
        cfg {:max-splits 3 :max-split-depth 2 :max-redos 1 :split-model "cheap-planner"
             :propose-fn (fn [_ request]
                           (swap! proposals conj request)
                           {"children" (halves (get-in request ["evidence" "node"]))
                            "usage" {"input_tokens" 1 "output_tokens" 1}
                            "model" "cheap-planner" "id" "p"})
             :review-fn (fn [_ _] {"decision" "accept" "reasons" []})
             :system {:decision-backends
                      {"judgment" (fn [request]
                                (swap! judgment conj request)
                                {"answers" {"implemented" {"choice" "yes" "probability" 0.9}
                                            "bdd_tests" {"choice" "yes" "probability" 0.8}
                                            "missing_obligation" {"choice" "none" "probability" 0.7}}})}}}
        swe-exec (swe/make-executor
                  {:worktree-dir worktree :dispatcher-dir dispatcher-dir
                   :test-command "make test" :profile "testing"
                   :model-aliases aliases :mode "http"
                   :move-file! move-file!
                   :run-process (receipt-fixtures/fixture-receipts
                                 (fn [request]
                                  (let [spec (edn/read-string (slurp (nth (:argv request) 3)))]
                                    (swap! spawned conj (:task-id spec))
                                    (if (= "parent" (:task-id spec))
                                      (do
                                        (doseq [[path content] stage-writes]
                                          (let [file (io/file (:repo-dir spec) path)]
                                            (.mkdirs (.getParentFile file))
                                            (spit file content)))
                                        (doseq [[path content] live-writes]
                                          (spit (io/file worktree path) content))
                                        parent-result)
                                      (do
                                        (spit (io/file (:repo-dir spec) (first (:target-files spec)))
                                              (:task-id spec))
                                        {:exit 0 :stdout "" :stderr ""})))))})
                   executor (auto/wrap-executor swe-exec (:system s) s cfg)
                   _ (when (:seed-safe-recovery? run-opts)
                   (let [revision (get (store/load-manifest (:system s) s) "active_revision")
                   prior-id "11111111-1111-4111-8111-111111111111"]
                   (store/update! (:system s) s (fn [manifest]
                                 (-> manifest
                                     (assoc-in ["attempts" prior-id]
                                               {"id" prior-id "revision_id" revision
                                                "node_id" "parent" "stage" "exec" "state" "failed"
                                                "inputs" {"dependencies" {"prior" "different"}}
                                                "recovery_eligibility" {"eligible" true}})
                                     (assoc-in ["recovery_attempts" revision "parent"] prior-id))))))
                   result (runner/run! (:system s) s
                            (merge {:executor executor
                                    :verifier (fn [& _] {"implemented" true "evidence" "ok" "issues" []})
                                    :proposer (auto/make-proposer (:system s) s cfg)
                                    :yolo? true :max-repairs 3 :max-attempts 1
                                    :on-progress (fn [& _])}
                                   runner-opts))]
     {:result result :spawned @spawned :proposals @proposals :judgment @judgment
     :manifest (store/load-manifest (:system s) s) :executor swe-exec :wrapped executor}))

(deftest swe-executor-meta-declares-attempt-recovery-capability-only-for-http
  (let [mk (fn [mode] (swe/make-executor {:worktree-dir "/w" :dispatcher-dir dispatcher-dir
                                         :test-command "t" :profile "testing"
                                         :mode mode :run-process (fn [_] {:exit 0})}))]
    (is (= :attempt-receipt (:recovery-capability (meta (mk "http")))))
    (is (nil? (:recovery-capability (meta (mk "subagent")))))
    (is (false? (:repair-safe? (meta (mk "http"))))
        "capability says the executor can issue per-attempt receipts, not that this call did")
    (is (false? (:isolated? (meta (mk "http")))) "repair-safe must not imply isolated")))

(deftest swe-terminal-failure-reaches-proposer-and-split-children-run
  (with-dir [dir]
    (with-dir [worktree]
      (let [{:keys [result spawned proposals judgment manifest wrapped]} (swe-run dir worktree {})
            split (first (filter #(= "proposed" (get % "status")) (get manifest "splits")))
            failed-parent (some #(when (and (= "parent" (get % "node_id"))
                                             (= "failed" (get % "state"))) %)
                                (vals (get manifest "attempts")))]
        (is (false? (:isolated? (meta wrapped))) "the wrapped SWE executor stays non-isolated")
        (is (= {"eligible" true "reason" "clean-nonzero-exit-isolated"}
               (get failed-parent "recovery_eligibility"))
            "the clean failed HTTP attempt persists its own recovery receipt")
        (is (= 1 (count proposals)) "proposer called for the exited-1 failure")
        (is (some? split) "a split was recorded")
        (is (= "done" (get result "status")))
        (is (= ["parent" "parent-a" "parent-b" "after"] spawned)
            "children ran through the same SWE executor, then the dependent")
        (is (seq judgment) "Judgment parent completion check ran")))))

        (deftest swe-recovery-requires-the-current-safe-attempt-receipt
        (let [inject-second-move-failure
        (fn [live-first]
         (let [moves (atom 0)]
           (fn [source target]
             (if (= 2 (swap! moves inc))
               (do (spit live-first "CONCURRENT")
                   (throw (java.io.IOException. "injected move failure")))
               (java.nio.file.Files/move
                source target
                (into-array java.nio.file.CopyOption
                            [java.nio.file.StandardCopyOption/ATOMIC_MOVE
                             java.nio.file.StandardCopyOption/REPLACE_EXISTING]))))))
        cases [{:label "timeout" :opts {:fake-parent-result {:exit 124 :timed-out? true}
                                        :fake-stage-writes {"src/change" "staged"}}}
              {:label "surviving process" :opts {:fake-parent-result {:exit 1 :survivors ["child"]}}}
              {:label "undeclared residue" :opts {:fake-stage-writes {"escape.txt" "dirty"}}}
              {:label "concurrent declared-path edit"
               :opts {:fake-live-before {"src/change" "before"}
                      :fake-stage-writes {"src/change" "staged"}
                      :fake-live-writes {"src/change" "CONCURRENT"}}}
              {:label "unsafe rollback conflict"
               :opts {:fake-parent-result {:exit 0}
                      :fake-live-before {"src/first" "FIRST" "src/second" "SECOND"}
                      :fake-stage-writes {"src/first" "FIRST-NEW" "src/second" "SECOND-NEW"}
                      :fake-move-file! :inject-using-live-path}}
              {:label "unsafe after prior safe attempt"
               :opts {:seed-safe-recovery? true
                      :fake-parent-result {:exit 124 :timed-out? true}}}]]
        (doseq [{:keys [label opts]} cases]
        (with-dir [dir]
        (with-dir [worktree]
         (let [opts (cond-> opts
                      (= :inject-using-live-path (:fake-move-file! opts))
                      (assoc :fake-move-file! (inject-second-move-failure
                                               (io/file worktree "src/first"))))
               {:keys [result spawned proposals]} (swe-run dir worktree
                                                            (merge {:repair-safe? true
                                                                    :before-run (fn [_] {:repair-safe? true})}
                                                                   opts))
               current-recovery-id (get-in result ["manifest" "recovery_attempts"
                                                   (get-in result ["manifest" "active_revision"])
                                                   "parent"])
               failed-parent (get-in result ["manifest" "attempts" current-recovery-id])]
               (is (false? (get-in failed-parent ["recovery_eligibility" "eligible"]))
                   (str label " persists a negative current-attempt receipt"))
           (is (empty? proposals) (str label " never calls the split proposer"))
           (is (= ["parent"] spawned) (str label " never starts split children: " (pr-str result)))
           (is (= "failed" (get result "status")) (str label " remains failed"))))))))

(deftest swe-retry-and-candidates-stay-isolated-only
  (with-dir [dir]
    (with-dir [worktree]
      (let [{:keys [spawned]} (swe-run dir worktree {:max-attempts 3})]
        (is (= 1 (count (filter #{"parent"} spawned)))
            "no retry of a non-isolated SWE attempt: parent spawned once")))))

(deftest auto-split-refuses-swe-subagent-mode-at-startup
  (with-dir [dir]
    (let [s (store/run-store (fx/make-system) dir)]
      (revisions/activate! (:system s) s (fx/reviewed {"nodes" [(fx/node "n1" [])]} (fx/routing-for "n1")) nil)
      (is (thrown-with-msg?
           clojure.lang.ExceptionInfo #"--auto-split with --executor-swe requires --swe-mode http"
           (adaptive-cli/command
            (fx/make-system)
            ["run" "--out-dir" dir "--executor-swe" "--swe-worktree" (str dir "-wt")
             "--swe-dispatcher" dispatcher-dir "--swe-test-command" "make test"
             "--verifier-argv" "[\"/usr/bin/true\"]" "--auto-split" "--yolo"]))))))
