(ns impl-dag.write-paths-test
  "Relative `writes` belong to the target worktree, not to the run directory."
  (:require [clojure.data.json :as json]
            [clojure.java.io :as io]
            [clojure.string :as str]
            [clojure.test :refer [deftest is testing]]
            [impl-dag.report :as report]
            [impl-dag.run :as run]
            [impl-dag.scripted-agent :as sa :refer [build-out-dir! node scripted-agent temp-dir]]
            [impl-dag.system :as system]
            [impl-dag.validate :as validate])
  (:import [java.nio.file Files]
           [java.nio.file.attribute FileAttribute]))

(defn- rj [path] (json/read-str (slurp path)))

(defn- capture [f]
  (let [out (java.io.StringWriter.)]
    (binding [*out* out *err* (java.io.StringWriter.)]
      (try {:exit (f) :out (str out)}
           (catch clojure.lang.ExceptionInfo e {:error (ex-message e) :out (str out)})))))

(defn- sys [extra]
  (merge (system/make-system {:env {} :fetch (fn [] sa/default-models)}) extra))

(defn- run-cmd! [system dir]
  (capture #(run/command system ["--profile" "cost" "--out-dir" dir "--routing" "routing.json"])))

(defn- validate! [system dir]
  (capture #(validate/command system ["--profile" "cost" "--out-dir" dir])))

(defn- spit-in! [dir path]
  (let [f (io/file dir path)] (io/make-parents f) (spit f "w\n")))

(def ^:private verdict
  (json/write-str {"checks" [{"what" "t" "observed" "ok" "passed" true}]
                   "changed_files" [] "remaining_issues" []}))

(defn- worktree-agent
  "Agent whose exec stages write the declared relative paths under `worktree`."
  [worktree writes]
  (scripted-agent
   (into {} (for [[id ws] writes]
              [[id "exec"] (fn [call]
                             {:node-contract false
                              :writes (into {(:verdict-path call) verdict}
                                            (map (fn [w] [(str (io/file worktree w)) "w\n"])) ws)})]))))

(defn- link! [link target]
  (Files/createSymbolicLink (.toPath (io/file link)) (.toPath (io/file target))
                            (make-array FileAttribute 0)))

(def ^:private writes {"a" ["src/x.clj"] "b" ["src/y.clj"]})
(def ^:private nodes [(node "a" :writes ["src/x.clj"]) (node "b" :writes ["src/y.clj"])])

(deftest relative-writes-are-found-in-the-worktree
  (doseq [mode ["serial" "parallel"]]
    (testing mode
      (let [dir (build-out-dir! (temp-dir) :nodes nodes :mode mode)
            wt (temp-dir)
            {:keys [agent calls]} (worktree-agent wt writes)
            r (run-cmd! (sys {:agent agent :worktree wt}) dir)
            n (count @calls)]
        (is (= 0 (:exit r)) (str r))
        (is (= "passed" (get (rj (str dir "/write-scope-result.json")) "status")))
        (testing "the report finds them too, without being told the worktree"
          (is (true? (get-in (report/render-report (:fs (sys {})) dir "cost" :clock (:clock (sys {})))
                             ["gate_results" "per_node" "a" "writes_exist"]))))
        (testing "a finished node is resumed, not run again"
          (is (= 0 (:exit (run-cmd! (sys {:agent agent :worktree wt}) dir))))
          (is (= (inc n) (count @calls)) "only the verifier ran"))))))

(deftest a-relative-write-in-the-run-directory-does-not-count
  (let [dir (build-out-dir! (temp-dir) :nodes [(node "a" :writes ["src/x.clj"])])
        {:keys [agent]} (worktree-agent dir {"a" ["src/x.clj"]})]
    (run-cmd! (sys {:agent agent :worktree (temp-dir)}) dir)
    (let [gate (rj (str dir "/write-scope-result.json"))]
      (is (= "failed" (get gate "status")))
      (is (= ["src/x.clj"] (get gate "paths"))))))

(deftest relative-writes-need-a-known-worktree
  (let [dir (build-out-dir! (temp-dir) :nodes nodes)
        no-git {:cwd (temp-dir)}
        {:keys [agent calls]} (scripted-agent)]
    (doseq [r [(validate! (sys no-git) dir) (run-cmd! (sys (assoc no-git :agent agent)) dir)]]
      (is (str/includes? (str (:error r)) "relative write 'src/x.clj'") (str r))
      (is (str/includes? (str (:error r)) "write the absolute path in dag.json")))
    (is (empty? @calls) "refused before any spend")
    (testing "the git root above the working directory is the worktree"
      (let [wt (temp-dir)]
        (spit-in! wt ".git")
        (.mkdirs (io/file wt "sub"))
        (is (= 0 (:exit (validate! (sys {:cwd (str (io/file wt "sub"))}) dir))))))))

(deftest a-relative-write-cannot-leave-the-worktree
  (let [wt (temp-dir) outside (temp-dir)]
    (spit-in! outside "x")
    (link! (io/file wt "out") outside)
    (link! (io/file wt "dangling") (io/file outside "not-yet"))
    (.mkdirs (io/file wt "real"))
    (link! (io/file wt "alias") (io/file wt "real"))
    (doseq [w ["../x" "a/../../x" ".." "out/x" "out/new" "dangling"]]
      (let [r (validate! (sys {:worktree wt}) (build-out-dir! (temp-dir) :nodes [(node "a" :writes [w])]))]
        (is (str/includes? (str (:error r)) "leaves the worktree") (str w " " r))))
    (doseq [w ["a/../b" "alias/new" "real" "./c" "."]]
      (let [r (validate! (sys {:worktree wt}) (build-out-dir! (temp-dir) :nodes [(node "a" :writes [w])]))]
        (is (= 0 (:exit r)) (str w " " r))))))

(deftest absolute-writes-need-no-worktree
  (let [target (str (io/file (temp-dir) "x.clj"))
        dir (build-out-dir! (temp-dir) :nodes [(node "a" :writes [target])])
        {:keys [agent]} (scripted-agent)
        system (sys {:agent agent :cwd (temp-dir)})]
    (is (= 0 (:exit (validate! system dir))))
    (is (= 0 (:exit (run-cmd! system dir))))))
