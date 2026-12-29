(ns impl-dag.failure-injection-test
  (:require [clojure.java.io :as io]
            [clojure.string :as str]
            [clojure.test :refer [deftest is testing]]
            [impl-dag.swe :as swe])
  (:import [java.nio.file Files]
           [java.nio.file.attribute FileAttribute]))

(defn with-run [f]
  (let [dir (.toFile (Files/createTempDirectory "fault-" (make-array FileAttribute 0)))]
    (try
      (.mkdir (io/file dir "repo"))
      (spit (io/file dir "bb.edn") "{}")
      (spit (io/file dir "repo/file.txt") "baseline")
      (f dir)
      (finally (doseq [file (reverse (file-seq dir))] (io/delete-file file))))))

(defn worker [dir calls fault]
  (let [fake (fn [{:keys [argv]}]
               (let [op (nth argv 2)]
                 (swap! calls conj op)
                 (case op
                   "context-pack"
                   (if (= fault :stale-index)
                     {:exit 4 :stderr "STALE_INDEX" :stdout ""}
                     {:exit 0 :stderr "" :stdout
                      (str "=== STATIC CONTEXT ===\nstatic\n=== DYNAMIC CONTEXT ===\n"
                           "# Everything below this line is appended by the runtime:\n"
                           "# the current task, tool outputs and conversation history.\n")})
                   ("subagent" "run")
                   (merge {:exit 0 :stderr "" :stdout ""}
                          (case fault
                            :timeout {:exit nil :timed-out? true}
                            :malformed {:stdout "{:status :done"}
                            :ambiguous {:survivors [123]}
                            :router-offline
                            {:exit 1 :stdout
                             (pr-str {:status :failed :message "router offline"
                                      :task-id "node-1" :error-kind :router-unavailable
                                      :request-id "fixture-1"})})))))]
    (swe/make-executor
     {:worktree-dir (str (io/file dir "repo"))
      :dispatcher-dir (str dir) :mode (if (= :ambiguous fault) "http" "subagent")
      :model-aliases {"model-a" "kimi-a"} :profile "testing"
      :revision-id "rev-1" :test-command "make test" :run-process fake})))

(defn node [id]
  {"id" "node-1" "model" "model-a" "brief" "Write one line"
   "attempt_id" id "revision_id" "rev-1" "writes" ["file.txt"] "deps" []})

(deftest failed-attempts-keep-local-evidence
  (doseq [[fault kind marker] [[:timeout :dispatcher-timeout "Process timed out"]
                               [:malformed nil "SWE subagent task: node-1"]
                               [:stale-index :envelope-failed "STALE_INDEX"]
                               [:router-offline :router-unavailable "router offline"]]]
    (testing (name fault)
      (with-run
        (fn [dir]
          (let [attempt (io/file dir "attempts/a")
                calls (atom [])
                execute (worker dir calls fault)
                _ (.mkdirs attempt)
                problem (try (execute (node "a") {} (.getCanonicalPath attempt)) nil
                             (catch clojure.lang.ExceptionInfo ex ex))
                report (slurp (io/file attempt "result.md"))]
            (is (some? problem))
            (is (false? (:retryable (ex-data problem))))
            (when kind (is (= kind (:error-kind (ex-data problem)))))
            (is (str/includes? report marker))
            (is (not (str/includes? report "Status: :done")))
            (is (= (if (= fault :stale-index) ["context-pack"] ["context-pack" "subagent"])
                   @calls))
            (is (= "baseline" (slurp (io/file dir "repo/file.txt"))))))))))
