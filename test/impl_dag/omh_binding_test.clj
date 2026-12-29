(ns impl-dag.omh-binding-test
  (:require [clojure.data.json :as json]
            [clojure.string :as str]
            [clojure.test :refer [deftest is]]
            [impl-dag.adaptive-cli :as adaptive-cli]
            [impl-dag.adaptive-fixtures :as fx]
            [impl-dag.omh-binding :as binding]))

(deftest binds-the-exact-session-to-the-current-projection
  (fx/with-temp-dir
    (fn [dir]
      (let [out-dir (str dir "/run")
            omh-home (str dir "/omh")
            skill (str dir "/skill")
            cli (str skill "/bin/impl-dag")]
        (fx/write-file! (str out-dir "/dag.json")
                        (json/write-str {"task" "bind" "feature_id" "run-1"
                                         "nodes" [{"id" "n1" "brief" "build" "writes" ["src"]}]}))
        (fx/write-file! (str out-dir "/routing.json")
                        (json/write-str {"profile" "cost"}))
        (fx/write-file! (str out-dir "/feature.json")
                        (json/write-str {"id" "run-1" "run_id" "run-1" "status" "planned"}))
        (fx/write-file! cli "#!/bin/sh\n")
        (.setExecutable (java.io.File. cli) true)
        (let [system (assoc (fx/make-system)
                            :env {"OMH_HOME" omh-home "IMPL_DAG_HOME" skill
                                  "IMPL_DAG_LEDGER" (str dir "/missing-ledger")})
              out (java.io.StringWriter.)
              exit (binding [*out* out]
                     (adaptive-cli/command system ["bind" "--out-dir" out-dir "--session" "session-1"]))
              path (binding/binding-path omh-home "session-1")
              saved (json/read-str (slurp path))]
          (is (zero? exit))
          (is (= 1 (get saved "schema_version")))
          (is (= "session-1" (get saved "session_id")))
          (is (= "run-1" (get saved "run_id")))
          (is (= out-dir (get saved "out_dir")))
          (is (= cli (get saved "cli_path")))
          (is (= "auto" (get saved "launcher")))
          (is (= {"schema_version" 1
                  "command" "adaptive control"
                  "request_schema" "impl_dag_runtime_control/v1"
                  "run_id" "run-1"}
                 (dissoc (get saved "control") "revision_id")))
          (is (string? (get-in saved ["control" "revision_id"])))
          (is (re-matches #"[0-9a-f]{64}\.json" (.getName (java.io.File. path))))
          (is (not (str/includes? path "session-1"))))))))

(deftest bind-requires-a-session-and-an-existing-projection
  (fx/with-temp-dir
    (fn [dir]
      (let [system (assoc (fx/make-system) :env {"OMH_HOME" (str dir "/omh")})]
        (is (thrown-with-msg? clojure.lang.ExceptionInfo #"--session"
                              (binding/bind! system (str dir "/missing") nil)))
        (is (thrown-with-msg? clojure.lang.ExceptionInfo #"projection"
                              (binding/bind! system (str dir "/missing") "session-1")))))))
