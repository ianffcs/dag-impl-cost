(ns impl-dag.real-qwen-smoke-test
  "OBS-14: opt-in smoke of the REAL Qwen process adapter.

  Runs ONLY when env IMPL_DAG_REAL_QWEN_SMOKE=1.  Otherwise the test prints the
  skip reason, passes, and makes zero model calls.  When enabled it is bounded
  by a hard wall-time timeout (60s + 5s grace) and MAX_TOOL_CALLS=3, and asks
  for one trivial done-document only.  Never enable this from automation."
  (:require [clojure.java.io :as io]
            [clojure.string :as str]
            [clojure.test :refer [deftest is]]
            [impl-dag.stage :as stage]
            [impl-dag.system :as system]))

(defn- enabled? [] (= "1" (System/getenv "IMPL_DAG_REAL_QWEN_SMOKE")))

(deftest real-qwen-smoke
  (if-not (enabled?)
    (do (println "SKIPPED real-qwen-smoke: set IMPL_DAG_REAL_QWEN_SMOKE=1 to run (makes real model calls); zero model calls made.")
        (is true "skipped"))
    (let [model (or (System/getenv "IMPL_DAG_REAL_QWEN_SMOKE_MODEL")
                    (throw (ex-info "set IMPL_DAG_REAL_QWEN_SMOKE_MODEL to a routable model id" {})))
          dir (str (java.nio.file.Files/createTempDirectory "qwen-smoke" (make-array java.nio.file.attribute.FileAttribute 0)))
          done (str dir "/done.md")
          env (into {} (System/getenv))
          sys (assoc (system/make-system {:env (assoc env "MAX_WALL_TIME" "60s" "MAX_TOOL_CALLS" "3")})
                     :wall-grace-ms 5000)
          agent (stage/system-agent sys)
          prompt (str "Write the single word ok to this file and do nothing else: " done "\n")]
      (stage/run-stage agent prompt model (str dir "/smoke.json") (str dir "/smoke.log") done)
      (is (.isFile (io/file done)))
      (is (not (str/blank? (slurp done)))))))
