(ns impl-dag.judgment-command-test
  "OBS-12: the judgment-command handler end to end through the injected system."
  (:require [clojure.data.json :as json]
            [clojure.test :refer [deftest is]]
            [impl-dag.judgment-command :as judgment-command]
            [impl-dag.system :as system]))

(defn- run-text [env]
  (let [system (system/make-system {:env env})]
    (with-out-str (judgment-command/command system []))))

(defn- run-json [env]
  (let [system (system/make-system {:env env})]
    (json/read-str (with-out-str (judgment-command/command system ["--json"])))))

(deftest text-mode-prints-the-line
  (is (= "env JUDGMENT_DEVICE=cpu JUDGMENT_MODELS=multilingual JUDGMENT_PRELOAD=1 JUDGMENT_THREADS=8 judgment-mcp-server\n"
         (run-text {}))))

(deftest json-mode-prints-command-args-env
  (let [result (run-json {})]
    (is (= {"command" "judgment-mcp-server" "args" []
            "env" {"JUDGMENT_DEVICE" "cpu" "JUDGMENT_MODELS" "multilingual"
                   "JUDGMENT_PRELOAD" "1" "JUDGMENT_THREADS" "8"}}
           result))))

(deftest json-mode-remote
  (let [result (run-json {"JUDGMENT_MODE" "remote" "JUDGMENT_SSH_HOST" "h" "JUDGMENT_SSH_USER" "u"})]
    (is (= "ssh" (get result "command")))
    (is (= {} (get result "env")))))

(deftest handler-returns-zero
  (is (= 0 (judgment-command/command (system/make-system {:env {}}) []))))
