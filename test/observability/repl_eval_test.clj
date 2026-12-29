(ns observability.repl-eval-test
  "scripts/repl_eval.clj against a real nREPL on a Unix socket. The JVM always
  runs it; babashka, the usual client, runs it too where it is installed."
  (:require [clojure.java.io :as io]
            [clojure.java.shell :as shell]
            [clojure.string :as str]
            [clojure.test :refer [deftest is testing]]
            [impl-dag.scripted-agent :as test-fs]
            ;; Loaded here, so that --usable does not load it within its time limit.
            [impl-dag.system]
            [nrepl.server :as nrepl]))

(def ^:private clients
  (cond-> {"JVM" [(str (System/getProperty "java.home") "/bin/java") "-Xmx128m"
                  "-cp" (System/getProperty "java.class.path") "clojure.main"]}
    (zero? (:exit (shell/sh "sh" "-c" "command -v bb"))) (assoc "babashka" ["bb"])))

(defn- run-client [command socket & args]
  (apply shell/sh (concat ["env" "-u" "JAVA_TOOL_OPTIONS" "LC_ALL=C.UTF-8"]
                          command ["scripts/repl_eval.clj" socket] args)))

(deftest client-speaks-to-a-real-nrepl
  (let [socket (str (io/file (test-fs/temp-dir) "nrepl.sock"))]
    (with-open [_ (nrepl/start-server :socket socket)]
      (doseq [[label command] clients]
        (testing label
          (is (= {:exit 0 :out "é\n3\nnil\n" :err "warn\n"}
                 (run-client command socket
                             "(do (println \"\\u00e9\") (binding [*out* *err*] (println \"warn\")) (+ 1 2)) nil")))
          (is (= {:exit 0 :out "\"ü\"\n" :err ""} (run-client command socket :in "(str \"ü\")\n")))
          (let [{:keys [exit out err]} (run-client command socket "(/ 1 0)")]
            (is (= [1 ""] [exit out]))
            (is (str/includes? err "Divide by zero"))))))))

(deftest a-dead-socket-gets-a-clear-message
  (let [socket (str (io/file (test-fs/temp-dir) "nrepl.sock"))]
    (doseq [[label command] clients]
      (testing label
        (let [{:keys [exit err]} (run-client command socket "1")]
          (is (= 1 exit))
          (is (= (str "repl.sh: no nREPL answers on " socket "; start it with: repl.sh serve\n") err)))))))

(deftest runs-state-tracking-in-a-usable-repl
  (doseq [[label command] clients
          :let [root (System/getProperty "user.dir")
                directory (test-fs/temp-dir)
                socket (str (io/file directory "nrepl.sock"))
                ask (fn [mode & args]
                      (apply shell/sh (concat ["env" "-u" "JAVA_TOOL_OPTIONS"] command
                                              ["scripts/repl_eval.clj" mode socket] args
                                              [:in "{\"observations\": [{\"value\": 1.0}]}"])))]]
    (testing label
      (is (= {:exit 1 :out "" :err ""} (ask "--usable" root)) "no REPL")
      (with-open [_ (nrepl/start-server :socket socket)]
        (is (= {:exit 0 :out "" :err ""} (ask "--usable" root)))
        (is (= {:exit 1 :out "" :err ""} (ask "--usable" directory)) "another checkout")
        (is (= {:exit 0 :out "" :err ""} (ask "--usable" root "hmm")))
        (is (= {:exit 3 :out "" :err ""} (ask "--usable" root "--bogus")))
        (is (= {:exit 3 :out "" :err ""} (ask "--usable" root "--help")))
        (is (= 1 (:exit (apply shell/sh (concat ["env" "-u" "JAVA_TOOL_OPTIONS" "IMPL_DAG_AGENT_CONFIG=not-json"] command
                                                ["scripts/repl_eval.clj" "--usable" socket root]))))
            "the caller's settings count, not those of the REPL")
        (is (= {:exit 1 :out "{\"error\":\"Unknown option: (System\\/exit 9)\"}\n" :err ""}
               (ask "--state-tracking" directory "(System/exit 9)")))
        (let [{:keys [exit out err]} (ask "--state-tracking" directory "--save-state" "state.json")]
          (is (= [0 ""] [exit err]))
          (is (str/includes? out (str/trim (slurp (io/file directory "state.json"))))))))))
