(ns impl-dag.repl-script-test
  "Exercise scripts/repl.sh with a stub clojure on PATH; no JVM is started."
  (:require [clojure.data.json :as json]
            [clojure.edn :as edn]
            [clojure.java.io :as io]
            [clojure.java.shell :as shell]
            [clojure.string :as str]
            [clojure.test :refer [deftest is testing]]
            [impl-dag.scripted-agent :as test-fs])
  (:import [java.net StandardProtocolFamily UnixDomainSocketAddress]
           [java.nio.channels ServerSocketChannel]
           [java.nio.file Files LinkOption Path]
           [java.nio.file.attribute FileAttribute PosixFilePermissions]))

(def ^:private script (.getAbsolutePath (io/file "scripts/repl.sh")))

(def ^:private recording-stub
  "#!/bin/sh\nprintf '%s\\n' \"$@\" > \"$STUB_LOG\"\numask > \"$STUB_LOG.umask\"\n")

(def ^:private serving-stub
  "Like the real CLI, re-exec with JVM options, a long classpath, then the
  program arguments. FreeBSD ps cuts a command line at 2048 characters."
  (str "#!/bin/sh\nfor path; do :; done\n"
       "if [ -z \"${STUB_EXEC:-}\" ]; then\n"
       "  export STUB_EXEC=1\n  exec sh \"$0\" \"$1\" \"$(printf '%04000d' 0)\" --socket \"$path\"\nfi\n"
       "echo up > \"$path\"\ntrap 'rm -f \"$path\"; exit 0' TERM\nfor i in $(seq 300); do sleep 0.1; done\n"))

(defn- path ^Path [file] (.toPath (io/file file)))

(defn- mode [file]
  (PosixFilePermissions/toString (Files/getPosixFilePermissions (path file) (make-array LinkOption 0))))

(defn- chmod! [file permissions]
  (Files/setPosixFilePermissions (path file) (PosixFilePermissions/fromString permissions)))

(defn- fixture [stub]
  (let [root (io/file (test-fs/temp-dir))
        clojure (io/file root "bin/clojure")
        dir (io/file root "state/dag-impl-cost")]
    (io/make-parents clojure)
    (spit clojure stub)
    (chmod! clojure "rwx------")
    {:root root :dir dir :socket (str dir "/nrepl.sock") :log (io/file root "args")
     :env {"PATH" (str (.getParent clojure) ":" (System/getenv "PATH"))
           "HOME" (str root)
           "XDG_STATE_HOME" (str root "/state")
           "STUB_LOG" (str root "/args")}}))

(defn- repl! [{:keys [env]} & args]
  (apply shell/sh "sh" script (concat args [:env env])))

(defn- recorded [{:keys [log]}]
  (when (.exists log) (str/split-lines (slurp log))))

(defn- wait-for [pred]
  (loop [n 100]
    (cond (pred) true
          (zero? n) false
          :else (do (Thread/sleep 100) (recur (dec n))))))

(deftest serve-listens-on-a-private-socket
  (let [{:keys [dir socket log] :as f} (fixture recording-stub)
        {:keys [exit err]} (repl! f "serve")
        args (recorded f)]
    (is (zero? exit) err)
    (is (= ["-M:dev:observability:observability-test" "scripts/repl_serve.clj" "--socket" socket]
           (take-last 4 args)))
    (is (not-any? #{"--port" "-p" "--bind" "-b" "--host" "-h"} args))
    (is (= "rwx------" (mode dir)))
    (is (= "0077" (str/trim (slurp (str log ".umask")))))))

(deftest serve-tightens-an-existing-directory
  (let [{:keys [dir] :as f} (fixture recording-stub)]
    (.mkdirs dir)
    (chmod! dir "rwxr-xr-x")
    (is (zero? (:exit (repl! f "serve"))))
    (is (= "rwx------" (mode dir)))))

(deftest serve-refuses-an-unsafe-directory
  (testing "symlink"
    (let [{:keys [root dir] :as f} (fixture recording-stub)
          target (io/file root "elsewhere")]
      (.mkdirs target)
      (io/make-parents dir)
      (Files/createSymbolicLink (path dir) (path target) (make-array FileAttribute 0))
      (let [{:keys [exit err]} (repl! f "serve")]
        (is (pos? exit))
        (is (str/includes? err "symlink")))
      (is (nil? (recorded f)))))
  (testing "another owner"
    (let [{:keys [root dir] :as f} (fixture recording-stub)
          id (io/file root "bin/id")]
      (.mkdirs dir)
      (spit id "#!/bin/sh\necho 4242424\n")
      (chmod! id "rwx------")
      (let [{:keys [exit err]} (repl! f "serve")]
        (is (pos? exit))
        (is (str/includes? err "not owned by you")))
      (is (nil? (recorded f))))))

(deftest serve-refuses-a-socket-it-did-not-create
  (let [{:keys [dir socket] :as f} (fixture recording-stub)]
    (.mkdirs dir)
    (spit socket "in use")
    (let [{:keys [exit err]} (repl! f "serve")]
      (is (pos? exit))
      (is (str/includes? err socket)))
    (is (= "in use" (slurp socket)))
    (is (nil? (recorded f)))
    (is (pos? (:exit (repl! f "stop"))))
    (is (.exists (io/file socket)))))

(defn- start-serving! [{:keys [env socket]}]
  (let [builder (doto (ProcessBuilder. ["sh" script "serve"])
                  (.redirectErrorStream true)
                  (.redirectOutput java.lang.ProcessBuilder$Redirect/DISCARD))]
    (.putAll (.environment builder) env)
    (let [process (.start builder)]
      (is (wait-for #(.exists (io/file socket))))
      process)))

(deftest stop-ends-the-served-process-only
  (let [{:keys [socket] :as f} (fixture serving-stub)
        process (start-serving! f)]
    (try
      (testing "a second serve leaves the first one alone"
        (let [{:keys [exit err]} (repl! f "serve")]
          (is (pos? exit))
          (is (str/includes? err "already running")))
        (is (.isAlive process)))
      (is (zero? (:exit (repl! f "stop"))))
      (is (wait-for #(not (.isAlive process))))
      (is (not (.exists (io/file socket))))
      (testing "nothing left to stop"
        (is (pos? (:exit (repl! f "stop")))))
      (finally (.destroyForcibly process)))))

(deftest serve-replaces-the-socket-of-its-own-dead-process
  (let [{:keys [root socket] :as f} (fixture serving-stub)
        process (start-serving! f)]
    (.waitFor (.destroyForcibly process))
    (is (.exists (io/file socket)))
    (spit (io/file root "bin/clojure") recording-stub)
    (is (zero? (:exit (repl! f "serve"))))
    (is (= ["--socket" socket] (take-last 2 (recorded f))))
    (is (not (.exists (io/file socket))))))

(deftest stop-ignores-a-reused-pid
  (let [{:keys [dir] :as f} (fixture recording-stub)
        other (.start (ProcessBuilder. ["sleep" "60"]))]
    (try
      (.mkdirs dir)
      (spit (io/file dir "nrepl.pid") (str (.pid other) "\n"))
      (is (pos? (:exit (repl! f "stop"))))
      (is (.isAlive other))
      (finally (.destroyForcibly other)))))

(deftest connect-uses-the-socket
  (let [{:keys [socket] :as f} (fixture recording-stub)]
    (is (zero? (:exit (repl! f "connect"))))
    (is (= ["-M:nrepl" "--connect" "--socket" socket] (recorded f)))))

(deftest eval-needs-a-running-nrepl
  (let [f (fixture recording-stub)
        {:keys [exit err]} (repl! f "eval" "(+ 1 2)")]
    (is (pos? exit))
    (is (str/includes? err "repl.sh serve"))))

(defn- eval-with!
  "Run `repl.sh eval` beside a live socket, with only `tools` on PATH."
  [tools & args]
  (let [{:keys [root dir socket log] :as f} (fixture recording-stub)
        bin (io/file root "tools")]
    (.mkdirs dir)
    (.mkdirs bin)
    (Files/createSymbolicLink (path (io/file bin "dirname"))
                              (path (str/trim (:out (shell/sh "sh" "-c" "command -v dirname"))))
                              (make-array FileAttribute 0))
    (doseq [tool tools :let [file (io/file bin tool)]]
      (spit file (str "#!/bin/sh\nprintf '%s\\n' " tool " \"$@\" > \"$STUB_LOG\"\n[ $# -gt 2 ] || while read -r line; do echo \"$line\"; done\nexit 3\n"))
      (chmod! file "rwx------"))
    (with-open [server (ServerSocketChannel/open StandardProtocolFamily/UNIX)]
      (.bind server (UnixDomainSocketAddress/of ^String socket))
      (assoc (apply repl! (assoc-in f [:env "PATH"] (str bin)) "eval" args)
             :socket socket
             :args (when (.exists ^java.io.File log) (str/split-lines (slurp log)))))))

(deftest eval-starts-no-jvm-when-babashka-is-there
  (let [code "(str \"a b\" '$HOME)"
        {:keys [exit args socket err]} (eval-with! ["bb" "clojure"] code)]
    (is (= ["bb" "scripts/repl_eval.clj" socket code] args) err)
    (is (= 3 exit) "the status of the client is the status of the script"))
  (is (= "(+ 1 2)\n" (:out (eval-with! ["bb" "clojure"] :in "(+ 1 2)\n")))
      "code on stdin reaches the client"))

(deftest eval-falls-back-to-the-jvm-client
  (let [{:keys [args socket err]} (eval-with! ["clojure"] "(+ 1 2)")]
    (is (= ["clojure" "-M:repl-eval" socket "(+ 1 2)"] args) err)))

(deftest mcp-attaches-only-to-an-explicit-port
  (let [f (fixture recording-stub)]
    (let [{:keys [exit err]} (repl! f "mcp" "mcp")]
      (is (pos? exit))
      (is (str/includes? err "DAG_REPL_PORT"))
      (is (nil? (recorded f))))
    (is (zero? (:exit (repl! (assoc-in f [:env "DAG_REPL_PORT"] "7888") "mcp" "mcp-light"))))
    (is (= ["-X:mcp-light" ":port" "7888"] (recorded f)))))

(deftest project-config-never-opens-tcp-by-default
  (let [aliases (:aliases (edn/read-string (slurp "deps.edn")))
        servers (get (json/read-str (slurp ".mcp.json")) "mcpServers")
        codex (slurp ".codex/config.toml")]
    (is (some #{"--socket"} (get-in aliases [:nrepl :main-opts])))
    (doseq [alias [:mcp :mcp-light]]
      (is (not-any? #(str/includes? (name %) "nrepl") (keys (get-in aliases [alias :exec-args])))))
    (doseq [[server alias] {"clojure-mcp" "mcp" "clojure-mcp-light" "mcp-light"}
            :let [command (str "scripts/repl.sh mcp " alias)]]
      (is (str/ends-with? (last (get-in servers [server "args"])) command))
      (is (str/includes? codex (str command "\"]"))))))
