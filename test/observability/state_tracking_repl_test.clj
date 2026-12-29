(ns observability.state-tracking-repl-test
  "`bin/impl-dag state-tracking` in a copy of the checkout, answered by a REPL
  that was started there. Where babashka is missing, `bb` is a script that runs
  the client on the JVM, so nothing is skipped. `java`, the usual route, is a
  script that only records its call."
  (:require [clojure.java.io :as io]
            [clojure.java.shell :as shell]
            [clojure.string :as str]
            [clojure.test :refer [deftest is testing]]
            [impl-dag.scripted-agent :as test-fs]
            [impl-dag.state-tracking :as tracking]
            [nrepl.bencode :as bencode]
            [observability.filesystem :as filesystem])
  (:import [java.io PushbackInputStream]
           [java.net StandardProtocolFamily UnixDomainSocketAddress]
           [java.nio.channels Channels ServerSocketChannel]))

(def ^:private java-command
  [(str (System/getProperty "java.home") "/bin/java") "-Xmx128m" "-XX:TieredStopAtLevel=1"])

(def ^:private libraries
  (str/join ":" (filter #(str/ends-with? % ".jar") (str/split (System/getProperty "java.class.path") #":"))))

(defn- script! [file & lines]
  (io/make-parents file)
  (spit file (str/join "\n" (cons "#!/bin/sh" lines)))
  (.setExecutable (io/file file) true))

(defn- checkout!
  "A copy of what the command needs of this checkout, with its own state directory."
  []
  (let [root (str (.getCanonicalFile (io/file (test-fs/temp-dir))))
        bb (str/trim (:out (shell/sh "sh" "-c" "command -v bb || true")))]
    (doseq [^java.io.File file (mapcat #(file-seq (io/file %))
                                       ["deps.edn" "bin/impl-dag" "scripts/repl_eval.clj" "scripts/native"
                                        "src/impl_dag" "src/observability"])
            :when (.isFile file)]
      (io/make-parents root (str file))
      (io/copy file (io/file root (str file))))
    (.setExecutable (io/file root "bin/impl-dag") true)
    (io/make-parents root "target/impl-dag.jar")
    (spit (io/file root "target/impl-dag.jar") "")
    (script! (str root "/tools/java") (str "echo \"$*\" >>'" root "/java-calls'") "cat")
    (script! (str root "/tools/bb")
             (if (str/blank? bb)
               (str "exec " (str/join " " java-command) " -cp '" libraries "' clojure.main \"$@\"")
               (str "exec '" bb "' \"$@\"")))
    (.mkdirs (io/file root "state/dag-impl-cost"))
    (.mkdirs (io/file root "work dir"))
    root))

(defn- socket [root]
  (str root "/state/dag-impl-cost/nrepl.sock"))

(defn- launch
  "Run the launcher of `root` in its `work dir`, with the REPL socket of `state-of`."
  [root state-of input & args]
  (shell/with-sh-env {"PATH" (str root "/tools:/usr/bin:/bin") "XDG_STATE_HOME" (str state-of "/state")
                      "LC_ALL" "C.UTF-8"}
    (apply shell/sh (concat [(str root "/bin/impl-dag") "state-tracking"] args
                            [:in input :dir (str root "/work dir")]))))

(defn- used-java? [root]
  (let [calls (io/file root "java-calls")]
    (when (.exists calls) (.delete calls))))

(defn- in-this-jvm [root input & args]
  (let [out (java.io.StringWriter.)
        err (java.io.StringWriter.)
        exit (binding [*in* (java.io.StringReader. input) *out* out *err* err]
               (tracking/command {:fs (filesystem/real-filesystem) :cwd (str root "/work dir")} args))]
    {:exit exit :out (str out) :err (str err)}))

(defn- launch-on-open-input
  "Like `launch`, with a standard input that never ends, as at a terminal."
  [root & args]
  (let [builder (doto (ProcessBuilder. ^java.util.List (into [(str root "/bin/impl-dag") "state-tracking"] args))
                  (.directory (io/file root "work dir")))
        _ (doto (.environment builder)
            (.clear)
            (.putAll {"PATH" (str root "/tools:/usr/bin:/bin") "XDG_STATE_HOME" (str root "/state")
                      "LC_ALL" "C.UTF-8"}))
        process (.start builder)]
    (try
      (if (.waitFor process 30 java.util.concurrent.TimeUnit/SECONDS)
        {:exit (.exitValue process)
         :out (slurp (.getInputStream process))
         :err (slurp (.getErrorStream process))}
        :still-waiting-for-input)
      (finally
        (run! #(.destroyForcibly ^java.lang.ProcessHandle %) (iterator-seq (.iterator (.descendants process))))
        (.destroyForcibly process)))))

;; The command is loaded first, so that no call pays for that within its time limit.
(defn- with-repl [root f]
  (let [code (str "(require 'nrepl.server 'impl-dag.system 'impl-dag.state-tracking) (nrepl.server/start-server :socket " (pr-str (socket root)) ") @(promise)")
        repl (.start (doto (ProcessBuilder. ^java.util.List (into java-command ["-cp" (str root "/src:" libraries)
                                                                               "clojure.main" "-e" code]))
                       (.redirectErrorStream true)
                       (.redirectOutput (io/file root "repl.log"))))]
    (try
      (loop [tries 600]
        (when-not (.exists (io/file (socket root)))
          (when (or (zero? tries) (not (.isAlive repl)))
            (throw (ex-info "the test REPL did not start" {:log (slurp (io/file root "repl.log"))})))
          (Thread/sleep 100)
          (recur (dec tries))))
      (f)
      (finally (.destroy repl) (.waitFor repl)))))

(def ^:private kalman-input "{\"observations\": [{\"value\": 1.0}, {\"value\": 2.0}]}\n")

(def ^:private particle-input
  "{\"initial_particles\": [[0.0], [1.0]], \"transition_fn\": {}, \"likelihood_fn\": {}, \"observations\": [0.5]}")

(deftest the-repl-answers-like-the-command
  (let [root (checkout!)
        path "a \"b\" $HOME `c` 'd'\n\\e.json"]
    (with-repl root
      (fn []
        (doseq [[_ & args :as call] [[kalman-input]
                                         [particle-input "particle"]
                                         ["{\"observations\": []}"]
                                         ["{"]
                                         ["" "--help"]
                                         [kalman-input "(System/exit 9)" "$(exit 9)"]
                                         [kalman-input "--load-state" "none \"$HOME\".json"]
                                         [kalman-input "--save-state" path]
                                         [kalman-input "--load-state" path]]]
          (is (= (apply in-this-jvm root call) (apply launch root root call)) (pr-str args)))
        (is (.exists (io/file root "work dir" path)))
        (is (not (used-java? root)))
        (testing "arguments are refused without reading stdin"
          (doseq [args [["--bogus"] ["hmm" "--save-state"]]]
            (is (= (apply in-this-jvm root "" args) (apply launch-on-open-input root args)) (pr-str args)))
          (is (not (used-java? root))))
        (testing "a .env that the command loads"
          (spit (str root "/.env") "IMPL_DAG_DECISION_HISTORY_MODE=off\n")
          (is (= (in-this-jvm root kalman-input) (launch root root kalman-input)))
          (is (not (used-java? root)))
          (doseq [text ["not a setting\n" "IMPL_DAG_AGENT_CONFIG=not-json\n"
                        "IMPL_DAG_DECISION_HISTORY_MODE=bogus\n"
                        ;; a setup that depends on a directory
                        "IMPL_DAG_DECISION_HISTORY_MODE=record\nIMPL_DAG_DECISION_MEMORY_DIR=memory\n"]]
            (spit (str root "/.env") text)
            (is (= {:exit 0 :out kalman-input :err ""} (launch root root kalman-input)) text)
            (is (used-java? root) text))
          (io/delete-file (str root "/.env")))
        (testing "a REPL of another checkout is not asked"
          (let [other (checkout!)]
            (is (= {:exit 0 :out kalman-input :err ""} (launch other root kalman-input)))
            (is (used-java? other))))
        (testing "nor is one that may hold older code"
          (let [source (io/file root "src/impl_dag/log_gamma.clj")]
            (spit source (slurp source))
            (is (= {:exit 0 :out kalman-input :err ""} (launch root root kalman-input)))
            (is (used-java? root))))))))

(defn- with-server
  "Call `f` while `serve` gets the channel of each connection to the socket of `root`."
  [root serve f]
  (with-open [server (ServerSocketChannel/open StandardProtocolFamily/UNIX)]
    (.bind server (UnixDomainSocketAddress/of ^String (socket root)))
    (let [serving (future (try (while true (serve (.accept server)))
                               (catch java.nio.channels.ClosedChannelException _ nil)))]
      (try (f) (finally (.close server) @serving)))))

(deftest a-socket-that-does-not-answer-is-passed-over
  (let [root (checkout!)]
    (testing "a REPL that hangs"
      (with-server root (constantly nil)
        #(is (= {:exit 0 :out kalman-input :err ""} (launch root root kalman-input))))
      (is (used-java? root)))
    (testing "a socket left behind"
      (is (.exists (io/file (socket root))))
      (is (= {:exit 0 :out kalman-input :err ""} (launch root root kalman-input)))
      (is (used-java? root)))))

(deftest a-repl-that-stops-before-the-request-is-passed-over
  (let [root (checkout!)]
    (with-open [server (ServerSocketChannel/open StandardProtocolFamily/UNIX)]
      (.bind server (UnixDomainSocketAddress/of ^String (socket root)))
      (let [serving (future (with-open [channel (.accept server)]
                              (bencode/read-bencode (PushbackInputStream. (Channels/newInputStream channel)))
                              (.close server)
                              (bencode/write-bencode (Channels/newOutputStream channel)
                                                     {"value" ":reads-input" "status" ["done"]})))]
        (is (= {:exit 0 :out kalman-input :err ""} (launch root root kalman-input)))
        @serving))
    (is (used-java? root))))

(deftest a-request-that-was-sent-is-never-run-again
  (let [root (checkout!)
        requests (atom 0)]
    (with-server root
      (fn [channel]
        (with-open [channel channel]
          (bencode/read-bencode (PushbackInputStream. (Channels/newInputStream channel)))
          (when (= 1 (swap! requests inc))
            (bencode/write-bencode (Channels/newOutputStream channel) {"value" ":reads-input" "status" ["done"]}))))
      #(is (= {:exit 1 :out ""
               :err (str "impl-dag: the project REPL failed after it got the request, which may have saved state, "
                         "so it was not run again: it closed the connection\n")}
              (launch root root kalman-input))))
    (is (= 2 @requests))
    (is (not (used-java? root)))))
