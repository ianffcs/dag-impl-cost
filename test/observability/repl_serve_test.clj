(ns observability.repl-serve-test
  "Run scripts/repl_serve.clj, which `repl.sh serve` starts, in its own JVM."
  (:require [clojure.java.io :as io]
            [clojure.string :as str]
            [clojure.test :refer [deftest is]]
            [impl-dag.scripted-agent :as test-fs]
            [nrepl.core :as nrepl]))

(defn- with-served
  "Serve with `first-on-classpath` ahead of this JVM's classpath. Call `f` with a
  function that evaluates code there, and one that reads :out or :err so far."
  [first-on-classpath f]
  (let [directory (io/file (test-fs/temp-dir))
        socket (io/file directory "nrepl.sock")
        logs {:out (io/file directory "out") :err (io/file directory "err")}
        classpath (str/join java.io.File/pathSeparator
                            (concat first-on-classpath [(System/getProperty "java.class.path")]))
        builder (doto (ProcessBuilder. [(str (System/getProperty "java.home") "/bin/java") "-cp" classpath
                                        "clojure.main" "scripts/repl_serve.clj" "--socket" (str socket)])
                  (.redirectOutput ^java.io.File (:out logs))
                  (.redirectError ^java.io.File (:err logs)))
        process (.start builder)]
    (try
      (loop [n 600]
        (when (and (pos? n) (.isAlive process) (not (.exists socket)))
          (Thread/sleep 100)
          (recur (dec n))))
      (is (.exists socket) (slurp (:err logs)))
      (with-open [connection (nrepl/connect :socket (str socket))]
        (f (fn [code]
             (first (nrepl/response-values (nrepl/message (nrepl/client connection 60000)
                                                          {:op "eval" :code code}))))
           #(slurp (logs %))))
      (finally (.destroyForcibly process)))))

(def ^:private loaded?
  "(boolean (every? (loaded-libs) '[%s]))")

(deftest loads-the-command-before-it-listens
  (with-served []
    (fn [evaluate printed]
      (is (true? (evaluate (format loaded? "impl-dag.system impl-dag.state-tracking observability.filesystem"))))
      (is (false? (evaluate "(contains? (loaded-libs) (quote impl-dag.catalog))")) "the CLI loads it when it needs it")
      (is (str/starts-with? (printed :out) "nREPL server started"))
      (is (not (str/includes? (printed :err) "cannot load"))))))

(deftest listens-when-a-source-does-not-load
  (let [sources (io/file (test-fs/temp-dir))
        broken (io/file sources "impl_dag/state_tracking.clj")]
    (io/make-parents broken)
    (spit broken "(ns impl-dag.state-tracking)\n(this-does-not-exist)\n")
    (with-served [(str sources)]
      (fn [evaluate printed]
        (is (= 3 (evaluate "(+ 1 2)")))
        (is (true? (evaluate (format loaded? "impl-dag.system observability.filesystem"))))
        (is (str/includes? (printed :err) "impl-dag.state-tracking"))
        (is (str/includes? (printed :err) "this-does-not-exist"))))))
