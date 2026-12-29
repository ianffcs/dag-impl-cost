(ns impl-dag.executor-sandbox-test
  (:require [clojure.java.io :as io]
            [clojure.test :refer [deftest is]]
            [impl-dag.executor :as executor])
  (:import [java.nio.file Files]
           [java.nio.file.attribute FileAttribute]))

(def ^:private attrs (make-array FileAttribute 0))

(defn- with-attempt [callback]
  (let [dir (Files/createTempDirectory "executor-sandbox-test-" attrs)]
    (try
      (callback (str dir))
      (finally
        (Files/walkFileTree
         dir
         (proxy [java.nio.file.SimpleFileVisitor] []
           (visitFile [file _]
             (Files/deleteIfExists file)
             java.nio.file.FileVisitResult/CONTINUE)
           (postVisitDirectory [subdir error]
             (when error (throw error))
             (Files/deleteIfExists subdir)
             java.nio.file.FileVisitResult/CONTINUE)))))))

(defn- fake-worker [run-process]
  (executor/make-executor ["/usr/bin/true"] :probe (constantly {:ok? true})
                          :run-process run-process))

(deftest refuses-unsafe-venv-mount-prefix
  (with-attempt
    (fn [dir]
      (let [bin (io/file dir "bin")
            executable (io/file bin "python3")]
        (.mkdir bin)
        (spit executable "not an interpreter")
        (spit (io/file dir "pyvenv.cfg") (str "executable = " executable "\nhome = /tmp\n"))
        (is (nil? (executor/resolve-venv-executable (str executable))))))))

(deftest rejects-artifact-directory-symlinks-and-stale-results
  (with-attempt
    (fn [dir]
      (let [output (io/file dir "output")
            target (io/file dir "elsewhere")
            prior (io/file output "old")
            artifact (fn [raw] {"artifacts" {"result" raw}})]
        (.mkdir output)
        (.mkdir target)
        (spit (io/file target "file") "secret")
        (spit prior "old")
        (Files/createSymbolicLink (.toPath (io/file output "link")) (.toPath target) attrs)
        (is (thrown-with-msg? clojure.lang.ExceptionInfo #"path contains symlink"
                              (executor/validate-artifacts (artifact "link/file") (str output))))
        (is (thrown-with-msg? clojure.lang.ExceptionInfo #"path escapes output"
                              (executor/validate-artifacts (artifact "../elsewhere/file") (str output))))
        (is (thrown-with-msg? clojure.lang.ExceptionInfo #"stale artifact"
                              (executor/validate-artifacts (artifact "old") (str output)
                                                           (executor/snapshot-output (str output)))))))))

(deftest refuses-symlinked-dependency-ancestors
  (with-attempt
    (fn [dir]
      (let [real-dir (io/file dir "real")
            link-dir (io/file dir "alias")]
        (.mkdir real-dir)
        (spit (io/file real-dir "file") "secret")
        (Files/createSymbolicLink (.toPath link-dir) (.toPath real-dir) attrs)
        (is (thrown-with-msg? clojure.lang.ExceptionInfo #"invalid declared input artifact"
                              (executor/copy-inputs {"dep" {"artifacts"
                                                            {"result" (str (io/file link-dir "file"))}}}
                                                    (str (io/file dir "staged")))))))))

(deftest refuses-multiple-worker-responses
  (with-attempt
    (fn [dir]
      (let [worker (fake-worker
                    (fn [{:keys [stdout-path]}]
                      (spit stdout-path "{\"artifacts\":{}} {\"artifacts\":{}}")
                      {:exit 0}))]
        (is (thrown-with-msg? clojure.lang.ExceptionInfo #"invalid worker JSON response: trailing content"
                              (executor/execute worker {} {} dir)))))))

(deftest sandbox-capability-required-before-worker
  (with-attempt
    (fn [dir]
      (let [run-count (atom 0)
            worker (executor/make-executor ["/usr/bin/true"]
                                           :probe (constantly {:ok? false :reason "no user namespace"})
                                           :run-process (fn [_] (swap! run-count inc)))]
        (is (thrown-with-msg? clojure.lang.ExceptionInfo #"isolation unavailable: no user namespace"
                              (executor/execute worker {} {} dir)))
        (is (zero? @run-count))))))

(deftest lib64-loader-mapping-is-preserved
  (is (= [["usr/bin" "/bin"] ["usr/lib" "/lib"] ["usr/lib64" "/lib64"]]
         (mapv rest (filter #(= "--symlink" (first %))
                            (partition 3 (var-get #'executor/probe-flags))))))
  (let [argv (executor/bwrap-argv {:bwrap "bwrap" :staged "/tmp/inputs" :work "/tmp/work"
                                   :output "/tmp/out" :resolved "/usr/bin/true" :args [] :venv nil})]
    (is (some #{["--symlink" "usr/lib64" "/lib64"]} (partition 3 argv)))))

(deftest isolated-shell-worker-protocol
  (with-attempt
    (fn [dir]
      (let [capability (executor/default-capability-probe "/usr/bin/bwrap")]
        (if (:ok? capability)
          (let [worker (executor/make-executor
                        ["/usr/bin/sh" "-ec"
                         (str "request=$(cat); case \"$request\" in "
                              "*'\"workdir\":\"\\/work\"'*) ;; *) exit 8;; esac; "
                              "test ! -e /home; "
                              "set -- /inputs/*; test \"$(cat \"$1\")\" = dependency; "
                              "if (echo corrupt > \"$1\") 2>/dev/null; then exit 9; fi; "
                              "readlink /proc/self/ns/net > /out/result; "
                              "printf '%s' '{\"artifacts\":{\"result\":\"result\"}}'")]
                        :probe (constantly capability))
                dependency (io/file dir "input")
                _ (spit dependency "dependency")
                result (executor/execute worker {"id" "sample"}
                                         {"source" {"artifacts" {"data" (str dependency)}}} dir)
                host-network (str (Files/readSymbolicLink (.toPath (io/file "/proc/self/ns/net"))))
                worker-network (slurp (io/file dir "output" "result"))]
            (is (= {"result" "output/result"} (get result "artifacts")))
            (is (re-matches #"net:\[\d+\]\n" worker-network))
            (is (not= (str host-network "\n") worker-network))
            (is (= "dependency" (slurp dependency))))
          (is (string? (:reason capability))))))))
