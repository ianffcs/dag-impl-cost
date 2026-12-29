(ns impl-dag.run-dir-mode-test
  "Run directories are private to their owner whatever the umask is."
  (:require [clojure.java.io :as jio]
            [clojure.string :as str]
            [clojure.test :refer [deftest is testing]]
            [impl-dag.run-store :as store]
            [impl-dag.scripted-agent :as test-fs]
            [impl-dag.system :as system])
  (:import [java.nio.file Files LinkOption]
           [java.nio.file.attribute PosixFilePermissions]))

(defn- mode [path]
  (PosixFilePermissions/toString
    (Files/getPosixFilePermissions (.toPath (jio/file path)) (make-array LinkOption 0))))

(defn- chmod! [path permissions]
  (Files/setPosixFilePermissions (.toPath (jio/file path)) (PosixFilePermissions/fromString permissions)))

(defn- posix? [path]
  (contains? (.supportedFileAttributeViews (.getFileSystem (.toPath (jio/file path)))) "posix"))

(defmacro ^:private on-posix [dir & body]
  `(if (posix? ~dir)
     (do ~@body)
     (println "SKIP run directory modes:" (str ~dir) "is on a filesystem without POSIX modes")))

(defn- open-store! [out-dir]
  (let [err (java.io.StringWriter.)]
    (binding [*err* err]
      (store/run-store (system/make-system) (str out-dir)))
    (str err)))

(defn- eval-under-umask!
  "The umask belongs to the process, so evaluate `code` in a child JVM."
  [umask code]
  (let [command (str "umask " umask " && exec java -Xmx256m -cp \"$1\" clojure.main -e \"$2\"")
        process (.start (doto (ProcessBuilder. ["sh" "-c" command "sh" (System/getProperty "java.class.path") code])
                          (.redirectErrorStream true)))
        out (slurp (.getInputStream process))]
    (is (zero? (.waitFor process)) out)
    out))

(defn- open-store-under-umask! [umask out-dir]
  (eval-under-umask!
    umask
    (str "(require 'impl-dag.run-store 'impl-dag.system)"
         "(impl-dag.run-store/run-store (impl-dag.system/make-system) " (pr-str (str out-dir)) ")")))

(deftest new-run-root-is-private
  (doseq [umask ["0022" "0000"]]
    (testing (str "umask " umask)
      (let [dir (test-fs/temp-dir)
            run (jio/file dir "parent/run")]
        (on-posix dir
          (let [out (open-store-under-umask! umask run)]
            (doseq [created [(jio/file dir "parent") run (jio/file run ".adaptive")]]
              (is (= "rwx------" (mode created)) (str created)))
            (is (not (str/includes? out "readable by other accounts")))))))))

(deftest existing-run-root-keeps-its-mode-and-warns-once
  (let [run (jio/file (test-fs/temp-dir) "run")]
    (.mkdirs run)
    (on-posix run
      (chmod! run "rwxr-xr-x")
      (let [err (open-store! run)]
        (is (= 1 (count (re-seq #"may be readable by other accounts" err))) err)
        (is (str/includes? err (.getCanonicalPath run))))
      (is (= "" (open-store! run)) "one warning per directory and process")
      (is (= "rwxr-xr-x" (mode run)))
      (is (= "rwx------" (mode (jio/file run ".adaptive")))))))

(deftest existing-private-run-root-does-not-warn
  (let [run (jio/file (test-fs/temp-dir) "run")]
    (.mkdirs run)
    (on-posix run
      (chmod! run "rwx------")
      (is (= "" (open-store! run))))))

(deftest run-root-that-is-a-file-is-refused
  (let [run (jio/file (test-fs/temp-dir) "run")]
    (spit run "")
    (is (thrown-with-msg? clojure.lang.ExceptionInfo #"cannot open owned adaptive directory"
                          (open-store! run)))))

(deftest new-plan-run-is-private
  (let [dir (test-fs/temp-dir)
        run (str dir "/run")]
    (on-posix dir
      (let [out (eval-under-umask!
                  "0022"
                  (pr-str `(do (require 'impl-dag.plan-test 'impl-dag.scripted-agent)
                               (let [agent# (:agent ((resolve 'impl-dag.scripted-agent/scripted-agent)
                                                     {"planner" ((resolve 'impl-dag.plan-test/planner-script)
                                                                 @(resolve 'impl-dag.plan-test/dag))}))
                                     result# ((resolve 'impl-dag.plan-test/invoke)
                                              ((resolve 'impl-dag.plan-test/sys-with) agent#)
                                              ((resolve 'impl-dag.plan-test/args) ~run "--task" "build it"))]
                                 (println result#)))))]
        (is (str/includes? out ":exit 0") out)
        (is (not (str/includes? out "may be readable")) out))
      (is (.isFile (jio/file run "dag.json")))
      (is (= "rwx------" (mode run))))))

(deftest new-single-task-run-is-private
  (let [dir (test-fs/temp-dir)
        run (jio/file dir "out")]
    (on-posix dir
      (let [out (eval-under-umask!
                  "0022"
                  (pr-str `(do (require 'impl-dag.single-task-test)
                               (println (select-keys
                                          ((resolve 'impl-dag.single-task-test/run-command)
                                           ~dir {:exit 0 :stderr ""
                                                 :stdout ((resolve 'impl-dag.single-task-test/swe-stdout)
                                                          :done @(resolve 'impl-dag.single-task-test/ok-calls))})
                                          [:exit])))))]
        (is (str/includes? out "{:exit 0}") out))
      (is (.isFile (jio/file run "single-task.json")))
      (is (= "rwx------" (mode run))))))

(deftest other-commands-create-private-run-directories
  (let [dir (test-fs/temp-dir)
        classification (str dir "/classification.json")
        pricing (str dir "/pricing.json")
        [predicted iterated elected] (map #(str dir "/" %) ["predict" "iteration" "election"])]
    (spit classification "{\"domain\": \"api\", \"size\": \"s\", \"risk\": \"low\", \"complexity\": \"low\"}")
    (spit pricing "{\"controller-x\": {\"input_per_million\": 1, \"output_per_million\": 2}}")
    (on-posix dir
      (eval-under-umask!
        "0022"
        (pr-str `(do (require 'impl-dag.predict 'impl-dag.iteration-cost 'impl-dag.role-election 'impl-dag.system)
                     (let [system# ((resolve 'impl-dag.system/make-system)
                                    {:env {"IMPL_DAG_LEDGER" ~(str dir "/ledger.jsonl") "IMPL_DAG_PRICING" ~pricing}
                                     :fetch (fn [] [])})]
                       ((resolve 'impl-dag.predict/command)
                        system# ["--classification" ~classification "--profile" "cost" "--out-dir" ~predicted])
                       ((resolve 'impl-dag.iteration-cost/command)
                        system# ["--out-dir" ~iterated "--iteration" "a" "--model" "controller-x"
                                 "--input-tokens" "1" "--output-tokens" "1"])
                       ((resolve 'impl-dag.role-election/emit-election-discriminator!)
                        (assoc system# :out-dir ~elected :outbox (atom []))
                        "f" "d" {} {} "b" "fp")))))
      (doseq [created [predicted iterated elected]]
        (is (= "rwx------" (mode created)) created)))))

(deftest lock-and-failed-preflight-create-private-run-directories
  (let [dir (test-fs/temp-dir)
        [locked checked] (map #(str dir "/" %) ["lock" "preflight"])]
    (on-posix dir
      (eval-under-umask!
        "0022"
        (pr-str `(do (require 'impl-dag.output-lock 'impl-dag.preflight 'impl-dag.system)
                     (let [system# ((resolve 'impl-dag.system/make-system) {:env {} :fetch (fn [] [])})]
                       ((resolve 'impl-dag.output-lock/with-output-lock) system# ~locked (fn [] nil))
                       (try ((resolve 'impl-dag.preflight/gate!)
                             system# ~checked "cost" ~(str dir "/routing.json") nil)
                            (catch clojure.lang.ExceptionInfo _# nil))))))
      (doseq [created [locked checked]]
        (is (= "rwx------" (mode created)) created)))))
