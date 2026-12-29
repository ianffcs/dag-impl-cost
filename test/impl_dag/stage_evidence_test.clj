(ns impl-dag.stage-evidence-test
  (:require [clojure.data.json :as json]
            [clojure.java.io :as io]
            [clojure.test :refer [deftest is testing]]
            [impl-dag.stage :as stage])
  (:import [java.nio.file Files]
           [java.nio.file.attribute FileAttribute]))

(defn- temp-dir []
  (str (Files/createTempDirectory "stage-evidence-test" (make-array FileAttribute 0))))

(defn- run-with-done-doc [done-doc]
  (let [dir (temp-dir)
        json-path (str dir "/exec.json")
        log-path (str dir "/exec.log")
        done-path (str dir "/exec.done.md")
        agent (fn [_ _ _ json-out log-out]
                (spit json-out (json/write-str {"session_id" "s" "result" "ok"}))
                (spit log-out "log")
                (spit done-path done-doc)
                0)]
    (try
      {:result (stage/run-stage agent "PROMPT" "m1" json-path log-path done-path)}
      (catch clojure.lang.ExceptionInfo e
        {:error e})
      (finally
        (doseq [^java.io.File f (reverse (file-seq (io/file dir)))]
          (.delete f))))))

(deftest unresolved-template-markers-fail-done-doc-admission
  (doseq [[label done-doc marker]
          [["observation prompt" "- [Observation 1]" "[Observation 1]"]
           ["defect prompt" "**[Defect 1]**:" "[Defect 1]"]
           ["profile placeholder" "<profile>" "<profile>"]
           ["output directory placeholder" "<out-dir>" "<out-dir>"]
           ["path placeholders" "<profile>/<out-dir>" "<profile>/<out-dir>"]]]
    (testing label
      (let [e (:error (run-with-done-doc (str "Completed the work.\n" done-doc "\n")))]
        (is (some? e))
        (is (= :stage (:failure-kind (ex-data e))))
        (is (= :unresolved-done-doc-template (:failure-reason (ex-data e))))
        (is (.contains (ex-message e) marker))
        (is (.contains (ex-message e) "line 2"))))))

(deftest ordinary-and-not-run-evidence-remains-admissible
  (let [{:keys [result error]}
        (run-with-done-doc "Implemented the change and reviewed the affected path.\n\nVerification: NOT RUN (target hardware was unavailable).\n")]
    (is (nil? error))
    (is (= "s" result))))

(deftest prose-that-discusses-a-placeholder-remains-admissible
  (let [{:keys [result error]}
        (run-with-done-doc "The example marker [Observation 1] was removed from the generated document.\n")]
    (is (nil? error))
    (is (= "s" result))))
