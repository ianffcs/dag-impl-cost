(ns impl-dag.state-tracking-docs-test
  "The examples in the judgment subskills run as written."
  (:require [clojure.data.json :as json]
            [clojure.string :as str]
            [clojure.test :refer [deftest is]]
            [impl-dag.cli :as cli]
            [impl-dag.scripted-agent :as scripted]
            [impl-dag.system :as system]))

(def ^:private documents
  (into ["SKILL.md" "WORKFLOW.md" "README.md" ".env.example"]
        (map #(str "subskills/judgment-" % "/SKILL.md"))
        ["kalman" "hmm" "particle-filter" "bayesian-changepoint"]))

(defn- examples
  "[input arguments] of every `echo '{…}' | … state-tracking …` in `text`."
  [text]
  (map rest (re-seq #"echo '(\{[^']*\})'[\s\\]*\| \"\$IMPL_DAG_SKILL/bin/impl-dag\" state-tracking([^\n]*)" text)))

(deftest documented-examples-run
  (doseq [[document expected] {"kalman" 3 "hmm" 1 "particle-filter" 2 "bayesian-changepoint" 2}
          :let [found (examples (slurp (str "subskills/judgment-" document "/SKILL.md")))
                directory (scripted/temp-dir)]]
    (is (= expected (count found)) document)
    (doseq [[input arguments] found
            :let [out (java.io.StringWriter.)
                  args (remove str/blank? (str/split (str/replace arguments "/tmp" directory) #" "))
                  code (with-in-str input
                         (binding [*out* out *err* (java.io.StringWriter.)]
                           (cli/main (into ["state-tracking"] args) (system/make-system {:env {}}))))]]
      (is (= [0 nil] [code (get (json/read-str (str out)) "error")]) (str document arguments)))))

(deftest no-document-names-the-retired-commands
  (doseq [document documents]
    (is (not (re-find #"state_tracking\.py|impl_dag\.py" (slurp document))) document)))
