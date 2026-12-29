(ns impl-dag.state-tracking-command-test
  "`impl-dag state-tracking`: JSON on stdin, JSON on stdout, exit 0 or 1."
  (:require [clojure.data.json :as json]
            [clojure.java.io :as io]
            [clojure.string :as str]
            [clojure.test :refer [deftest is testing]]
            [clojure.walk :as walk]
            [impl-dag.cli :as cli]
            [impl-dag.scripted-agent :as scripted]
            [impl-dag.state-tracking :as tracking]
            [impl-dag.state-tracking-test :as filters]
            [impl-dag.system :as system]
            [observability.filesystem :as filesystem]))

(defn- run
  "[exit code, printed JSON, stderr] of the command with `input` on stdin."
  [input & args]
  (let [out (java.io.StringWriter.)
        err (java.io.StringWriter.)
        code (with-in-str input
               (binding [*out* out *err* err]
                 (cli/main (into ["state-tracking"] args) (system/make-system {:env {}}))))]
    [code (json/read-str (str/trimr (str out)) :extra-data-fn json/on-extra-throw) (str err)]))

(defn- infinity? [x]
  (and (double? x) (infinite? x)))

(def ^:private kalman-input
  "{\"observations\": [{\"value\": 1.0}, {\"value\": 2.0}]}\n")

(deftest prints-what-the-python-script-printed
  (doseq [[mode args] {"kalman" [] "hmm" ["hmm"] "particle" ["particle"] "changepoint" ["changepoint"]}
          :let [{:keys [answered refused]} (#'filters/recorded mode)]]
    (doseq [[input output] answered
            :let [[code printed] (apply run (json/write-str input) args)]]
      (is (= 0 code))
      (is (#'filters/same? printed (walk/postwalk #(when-not (infinity? %) %) output)) (pr-str input)))
    (doseq [[input message] refused
            :when (not-any? infinity? (tree-seq coll? seq input))]
      (is (= [1 {"error" message}] (take 2 (apply run (json/write-str input) args)))))))

(deftest the-input-may-end-in-a-newline
  (is (= 0 (first (run kalman-input)))))

(deftest continues-from-a-file
  (let [path (str (io/file (scripted/temp-dir) "new" "state.json"))
        observed (fn [& values] (json/write-str {:observations (map #(array-map :value %) values)}))
        [_ whole] (run (observed 1.0 2.0))]
    (is (= 0 (first (run (observed 1.0) "--save-state" path))))
    (is (= [0 (get whole "state")]
           (update (vec (take 2 (run (observed 2.0) "--load-state" path "--save-state" path))) 1 get "state")))
    (is (= (get whole "state") (json/read-str (slurp path))))
    (is (= ["state.json"] (seq (.list (.getParentFile (io/file path))))) "no temporary file is left")))

(deftest refuses-with-an-error-object
  (doseq [[input args message]
          [["not json" [] "Invalid JSON: "]
           ["" ["hmm"] "Invalid JSON: "]
           ["{} {}" [] "Invalid JSON: "]
           ["[1]" [] "input must be a JSON object"]
           ["[1]" ["--load-state" "/nonexistent/state.json"] "Cannot load state: no file /nonexistent/state.json"]
           [kalman-input ["--save-state"] "--save-state requires a path argument"]
           [kalman-input ["particle" "--load-state"] "--load-state requires a path argument"]
           [kalman-input ["--bogus"] "Unknown option: --bogus"]
           [kalman-input ["hmm" "hmm"] "Unknown option: hmm"]
           [kalman-input ["--save-state" "/dev/null/state.json"] "Cannot save state: "]]
          :let [[code printed] (apply run input args)]]
    (is (= 1 code) message)
    (is (str/starts-with? (str (get printed "error")) message) (pr-str printed))))

(deftest warnings-stay-out-of-the-answer
  (let [[code printed err]
        (run (json/write-str {:initial_particles [[0.0]] :transition_fn {} :likelihood_fn {} :observations [0.0]})
             "particle")]
    (is (= 0 code))
    (is (contains? printed "final_estimate"))
    (is (str/includes? err "n_particles < 10"))))

(deftest help
  (doseq [flag ["-h" "--help"]]
    (let [out (java.io.StringWriter.)]
      (is (= 0 (binding [*out* out] (cli/main ["state-tracking" flag] (system/make-system {:env {}})))))
      (is (str/includes? (str out) "Scalar Kalman filter")))))

(deftest a-relative-path-is-shown-as-typed
  (let [directory (scripted/temp-dir)
        _ (.mkdirs (io/file directory "sub" "full"))
        fs (filesystem/real-filesystem)]
    (doseq [system [{:fs fs} {:fs fs :cwd directory}]
            :let [error (fn [& args]
                          (let [out (java.io.StringWriter.)]
                            (with-in-str kalman-input
                              (binding [*out* out]
                                (tracking/command system args)))
                            (get (json/read-str (str out)) "error")))]]
      (is (= "Cannot load state: no file none/a.json" (error "--load-state" "none/a.json"))))
    (let [error (fn [option path]
                  (let [out (java.io.StringWriter.)]
                    (with-in-str kalman-input
                      (binding [*out* out]
                        (tracking/command {:fs fs :cwd directory} [option path])))
                    (get (json/read-str (str out)) "error")))
          ;; The temporary file of a save was always named with an absolute path.
          resolved-target (re-pattern (str (java.util.regex.Pattern/quote (str (io/file directory "sub")))
                                           "(?![.]\\d)"))]
      (testing "also inside the exception text"
        (doseq [[option prefix] [["--load-state" "Cannot load state: "] ["--save-state" "Cannot save state: "]]
                :let [message (error option "sub")]]
          (is (str/starts-with? message prefix) message)
          (is (str/includes? message "sub") message)
          (is (not (re-find resolved-target message)) message)))
      (testing "an absolute path stays absolute"
        (is (= (str "Cannot load state: no file " directory "/none.json")
               (error "--load-state" (str directory "/none.json"))))))))
