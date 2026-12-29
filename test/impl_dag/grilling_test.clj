(ns impl-dag.grilling-test
  "Tests for impl-dag.grilling — the cost-profile grilling gate.

  Ports the intent of salvage test_impl_dag.py TestGrillingGate (lines
  1206-1417): fast skip, accepted writes 3 artifacts, each rejecting judgment
  throws, low confidence throws, respondent differs from exec models,
  unknown judgment, empty task.

  Uses a scripted agent (see test/impl_dag/scripted_agent.clj) for the
  respondent model seam.  The judgment function is overridden via with-redefs
  so tests stay deterministic.  The filesystem is the real filesystem with
  temp dirs."
  (:require [clojure.data.json :as json]
            [clojure.java.io :as jio]
            [clojure.string :as str]
            [clojure.test :refer [deftest is]]
            [impl-dag.feature :as feature]
            [impl-dag.grilling :as grill]
            [impl-dag.scripted-agent :as scripted]
            [observability.filesystem :as filesystem]
            [observability.io :as io]))

;; ---------------------------------------------------------------------------
;; Helpers
;; ---------------------------------------------------------------------------

(defn- temp-dir
  "Create a temp dir that is cleaned up on JVM shutdown."
  []
  (let [d (str (java.nio.file.Files/createTempDirectory "grill-test"
                (make-array java.nio.file.attribute.FileAttribute 0)))]
    (.addShutdownHook (Runtime/getRuntime)
      (Thread. ^Runnable (fn []
        (doseq [f (reverse (file-seq (jio/file d)))]
          (try (jio/delete-file f) (catch Exception _))))))
    d))

(defn- write-dag!
  "Write a valid feature.json, dag.json, dag-review.json, and routing.json
  under `dir`."
  [dir & {:keys [nodes task]
          :or {nodes [{"id" "a" "brief" "Node A" "deps" [] "writes" ["x"]}
                      {"id" "b" "brief" "Node B" "deps" ["a"] "writes" ["y"]}]
               task "Implement the feature"}}]
  (let [fs (filesystem/real-filesystem)
        sys {:fs fs}]
    (io/mkdirs! fs dir)
    (feature/write-json sys (str dir "/feature.json")
                       {"id" "feat-grill-test" "done_documentation" (str dir "/FEATURE-DONE.md")})
    (feature/write-json sys (str dir "/dag.json")
                       {"task" task "nodes" nodes})
    (feature/write-json sys (str dir "/dag-review.json")
                       {"decision" "accept"})
    (feature/write-json sys (str dir "/routing.json")
                       {"dispatch_mode" "serial"
                        "dispatch_decision" "test"
                        "verification_model" "vm"
                        "decisions" {"a" {"exec_model" "em1" "needs_plan" false
                                         "time_estimates" {"cost" 5 "fast" 5}
                                         "cost_estimate" {"status" "unavailable" "usd" nil
                                                         "reason" "test"}}
                                     "b" {"exec_model" "em2" "needs_plan" false
                                         "time_estimates" {"cost" 5 "fast" 5}
                                         "cost_estimate" {"status" "unavailable" "usd" nil
                                                         "reason" "test"}}}})
    fs))

(defn- make-system
  "Build a minimal system map with fakes for testing."
  [& {:keys [fetch agent] :or {fetch (constantly ["cheap" "flash" "reasoning" "code"])
                                agent nil}}]
  (let [sa (or agent (scripted/scripted-agent))
        agent-fn (:agent sa)]
    {:env {"JUDGMENT_MIN_CONFIDENCE" "0.50"}
     :fs (filesystem/real-filesystem)
     :fetch fetch
     :agent agent-fn
     :calls (:calls sa)}))

;; ---------------------------------------------------------------------------
;; Fast profile skips
;; ---------------------------------------------------------------------------

(deftest fast-profile-skips-grilling
  (let [dir (temp-dir)]
    (write-dag! dir)
    (grill/run-grill! (make-system) dir "fast")
    ;; No artifacts should be written
    (is (not (.exists (jio/file (feature/grilling-questions-path dir)))))
    (is (not (.exists (jio/file (feature/grilling-answers-path dir)))))
    (is (not (.exists (jio/file (feature/grilling-verdict-path dir)))))))

;; ---------------------------------------------------------------------------
;; Accepted judgment passes and writes artifacts
;; ---------------------------------------------------------------------------

(deftest accepted-judgment-passes
  (let [dir (temp-dir)
        _ (write-dag! dir)
        verdict {"judgment" grill/GRILLING_ACCEPTED
                 "confidence" 0.75
                 "evidence" "All concerns addressed"
                 "respondent_model" "cheap"
                 "question_count" 1}
        agent (scripted/scripted-agent
               {:agent (fn [_call]
                         {:exit-code 0 :write-json true :done "Test answer."})})
        system (make-system :agent agent)]
    (with-redefs [grill/judge-grilling (fn [& _] verdict)]
      (grill/run-grill! system dir "cost")
      ;; Verify artifacts were written
      (is (.exists (jio/file (feature/grilling-questions-path dir))))
      (is (.exists (jio/file (feature/grilling-answers-path dir))))
      (is (.exists (jio/file (feature/grilling-verdict-path dir))))
      (let [v (json/read-str (slurp (feature/grilling-verdict-path dir)))]
        (is (= grill/GRILLING_ACCEPTED (get v "judgment")))
        (is (= 0.75 (get v "confidence")))))))

;; ---------------------------------------------------------------------------
;; Low confidence accepted fails
;; ---------------------------------------------------------------------------

(deftest low-confidence-accepted-fails
  (let [dir (temp-dir)
        _ (write-dag! dir)
        verdict {"judgment" grill/GRILLING_ACCEPTED
                 "confidence" 0.30
                 "evidence" "Low confidence"
                 "respondent_model" "cheap"
                 "question_count" 1}
        agent (scripted/scripted-agent
               {:agent (fn [_call]
                         {:exit-code 0 :write-json true :done "Test answer."})})
        system (make-system :agent agent)]
    (with-redefs [grill/judge-grilling (fn [& _] verdict)]
      (try
        (grill/run-grill! system dir "cost")
        (is false "expected DagError")
        (catch clojure.lang.ExceptionInfo e
          (is (str/includes? (ex-message e) "below minimum")))))))

;; ---------------------------------------------------------------------------
;; Refinement judgment fails
;; ---------------------------------------------------------------------------

(deftest refinement-judgment-fails
  (let [dir (temp-dir)
        _ (write-dag! dir)
        verdict {"judgment" grill/GRILLING_REFINEMENT
                 "confidence" 0.80
                 "evidence" "Brief needs refinement"
                 "respondent_model" "cheap"
                 "question_count" 1}
        agent (scripted/scripted-agent
               {:agent (fn [_call]
                         {:exit-code 0 :write-json true :done "Test answer."})})
        system (make-system :agent agent)]
    (with-redefs [grill/judge-grilling (fn [& _] verdict)]
      (try
        (grill/run-grill! system dir "cost")
        (is false "expected DagError")
        (catch clojure.lang.ExceptionInfo e
          (is (str/includes? (ex-message e) "brief refinement")))))))

;; ---------------------------------------------------------------------------
;; Decomposition judgment fails
;; ---------------------------------------------------------------------------

(deftest decomposition-judgment-fails
  (let [dir (temp-dir)
        _ (write-dag! dir)
        verdict {"judgment" grill/GRILLING_DECOMPOSITION
                 "confidence" 0.80
                 "evidence" "Needs decomposition"
                 "respondent_model" "cheap"
                 "question_count" 1}
        agent (scripted/scripted-agent
               {:agent (fn [_call]
                         {:exit-code 0 :write-json true :done "Test answer."})})
        system (make-system :agent agent)]
    (with-redefs [grill/judge-grilling (fn [& _] verdict)]
      (try
        (grill/run-grill! system dir "cost")
        (is false "expected DagError")
        (catch clojure.lang.ExceptionInfo e
          (is (str/includes? (ex-message e) "decomposition")))))))

;; ---------------------------------------------------------------------------
;; Stop unresolved fails
;; ---------------------------------------------------------------------------

(deftest stop-unresolved-fails
  (let [dir (temp-dir)
        _ (write-dag! dir)
        verdict {"judgment" grill/GRILLING_STOP
                 "confidence" 0.90
                 "evidence" "No coherent route exists"
                 "respondent_model" "cheap"
                 "question_count" 1}
        agent (scripted/scripted-agent
               {:agent (fn [_call]
                         {:exit-code 0 :write-json true :done "Test answer."})})
        system (make-system :agent agent)]
    (with-redefs [grill/judge-grilling (fn [& _] verdict)]
      (try
        (grill/run-grill! system dir "cost")
        (is false "expected DagError")
        (catch clojure.lang.ExceptionInfo e
          (is (str/includes? (ex-message e) "stopped unresolved")))))))

;; ---------------------------------------------------------------------------
;; Unknown judgment fails
;; ---------------------------------------------------------------------------

(deftest unknown-judgment-fails
  (let [dir (temp-dir)
        _ (write-dag! dir)
        verdict {"judgment" "unknown_judgment"
                 "confidence" 0.75
                 "evidence" "Unknown"
                 "respondent_model" "cheap"
                 "question_count" 1}
        agent (scripted/scripted-agent
               {:agent (fn [_call]
                         {:exit-code 0 :write-json true :done "Test answer."})})
        system (make-system :agent agent)]
    (with-redefs [grill/judge-grilling (fn [& _] verdict)]
      (try
        (grill/run-grill! system dir "cost")
        (is false "expected DagError")
        (catch clojure.lang.ExceptionInfo e
          (is (str/includes? (ex-message e) "unknown judgment")))))))

;; ---------------------------------------------------------------------------
;; Empty task fails
;; ---------------------------------------------------------------------------

(deftest empty-task-fails
  (let [dir (temp-dir)
        _ (write-dag! dir :task "")
        system (make-system)]
    (try
      (grill/run-grill! system dir "cost")
      (is false "expected DagError")
      (catch clojure.lang.ExceptionInfo e
        (is (str/includes? (ex-message e) "no task"))))))

;; ---------------------------------------------------------------------------
;; Respondent model differs from exec models
;; ---------------------------------------------------------------------------

(deftest respondent-differs-from-exec-models
  (let [dir (temp-dir)
        _ (write-dag! dir)
        ;; fetch returns models that include exec models from routing.json
        fetch (constantly ["cheap" "em1" "em2" "vm"])
        verdict {"judgment" grill/GRILLING_ACCEPTED
                 "confidence" 0.75
                 "evidence" "All concerns addressed"
                 "respondent_model" "cheap"
                 "question_count" 1}
        agent (scripted/scripted-agent
               {:agent (fn [_call]
                         {:exit-code 0 :write-json true :done "Test answer."})})
        system (make-system :fetch fetch :agent agent)]
    (with-redefs [grill/judge-grilling (fn [& _] verdict)]
      (grill/run-grill! system dir "cost")
      ;; The respondent should NOT be em1 or em2
      (let [v (json/read-str (slurp (feature/grilling-verdict-path dir)))]
        (is (= "cheap" (get v "respondent_model")))))))

;; ---------------------------------------------------------------------------
;; Generate grilling questions — pure function tests
;; ---------------------------------------------------------------------------

(deftest generate-grilling-questions-includes-task-and-nodes
  (let [task "Implement the widget"
        dag {"task" task}
        nodes {"a" {"brief" "Node A" "deps" [] "writes" ["x"]}
               "b" {"brief" "Node B" "deps" ["a"] "writes" ["y"]}}
        questions (grill/generate-grilling-questions task dag nodes)]
    (is (str/includes? questions "TASK: Implement the widget"))
    (is (str/includes? questions "NODES:"))
    (is (str/includes? questions "  a: brief="))
    (is (str/includes? questions "  b: brief="))
    (is (str/includes? questions "deps=[a]"))
    (is (str/includes? questions "writes=[x]"))
    (is (str/includes? questions "writes=[y]"))))

(deftest generate-grilling-questions-deterministic
  (let [task "Implement the widget"
        dag {"task" task}
        nodes {"a" {"brief" "Node A" "deps" [] "writes" ["x"]}
               "b" {"brief" "Node B" "deps" ["a"] "writes" ["y"]}}
        q1 (grill/generate-grilling-questions task dag nodes)
        q2 (grill/generate-grilling-questions task dag nodes)]
    (is (= q1 q2))))

;; ---------------------------------------------------------------------------
;; Select respondent model — pure function tests
;; ---------------------------------------------------------------------------

(deftest select-respondent-model-excludes-exec-models
  (let [selectable ["cheap" "flash" "reasoning" "code" "em1" "em2"]
        exclude #{"em1" "em2"}
        chosen (grill/select-respondent-model selectable exclude)]
    (is (not (contains? exclude chosen)))
    (is (some? chosen))))

(deftest select-respondent-model-throws-when-no-candidates
  (let [selectable ["em1" "em2"]
        exclude #{"em1" "em2"}]
    (try
      (grill/select-respondent-model selectable exclude)
      (is false "expected DagError")
      (catch clojure.lang.ExceptionInfo e
        (is (str/includes? (ex-message e) "no eligible respondent model"))))))

;; ---------------------------------------------------------------------------
;; Judge grilling — pure function tests
;; ---------------------------------------------------------------------------

(deftest judge-grilling-transport-failure
  (let [questions "Test question?"
        answers "[Transport failure: model cheap exited with code 1]"
        verdict (grill/judge-grilling questions answers "cheap")]
    (is (= grill/GRILLING_ACCEPTED (get verdict "judgment")))
    (is (= 0.0 (get verdict "confidence")))
    (is (str/includes? (get verdict "evidence") "Transport failure"))))

(deftest judge-grilling-no-answer
  (let [questions "Test question?"
        answers "[No answer produced by cheap]"
        verdict (grill/judge-grilling questions answers "cheap")]
    (is (= grill/GRILLING_ACCEPTED (get verdict "judgment")))
    (is (= 0.0 (get verdict "confidence")))
    (is (str/includes? (get verdict "evidence") "No answer produced"))))

(deftest judge-grilling-substantive-answer
  (let [questions "Test question?"
        answers "The DAG is sound."
        verdict (grill/judge-grilling questions answers "cheap")]
    (is (= grill/GRILLING_ACCEPTED (get verdict "judgment")))
    (is (= 0.65 (get verdict "confidence")))
    (is (str/includes? (get verdict "evidence") "Questions answered"))))

(deftest judge-grilling-counts-questions
  (let [questions (str "You are a skeptical architecture reviewer.\n"
                       "Output only the questions.\n"
                       "TASK: Implement\n"
                       "NODES:\n"
                       "  a: brief\n"
                       "\n"
                       "What is the risk of hidden coupling?\n"
                       "Are the acceptance criteria testable?\n")
        answers "Test answer."
        verdict (grill/judge-grilling questions answers "cheap")]
    (is (= 3 (get verdict "question_count")))))

;; ---------------------------------------------------------------------------
;; CLI command tests
;; ---------------------------------------------------------------------------

(deftest command-resolves
  (let [sym 'impl-dag.grilling/command]
    (is (var? (requiring-resolve sym)))))

(deftest command-rejects-unknown-profile
  (let [dir (temp-dir)
        _ (write-dag! dir)
        system (make-system)]
    (try
      (grill/command system ["--profile" "bogus" "--out-dir" dir])
      (is false "expected error")
      (catch clojure.lang.ExceptionInfo e
        (is (str/includes? (ex-message e) "invalid choice"))))))

(deftest command-rejects-missing-out-dir
  (let [system (make-system)]
    (try
      (grill/command system ["--profile" "cost"])
      (is false "expected error")
      (catch clojure.lang.ExceptionInfo e
        (is (str/includes? (ex-message e) "required"))))))

;; ---------------------------------------------------------------------------
;; Regression: answers written by the respondent must actually be read
;; (a stray nil argument in the run-stage call once made every answer
;; "[No answer produced ...]" while the other tests redef'd the judge).
;; ---------------------------------------------------------------------------

(deftest answers-written-by-respondent-are-read-and-judged
  (let [dir (temp-dir)
        _ (write-dag! dir)
        seen (atom nil)
        agent (scripted/scripted-agent
                       {} {:done "Distinct respondent answer 7f3a."})
        system (make-system :agent agent)]
    (with-redefs [grill/judge-grilling
                  (fn [_questions answers model]
                    (reset! seen answers)
                    {"judgment" grill/GRILLING_ACCEPTED "confidence" 0.9
                     "evidence" "ok" "respondent_model" model "question_count" 1})]
      (grill/run-grill! system dir "cost"))
    (is (str/includes? (str @seen) "Distinct respondent answer 7f3a.")
        "the judge must receive the answer the respondent wrote")
    (is (not (str/includes? (str @seen) "No answer produced")))))

(deftest answer-grilling-questions-returns-done-doc-text
  (let [dir (temp-dir)
        agent (scripted/scripted-agent
                       {} {:done "Answer text 91."})
        system (make-system :agent agent)
        answers (grill/answer-grilling-questions system "cheap" "Q1?" dir)]
    (is (str/includes? answers "Answer text 91."))))
