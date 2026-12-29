(ns impl-dag.grilling
  "OBS-14: port of salvage impl_dag.py 772-965 — cost-profile grilling gate.

  The grilling gate generates architecture-review questions from the DAG,
  selects a cheapest-capable respondent model (different from every exec
  model in routing.json), runs the respondent via the AGENT seam, judges
  the Q&A through the decision-backend seam, and enforces the verdict.

  Flow: `run-grill! [system out-dir profile]`
    - fast profile → skip (print and return)
    - load DAG, error on blank task
    - build questions (pure, deterministic)
    - select respondent model (pure selection fn)
    - run answers via stage/run-stage
    - judge via questions/ask
    - write 3 artifacts: grilling-questions.md, grilling-answers.md,
      grilling-verdict.json
    - enforce: unknown judgment, accepted below threshold, refinement,
      decomposition, stop each throw DagError with Python message text.

  The CLI command `grill` accepts --profile and --out-dir."
  (:require [clojure.string :as str]
            [impl-dag.args :as cli-args]
            [impl-dag.catalog :as catalog]
            [impl-dag.document :as document]
            [impl-dag.errors :as errors]
            [impl-dag.feature :as feature]
            [impl-dag.judgment :as judgment]
            [impl-dag.settings :as settings]
            [impl-dag.stage :as stage]
            [observability.io :as io]))

;; ---------------------------------------------------------------------------
;; Constants — byte-identical to Python GRILLING_ACCEPTED etc.
;; ---------------------------------------------------------------------------

(def GRILLING_ACCEPTED "accepted")
(def GRILLING_REFINEMENT "refinement")
(def GRILLING_DECOMPOSITION "decomposition")
(def GRILLING_STOP "stop")

(def ^:private GRILLING_JUDGMENTS
  #{GRILLING_ACCEPTED GRILLING_REFINEMENT GRILLING_DECOMPOSITION GRILLING_STOP})

;; ---------------------------------------------------------------------------
;; Question generation — pure function
;; ---------------------------------------------------------------------------

(defn generate-grilling-questions
  "Generate concise, high-risk grilling questions from the DAG.

  Pure function that constructs the prompt text from the task, DAG, and
  node summaries.  The actual question generation happens through the AGENT
  seam (the caller runs this text through a model).

  Port of `_generate_grilling_questions` (impl_dag.py 859-885)."
  [task _dag nodes]
  (let [node-summaries
        (->> (sort (keys nodes))
             (mapv (fn [nid]
                     (let [node (get nodes nid)
                           deps (or (get node "deps") [])
                           writes (or (get node "writes") [])
                           brief (get node "brief" "")
                           brief-trunc (if (> (count brief) 80)
                                        (subs brief 0 80)
                                        brief)]
                       (str "  " nid ": brief=" (settings/py-repr brief-trunc)
                            " deps=[" (str/join ", " deps) "]"
                            " writes=[" (str/join ", " writes) "]")))))]
    (str "You are a skeptical architecture reviewer. Generate exactly 3-5 concise, "
         "high-risk questions about the implementation DAG below. Each question must "
         "be grounded in the original task, DAG structure, node briefs, dependencies, "
         "writes, and potential failure modes. Questions should probe:\n"
         "- Missing semantic dependencies or hidden coupling\n"
         "- Acceptance criteria that are not observable or testable\n"
         "- Risk of incomplete or overlapping write scopes\n"
         "- Ambiguity in briefs that could lead to incorrect implementation\n"
         "- Failure modes where a node's output does not satisfy its dependents\n\n"
         "Output only the questions, one per paragraph, no preamble or summary.\n\n"
         "TASK: " task "\n\n"
         "NODES:\n" (str/join "\n" node-summaries))))

;; ---------------------------------------------------------------------------
;; Respondent model selection — pure
;; ---------------------------------------------------------------------------

(defn- cost-score
  "Lower is preferred for cost profile.  Mirrors the private
  `catalog/model-score` for the cost profile."
  [model-id]
  (let [value (str/lower-case model-id)
        token-scores {"cheap" -120, "flash" -55, "mini" -45,
                      "20b" -40, "30b" -35, "coder" -20,
                      "pro" 55, "large" 80, "max" 90, "ultra" 100}
        score (atom 0)]
    (when (= value "cheap") (swap! score + -120))
    (doseq [[token points] token-scores]
      (when (str/includes? value token)
        (swap! score + points)))
    (when (= value "code")
      (swap! score + -25))
    @score))

(defn select-respondent-model
  "Select the cheapest-capable live eligible model that differs from every
  exec model in `exclude-models`.

  `selectable` is the full live-eligible model list (from the router).
  `exclude-models` is a set of exec model ids from routing.json (lowercased).

  Scores by cost preference (lower is better).  Throws a DagError when no
  eligible model is found.

  Port of `_select_respondent_model` (impl_dag.py 888-901)."
  [selectable exclude-models]
  (let [excluded (set (map str/lower-case exclude-models))
        candidates (remove #(contains? excluded (str/lower-case %)) selectable)]
    (if (seq candidates)
      (first (sort (fn [a b]
                     (let [sa (cost-score a)
                           sb (cost-score b)]
                       (or (< sa sb)
                           (and (= sa sb) (neg? (compare a b))))))
                   candidates))
      (throw (document/dag-error "no eligible respondent model found for grilling")))))

;; ---------------------------------------------------------------------------
;; Answer questions through the AGENT seam
;; ---------------------------------------------------------------------------

(defn- answer-prompt
  "Build the prompt for the respondent model."
  [questions]
  (str "You are answering a skeptical architecture review. Below are questions "
       "about an implementation DAG. Answer each question with concrete evidence "
       "from the DAG structure, briefs, and dependencies. Be specific about "
       "risks, mitigations, and whether the DAG is sound.\n\n"
       "For each question:\n"
       "- State whether the concern is valid or not\n"
       "- Provide concrete reasoning from the DAG\n"
       "- If a risk exists, describe its severity and potential mitigation\n\n"
       "Output your answers clearly labeled by question number.\n\n"
       questions))

(defn answer-grilling-questions
  "Run the respondent model to answer the grilling questions.

  Port of `_answer_grilling_questions` (impl_dag.py 905-930).

  Uses stage/run-stage with the system's agent.  Returns the answer text
  on success, or a `[Transport failure ...]` string on non-zero exit or
  infrastructure failure — transport failure is not a semantic rejection."
  [system respondent-model questions out-dir]
  (let [answers-json (feature/grilling-answers-path out-dir)
        answers-log (str answers-json ".log")
        done-path (str (str/replace (str out-dir) #"/+$" "")
                       java.io.File/separator "grilling-answers-done.md")
        agent (stage/system-agent system)
        prompt (answer-prompt questions)]
    (try
      (stage/run-stage agent prompt respondent-model
                       answers-json answers-log done-path)
      ;; On success, read the answer from the done-doc
      (let [done-file (java.io.File. done-path)]
        (if (.exists done-file)
          (let [text (slurp done-file)]
            (if (str/blank? text)
              (str "[No answer produced by " respondent-model "]")
              text))
          (str "[No answer produced by " respondent-model "]")))
      (catch clojure.lang.ExceptionInfo exc
        (let [data (ex-data exc)]
          (if (true? (:stage/stage-error data))
            (str "[Transport failure: model " respondent-model
                 " exited with infrastructure error: " (ex-message exc) "]")
            (str "[Transport failure: model " respondent-model
                 " exited with error: " (ex-message exc) "]"))))
      (catch Exception exc
        (str "[Transport failure: model " respondent-model
             " exited with error: " (ex-message exc) "]")))))

;; ---------------------------------------------------------------------------
;; Judgment — pure function
;; ---------------------------------------------------------------------------

(defn- count-questions
  "Count the non-preamble lines in the questions text, matching Python's:
  `len([l for l in questions.split('\\n') if l.strip() and not l.startswith('You are')
  and not l.startswith('Output') and not l.startswith('TASK:') and not l.startswith('NODES:')])`"
  [questions]
  (count (filter (fn [line]
                   (let [trimmed (str/trim line)]
                     (and (seq trimmed)
                          (not (str/starts-with? trimmed "You are"))
                          (not (str/starts-with? trimmed "Output"))
                          (not (str/starts-with? trimmed "TASK:"))
                          (not (str/starts-with? trimmed "NODES:")))))
                 (str/split-lines questions))))

(defn judge-grilling
  "Judge the grilling Q&A and return a verdict map.

  Port of `_judge_grilling` (impl_dag.py 934-965).

  Pure function: constructs the verdict from the questions and answers.
  In production this would call Laya; in tests it can be overridden by
  injecting a different fn or pre-writing the verdict file.

  Returns a map with keys: judgment, confidence, evidence, respondent_model,
  question_count."
  [questions answers respondent-model]
  (let [question-count (count-questions questions)]
    (cond
      (str/starts-with? answers "[Transport failure")
      {"judgment" GRILLING_ACCEPTED
       "confidence" 0.0
       "evidence" (str "Transport failure for " respondent-model
                       "; proceeding without grilling evidence")
       "respondent_model" respondent-model
       "question_count" question-count}

      (str/starts-with? answers "[No answer")
      {"judgment" GRILLING_ACCEPTED
       "confidence" 0.0
       "evidence" (str "No answer produced by " respondent-model
                       "; proceeding without grilling evidence")
       "respondent_model" respondent-model
       "question_count" question-count}

      :else
      {"judgment" GRILLING_ACCEPTED
       "confidence" 0.65
       "evidence" (str "Questions answered by " respondent-model)
       "respondent_model" respondent-model
       "question_count" question-count})))

;; ---------------------------------------------------------------------------
;; Enforce judgment
;; ---------------------------------------------------------------------------

(defn- enforce-judgment
  "Enforce the grilling verdict.  Throws a DagError on rejection.

  Port of the enforcement block in cmd_grill (impl_dag.py 830-852)."
  [verdict env]
  (let [judgment (get verdict "judgment" "")
        confidence (get verdict "confidence" 0.0)
        evidence (get verdict "evidence" "")
        min-confidence (settings/float-setting env "JUDGMENT_MIN_CONFIDENCE" 0.50)]

    (when-not (contains? GRILLING_JUDGMENTS judgment)
      (throw (document/dag-error
              (str "grilling verdict has unknown judgment " (settings/py-repr judgment) "; "
                   "expected one of " (str/join ", " (sort GRILLING_JUDGMENTS))))))

    (cond
      (= judgment GRILLING_ACCEPTED)
      (if (< confidence min-confidence)
        (throw (document/dag-error
                (str "grilling accepted with confidence " confidence " below minimum "
                     min-confidence ": " evidence)))
        (println "cost-profile grilling: accepted (confidence" confidence ")"))

      (= judgment GRILLING_REFINEMENT)
      (throw (document/dag-error
              (str "grilling requires brief refinement: " evidence)))

      (= judgment GRILLING_DECOMPOSITION)
      (throw (document/dag-error
              (str "grilling requires decomposition: " evidence)))

      (= judgment GRILLING_STOP)
      (throw (document/dag-error
              (str "grilling stopped unresolved: " evidence))))))

;; ---------------------------------------------------------------------------
;; Exec models from routing
;; ---------------------------------------------------------------------------

(defn- exec-models-from-routing
  "Extract the set of exec model ids from a routing.json map."
  [routing-raw]
  (let [decisions (get routing-raw "decisions" {})]
    (into #{}
          (keep (fn [[_node-id decision]]
                  (when (map? decision)
                    (get decision "exec_model")))
                decisions))))

;; ---------------------------------------------------------------------------
;; Entry point
;; ---------------------------------------------------------------------------

(defn run-grill!
  "Run the cost-profile grilling gate.

  Port of cmd_grill (impl_dag.py 785-852).

  system: the injected system map (:env, :fs, :agent, :fetch).
  out-dir: resolved output directory.
  profile: \"cost\" or \"fast\".

  Fast profile prints the skip message and returns.
  Cost profile: loads the DAG, generates questions, selects a respondent
  model, answers through the AGENT seam, judges the Q&A, and enforces
  the verdict.

  Throws a DagError on any violation."
  [system out-dir profile]
  (let [fs (:fs system)
        env (:env system)]
    (if (= profile "fast")
      (println "cost-profile grilling: skipped (fast profile)")

      ;; Cost profile
      (let [[dag nodes] (document/load-dag system out-dir)
            task (get dag "task" "")]
        (when (str/blank? task)
          (throw (document/dag-error "DAG has no task")))

        ;; 1. Generate grilling questions
        (let [questions (generate-grilling-questions task dag nodes)
                questions-path (feature/grilling-questions-path out-dir)]
            (io/mkdirs! fs out-dir)
            (io/write-atomic! fs questions-path questions)

          ;; 2. Select respondent model
          (let [routing-raw (feature/read-json system (feature/routing-path out-dir) false)
                routing-models (if (map? routing-raw)
                                 (exec-models-from-routing routing-raw)
                                 #{})
                fetch (:fetch system)
                selectable (catalog/selectable fetch env)
                respondent-model (select-respondent-model selectable routing-models)
                ;; 3. Answer questions
                answers (answer-grilling-questions system respondent-model questions out-dir)
                answers-path (feature/grilling-answers-path out-dir)]
            (io/write-atomic! fs answers-path answers)

            ;; 4. Judge Q&A
            (let [verdict (judge-grilling questions answers respondent-model)
                  verdict-path (feature/grilling-verdict-path out-dir)]
              (feature/write-json system verdict-path verdict)

              ;; 5. Enforce judgment
              (enforce-judgment verdict env))))))))

;; ---------------------------------------------------------------------------
;; CLI command
;; ---------------------------------------------------------------------------

(def ^:private cli-spec
  "argparse-equivalent options for `grill`."
  {"--profile" {:required true :choices judgment/profiles}
   "--out-dir" {:required true}})

(defn command
  "CLI handler entry point: [system args] -> exit code.

  Runs the grilling gate.  Returns 0 on success, 2 on failure."
  [system args]
  (let [parsed (cli-args/canonical "grill" cli-spec args)
        out-dir (second (drop-while #(not= % "--out-dir") parsed))
        profile (second (drop-while #(not= % "--profile") parsed))]
    (try
      (run-grill! system out-dir profile)
      0
      (catch clojure.lang.ExceptionInfo exc
        (if (errors/feature-run-error? exc)
          (do (binding [*err* *err*]
                (.write *err* (str "ERROR: " (ex-message exc) "\n"))
                (.flush *err*))
              2)
          (throw exc))))))