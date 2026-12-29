(ns impl-dag.questions
  "The code-owned vocabulary of judgment-model questions.

  One module at the decision seam owns every judgment-model question's shape, answer
  parsing, and fail-closed semantics, instead of scattering question maps
  through call sites and prose.  A question is a choice question:
  {\"type\" \"choice\", \"instructions\" ..., \"criteria\" {choice -> description}}.

  Answer parsers validate the returned choice against the question's
  criteria keys and normalize to {\"choice\" c, \"confidence\" p,
  \"rationale\" r}; a missing, empty, or unknown choice raises an ex-info
  naming the question and its choices.  `ask` routes a request through the
  existing decision-backends seam with the questions embedded under
  \"questions\" and parses every declared answer from the response's
  \"answers\" object: an unavailable backend, a response without answers, or
  an out-of-vocabulary choice raises — no silent defaults and no invented
  protocol.

  The parent_completion judgments keep their established completion-check
  wire form via `parent-completion-wire`, so existing adapters and the
  ledger record stay byte-shaped."
  (:require [clojure.string :as str]
            [impl-dag.decision-contract :as contract]
            [impl-dag.decision-backends :as backends]))

;; ---------------------------------------------------------------------------
;; Question constructors
;; ---------------------------------------------------------------------------

(defn node-action
  "The node_action question: the cheapest safe next action for one brief.
  Choices: route-cheap, refine-brief, split-node."
  []
  {"node_action"
   {"type" "choice"
    "instructions" (str "Choose the cheapest safe next action for this exact brief. "
                        "Distinguish unclear wording from excessive scope. Multiple "
                        "independently deliverable outcomes require split-node even when "
                        "the wording is clear.")
    "criteria" {"route-cheap" (str "Exactly one cohesive observable outcome and its focused "
                                   "verification; the brief is clear, self-contained, and "
                                   "executable by a cheap-tier candidate")
                "refine-brief" (str "One cohesive outcome remains appropriate, but missing "
                                    "context, ambiguous behavior, weak acceptance criteria, "
                                    "or unclear boundaries make the wording unsafe to execute")
                "split-node" (str "Two or more independently deliverable outcomes, or one "
                                  "clear outcome that remains too broad for every cheap-tier "
                                  "candidate")}}})

(defn split-review
  "The split_review question: validate one exact parent-to-children
  decomposition.  Choices: accept-split, revise-split, reject-split."
  []
  {"split_review"
   {"type" "choice"
    "instructions" (str "Validate this exact parent-to-children decomposition. Structural "
                        "validation passing is necessary but does not prove semantic coverage "
                        "or useful decomposition.")
    "criteria" {"accept-split" (str "The children jointly cover exactly the parent's outcome "
                                    "and acceptance criteria; each is cohesive, clear, "
                                    "independently verifiable, and plausibly cheap-routable; "
                                    "dependencies and write scopes are correct")
                "revise-split" (str "A correctable gap, overlap, scope change, unclear child "
                                    "brief, missing dependency, write conflict, or excessive "
                                    "fan-out requires another decomposition proposal")
                "reject-split" (str "The parent should remain one refined node, or no "
                                    "coherent split can preserve its outcome and constraints")}}})

(defn brief-readiness
  "The brief_readiness question: is one brief ready to execute, does its
  wording need refinement, or must it be decomposed.  Choices: ready,
  refine, split."
  []
  {"brief_readiness"
   {"type" "choice"
    "instructions" (str "Choose whether this brief is ready to execute as written, needs "
                        "clearer wording, or must be decomposed into smaller outcomes.")
    "criteria" {"ready" (str "The brief names one cohesive observable outcome with clear "
                             "boundaries, context, and verifiable acceptance checks; a "
                             "cheap-tier candidate can execute it as written")
                "refine" (str "One cohesive outcome remains appropriate, but the wording needs "
                              "clearer context, exact behavior, acceptance checks, or "
                              "boundaries before execution")
                "split" (str "The brief covers two or more independently deliverable outcomes, "
                             "or one clear outcome that remains too broad for every cheap-tier "
                             "candidate, and must be decomposed")}}})

(defn child-count
  "The child_count question: how many children should a split produce.
  Choices are integers from `min` to `max` (inclusive) plus \"stop\".
  Default range is 2 to 12.  The passed limits are used directly; no
  hard ceiling is imposed beyond what the caller provides.
  Accepts positional args (min max) or keyword args (:min :max)."
  [& args]
  (let [parsed (cond
                 (map? (first args)) (first args)
                 (and (even? (count args))
                      (every? number? args))
                 {:min (first args) :max (second args)}
                 :else (apply hash-map args))
        {:keys [min max]} parsed
        lo (clojure.core/max 2 (long (or min 2)))
        hi (long (or max 12))
        criteria (into {}
                       (map (fn [n] [(clojure.core/str n)
                                     (clojure.core/str "Produce exactly " n " children")]))
                       (range lo (inc hi)))]
    {"child_count"
     {"type" "choice"
      "instructions" (clojure.core/str "Choose exactly how many children this node should be split into. "
                          "Pick the smallest count that can cleanly separate every independently "
                          "deliverable outcome. \"stop\" means this node should not be split.")
      "criteria" (assoc criteria "stop"
                        "This node should not be split; keep it as one refined node")}}))

(defn retry-budget
  "The retry_budget question: how many retries should a node get before
  escalating to the next tier.  Choices: 3, 4, 5."
  []
  {"retry_budget"
   {"type" "choice"
    "instructions" (str "Choose the retry budget for this node: how many rephrase or split "
                        "attempts before escalating to a more capable model.  Pick the smallest "
                        "number that gives the current model a fair chance to resolve the node.")
    "criteria" {"3" "Three retries — standard budget for a well-scoped node"
                "4" "Four retries — extra room for a moderately complex node"
                "5" "Five retries — generous budget for a complex or ambiguous node"}}})

(defn parent-completion
  "The parent_completion judgments asked once a split's terminal child
  succeeds: is the parent behavior implemented, is it covered by
  behavior-driven tests, and which obligation (if any) is missing.
  `obligation-list` (strings) extends the missing_obligation criteria with
  \"none\"; with no obligations only the two yes/no judgments are declared."
  [obligation-list]
  (let [obligations (vec (or obligation-list []))]
    (cond-> {"implemented" {"type" "choice"
                            "instructions" "Is the parent brief's behavior fully implemented?"
                            "criteria" {"yes" "The parent brief's behavior is fully implemented"
                                        "no" "The parent brief's behavior is not fully implemented"}}
             "bdd_tests" {"type" "choice"
                          "instructions" (str "Are the behaviors covered by behavior-driven tests (given/when/then style "
                                              "assertions on observable behavior, not vacuous or implementation-only)?")
                          "criteria" {"yes" "The behaviors are covered by behavior-driven tests"
                                      "no" "The behaviors are not covered by behavior-driven tests"}}}
      (seq obligations)
      (assoc "missing_obligation"
             {"type" "choice"
              "instructions" "Which obligation of the parent brief is missing, if any?"
              "criteria" (into (into {} (map (fn [obligation]
                                               [obligation (str "The obligation '" obligation "' is missing")]))
                                obligations)
                               {"none" "No obligation of the parent brief is missing"})}))))

(defn parent-completion-wire
  "The completion-check request form of the parent_completion judgments: a
  list of {\"id\" ..., \"choices\" ..., \"question\" ...} maps, the shape
  completion-check adapters already receive and the ledger records.
  `choices` keep the historical order (declared obligations, then \"none\")."
  [obligation-list]
  (let [obligations (vec (or obligation-list []))
        judgments (parent-completion obligations)]
    (cond-> (mapv (fn [id]
                    {"id" id
                     "choices" (vec (keys (get-in judgments [id "criteria"])))
                     "question" (get-in judgments [id "instructions"])})
                  ["implemented" "bdd_tests"])
      (seq obligations)
      (conj {"id" "missing_obligation"
             "choices" (conj obligations "none")
             "question" (get-in judgments ["missing_obligation" "instructions"])}))))

;; ---------------------------------------------------------------------------
;; Answer parsing
;; ---------------------------------------------------------------------------

(defn parse-answer
  "Parse `raw`, the backend's answer to `question` (a choice question map),
  into the normalized decision {\"choice\" c, \"confidence\" p, \"rationale\" r}.

  A string answer is the bare choice.  A map answer may carry \"choice\" (or
  \"answer\"), \"confidence\" (or \"probability\"), and \"rationale\" (or
  \"evidence\", or a \"reasons\" list joined by \"; \").  The choice must be
  one of the question's criteria keys; anything else — a missing, empty, or
  unknown choice — raises an ex-info naming the question and its choices."
  [question-id question raw]
  (let [criteria (get question "criteria")
        choice (cond (string? raw) raw
                     (map? raw) (or (get raw "choice") (get raw "answer"))
                     :else nil)
        confidence (when (map? raw) (or (get raw "confidence") (get raw "probability")))
        rationale (when (map? raw)
                    (or (get raw "rationale")
                        (get raw "evidence")
                        (when-let [reasons (seq (filter string? (or (get raw "reasons") [])))]
                          (str/join "; " reasons))))
        choices (keys criteria)]
    (if (contains? criteria choice)
      (let [probs (when (map? raw) (get raw "probabilities"))]
        (cond-> {"choice" choice "confidence" confidence "rationale" rationale}
          ;; keep the backend's distribution (e.g. Laya) so act-policy
          ;; callers can fall back to the most probable legal choice
          (and (map? probs) (seq probs)) (assoc "probabilities" probs)))
      (throw (ex-info (str "malformed answer for '" question-id "': expected one of "
                           (str/join ", " (sort (map str choices)))
                           ", got " (pr-str choice))
                      {:impl-dag.questions/error ::malformed-answer
                       :question question-id
                       :choices (vec choices)
                       :answer raw})))))

(defn parse-child-count
  "Parse an answer to the child_count question; see `parse-answer`."
  [raw]
  (parse-answer "child_count" (get (child-count) "child_count") raw))

(defn parse-node-action
  "Parse an answer to the node_action question; see `parse-answer`."
  [raw]
  (parse-answer "node_action" (get (node-action) "node_action") raw))

(defn parse-split-review
  "Parse an answer to the split_review question; see `parse-answer`."
  [raw]
  (parse-answer "split_review" (get (split-review) "split_review") raw))

(defn parse-brief-readiness
  "Parse an answer to the brief_readiness question; see `parse-answer`."
  [raw]
  (parse-answer "brief_readiness" (get (brief-readiness) "brief_readiness") raw))

(defn parse-retry-budget
  "Parse an answer to the retry_budget question; see `parse-answer`."
  [raw]
  (parse-answer "retry_budget" (get (retry-budget) "retry_budget") raw))

(defn parse-parent-completion
  "Parse a completion-check `response` (a map with an \"answers\" object)
  into {sub-question-id normalized-decision} for every judgment declared by
  `parent-completion`.  Every answer must parse: a response without an
  answers object, a malformed answer, or a choice outside the declared
  criteria raises."
  [obligation-list response]
  (let [declared (parent-completion obligation-list)
        answers (get response "answers")]
    (into {} (map (fn [[id question]]
                    [id (parse-answer id question (get answers id))]))
          declared)))

;; ---------------------------------------------------------------------------
;; Fail-closed ask through the existing decision-backend seam
;; ---------------------------------------------------------------------------

(defn ask
  "Ask `questions-map` through the decision-backend seam and return
  {question-id normalized-decision}.

  The questions ride the request under \"questions\"; the response must carry
  an \"answers\" object mapping each question id to its answer.  Fails
  closed: an unavailable backend raises the decision-backends unavailable
  error, a response without an answers object raises, and any malformed or
  out-of-vocabulary answer raises — a decision is never fabricated.

  The 5-arity form also sends `optional-map` questions in the same request
  and parses them leniently: a missing or malformed optional answer is left
  out of the result instead of raising, so callers apply their own fallback."
  ([system questions-map request]
   (ask system (backends/configured-backend (:env system)) questions-map request))
  ([system backend questions-map request]
   (ask system backend questions-map {} request))
  ([system backend questions-map optional-map request]
   (let [response (backends/recommend system backend
                                      (assoc request "questions" (merge optional-map questions-map)))
         answers (get response "answers")]
     (when-not (map? answers)
       (throw (ex-info (str "decision response from '" (name backend) "' has no \"answers\" object")
                       {:impl-dag.questions/error ::malformed-response
                        :backend backend
                        :response response})))
     (merge
      (into {} (keep (fn [[id question]]
                       (when-let [decision (try (parse-answer id question (get answers id))
                                                (catch clojure.lang.ExceptionInfo _ nil))]
                         [id decision])))
            optional-map)
      (into {} (map (fn [[id question]]
                      [id (parse-answer id question (get answers id))]))
            questions-map)))))

(defn decide
  "Wrap choice answers without granting authority or treating confidence as calibrated."
  [system request]
  (let [result (backends/decide system request)
        questions (get-in request ["context" "questions"])
        answers (get-in result ["action" "answers"])]
    (if (not= "ok" (get result "status")) result
        (try
          (when-not (and (map? questions) (seq questions) (map? answers))
            (throw (ex-info "Missing choices" {})))
          (assoc result "action"
                 (into {} (map (fn [[id q]]
                                 [id (get (parse-answer id q (get answers id)) "choice")]))
                       questions))
          (catch clojure.lang.ExceptionInfo _
            (contract/result request (get result "provider") (get result "model_id")
                             "invalid" (get result "latency_ms") nil))))))
