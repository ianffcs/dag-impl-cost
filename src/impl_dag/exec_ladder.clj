(ns impl-dag.exec-ladder
  "Pure ladder logic for execution-time retry and model escalation.

  A ladder is a sequence of model ids, cheapest first.  On exec-stage failure
  the runner retries up to N attempts on the current model, then escalates to
  the next model in the ladder.  After every ladder model is exhausted the
  node is marked failed.

  The ladder order is: the node's routed `exec_model` first, then
  `cheap_execution_candidates` from routing.json in listed order, deduplicated,
  and with the verification model excluded.  `--escalation-models` overrides
  the candidates entirely when provided (the exec_model is still first).

  Plan stage is NOT part of the ladder and runs only once on the original
  model.  InterruptedException is NOT retried."
  (:require [clojure.string :as str]
            [impl-dag.errors :as errors]
            [impl-dag.model-assignment :as assignment]))

;; ------------------------------------------------------------ public API

(defn ladder-models
  "Build the ordered ladder model list.

  `exec-model` — the node's routed exec_model (always first).
  `cheap-candidates` — routing.json `cheap_execution_candidates` (a seq or nil).
  `verification-model` — the verification model to exclude.
  `escalation-models` — optional override for the candidate list (a seq or nil).

  Returns a vector of model ids in escalation order, cheapest first."
  [exec-model cheap-candidates verification-model escalation-models]
  (let [candidates (or escalation-models cheap-candidates [])
        all (into [exec-model] (remove #(= % exec-model) candidates))
        deduped (vec (distinct all))]
    (assignment/compatible-models {:pins {:verification [verification-model]}
                                   :rules [:verifier-differs-from-execution]}
                                  :execution deduped)))

(defn- parse-int
  "Parse a string to Long; returns nil on failure."
  [s]
  (try (Long/parseLong s) (catch NumberFormatException _ nil)))

(defn parse-retries
  "Parse and validate `--retries-per-model`.  Returns the integer value or
  throws an informative error.  Accepts strings and numbers."
  [v]
  (let [n (cond
            (int? v) v
            (string? v) (parse-int v)
            :else nil)]
    (cond
      (nil? n) (errors/throw-error (str "impl-dag run: error: argument --retries-per-model: invalid int value: '" v "'"))
      (< n 1) (errors/throw-error "impl-dag run: error: argument --retries-per-model: must be at least 1")
      (> n 10) (errors/throw-error "impl-dag run: error: argument --retries-per-model: must be at most 10")
      :else (int n))))

(defn parse-escalation-models
  "Parse `--escalation-models` (comma-separated string) into a seq of model
  ids, cheapest first.  Returns nil when blank."
  [v]
  (when (and (string? v) (not (str/blank? v)))
    (not-empty (into [] (comp (map str/trim) (remove str/blank?)) (str/split v #",")))))

;; ------------------------------------------------------------ ladder state

(defn initial-state
  "Initial ladder state for a node.  `model-count` is the number of models in
  the ladder; `retries-per-model` is the max attempts per model."
  [model-count retries-per-model]
  {:model-index 0
   :tries 0
   :retries-per-model retries-per-model
   :model-count model-count
   :exhausted? false
   :escalated-from nil})

(defn next-step
  "Given the current `state` and whether the attempt `failed?`, return the
  next state.  `failed?` true means the attempt failed (retry or escalate);
  `failed?` false means success (done).

  Returns a state map.  When `:exhausted?` is true, all ladder models have
  been tried and exhausted.  When `:escalated?` is true, the model index has
  advanced (the caller should check the new model)."
  [{:keys [model-index tries retries-per-model model-count escalated-from] :as state} failed?]
  (if (not failed?)
    ;; success — done
    (assoc state :done? true)
    ;; failure
    (let [tries' (inc tries)]
      (if (< tries' retries-per-model)
        ;; retry on same model
        (assoc state :tries tries')
        ;; escalate to next model
        (let [next-index (inc model-index)]
          (if (< next-index model-count)
            {:model-index next-index
             :tries 0
             :retries-per-model retries-per-model
             :model-count model-count
             :exhausted? false
             :escalated? true
             :escalated-from (or escalated-from model-index)}
            ;; exhausted
            (assoc state :tries tries' :exhausted? true :done? true)))))))

(defn current-model
  "The model id at the current ladder position."
  [ladder state]
  (get ladder (:model-index state)))

(defn attempt-number
  "Human-readable attempt number (1-based) for the current state."
  [state]
  (inc (:tries state)))

(defn failure-strategy
  "Decide whether a new model call could address this stage failure."
  [reason]
  (case reason
    (:cancelled :signal :spawn-failed :missing-binary :tool-interrupted) :stop
    (:missing-done-doc :unresolved-done-doc-template :missing-output :malformed-output) :repair
    :retry))

(defn retry-guidance [reason]
  (case reason
    :missing-done-doc "Write the required done document at the specified path before finishing."
    :unresolved-done-doc-template "Replace each remaining template placeholder with observed evidence."
    (:missing-output :malformed-output) "Return the requested structured result as valid JSON."
    :timeout "Inspect existing changes first and finish the smallest outstanding step."
    "Inspect prior changes and correct the failing step without repeating completed work."))
