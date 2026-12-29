(ns impl-dag.retry-budget-adapter
  "Pure, versioned boundary around the breaking gate's retry_budget choice.

  The gate already lets a model pick 3, 4 or 5 retries per ladder tier.  This
  namespace adds no authority to that: it builds a redacted request, validates
  the answer strictly, falls back to 3 on any doubt, and returns a record that
  replays offline.  It calls nothing and reads only its arguments.

  Every value that reaches a record comes from a closed set, is a number, or is
  a SHA-256 digest, so no text from a node, brief or response can get in."
  (:require [impl-dag.decision-contract :as contract]))

(def version "retry_budget/v1")

(def fallback-choice
  "Retries per tier when no usable answer exists."
  3)

(def record-key
  "Where a brief_decisions ledger entry carries its record."
  "retry_budget_decision")

(def ^:private live-answers
  "The live question's choices as v1 values.  The live answer has no reason
  code; each choice's own criterion in `impl-dag.questions/retry-budget` is it."
  {"3" [3 "well-scoped"]
   "4" [4 "moderately-complex"]
   "5" [5 "complex-or-ambiguous"]})

(def ^:private choices (into #{} (map first) (vals live-answers)))
(def ^:private reason-codes (into #{} (map second) (vals live-answers)))
(def ^:private response-keys #{"version" "choice" "reason_code" "confidence"})

(def fallback-reasons
  "missing-response also covers a live answer that `questions/ask` dropped as
  malformed, because the gate cannot tell the two apart."
  #{"missing-response" "call-failed" "call-timed-out" "malformed-response"
    "unsupported-version" "choice-out-of-set" "unknown-reason-code"
    "confidence-out-of-range" "low-confidence"})

(def ^:private statuses #{"done" "failed" "cancelled" "interrupted" "running"})

(def ^:private failure-classes
  #{"none" "infrastructure" "stage" "gate-failed" "completion-check"
    "completion-unavailable" "undeclared-write" "concurrent-write"
    "scope-violation" "attempts-exhausted" "test-command-unrunnable"
    "dispatcher-crashed" "dispatcher-spawn-failed" "dispatcher-timeout"
    "envelope-failed" "uncertain-completion"})

(defn low-confidence?
  "The gate's one confidence rule: true unless `confidence` is a number at or
  above `threshold`."
  [threshold confidence]
  (not (and (number? confidence)
            (not (instance? Boolean confidence))
            (>= (double confidence) (double threshold)))))

(defn- share? [value]
  (and (number? value) (Double/isFinite (double value)) (<= 0.0 (double value) 1.0)))

(defn- canonical
  "Order-independent text of any data, including values JSON cannot hold."
  [value]
  (cond
    (map? value) (str "{" (apply str (sort (map (fn [[k v]] (str (canonical k) " " (canonical v) ","))
                                                value))) "}")
    (sequential? value) (str "[" (apply str (map #(str (canonical %) ",") value)) "]")
    :else (binding [*print-length* nil *print-level* nil] (pr-str value))))

(defn- content-digest [value]
  (contract/digest {"content" (canonical value)}))

;; ---------------------------------------------------------------------------
;; request
;; ---------------------------------------------------------------------------

(defn- revision-token [revision]
  (cond
    (nil? revision) nil
    (and (string? revision) (re-matches #"(sha256:)?[0-9a-f]{64}" revision)) revision
    :else (content-digest revision)))

(defn- failure-class [value]
  (cond (nil? value) "none"
        (contains? failure-classes value) value
        :else "unknown"))

(defn- redacted-outcome [outcome]
  (let [status (get outcome "status")]
    {"status" (if (contains? statuses status) status "unknown")
     "failure_class" (failure-class (get outcome "failure_class"))}))

(defn- redacted-coverage [coverage]
  (when (map? coverage)
    (let [share (get coverage "failed_cost_coverage")]
      (into {"failed_cost_coverage" (when (share? share) (double share))}
            (map (fn [k] (let [n (get coverage k)] [k (when (nat-int? n) n)])))
            ["outcome_count" "priced_count" "failed_count"]))))

(defn build-request
  "The retry_budget/v1 request for `facts`, a map with \"revision\",
  \"failure_class\" (nil when nothing failed), \"remaining_attempts\",
  \"outcomes\" (oldest first; the last two are kept, as status and failure
  class only) and \"evidence_coverage\" (optional, a stored quote's).  Anything
  outside the closed vocabularies becomes \"unknown\", nil or a digest.
  Rebuilding a built request returns it unchanged.  Throws when the remaining
  attempts are not a non-negative integer."
  [facts]
  (let [remaining (get facts "remaining_attempts")
        outcomes (get facts "outcomes")]
    (when-not (nat-int? remaining)
      (throw (ex-info "retry budget request needs remaining attempts >= 0"
                      {:kind :invalid-retry-budget-request})))
    {"version" version
     "revision" (revision-token (get facts "revision"))
     "failure_class" (failure-class (get facts "failure_class"))
     "remaining_attempts" remaining
     "outcomes" (mapv redacted-outcome (when (sequential? outcomes) (take-last 2 outcomes)))
     "evidence_coverage" (redacted-coverage (get facts "evidence_coverage"))}))

;; ---------------------------------------------------------------------------
;; response
;; ---------------------------------------------------------------------------

(defn live-answer->response
  "The parsed answer to the live retry_budget question as a v1 response, or nil
  when there is none.  The version and reason code are supplied here and the
  rationale is dropped; choice and confidence are the model's."
  [answer]
  (when answer
    (let [choice (get answer "choice")
          [value reason] (get live-answers choice [choice nil])]
      {"version" version "choice" value "reason_code" reason
       "confidence" (get answer "confidence")})))

(defn- invalid-reason [response]
  (cond
    (nil? response) "missing-response"
    (not (map? response)) "malformed-response"
    (not= version (get response "version")) "unsupported-version"
    (not= response-keys (set (keys response))) "malformed-response"
    (not (contains? choices (get response "choice"))) "choice-out-of-set"
    (not (contains? reason-codes (get response "reason_code"))) "unknown-reason-code"
    (not (share? (get response "confidence"))) "confidence-out-of-range"))

(defn adapt
  "Settle one tier's retry budget.  Input:
    :request               from `build-request`
    :response              a v1 response, or nil
    :rejection             fallback reason already known, when the call failed
    :fixed                 the fixed :retries-per-tier, or nil
    :confidence-threshold  the gate's :low-confidence-threshold

  A fixed setting wins outright, and the response is then not looked at.
  Otherwise the choice is the validated answer, or 3 for the reason in
  :fallback-reason, and never exceeds the request's remaining attempts.
  Returns {:choice :source :fallback-reason :record}; :source is \"fixed\",
  \"model\" or \"fallback\"."
  [{:keys [request response rejection fixed confidence-threshold]}]
  (let [invalid (when-not fixed
                  (if rejection
                    (get fallback-reasons rejection "malformed-response")
                    (invalid-reason response)))
        valid (when-not (or fixed invalid)
                (-> response (update "choice" long) (update "confidence" double)))
        reason (or invalid
                   (when (and valid (low-confidence? confidence-threshold (get valid "confidence")))
                     "low-confidence"))
        source (cond fixed "fixed" reason "fallback" :else "model")
        choice (if fixed
                 (long fixed)
                 (min (get request "remaining_attempts")
                      (if reason fallback-choice (get valid "choice"))))]
    {:choice choice
     :source source
     :fallback-reason reason
     :record {"version" version
              "request" request
              "request_digest" (contract/digest request)
              "policy" {"fixed_retries" fixed "confidence_threshold" confidence-threshold}
              "response" valid
              "response_digest" (when (and invalid (some? response)) (content-digest response))
              "choice" choice
              "source" source
              "fallback_used" (= "fallback" source)
              "fallback_reason" reason}}))

;; ---------------------------------------------------------------------------
;; offline replay
;; ---------------------------------------------------------------------------

(defn- recompute
  "The record `case` settles to now, or nil when it is too damaged to replay."
  [{:strs [response] record record-key :as recorded-case}]
  (let [{:strs [request policy fallback_reason] stored "response"} record
        {:strs [fixed_retries confidence_threshold]} policy
        given? (contains? recorded-case "response")]
    (when (and (map? request)
               (nat-int? (get request "remaining_attempts"))
               (share? confidence_threshold)
               (or (nil? fixed_retries) (pos-int? fixed_retries)))
      (:record (adapt {:request (build-request request)
                       :response (if given? response stored)
                       ;; Rejected content was never stored, only why.
                       :rejection (when-not (or given? stored) fallback_reason)
                       :fixed fixed_retries
                       :confidence-threshold confidence_threshold})))))

(defn- replay-case [recorded-case]
  (let [record (get recorded-case record-key)
        now (recompute recorded-case)
        compared (cond-> ["version" "request" "request_digest" "response" "choice" "source"
                          "fallback_used" "fallback_reason"]
                   (contains? recorded-case "response") (conj "response_digest"))]
    {:node (get recorded-case "node")
     :recorded (get record "choice")
     :recomputed (get now "choice")
     :fallback-reason (get now "fallback_reason")
     :differences (if now
                    (filterv #(not= (get record %) (get now %)) compared)
                    ["unreplayable"])}))

(defn replay
  "Recompute recorded choices without a model.  `cases` are brief_decisions
  ledger entries; entries without a record are skipped, so a whole ledger can be
  passed.  A case may also carry the original v1 \"response\", which is then
  validated again and checked against the stored digest; otherwise a rejected
  response replays from its stored reason.

  Returns {:cases [{:node :recorded :recomputed :fallback-reason :differences}]
  :total :fallbacks :reasons {reason count} :differing}.  :differences names the
  record fields that no longer agree, or is [\"unreplayable\"]."
  [cases]
  (let [results (into [] (comp (filter #(contains? % record-key)) (map replay-case)) cases)
        reasons (keep :fallback-reason results)]
    {:cases results
     :total (count results)
     :fallbacks (count reasons)
     :reasons (into (sorted-map) (frequencies reasons))
     :differing (count (filter (comp seq :differences) results))}))
