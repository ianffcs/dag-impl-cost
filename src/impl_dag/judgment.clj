(ns impl-dag.judgment
  "OBS-12: pure port of the Python oracle's `laya_contract.py` — the
  vocabulary and document validators shared with the judgment model.

  The nine const tables are ported tuple-for-tuple.  `NodeDecision` and
  `Routing` read a routing document leniently behind accessors; `parse-routing`
  validates one and returns a `Routing`; `validate-routing` returns the model
  ids the router must know.  `parse-verdict` checks a verdict document.
  `validate-classification` checks a ledger classification.

  `ContractError` is a `FeatureRunError`; `VerdictError` and `RoutingShapeError`
  derive from it.  Python's error text is preserved verbatim."
  (:require [clojure.data.json :as json]
            [clojure.set]
            [clojure.string :as str]
            [impl-dag.contract-versions :as versions]
            [impl-dag.errors :as errors]))

;; ---------------------------------------------------------------------------
;; Const tables (oracle: laya_contract.py:7-18)
;; ---------------------------------------------------------------------------

(def profiles ["cost" "fast"])

(def strategies
  {"single-node" "Use exactly one implementation node unless a real prerequisite requires another."
   "vertical" "Split into small end-to-end behavior slices; avoid separate test-only and code-only phases."
   "risk-first" "Resolve material unknowns with small read-only investigation nodes before dependent implementation nodes."})

(def time-buckets [5 15 30 60])

(def dispatch-modes ["parallel" "serial"])

(def cost-estimate-statuses ["estimated" "unavailable"])

(def domains ["api" "ui" "fullstack" "refactor" "infra" "docs" "data" "other"])

(def sizes ["xs" "s" "m" "l" "xl"])

(def levels ["low" "medium" "high"])

(def bet-outcomes ["good" "wrong"])

;; ---------------------------------------------------------------------------
;; Error types
;; ---------------------------------------------------------------------------

(defn contract-error
  "A ContractError: a judgment-model document breaks the contract."
  [message]
  (errors/feature-run-error message {:impl-dag.judgment/error ::contract-error}))

(defn verdict-error
  "A VerdictError: a verification verdict document breaks the contract."
  [message]
  (errors/feature-run-error message {:impl-dag.judgment/error ::verdict-error}))

(defn routing-shape-error
  "A RoutingShapeError: the routing document lacks its top-level shape."
  [message]
  (errors/feature-run-error message {:impl-dag.judgment/error ::routing-shape-error}))

;; ---------------------------------------------------------------------------
;; NodeDecision
;; ---------------------------------------------------------------------------

(defn node-decision
  "Wrap a raw node decision map.  Absent fields answer nil/false."
  [raw]
  (or raw {}))

(defn needs-plan
  "The node's `needs_plan` (required; nil when absent)."
  [decision]
  (get decision "needs_plan"))

(defn plan-model
  "The node's `plan_model`, or nil."
  [decision]
  (get decision "plan_model"))

(defn exec-model
  "The node's `exec_model` (required; nil when absent)."
  [decision]
  (get decision "exec_model"))

(defn time-estimate
  "The node's time estimate for `profile`, or nil."
  [decision profile]
  (get-in decision ["time_estimates" profile]))

(defn cost-estimate
  "The node's `cost_estimate` map, or nil when absent."
  [decision]
  (get decision "cost_estimate"))

(defn cost-status
  "The node's `cost_estimate.status`, or nil when absent."
  [decision]
  (get-in decision ["cost_estimate" "status"]))

(defn estimated-usd
  "The node's `cost_estimate.usd`, or nil when unavailable or absent."
  [decision]
  (get-in decision ["cost_estimate" "usd"]))

;; ---------------------------------------------------------------------------
;; Dispatch tunables (reviewed per-node routing decisions)
;;
;; A reviewed decision may carry optional `effort`, `temperature`,
;; `max_tokens`, `timeout_seconds`, and `max_attempts`.  They are part of the routing
;; document, so the reviewed digest binds them like every other decision
;; field.  `validate-tunables` enforces the vocabulary before any
;; execution; absent tunables are the common case and always validate.
;; ---------------------------------------------------------------------------

(def effort-levels
  "The headless CLI effort vocabulary accepted on a reviewed decision."
  #{"low" "medium" "high" "xhigh" "max"})

(def tunable-keys
  "The reviewed per-node dispatch tunable fields, in canonical order."
  ["effort" "temperature" "max_tokens" "timeout_seconds" "max_attempts"])

(def max-attempts-limit
  "Upper bound for a node's `max_attempts` (attempts are model calls)."
  10)

(defn effort
  "The node's `effort`, or nil."
  [decision]
  (get decision "effort"))

(defn temperature
  "The node's `temperature`, or nil."
  [decision]
  (get decision "temperature"))

(defn max-tokens
  "The node's `max_tokens`, or nil."
  [decision]
  (get decision "max_tokens"))

(defn timeout-seconds
  "The node's `timeout_seconds`, or nil."
  [decision]
  (get decision "timeout_seconds"))

(defn max-attempts
  "The node's `max_attempts` (HTTP-lane implement/test retries), or nil."
  [decision]
  (get decision "max_attempts"))

(defn valid-max-attempts?
  "True for an integer in [1, `max-attempts-limit`] (not a boolean)."
  [x]
  (and (integer? x) (not (instance? Boolean x)) (<= 1 x max-attempts-limit)))

(defn valid-probability?
  "True iff `m` is a map with a numeric \"value\" in [0,1] and a non-blank
  string \"basis\".  Used by the breaking gate's threshold assessment and by
  review's valid-evaluation! for probability_success and similar fields."
  [m]
  (and (map? m)
       (let [v (get m "value")]
         (and (number? v) (not (instance? Boolean v))
              (<= 0.0 (double v) 1.0)))
       (let [b (str (get m "basis"))]
         (and (string? b) (not (str/blank? b))))))

(defn- finite-number?
  [x]
  (and (number? x) (Double/isFinite (double x))))

(defn validate-tunables
  "Validate the optional dispatch tunables on `decision`.  `effort` must be
  one of low|medium|high|xhigh|max, `temperature` a finite number in [0, 2],
  `max_tokens` a positive integer, `timeout_seconds` an integer >= 90,
  `max_attempts` an integer in [1, 10].
  Throws a ContractError naming the node and the field.  Returns the map of
  present tunables, or nil when the decision carries none."
  [node-id decision]
  (let [problems (cond-> []
                   (and (some? (effort decision))
                        (not (contains? effort-levels (effort decision))))
                   (conj (str "effort must be one of " (str/join " or " (sort effort-levels))
                              " (got " (pr-str (effort decision)) ")"))

                   (and (some? (temperature decision))
                        (not (and (finite-number? (temperature decision))
                                  (<= 0 (double (temperature decision)) 2))))
                   (conj (str "temperature must be a finite number in [0, 2]"
                              " (got " (pr-str (temperature decision)) ")"))

                   (and (some? (max-tokens decision))
                        (not (and (integer? (max-tokens decision))
                                  (not (instance? Boolean (max-tokens decision)))
                                  (pos? (max-tokens decision)))))
                   (conj (str "max_tokens must be a positive integer"
                              " (got " (pr-str (max-tokens decision)) ")"))

                   (and (some? (timeout-seconds decision))
                        (not (and (integer? (timeout-seconds decision))
                                  (not (instance? Boolean (timeout-seconds decision)))
                                  (<= 90 (timeout-seconds decision)))))
                   (conj (str "timeout_seconds must be an integer >= 90"
                              " (got " (pr-str (timeout-seconds decision)) ")"))

                   (and (some? (max-attempts decision))
                        (not (valid-max-attempts? (max-attempts decision))))
                   (conj (str "max_attempts must be an integer in [1, " max-attempts-limit "]"
                              " (got " (pr-str (max-attempts decision)) ")")))]
    (when (seq problems)
      (throw (contract-error (str "node " node-id " has invalid tunables: "
                                  (str/join "; " problems)))))
    (not-empty (select-keys decision tunable-keys))))

;; ---------------------------------------------------------------------------
;; Routing
;; ---------------------------------------------------------------------------

(defn routing
  "Build a Routing from a raw document and the model ids it needs."
  ([raw] (routing raw []))
  ([raw models]
   {:raw raw :models (vec models)}))

(defn dispatch-mode [r]
  (get (:raw r) "dispatch_mode"))

(defn dispatch-decision [r]
  (get (:raw r) "dispatch_decision" ""))

(defn verification-model [r]
  (get (:raw r) "verification_model"))

(defn profile [r]
  (get (:raw r) "profile" "cost"))

(defn decision
  "The routing decision for `node-id`.  A validated routing has every node; an
  unvalidated one answers an empty decision."
  [r node-id]
  (node-decision (get-in (:raw r) ["decisions" node-id])))

;; ---------------------------------------------------------------------------
;; Verdict
;; ---------------------------------------------------------------------------

(defn verdict-remarks
  "The optional `remarks` of a verdict document as strings; [] when absent."
  [document]
  (let [remarks (get document "remarks")]
    (into [] (comp (map #(if (string? %) % (json/write-str %)))
                   (remove str/blank?))
          (cond (nil? remarks) [] (sequential? remarks) remarks :else [remarks]))))

(defn parse-verdict
  "Check a verdict document without IO; return
  {:implemented .. :evidence .. :issues .. :remarks .. :raw ..} or throw a
  VerdictError.

  `implemented` must be a boolean, `evidence` a non-empty string, `issues` a
  list (default empty).  Whether `implemented` is true is the caller's decision;
  a false verdict still parses.  The optional `remarks` (notes that are not
  defects of the change) never reject a verdict: see `verdict-remarks`."
  [document]
  (when-not (map? document)
    (throw (verdict-error "verdict must be a JSON object")))
  (let [implemented (get document "implemented")]
    (when-not (instance? Boolean implemented)
      (throw (verdict-error "verdict must carry an implemented boolean")))
    (let [evidence (get document "evidence" "")
          issues (get document "issues" [])]
      (when-not (and (string? evidence) (not (str/blank? evidence)) (sequential? issues))
        (throw (verdict-error "verdict must provide non-empty evidence and an issues list")))
      {:implemented implemented
       :evidence evidence
       :issues issues
       :remarks (verdict-remarks document)
       :raw document})))

(def check-kinds #{"positive" "negative"})

(defn parse-verdict-checks
  "OBS-14 wave 3 (deliberate divergence from the Python verdict, which has no
  `checks`): native positive/negative check evidence.  Returns the normalized
  checks vector `[{\"kind\" \"command\" \"exit_code\" \"observed\"} ..]` or throws a
  VerdictError.  `checks` must be a list of objects with kind positive|negative,
  a non-blank string command, an integer exit_code 0..255 (not a boolean;
  range-checked before narrowing) and a non-blank observed string, with at
  least one positive and one negative check.  A positive check must exit 0, a
  negative check (a command expected to fail) must exit nonzero, and the
  whitespace-normalized command sets of the two kinds must be disjoint.  The
  evidence is self-reported by the verifier; nothing re-executes it.  Called only for
  implemented=true verdicts; implemented=false verdicts need no checks."
  [document]
  (let [checks (get document "checks")]
    (when-not (and (sequential? checks) (seq checks))
      (throw (verdict-error "verdict must carry a non-empty checks list of positive and negative checks")))
    (let [normalized
          (vec
           (map-indexed
            (fn [i c]
              (let [where (str "checks[" i "]")
                    {:strs [kind command exit_code observed]} (when (map? c) c)]
                (when-not (map? c)
                  (throw (verdict-error (str where " must be an object"))))
                (when-not (contains? check-kinds kind)
                  (throw (verdict-error (str where " kind must be positive or negative"))))
                (when-not (and (string? command) (not (str/blank? command)))
                  (throw (verdict-error (str where " must have a non-blank command"))))
                (when-not (and (integer? exit_code) (not (instance? Boolean exit_code)))
                  (throw (verdict-error (str where " must have an integer exit_code from 0 to 255"))))
                ;; range-check BEFORE narrowing: a BigInt would make `long` throw
                (when-not (and (<= 0 exit_code) (<= exit_code 255))
                  (throw (verdict-error (str where " exit_code must be an integer from 0 to 255"))))
                (when-not (and (string? observed) (not (str/blank? observed)))
                  (throw (verdict-error (str where " must have a non-blank observed string"))))
                (let [code (long exit_code)]
                  (when (and (= "positive" kind) (not (zero? code)))
                    (throw (verdict-error (str where " positive check must exit 0 (got " code ")"))))
                  (when (and (= "negative" kind) (zero? code))
                    (throw (verdict-error (str where " negative check must exit nonzero (a negative check is expected to fail)"))))
                  {"kind" kind "command" command "exit_code" code "observed" observed})))
            checks))
          norm-cmd (fn [kind]
                     (into #{} (comp (filter #(= kind (get % "kind")))
                                     (map #(str/join " " (str/split (str/trim (get % "command")) #"\s+"))))
                           normalized))]
      (when (seq (clojure.set/intersection (norm-cmd "positive") (norm-cmd "negative")))
        (throw (verdict-error "a command may not appear as both a positive and a negative check")))
      (doseq [k check-kinds]
        (when-not (some #(= k (get % "kind")) normalized)
          (throw (verdict-error (str "checks must include at least one " k " check")))))
      normalized)))

;; ---------------------------------------------------------------------------
;; Routing validation
;; ---------------------------------------------------------------------------

(defn- python-join
  "Python's `', '.join(...)` over a collection of strings."
  [xs]
  (str/join ", " xs))

(defn- python-slash-join
  "Python's `'/'.join(...)` over a collection of strings."
  [xs]
  (str/join "/" xs))

(defn- python-or-join
  "Python's `' or '.join(...)` over a collection of strings."
  [xs]
  (str/join " or " xs))

(defn- distinct-models
  "Python's `list(dict.fromkeys(models))`: preserve first-seen order, drop
  duplicates.  The oracle returns model ids as a plain list, so a repeated
  execution model appears once."
  [models]
  (vec (distinct models)))

(defn- python-truthy?
  "Python truthiness for the values the contract observes: nil, false, 0, \"\",
  and empty collections are falsy; everything else is truthy.  Used where the
  oracle writes `x or y`."
  [x]
  (cond
    (nil? x) false
    (boolean? x) x
    (number? x) (not (zero? x))
    (string? x) (not (empty? x))
    (coll? x) (not (empty? x))
    :else true))

(defn validate-routing
  "Check a routing document without IO; return the model ids the router must
  know.  Throws a RoutingShapeError for a missing top-level shape or a
  ContractError for any other violation."
  [document node-ids]
  (versions/check! :routing document)
  (let [decisions (try
                    (let [d (get document "decisions")
                          mode (get document "dispatch_mode")]
                      (when-not (contains? document "decisions")
                        (throw (ex-info "'decisions'" {})))
                      (when-not (contains? document "dispatch_mode")
                        (throw (ex-info "'dispatch_mode'" {})))
                      (when-not (contains? document "verification_model")
                        (throw (ex-info "'verification_model'" {})))
                      (when-not (contains? (set dispatch-modes) mode)
                        (throw (ex-info "" {})))
                      (when-not (map? d)
                        (throw (ex-info "" {})))
                      d)
                    (catch clojure.lang.ExceptionInfo exc
                      (throw (routing-shape-error (ex-message exc)))))]
    (let [missing (sort (distinct (remove #(contains? decisions %) node-ids)))]
      (when (seq missing)
        (throw (contract-error (str "routing missing nodes: " (python-join missing))))))
    (let [verifier (get document "verification_model")
          execution-models (atom #{})
          models (atom [verifier])]
      (doseq [node-id node-ids]
        (let [decision (get decisions node-id)]
          (when-not (and (instance? Boolean (get decision "needs_plan"))
                         (python-truthy? (get decision "exec_model")))
            (throw (contract-error (str "node " node-id " needs boolean needs_plan and exec_model"))))
          (let [estimates (get decision "time_estimates" {})]
            (when (some (fn [p]
                          (let [v (get estimates p)]
                            (or (not (integer? v)) (not (contains? (set time-buckets) v)))))
                        profiles)
              (throw (contract-error
                      (str "node " node-id " needs cost and fast estimates in "
                           (python-slash-join (map str time-buckets)) " minute buckets")))))
          (let [cost-estimate (get decision "cost_estimate" {})
                cost-status (get cost-estimate "status")
                estimated-usd (get cost-estimate "usd")]
            (when-not (contains? (set cost-estimate-statuses) cost-status)
              (throw (contract-error
                      (str "node " node-id " needs cost_estimate status "
                           (python-or-join cost-estimate-statuses)))))
            (if (= cost-status "estimated")
              (do
                (when-not (and (number? estimated-usd) (not (neg? estimated-usd)))
                  (throw (contract-error
                          (str "node " node-id " needs a non-negative numeric cost_estimate.usd"))))
                (when-not (or (python-truthy? (get cost-estimate "basis"))
                              (python-truthy? (get document "cost_estimate_basis")))
                  (throw (contract-error (str "node " node-id " needs a cost-estimate basis")))))
              (when (or (some? estimated-usd) (not (python-truthy? (get cost-estimate "reason"))))
                (throw (contract-error
                        (str "node " node-id " unavailable cost estimate needs null usd and a reason"))))))
          (validate-tunables node-id decision)
          (swap! execution-models conj (get decision "exec_model"))
          (swap! models conj (get decision "exec_model"))
          (when (get decision "needs_plan")
            (when-not (python-truthy? (get decision "plan_model"))
              (throw (contract-error (str "node " node-id " needs plan_model"))))
            (swap! models conj (get decision "plan_model")))))
      (when (contains? @execution-models verifier)
        (throw (contract-error "verification_model must differ from every execution model")))
      (distinct-models @models))))

(defn parse-routing
  "Check a routing document without IO; return it as a Routing."
  [document node-ids]
  (routing document (validate-routing document node-ids)))

;; ---------------------------------------------------------------------------
;; Classification validation
;; ---------------------------------------------------------------------------

(defn validate-classification
  "Validate a ledger classification.  When `completed` is true, also require
  `feature_weight` and `model_bets`.  Returns `value`."
  [value completed]
  (doseq [field ["domain" "size" "risk" "complexity"]]
    (when-not (string? (get value field))
      (throw (contract-error (str "classification missing " field)))))
  (when-not (and (contains? (set domains) (get value "domain"))
                 (contains? (set sizes) (get value "size")))
    (throw (contract-error "classification domain or size is outside the ledger vocabulary")))
  (when-not (and (contains? (set levels) (get value "risk"))
                 (contains? (set levels) (get value "complexity")))
    (throw (contract-error "classification risk and complexity must be low, medium, or high")))
  (when completed
    (let [weight (get value "feature_weight")]
      (when-not (and (integer? weight) (<= 1 weight 5))
        (throw (contract-error "feature_weight must be an integer from 1 to 5"))))
    (let [bets (get value "model_bets")]
      (when-not (map? bets)
        (throw (contract-error "completed classification requires model_bets")))
      (doseq [[model bet] bets]
        (when-not (contains? (set bet-outcomes) (get bet "outcome"))
          (throw (contract-error (str "model bet for " model " must be good or wrong"))))
        (let [weight (get bet "weight")]
          (when-not (and (integer? weight) (<= 1 weight 5))
            (throw (contract-error
                    (str "model bet weight for " model " must be an integer from 1 to 5")))))
        (when-not (python-truthy? (get bet "rationale"))
          (throw (contract-error (str "model bet for " model " needs evidence rationale")))))))
  value)
