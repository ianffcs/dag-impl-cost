(ns impl-dag.judgment-contract-test
  "OBS-12: judgment_contract parity tests against the Python oracle fixture
  test/fixtures/python-contracts/judgment_contract.json, plus the routing and
  classification validators."
  (:require [clojure.data.json :as json]
            [clojure.test :refer [deftest is testing]]
            [impl-dag.errors :as errors]
            [impl-dag.judgment :as judgment]))

(def fixture
  (json/read-str (slurp "test/fixtures/python-contracts/judgment_contract.json")))

(defn- err-message [f]
  (try (f) nil (catch clojure.lang.ExceptionInfo e (ex-message e))))

(defn- strip-error-type
  "The Python fixtures record `f\"{type(exc).__name__}: {exc}\"` (capture.py:132),
  so a golden `expected_error` carries a `VerdictError: ` type prefix that the
  Clojure error message (Python's bare `str(exc)`) does not."
  [expected]
  (if (string? expected)
    (second (re-find #"^[A-Za-z]*Error: (.*)$" expected))
    expected))

;; ---------------------------------------------------------------------------
;; Const tables — tuple-for-tuple
;; ---------------------------------------------------------------------------

(deftest const-tables-match-fixture
  (let [c (get fixture "consts")]
    (is (= (get c "PROFILES") judgment/profiles))
    (is (= (get c "STRATEGIES") (vec (keys judgment/strategies))))
    (is (= (get c "TIME_BUCKETS") judgment/time-buckets))
    (is (= (get c "DISPATCH_MODES") judgment/dispatch-modes))
    (is (= (get c "COST_ESTIMATE_STATUSES") judgment/cost-estimate-statuses))
    (is (= (get c "DOMAINS") judgment/domains))
    (is (= (get c "SIZES") judgment/sizes))
    (is (= (get c "LEVELS") judgment/levels))
    (is (= (get c "BET_OUTCOMES") judgment/bet-outcomes))))

(deftest strategy-descriptions
  (is (= "Use exactly one implementation node unless a real prerequisite requires another."
         (get judgment/strategies "single-node")))
  (is (= 3 (count judgment/strategies))))

;; ---------------------------------------------------------------------------
;; parse_verdict golden cases
;; ---------------------------------------------------------------------------

(deftest golden-verdict-cases
  (doseq [case (get fixture "verdict_cases")
          :let [name (get case "name")
                input (get case "input")]]
    (testing name
      (if-let [expected-error (get case "expected_error")]
        (is (= (strip-error-type expected-error) (err-message #(judgment/parse-verdict input))))
        (let [expected (get case "expected")
              parsed (judgment/parse-verdict input)]
          (is (= (get expected "implemented") (:implemented parsed)))
          (is (= (get expected "evidence") (:evidence parsed)))
          (is (= (get expected "issues") (:issues parsed)))
          (is (= input (:raw parsed))))))))

(deftest verdict-errors-are-contract-errors
  (testing "VerdictError derives from ContractError (FeatureRunError)"
    (is (errors/feature-run-error?
         (try (judgment/parse-verdict {"implemented" true "evidence" "  "})
              (catch clojure.lang.ExceptionInfo e e))))))

(deftest verdict-false-still-parses
  (let [parsed (judgment/parse-verdict {"implemented" false "evidence" "nope"})]
    (is (false? (:implemented parsed)))
    (is (= "nope" (:evidence parsed)))
    (is (= [] (:issues parsed)))))

(deftest verdict-keeps-extra-keys-in-raw
  (let [doc {"implemented" true "evidence" "ok" "issues" [] "extra" 1}]
    (is (= doc (:raw (judgment/parse-verdict doc))))))

;; ---------------------------------------------------------------------------
;; NodeDecision accessors
;; ---------------------------------------------------------------------------

(deftest node-decision-lenient-accessors
  (let [d (judgment/node-decision {"needs_plan" true
                               "plan_model" "reasoning"
                               "exec_model" "code"
                               "time_estimates" {"cost" 15 "fast" 5}
                               "cost_estimate" {"usd" 0.5}})]
    (is (true? (judgment/needs-plan d)))
    (is (= "reasoning" (judgment/plan-model d)))
    (is (= "code" (judgment/exec-model d)))
    (is (= 15 (judgment/time-estimate d "cost")))
    (is (= 5 (judgment/time-estimate d "fast")))
    (is (nil? (judgment/time-estimate d "other")))
    (is (= 0.5 (judgment/estimated-usd d))))
  (testing "absent fields answer nil"
    (let [d (judgment/node-decision {})]
      (is (nil? (judgment/needs-plan d)))
      (is (nil? (judgment/plan-model d)))
      (is (nil? (judgment/time-estimate d "cost")))
      (is (nil? (judgment/estimated-usd d))))
    (is (nil? (judgment/needs-plan (judgment/node-decision nil))))))

;; ---------------------------------------------------------------------------
;; Routing accessors
;; ---------------------------------------------------------------------------

(defn- valid-routing-doc []
  {"dispatch_mode" "parallel"
   "dispatch_decision" "split"
   "verification_model" "verifier"
   "profile" "cost"
   "decisions" {"a" {"needs_plan" false
                     "exec_model" "code"
                     "time_estimates" {"cost" 15 "fast" 5}
                     "cost_estimate" {"status" "estimated" "usd" 0.5 "basis" "prior"}}}})

(deftest routing-accessors
  (let [r (judgment/parse-routing (valid-routing-doc) ["a"])]
    (is (= "parallel" (judgment/dispatch-mode r)))
    (is (= "split" (judgment/dispatch-decision r)))
    (is (= "verifier" (judgment/verification-model r)))
    (is (= "cost" (judgment/profile r)))
    (is (= ["verifier" "code"] (:models r)))
    (is (= (valid-routing-doc) (:raw r)))
    (is (= "code" (judgment/exec-model (judgment/decision r "a"))))))

(deftest routing-defaults
  (let [r (judgment/routing {"dispatch_mode" "serial" "verification_model" "v" "decisions" {}})]
    (is (= "" (judgment/dispatch-decision r)))
    (is (= "cost" (judgment/profile r)))
    (testing "an unvalidated routing answers an empty decision"
      (is (nil? (judgment/exec-model (judgment/decision r "missing")))))))

;; ---------------------------------------------------------------------------
;; validate_routing
;; ---------------------------------------------------------------------------

(deftest validate-routing-returns-model-ids
  (is (= ["verifier" "code"]
         (judgment/validate-routing (valid-routing-doc) ["a"]))))

(deftest validate-routing-collects-plan-models
  (let [doc (assoc-in (valid-routing-doc)
                      ["decisions" "a"]
                      {"needs_plan" true "plan_model" "reasoning" "exec_model" "code"
                       "time_estimates" {"cost" 15 "fast" 5}
                       "cost_estimate" {"status" "estimated" "usd" 0.5 "basis" "prior"}})]
    (is (= ["verifier" "code" "reasoning"] (judgment/validate-routing doc ["a"])))))

(deftest validate-routing-shape-errors
  (testing "missing decisions is a RoutingShapeError"
    (is (some? (err-message #(judgment/validate-routing {"dispatch_mode" "parallel" "verification_model" "v"} ["a"])))))
  (testing "bad dispatch mode is a RoutingShapeError"
    (is (some? (err-message #(judgment/validate-routing
                              (assoc (valid-routing-doc) "dispatch_mode" "weird") ["a"]))))))

(deftest validate-routing-contract-errors
  (testing "missing nodes"
    (is (= "routing missing nodes: b"
           (err-message #(judgment/validate-routing (valid-routing-doc) ["a" "b"])))))
  (testing "needs_plan must be boolean and exec_model present"
    (let [doc (assoc-in (valid-routing-doc) ["decisions" "a" "needs_plan"] "yes")]
      (is (= "node a needs boolean needs_plan and exec_model"
             (err-message #(judgment/validate-routing doc ["a"]))))))
  (testing "time estimates must be in the buckets"
    (let [doc (assoc-in (valid-routing-doc) ["decisions" "a" "time_estimates" "cost"] 7)]
      (is (= "node a needs cost and fast estimates in 5/15/30/60 minute buckets"
             (err-message #(judgment/validate-routing doc ["a"]))))))
  (testing "cost_estimate status must be known"
    (let [doc (assoc-in (valid-routing-doc) ["decisions" "a" "cost_estimate" "status"] "maybe")]
      (is (= "node a needs cost_estimate status estimated or unavailable"
             (err-message #(judgment/validate-routing doc ["a"]))))))
  (testing "estimated cost needs a non-negative numeric usd"
    (let [doc (assoc-in (valid-routing-doc) ["decisions" "a" "cost_estimate" "usd"] -1)]
      (is (= "node a needs a non-negative numeric cost_estimate.usd"
             (err-message #(judgment/validate-routing doc ["a"]))))))
  (testing "estimated cost needs a basis"
    (let [doc (assoc-in (valid-routing-doc) ["decisions" "a" "cost_estimate"] {"status" "estimated" "usd" 0.5})]
      (is (= "node a needs a cost-estimate basis"
             (err-message #(judgment/validate-routing doc ["a"]))))))
  (testing "unavailable cost needs null usd and a reason"
    (let [doc (assoc-in (valid-routing-doc) ["decisions" "a" "cost_estimate"] {"status" "unavailable" "usd" 1})]
      (is (= "node a unavailable cost estimate needs null usd and a reason"
             (err-message #(judgment/validate-routing doc ["a"]))))))
  (testing "needs_plan requires plan_model"
    (let [doc (assoc-in (valid-routing-doc) ["decisions" "a" "needs_plan"] true)]
      (is (= "node a needs plan_model"
             (err-message #(judgment/validate-routing doc ["a"]))))))
  (testing "verifier must differ from every execution model"
    (let [doc (assoc (valid-routing-doc) "verification_model" "code")]
      (is (= "verification_model must differ from every execution model"
             (err-message #(judgment/validate-routing doc ["a"])))))))

(deftest validate-routing-unavailable-cost-ok
  (let [doc (assoc-in (valid-routing-doc)
                      ["decisions" "a" "cost_estimate"]
                      {"status" "unavailable" "usd" nil "reason" "no data"})]
    (is (= ["verifier" "code"] (judgment/validate-routing doc ["a"])))))

(deftest validate-routing-independence-and-typing
  (testing "the verifier may equal a plan_model; only execution models are tracked"
    (let [doc (assoc-in (valid-routing-doc)
                        ["decisions" "a"]
                        {"needs_plan" true "plan_model" "verifier" "exec_model" "code"
                         "time_estimates" {"cost" 15 "fast" 5}
                         "cost_estimate" {"status" "estimated" "usd" 0.5 "basis" "prior"}})]
      (is (= ["verifier" "code"] (judgment/validate-routing doc ["a"])))))
  (testing "the verifier must differ from every execution model, not just the first"
    (let [doc {"dispatch_mode" "parallel"
               "verification_model" "code"
               "decisions" {"a" {"needs_plan" false "exec_model" "other"
                                 "time_estimates" {"cost" 15 "fast" 5}
                                 "cost_estimate" {"status" "estimated" "usd" 0.5 "basis" "b"}}
                            "b" {"needs_plan" false "exec_model" "code"
                                 "time_estimates" {"cost" 15 "fast" 5}
                                 "cost_estimate" {"status" "estimated" "usd" 0.5 "basis" "b"}}}}]
      (is (= "verification_model must differ from every execution model"
             (err-message #(judgment/validate-routing doc ["a" "b"]))))))
  (testing "missing node ids are reported sorted and de-duplicated"
    (is (= "routing missing nodes: a, m, z"
           (err-message #(judgment/validate-routing
                          {"dispatch_mode" "parallel" "verification_model" "v" "decisions" {}}
                          ["z" "a" "m" "a"])))))
  (testing "needs_plan must be a real boolean, not a truthy integer"
    (let [doc (assoc-in (valid-routing-doc) ["decisions" "a" "needs_plan"] 1)]
      (is (= "node a needs boolean needs_plan and exec_model"
             (err-message #(judgment/validate-routing doc ["a"]))))))
  (testing "a boolean time estimate is not an integer bucket (Python type-is-int)"
    (let [doc (assoc-in (valid-routing-doc) ["decisions" "a" "time_estimates"] {"cost" true "fast" 5})]
      (is (= "node a needs cost and fast estimates in 5/15/30/60 minute buckets"
             (err-message #(judgment/validate-routing doc ["a"]))))))
  (testing "a boolean usd is not numeric (Python type-in-(int,float))"
    (let [doc (assoc-in (valid-routing-doc) ["decisions" "a" "cost_estimate" "usd"] true)]
      (is (= "node a needs a non-negative numeric cost_estimate.usd"
             (err-message #(judgment/validate-routing doc ["a"]))))))
  (testing "an empty-string basis does not satisfy the basis requirement"
    (let [doc (assoc-in (valid-routing-doc) ["decisions" "a" "cost_estimate"]
                        {"status" "estimated" "usd" 0.5 "basis" ""})]
      (is (= "node a needs a cost-estimate basis"
             (err-message #(judgment/validate-routing doc ["a"]))))))
  (testing "an empty-string exec_model is falsy (Python `not decision.get`)"
    (let [doc (assoc-in (valid-routing-doc) ["decisions" "a" "exec_model"] "")]
      (is (= "node a needs boolean needs_plan and exec_model"
             (err-message #(judgment/validate-routing doc ["a"]))))))
  (testing "an empty-string plan_model is falsy"
    (let [doc (assoc-in (valid-routing-doc) ["decisions" "a" "plan_model"] "")]
      (is (= "node a needs plan_model"
             (err-message #(judgment/validate-routing
                            (assoc-in doc ["decisions" "a" "needs_plan"] true) ["a"]))))))
  (testing "a zero basis is falsy"
    (let [doc (assoc-in (valid-routing-doc) ["decisions" "a" "cost_estimate"]
                        {"status" "estimated" "usd" 0.5 "basis" 0})]
      (is (= "node a needs a cost-estimate basis"
             (err-message #(judgment/validate-routing doc ["a"]))))))
  (testing "an empty-string reason is falsy for an unavailable estimate"
    (let [doc (assoc-in (valid-routing-doc) ["decisions" "a" "cost_estimate"]
                        {"status" "unavailable" "usd" nil "reason" ""})]
      (is (= "node a unavailable cost estimate needs null usd and a reason"
             (err-message #(judgment/validate-routing doc ["a"])))))))

(deftest validate-routing-document-level-basis
  (let [doc (-> (valid-routing-doc)
                (assoc "cost_estimate_basis" "prior")
                (assoc-in ["decisions" "a" "cost_estimate"] {"status" "estimated" "usd" 0.5}))]
    (is (= ["verifier" "code"] (judgment/validate-routing doc ["a"])))))

;; ---------------------------------------------------------------------------
;; validate_classification
;; ---------------------------------------------------------------------------

(defn- classification []
  {"domain" "api" "size" "m" "risk" "low" "complexity" "medium"})

(deftest classification-incomplete-ok
  (is (= (classification) (judgment/validate-classification (classification) false))))

(deftest classification-missing-field
  (is (= "classification missing domain"
         (err-message #(judgment/validate-classification (dissoc (classification) "domain") false)))))

(deftest classification-outside-vocabulary
  (is (= "classification domain or size is outside the ledger vocabulary"
         (err-message #(judgment/validate-classification (assoc (classification) "domain" "nope") false))))
  (is (= "classification risk and complexity must be low, medium, or high"
         (err-message #(judgment/validate-classification (assoc (classification) "risk" "extreme") false)))))

(deftest classification-completed-requirements
  (let [base (assoc (classification) "feature_weight" 3
                                    "model_bets" {"code" {"outcome" "good" "weight" 4 "rationale" "fast"}})]
    (is (= base (judgment/validate-classification base true)))
    (testing "feature_weight range"
      (is (= "feature_weight must be an integer from 1 to 5"
             (err-message #(judgment/validate-classification (assoc base "feature_weight" 9) true)))))
    (testing "model_bets required"
      (is (= "completed classification requires model_bets"
             (err-message #(judgment/validate-classification (dissoc base "model_bets") true)))))
    (testing "bet outcome vocabulary"
      (is (= "model bet for code must be good or wrong"
             (err-message #(judgment/validate-classification
                            (assoc-in base ["model_bets" "code" "outcome"] "meh") true)))))
    (testing "bet weight range"
      (is (= "model bet weight for code must be an integer from 1 to 5"
             (err-message #(judgment/validate-classification
                            (assoc-in base ["model_bets" "code" "weight"] 0) true)))))
    (testing "bet rationale required"
      (is (= "model bet for code needs evidence rationale"
             (err-message #(judgment/validate-classification
                            (assoc-in base ["model_bets" "code" "rationale"] "") true)))))
    (testing "a truthy non-string rationale is accepted (Python `not x`)"
      (let [doc (assoc-in base ["model_bets" "code" "rationale"] 1)]
        (is (= doc (judgment/validate-classification doc true)))))
    (testing "a zero rationale is falsy"
      (is (= "model bet for code needs evidence rationale"
             (err-message #(judgment/validate-classification
                            (assoc-in base ["model_bets" "code" "rationale"] 0) true)))))))

;; ---------------------------------------------------------------------------
;; OBS-14 wave 4: verdict checks contract (divergence from Python, no oracle)
;; ---------------------------------------------------------------------------

(def ^:private cpos {"kind" "positive" "command" "make test" "exit_code" 0 "observed" "all green"})
(def ^:private cneg {"kind" "negative" "command" "make test BAD=1" "exit_code" 1 "observed" "red"})

(defn- checks-msg [checks]
  (err-message #(judgment/parse-verdict-checks {"checks" checks})))

(deftest verdict-checks-valid-pair-normalizes
  (is (= [cpos cneg] (judgment/parse-verdict-checks {"checks" [cpos cneg]}))))

(deftest verdict-checks-positive-must-exit-zero
  (is (some-> (checks-msg [(assoc cpos "exit_code" 2) cneg]) (.contains "positive check must exit 0"))))

(deftest verdict-checks-negative-must-exit-nonzero
  (is (some-> (checks-msg [cpos (assoc cneg "exit_code" 0)]) (.contains "negative check must exit nonzero"))))

(deftest verdict-checks-exit-code-range
  (doseq [bad [256 -1 1000]]
    (is (some-> (checks-msg [cpos (assoc cneg "exit_code" bad)]) (.contains "0 to 255")) (str bad))))

(deftest verdict-checks-bigint-exit-code-is-a-verdict-error
  (is (some-> (checks-msg [cpos (assoc cneg "exit_code" 99999999999999999999N)]) (.contains "0 to 255")))
  (is (some-> (checks-msg [cpos (assoc cneg "exit_code" (biginteger 99999999999999999999N))]) (.contains "0 to 255"))))

(deftest verdict-checks-observed-must-be-non-blank
  (doseq [bad ["" "   " nil 3]]
    (is (some-> (checks-msg [(assoc cpos "observed" bad) cneg]) (.contains "non-blank observed")) (pr-str bad))))

(deftest verdict-checks-command-must-be-non-blank
  (is (some-> (checks-msg [(assoc cpos "command" "  ") cneg]) (.contains "non-blank command"))))

(deftest verdict-checks-command-not-both-positive-and-negative
  (is (some-> (checks-msg [cpos (assoc cneg "command" "make   test ")]) (.contains "both a positive and a negative")))
  (is (some? (checks-msg [cpos cneg (assoc cneg "command" "make test")]))
      "any negative command equal to a positive one is rejected even beside a valid pair"))
