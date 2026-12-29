(ns impl-dag.model-assignment-delegation-test
  "Call sites get their independence rules from Model assignment.  Apart from
  the alias check, these are characterisation tests: they pin behaviour that
  predates the migration."
  (:require [charm.message :as msg]
            [clojure.test :refer [deftest is testing]]
            [impl-dag.adaptive-fixtures :as fx]
            [impl-dag.balanced-routing :as routing]
            [impl-dag.document :as document]
            [impl-dag.exec-ladder :as ladder]
            [impl-dag.judgment :as judgment]
            [impl-dag.model-assignment]
            [impl-dag.review :as review]
            [impl-dag.role-election :as election]
            [impl-dag.run]))

(def ^:private migrated
  '[impl-dag.balanced-routing
    impl-dag.exec-ladder])

(deftest migrated-namespaces-use-model-assignment
  (doseq [ns-name migrated]
    (is (some #{(the-ns 'impl-dag.model-assignment)} (vals (ns-aliases ns-name)))
        (str ns-name " must alias impl-dag.model-assignment"))))

(defn- rate [provider usd]
  (cond-> {"input_per_million" usd "output_per_million" usd}
    provider (assoc "provider" provider)))

(defn- verifier [models pricing exec-models]
  (routing/select-verification-model {:models models :pricing pricing :exec-models exec-models}))

(deftest verification-selection-falls-back-to-the-same-provider
  (let [pricing {"exec" (rate "p" 1) "dear" (rate "p" 3) "cheap" (rate "p" 2)}]
    (is (= "cheap" (verifier ["exec" "dear" "cheap"] pricing ["exec"]))))
  (testing "unknown providers count as the same, so the fallback ranks them"
    (is (= "a" (verifier ["exec" "b" "a"] nil ["exec"]))))
  (testing "unpriced models rank after priced ones"
    (is (= "z" (verifier ["exec" "a" "z"] {"z" (rate nil 9)} ["exec"]))))
  (testing "nothing but execution models leaves no verifier"
    (is (nil? (verifier ["exec" "exec"] {} ["exec"]))))
  (testing "no execution models selects the cheapest"
    (is (= "b" (verifier ["a" "b"] {"a" (rate "p" 2) "b" (rate "p" 1)} nil)))))

(deftest independence-edges
  (is (true? (routing/independent? "v" [] nil)))
  (is (true? (routing/independent? "v" nil nil)))
  (is (false? (routing/independent? "v" ["e"] nil)) "two unknown providers")
  (is (false? (routing/independent? "v" ["v" nil] nil)) "same id wins over a nil model"))

(deftest nil-execution-models-still-throw
  (is (thrown? NullPointerException (verifier ["a"] {} [nil])))
  (is (thrown? NullPointerException (verifier [] {} [nil])))
  (is (thrown? NullPointerException (routing/independent? "v" [nil] nil)))
  (is (thrown? NullPointerException
               (routing/independent? "v" ["e" nil] {"v" (rate "p" 1) "e" (rate "p" 1)}))))

(deftest ladder-keeps-a-nil-execution-model
  (is (= [nil "a"] (ladder/ladder-models nil ["a" "v"] "v" nil))))

(defn- thrown [f]
  (try (f) nil (catch clojure.lang.ExceptionInfo e [(ex-message e) (ex-data e)])))

(defn- dag-error [message]
  (thrown #(throw (document/dag-error message))))

(def ^:private independent-verifier #'impl-dag.run/check-independent-verifier!)

(defn- routed [verifier decision]
  {"dispatch_mode" "parallel"
   "verification_model" verifier
   "decisions" {"a" (merge {"needs_plan" false "exec_model" "code"
                            "time_estimates" {"cost" 15 "fast" 5}
                            "cost_estimate" {"status" "estimated" "usd" 0.5 "basis" "b"}}
                           decision)}})

(deftest plan-model-may-be-the-verifier-for-validation-but-not-for-run
  (let [document (routed "pm" {"needs_plan" true "plan_model" "pm"})]
    (is (= ["pm" "code"] (judgment/validate-routing document ["a"])))
    (is (= (dag-error "verification_model must differ from every execution model")
           (thrown #(independent-verifier (judgment/routing document) {"a" {}})))))
  (testing "an unneeded plan model is ignored"
    (is (nil? (independent-verifier (judgment/routing (routed "pm" {"plan_model" "pm"}))
                                    {"a" {}})))))

(deftest a-nil-verifier-passes-both-routing-checks
  (let [document (routed nil {})]
    (is (= [nil "code"] (judgment/validate-routing document ["a"])))
    (is (nil? (independent-verifier (judgment/routing document) {"a" {}})))))

(deftest validation-keeps-its-contract-error
  (is (= ["verification_model must differ from every execution model"
          (ex-data (#'judgment/contract-error "x"))]
         (thrown #(judgment/validate-routing (routed "code" {}) ["a"])))))

(defn- pick
  "Choose `candidate` for picker field number `field` of node a."
  [verifier field candidate]
  (let [model (assoc (review/review-model
                      (fx/dag-of (fx/node "a" []))
                      (assoc (fx/routing-for "a") "verification_model" verifier)
                      "a")
                     :candidates [candidate] :picker-field field)
        [state _] (review/update-review {:model model :status :model-picker} (msg/key-press :enter))]
    state))

(deftest review-picker-refuses-the-verifier-for-exec-and-plan-only
  (is (= "exec_model cannot route v: it is the independent verification model"
         (:message (pick "v" 0 "v"))))
  (is (= "plan_model cannot route v: it is the independent verification model"
         (:message (pick "v" 1 "v"))))
  (is (= "Evaluation model for a: v" (:message (pick "v" 2 "v"))))
  (testing "a routing without a verifier refuses nothing"
    (is (= "exec-9" (get-in (pick nil 0 "exec-9") [:model :routing "decisions" "a" "exec_model"])))))

(defn- revisor-check
  ([decisions facts] (revisor-check decisions facts {}))
  ([decisions facts options]
   (thrown #(election/check-revisor-independent!
             {:revisor {:model "r"}} {"decisions" decisions} facts options))))

(defn- work [& models]
  (apply array-map (mapcat (fn [i m] [(str "n" i) {"exec_model" m}]) (range) models)))

(def ^:private provider-facts
  {"r" {:provider "p"} "x" {:provider "P"} "y" {:provider "p"} "z" {:provider "q"}})

(deftest revisor-messages-name-the-first-match-in-node-order
  (let [shared (fn [m] (dag-error (str "revisor model r shares provider with exec/plan model " m
                                       " (provider fact); independence not satisfied")))
        unproven (fn [m] (dag-error (str "revisor model r cannot establish provider independence "
                                         "from exec/plan model " m
                                         " (provider fact is unknown or conflicting)")))]
    (is (= (shared "x") (revisor-check (work "z" "x" "y") provider-facts)))
    (is (= (shared "y") (revisor-check (work "y" "x") provider-facts)))
    (is (= (unproven "u") (revisor-check (work "z" "u" "w") provider-facts
                                         {:require-provider-proof? true})))
    (testing "a needed plan model counts, after its node's execution model"
      (is (= (shared "x")
             (revisor-check {"n" {"exec_model" "z" "needs_plan" true "plan_model" "x"}}
                            provider-facts))))
    (testing "the same id is reported before an earlier shared or unproven provider"
      (is (= (dag-error "revisor model r must differ from every exec/plan model")
             (revisor-check (work "u" "x" "r") provider-facts {:require-provider-proof? true}))))
    (testing "a shared provider is reported before an earlier unproven one"
      (is (= (shared "x")
             (revisor-check (work "u" "x") provider-facts {:require-provider-proof? true}))))))

(deftest revisor-check-edges
  (is (nil? (revisor-check (work "u") nil {:require-provider-proof? true}))
      "no facts port: ids only")
  (is (nil? (revisor-check (work "u") provider-facts)) "proof is only required at dispatch")
  (is (some? (revisor-check (work "u") {} {:require-provider-proof? true}))
      "an empty facts snapshot proves nothing")
  (is (nil? (revisor-check {} provider-facts {:require-provider-proof? true})))
  (is (nil? (revisor-check {"n" nil} provider-facts {:require-provider-proof? true})))
  (is (nil? (election/check-revisor-independent! nil (work "r"))))
  (is (nil? (election/check-revisor-independent! {:revisor {:model nil}} (work "r")))))
