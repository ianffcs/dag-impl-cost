(ns impl-dag.execution-identity-test
  "Which node and routing-decision fields make finished work stale."
  (:require [clojure.test :refer [deftest is testing]]
            [impl-dag.adaptive-fixtures :as fx]
            [impl-dag.execution-identity :as execution-identity]))

(def ^:private node (fx/node "A" []))
(def ^:private decision (get-in (fx/routing-for "A") ["decisions" "A"]))

(def ^:private decision-rows
  "[key old new in-the-identity?]"
  [["assessment" {"model" "a"} {"model" "b"} false]
   ["cost_estimate" {"usd" 0.1} {"usd" 0.2} false]
   ["time_estimates" {"cost" 15} {"cost" 16} false]
   ["energy_estimate" {"wh" 1} {"wh" 2} false]
   ["judgment_confidence" 0.1 0.9 false]
   ["exec_model" "a" "b" true]
   ["plan_model" "a" "b" true]
   ["needs_plan" false true true]
   ["effort" "low" "high" true]
   ["temperature" 0.1 0.2 true]
   ["max_tokens" 1 2 true]
   ["timeout_seconds" 1 2 true]
   ["max_attempts" 1 2 true]
   ["laya_confidence" 0.1 0.2 true]
   ["gate" "a" "b" true]
   ["gate_override" "a" "b" true]
   ["model_pick" "a" "b" true]
   ["node_action" "a" "b" true]
   ["escalation" "a" "b" true]
   ["reroute_reason" "a" "b" true]
   ["future_field" "a" "b" true]])

(deftest each-decision-field-is-in-or-out-of-the-identity
  (let [identity-of #(execution-identity/execution-identity node %)]
    (doseq [[k old new in?] decision-rows]
      (testing k
        (is (= in? (not= (identity-of (assoc decision k old))
                         (identity-of (assoc decision k new))))
            "changed")
        (is (= in? (not= (identity-of (dissoc decision k))
                         (identity-of (assoc decision k new))))
            "absent versus present")))
    (is (= execution-identity/bookkeeping-fields
           (into #{} (comp (remove peek) (map first)) decision-rows)))))

;; Characterisation: the whole node document is in the identity.
(deftest every-node-field-is-in-the-identity
  (doseq [k ["id" "brief" "direction" "implementation_plan" "deps" "writes"
             "test_command" "context_profile" "quality_gates" "obligations"
             "execution_repository" "review_parent" "review_action"
             "effort" "temperature" "max_tokens" "timeout_seconds" "max_attempts"
             "cost_estimate"]]
    (testing k
      (is (not= (execution-identity/execution-identity (assoc node k "old") decision)
                (execution-identity/execution-identity (assoc node k "new") decision))))))
