(ns impl-dag.repair-cost-test
  "A repair is priced by what it would redispatch, from plain maps."
  (:require [clojure.test :refer [deftest is]]
            [impl-dag.adaptive-fixtures :as fx]
            [impl-dag.repair-cost :as repair-cost]))

(def ^:private a-node (fx/node "A" []))
(def ^:private b-node (fx/node "B" ["A"]))
(def ^:private c-node (fx/node "C" []))

;; DAG order differs from id order so the reported order is observable.
(def ^:private parent
  {"id" "r1" "dag" (fx/dag-of b-node a-node c-node) "routing" (fx/routing-for "A" "B" "C")})

(def ^:private manifest
  {"accepted" {"A" "a1" "B" "b1" "C" "c1"}
   "attempts" {"a1" {"node_id" "A" "state" "done" "inputs" {"dependencies" {}}}
               "b1" {"node_id" "B" "state" "done" "inputs" {"dependencies" {"A" "a1"}}}
               "c1" {"node_id" "C" "state" "done" "inputs" {"dependencies" {}}}}})

(defn- priced [routing prices]
  (reduce-kv (fn [routing id usd]
               (assoc-in routing ["decisions" id "cost_estimate"]
                         (if usd
                           {"status" "estimated" "usd" usd}
                           {"status" "unavailable"})))
             routing prices))

(defn- child
  "The parent with A's brief changed, so A and its dependent B are redispatched."
  [prices]
  {"id" "r2"
   "dag" (fx/dag-of b-node (assoc a-node "brief" "new") c-node)
   "routing" (priced (get parent "routing") prices)})

(deftest prices-only-redispatched-nodes
  (is (= {:redispatch-cost-usd 0.75 :redispatched ["B" "A"]}
         (repair-cost/redispatch-cost manifest parent
                                      (child {"A" 0.25 "B" 0.5 "C" 2.0})))))

(deftest unpriced-redispatched-node-has-no-price
  (is (nil? (repair-cost/redispatch-cost manifest parent
                                         (child {"A" 0.25 "B" nil "C" 2.0})))))

(deftest unpriced-carried-node-does-not-matter
  (is (= {:redispatch-cost-usd 0.75 :redispatched ["B" "A"]}
         (repair-cost/redispatch-cost manifest parent
                                      (child {"A" 0.25 "B" 0.5 "C" nil})))))
