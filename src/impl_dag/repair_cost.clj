(ns impl-dag.repair-cost
  "Pure price of a proposed repair: the Draft cost of the nodes its Redispatch
  plan would redispatch."
  (:require [impl-dag.draft-cost :as draft-cost]
            [impl-dag.redispatch-plan :as redispatch-plan]))

(defn redispatch-cost
  "`{:redispatch-cost-usd usd :redispatched [id ...]}` (ids in DAG order) for
  replacing the revision `parent-entry` with the Revision bundle `child`, or nil
  when any redispatched node is unpriced. A partial total is a subtotal and
  would make the repair look cheap. A lower bound: artifacts are not checked."
  [manifest parent-entry child]
  (let [redispatched (:redispatched (redispatch-plan/transition-plan manifest parent-entry child))
        nodes (into [] (filter #(contains? redispatched (get % "id")))
                    (get-in child ["dag" "nodes"]))
        {:keys [status total-usd]} (draft-cost/draft-cost {"nodes" nodes} (get child "routing"))]
    (when (#{:measured :estimated} status)
      {:redispatch-cost-usd total-usd
       :redispatched (mapv #(get % "id") nodes)})))
