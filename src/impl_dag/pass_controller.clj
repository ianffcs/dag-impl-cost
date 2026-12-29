(ns impl-dag.pass-controller
  "Compatibility interface for the durable directional pass implementation."
  (:require [impl-dag.passes :as passes]
            [impl-dag.scheduler :as scheduler]))

(defn topological-order [nodes]
  (scheduler/topological-order nodes))

(defn backward-order [nodes]
  (passes/backward-order nodes))

(defn backward-pass [nodes evidence-by-node diagnose-node]
  (passes/backward-pass nodes evidence-by-node diagnose-node))

(defn forward-pass
  ([nodes execute-node verify]
   (passes/forward-pass nodes execute-node verify))
  ([nodes execute-node verify options]
   (passes/forward-pass nodes execute-node verify options)))

(defn with-distillation-cap [state node-id distill record! update-state]
  (passes/with-distillation-cap state node-id distill record! update-state))

(defn run-pass! [system run-store options]
  (passes/run-pass! system run-store options))