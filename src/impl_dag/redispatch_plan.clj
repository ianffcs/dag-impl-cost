(ns impl-dag.redispatch-plan
  "Pure Redispatch plan: which nodes of a revision keep an accepted attempt,
  which are redispatched and why, and which start as already failed.
  Reads no artifacts; callers supply that evidence."
  (:require [impl-dag.execution-identity :as execution-identity]
            [impl-dag.run-store :as run-store]))

(defn- unfit-reason
  "Why `node` cannot keep its attempt given `carried`, or nil when it can."
  [attempts carried {:strs [id deps]}]
  (let [attempt (get attempts id)]
    (cond
      (nil? attempt) :not-accepted
      (not-every? #(contains? carried %) deps) :dependency-not-carried
      (not= (get-in attempt ["inputs" "dependencies"] {})
            (select-keys carried deps)) :inputs-changed)))

(defn- dependency-closure
  "Node id -> attempt id for every candidate whose dependencies are all kept.
  Repeats until stable because node order is not topological."
  [nodes attempts]
  (loop [carried {}]
    (let [next-carried (reduce (fn [carried {:strs [id] :as node}]
                                 (if (unfit-reason attempts carried node)
                                   carried
                                   (assoc carried id (get-in attempts [id "id"]))))
                               carried nodes)]
      (if (= carried next-carried) carried (recur next-carried)))))

(defn- seeded-failures
  "Node id -> error for nodes whose latest exec attempt failed in this same
  revision with exactly the currently carried inputs."
  [manifest bundle carried]
  (let [revision (get bundle "id")]
    (into {}
          (keep (fn [{:strs [id deps]}]
                  (when-not (contains? carried id)
                    (let [inputs {"dependencies" (select-keys carried deps)}
                          failures (filter #(and (= id (get % "node_id"))
                                                 (= revision (get % "revision_id"))
                                                 (= inputs (get % "inputs"))
                                                 (= "exec" (get % "stage"))
                                                 (= "failed" (get % "state")))
                                           (vals (get manifest "attempts")))]
                      (when-let [latest (last (sort-by #(get % "started_at") failures))]
                        [id (or (get latest "error") "previous execution failed")])))))
          (get-in bundle ["dag" "nodes"]))))

(defn- build-plan
  "Dependents of a seeded-failed node are listed as `:redispatched` even though
  the scheduler blocks them. A child with no attempts of its own, such as a
  proposed repair, seeds nothing, so repair pricing through `transition-plan`
  counts every node it does not carry."
  [manifest bundle attempts change-reason]
  (let [nodes (get-in bundle ["dag" "nodes"])
        carried (dependency-closure nodes attempts)
        failed (seeded-failures manifest bundle carried)]
    {:carried carried
     :redispatched (into {}
                         (comp (remove #(contains? carried (get % "id")))
                               (remove #(contains? failed (get % "id")))
                               (map (fn [node]
                                      [(get node "id")
                                       (or (change-reason node)
                                           (unfit-reason attempts carried node))])))
                         nodes)
     :seeded-failed failed}))

(defn transition-plan
  "Plan for replacing the active revision `parent-entry` (nil on first
  activation) with `child`, which need not be activated. An attempt recorded
  for a revision outside `parent-entry` is not carried. Artifacts are not
  checked, so the runner may still redispatch a carried node."
  [manifest parent-entry child]
  (let [parent-nodes (into {} (map (juxt #(get % "id") identity))
                           (get-in parent-entry ["dag" "nodes"]))
        change-reason (fn [{:strs [id] :as node}]
                        (cond
                          (not (contains? parent-nodes id)) :new-node
                          (not= node (get parent-nodes id)) :node-changed
                          (not= (execution-identity/execution-identity
                                 node (get-in parent-entry ["routing" "decisions" id]))
                                (execution-identity/execution-identity
                                 node (get-in child ["routing" "decisions" id]))) :routing-changed))
        attempts (into {}
                       (keep (fn [{:strs [id] :as node}]
                               (let [aid (get (run-store/accepted-pointers manifest) id)
                                     attempt (get-in manifest ["attempts" aid])]
                                 (when (and aid
                                            (not (change-reason node))
                                            (= "done" (get attempt "state"))
                                            (= id (get attempt "node_id"))
                                            (or (nil? (get attempt "revision_id"))
                                                (run-store/attempt-in-revision?
                                                 manifest attempt (get parent-entry "id"))))
                                   [id (assoc attempt "id" aid)]))))
                       (get-in child ["dag" "nodes"]))]
    (build-plan manifest child attempts change-reason)))

(defn active-plan
  "Plan for the active revision `bundle`. `attempts` is node id -> validated
  accepted attempt, as returned by `impl-dag.run-store/accepted-attempts`."
  [manifest bundle attempts]
  (build-plan manifest bundle attempts (constantly nil)))
