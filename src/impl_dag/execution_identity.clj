(ns impl-dag.execution-identity
  "What a node's approval binds, and the narrower part that decides whether
  finished work can be kept.")

(def bookkeeping-fields
  "Routing-decision keys no executor reads. Unlisted keys, including unknown
  ones, stay in the execution identity."
  #{"assessment" "cost_estimate" "time_estimates" "energy_estimate"
    "judgment_confidence"})

(defn approval-content
  "Everything Per-node approval binds. Its shape is hashed into persisted
  approvals; do not change it."
  [node decision]
  {"node" node "decision" decision})

(defn execution-identity
  "Approval content without bookkeeping fields. Equal values mean the same work."
  [node decision]
  (update (approval-content node decision) "decision"
          #(apply dissoc % bookkeeping-fields)))

(defn execution-identities
  "Node id -> execution identity for every node of `dag`."
  [dag routing]
  (into {}
        (map (fn [{:strs [id] :as node}]
               [id (execution-identity node (get-in routing ["decisions" id]))]))
        (get dag "nodes")))
