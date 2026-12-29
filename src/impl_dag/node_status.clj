(ns impl-dag.node-status
  "Pure, deterministic node-status helpers extracted from projection and multiverse.
  No side effects, no system dependencies, no timestamp parsing.")

(defn latest-attempts
  "Reduce manifest[\"attempts\"] entries into a map of node-id -> latest attempt.
  Latest is determined by lexicographic comparison of started_at strings.
  The first non-nil record wins ties."
  [manifest]
  (reduce (fn [latest [_ attempt]]
            (let [id (get attempt "node_id")
                  current (get latest id)]
              (if (or (nil? current)
                      (neg? (compare (str (get current "started_at"))
                                     (str (get attempt "started_at")))))
                (assoc latest id attempt)
                latest)))
          {} (get manifest "attempts" {})))

(defn status-for
  "Return the status string for a single node given its accepted set, attempt map,
  and absent-default.  Does not look up the attempt by node-id; caller passes the
  attempt directly (or nil)."
  [accepted node-id attempt absent-default]
  (if (contains? accepted node-id)
    "done"
    (if (some? attempt)
      (get attempt "state" "unknown")
      absent-default)))