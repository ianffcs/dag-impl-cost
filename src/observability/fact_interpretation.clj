(ns observability.fact-interpretation
  "What an outbox fact means, for every reader and encoder of the outbox.

  Pure.  The Avro publisher, the local consumer and the Kafka Streams adapter
  all take run status, attempt fields and the usage attempt id from here."
  (:require [clojure.string :as str])
  (:import [java.time Instant]
           [java.util Date]))

(defn payload-field
  "Read a payload field by its snake_case name.

  The decoded payload keeps its JSON keys as underscore keywords
  (:node_id, :estimated_cost_usd) because the OutboxLine :payload schema is
  an untyped :map, so the boundary key-transformer does not recurse into it.
  Look up the underscore keyword first, then the kebab-case keyword, then the
  raw string (for callers that pass an undecoded payload)."
  [payload snake-name]
  (let [underscore-kw (keyword snake-name)
        kebab-kw (keyword (str/replace snake-name "_" "-"))]
    (cond
      (contains? payload underscore-kw) (get payload underscore-kw)
      (contains? payload kebab-kw) (get payload kebab-kw)
      :else (get payload snake-name))))

(defn run-id-str
  "The decoded run identity as a string, nil for the :unknown sentinel —
  matching the Kafka path's nullable run_id."
  [decoded]
  (when-let [run-id (:run-id decoded)]
    (when (not= :unknown run-id)
      (str run-id))))

(defn user-id-str
  "The decoded user identity, nil for the :unknown sentinel."
  [decoded]
  (when-let [user-id (:user-id decoded)]
    (when (not= :unknown user-id)
      user-id)))

(defn ->instant
  "Coerce a decoded occurred-at (Instant, java.util.Date, or ISO string) to a
  java.time.Instant for next.jdbc."
  [x]
  (cond
    (instance? Instant x) x
    (instance? Date x) (.toInstant ^Date x)
    (string? x) (Instant/parse x)
    :else (throw (ex-info "unparseable occurred_at" {:value x}))))

(defn attempt-type
  "Derive attempt_type from the event-type prefix.

  Event-type format examples:
    attempt:rev:att:started       → \"attempt\"
    verification:rev:att:passed   → \"verification\"
    speculative:node:att:suffix   → \"speculative\"
    promote:att:accepted          → \"promote\"
    reject:att:recorded           → \"reject\""
  [event-type]
  (let [prefix (first (str/split event-type #":"))]
    (case prefix
      ("attempt" "verification" "speculative" "promote" "reject") prefix
      "attempt")))

(defn attempt-revision
  "Derive revision from payload revision_id or event-type segments.

  Event-type format: prefix:revision:attempt-id:status
  For promote/reject (no revision segment), returns nil."
  [event-type payload]
  (or (payload-field payload "revision_id")
      (let [parts (str/split event-type #":")]
        (when (>= (count parts) 3)
          (case (first parts)
            ("promote" "reject") nil
            (nth parts 1 nil))))))

(defn attempt-status
  "Derive status from payload state or event-type suffix.

  Event-type format: prefix:revision:attempt-id:status
  The last colon-separated segment is the status (e.g. started, finished,
  accepted, passed, failed). When payload has a \"state\" key, prefer that
  (finished events carry state=\"done\" or state=\"failed\")."
  [event-type payload]
  (or (payload-field payload "state")
      (let [parts (str/split event-type #":")]
        (last parts))))

(defn attempt-attributes
  "Every payload entry except node_id (a field of its own) and the nested
  attributes map, as a string map."
  [payload]
  (into {}
        (comp
         (remove (fn [[k _]]
                   (#{:node_id :node-id :attributes "node_id" "attributes"} k)))
         (map (fn [[k v]] [(name k) (str v)])))
        payload))

(defn lifecycle-status
  "The status a run-lifecycle fact carries on the wire: the payload status, or
  the event-type suffix for node facts, whose payload has none.  Never nil."
  [event-type payload]
  (or (payload-field payload "status")
      (last (str/split event-type #":"))))

(defn run-phase
  "The accounting phase of a run-lifecycle fact: started, completed, failed or
  nil.  Only run facts have one; a node, pass or distillation status must never
  start or end the run.  Producers write running/done, older facts
  started/completed."
  [event-type status]
  (when (str/starts-with? event-type "run:")
    (case status
      ("running" "started") "started"
      ("done" "completed") "completed"
      "failed" "failed"
      nil)))

(defn usage-attempt-id
  "The attempt a usage fact belongs to: its explicit pricing pointer, else the
  id in an adaptive `stage-metric:<feature>:<node>:<attempt>:<stage>` event
  type.  Legacy event types name no attempt and give nil."
  [event-type node-id stage pointer]
  (or (some-> pointer str not-empty)
      (when (and event-type node-id stage)
        (let [suffix (str ":" stage)
              marker (str ":" node-id ":")]
          (when (and (str/starts-with? event-type "stage-metric:")
                     (str/ends-with? event-type suffix))
            (let [body (subs event-type 0 (- (count event-type) (count suffix)))
                  i (str/last-index-of body marker)
                  id (when i (subs body (+ i (count marker))))]
              (when (and id (re-matches #"[A-Za-z0-9_-]+" id))
                id)))))))

(defn interpret
  "A decoded OutboxLine as an accounting domain event, nil for facts that feed
  no rollup.  The :status of a lifecycle event is its run phase."
  [topic decoded]
  (let [payload (or (:payload decoded) {})
        event-id (str (:event-id decoded))
        run-id (run-id-str decoded)
        user-id (user-id-str decoded)
        node-id (payload-field payload "node_id")
        occurred-ms (some-> (:occurred-at decoded) ->instant .toEpochMilli)
        seq-n (long (or (:sequence-number decoded) 0))]
    (case topic
      :usage
      (let [pricing (payload-field payload "pricing")
            attempt-id (usage-attempt-id (:event-type decoded) node-id (payload-field payload "stage")
                                         (payload-field (or pricing {}) "attempt_id"))]
        {:kind "usage"
         :event-id event-id
         :attempt-id attempt-id
         :node-id node-id
         :run-id run-id
         :user-id user-id
         :gross (double (or (payload-field payload "actual_cost_usd")
                            (payload-field payload "estimated_cost_usd")
                            0.0))
         :estimated (double (or (payload-field payload "estimated_cost_usd") 0.0))
         :actual (double (or (payload-field payload "actual_cost_usd") 0.0))
         :execution (double (or (payload-field payload "duration_seconds") 0.0))
         :wall (double (or (payload-field payload "wall_seconds") 0.0))
         :occurred-at occurred-ms
         :seq seq-n})
      :attempts
      {:kind "attempt"
       :event-id event-id
       :attempt-id (or (some-> (payload-field payload "attempt_id") str) event-id)
       :node-id node-id
       :run-id run-id
       :user-id user-id
       :status (attempt-status (:event-type decoded) payload)
       :revision (attempt-revision (:event-type decoded) payload)
       :occurred-at occurred-ms
       :seq seq-n}
      :run-lifecycle
      {:kind "lifecycle"
       :run-id run-id
       :status (run-phase (:event-type decoded)
                          (lifecycle-status (:event-type decoded) payload))
       :occurred-at occurred-ms}
      nil)))
