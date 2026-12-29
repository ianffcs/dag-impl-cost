(ns observability.accounting
  "OBS-08: Pure per-attempt accounting domain.

  This namespace is the SINGLE OWNER of the acceptance/attribution rules for
  the observability rollups. It holds NO Kafka Streams or Avro concerns:
  `observability.streams` is the Adapter that converts Avro facts into
  normalized domain events, persists the state, and serializes the derived
  snapshots. The Adapter MUST delegate every domain decision to this module.

  ## Domain model

  An accounting state is a plain Clojure map:

    {:contributions {event-id contribution}
     :dispositions  {event-id disposition}
     :lifecycle     {:started-at inst-ms :completed-at inst-ms}
     :user-id       string-or-nil   ; stamped by usage facts (node identity)
     :node-id       string-or-nil}

  A run accounting state (the input to `run-metrics`) is a plain map of
  per-node REPLACEMENT metric snapshots plus the run lifecycle:

    {:nodes    {node-id {:gross :accepted :estimated :actual :execution :wall}}
     :lifecycle {:started-at inst-ms :completed-at inst-ms}}

  A `contribution` is one usage fact:

    {:event-id     string
     :attempt-id   string-or-nil   ; usage.pricing[\"attempt_id\"] — the PRIMARY pointer
     :gross        double
     :estimated    double
     :actual       double
     :execution    double          ; summed stage work (duration_seconds)
     :wall         double
     :occurred-at  inst-ms
     :hour         string}         ; original UTC hour bucket \"YYYY-MM-DDTHH:00:00Z\"

  A `disposition` is one attempt disposition EVENT (not merely the latest per
  attempt — the full ordered history is retained so a later revocation cannot
  resurrect a superseded accepted head):

    {:event-id    string
     :attempt-id  string
     :node-id     string
     :run-id      string
     :status      string
     :revision    string-or-nil
     :occurred-at inst-ms
     :seq         long}

  ## Accepted-head semantics

  The accepted head is a PURE FUNCTION of the disposition history, computed by
  folding the history in DOMAIN ORDER — `(seq, occurred-at, event-id)` — never
  in arrival order. Exactly one attempt is the node's current accepted result:

  - An attempt whose status is accepted/promoted/passed becomes the head,
    superseding any previous head (a promotion REPLACES the prior accepted
    result).
  - A rejection of the CURRENT head clears the head. It does NOT resurrect the
    superseded previous head.
  - A rejection of a NON-head attempt leaves the head untouched.

  Because the fold is over domain-ordered history, the result is identical
  whether the facts arrive in order or out of order. Dedup is by `event_id`:
  a replayed disposition updates its stored event in place and cannot change
  the fold's outcome.

  `accepted` spend is the sum of contributions attributed to the current
  head. A contribution with an explicit `attempt-id` pointer counts iff that
  attempt is the current head. A contribution with NO pointer (legacy facts
  that predate `usage.pricing[attempt_id]`) counts iff the node currently has
  ANY accepted head — the documented legacy fallback.

  ## Order independence

  Every function is a pure fold over the state, so the derived totals depend
  only on the SET of facts, not on the arrival order of usage vs disposition.")

;; ---------------------------------------------------------------------------
;; Status classification
;; ---------------------------------------------------------------------------

(def accepted-statuses
  "Attempt statuses that make an attempt the node's accepted head."
  #{"accepted" "promoted" "passed"})

(defn accepted-status?
  "True when `status` denotes an accepted/promoted/passed attempt."
  [status]
  (contains? accepted-statuses status))

(defn rejected-status?
  "True when `status` denotes a rejection/revocation of an attempt."
  [status]
  (= "rejected" status))

;; ---------------------------------------------------------------------------
;; Time helpers
;; ---------------------------------------------------------------------------

(defn parse-instant-ms
  "Parse an ISO-8601 offset date-time string to epoch millis, or nil."
  [s]
  (try
    (when s
      (.toEpochMilli (.toInstant (java.time.ZonedDateTime/parse
                                  (str s)
                                  java.time.format.DateTimeFormatter/ISO_OFFSET_DATE_TIME))))
    (catch Exception _ nil)))

(defn utc-hour
  "Return the original UTC hour bucket for an epoch-millis instant as
  \"YYYY-MM-DDTHH:00:00Z\". Returns nil for a nil instant."
  [inst-ms]
  (when inst-ms
    (str (.truncatedTo (java.time.Instant/ofEpochMilli (long inst-ms))
                       java.time.temporal.ChronoUnit/HOURS))))

;; ---------------------------------------------------------------------------
;; State construction
;; ---------------------------------------------------------------------------

(defn empty-state
  "Return an empty accounting state."
  []
  {:contributions {}
   :dispositions {}
   :lifecycle {}})

(defn- contribution
  "Build a normalized contribution map from a usage domain event."
  [{:keys [event-id attempt-id gross estimated actual execution wall occurred-at]}]
  {:event-id event-id
   :attempt-id attempt-id
   :gross (double (or gross 0.0))
   :estimated (double (or estimated 0.0))
   :actual (double (or actual 0.0))
   :execution (double (or execution 0.0))
   :wall (double (or wall 0.0))
   :occurred-at occurred-at
   :hour (utc-hour occurred-at)})

(defn- disposition
  "Build a normalized disposition map from an attempt domain event."
  [{:keys [event-id attempt-id node-id run-id status revision occurred-at seq]}]
  {:event-id event-id
   :attempt-id attempt-id
   :node-id node-id
   :run-id run-id
   :status status
   :revision revision
   :occurred-at occurred-at
   :seq (long (or seq 0))})

;; ---------------------------------------------------------------------------
;; Accepted head (pure function of the ordered disposition history)
;; ---------------------------------------------------------------------------

(defn- disposition-order
  "Domain-order key for a disposition: (seq, occurred-at, event-id).

  Deterministic ties on event-id keep the fold stable across replays."
  [d]
  [(long (or (:seq d) 0))
   (long (or (:occurred-at d) 0))
   (str (:event-id d))])

(defn ordered-dispositions
  "Return the state's disposition events sorted in DOMAIN order."
  [state]
  (sort-by disposition-order (vals (:dispositions state))))

(defn accepted-head
  "Compute the accepted head as a pure fold over the DOMAIN-ORDERED disposition
  history.

  - accepted/promoted/passed → this attempt becomes the head.
  - rejected → clears the head ONLY when it is the current head; a rejection
    of a non-head attempt leaves the head untouched (and never resurrects a
    superseded head).
  - any other status (failed, started, …) → head unchanged.

  Because the fold is over domain-ordered history, the result is independent
  of the arrival order of the disposition events."
  [state]
  (reduce (fn [head d]
            (cond
              (accepted-status? (:status d)) (:attempt-id d)
              (rejected-status? (:status d)) (when-not (= head (:attempt-id d)) head)
              :else head))
          nil
          (ordered-dispositions state)))

(defn- with-accepted-head
  "Return a NEW state whose stored `:accepted-head` is the head derived from
  the state's disposition history. The head is stored (not only derived) so
  callers — including the immutable controller probe — can read it directly;
  it is always recomputed from the full ordered history, so it never depends
  on arrival order."
  [state]
  (assoc state :accepted-head (accepted-head state)))

;; ---------------------------------------------------------------------------
;; Event application
;; ---------------------------------------------------------------------------

(defn- with-identity
  "Stamp the node's user/node identity from an event into the state. Event
  identity wins over previously stored identity; a disposition never moves
  identity, so the stored identity is always the one carried by the usage
  facts (the Adapter does not patch identity after domain calls)."
  [state {:keys [user-id node-id]}]
  (cond-> state
    user-id (assoc :user-id user-id)
    node-id (assoc :node-id node-id)))

(defn apply-usage
  "Apply a usage domain event to the state, returning a NEW state.

  Dedup is by `event_id`: a replayed usage updates its contribution in place.
  `:attempt-id` is the PRIMARY pointer (`usage.pricing[\"attempt_id\"]`); nil
  means the legacy missing-pointer fallback applies at fold time. The usage
  fact's user/node identity is carried in the state."
  [state event]
  (let [event-id (:event-id event)
        stamped (with-identity state event)]
    (if (nil? event-id)
      stamped
      (assoc-in stamped [:contributions event-id] (contribution event)))))

(defn apply-attempt
  "Apply an attempt disposition domain event to the state, returning a NEW state.

  The disposition history is keyed by `event_id` (dedup): a replayed
  disposition updates its stored event in place. The accepted head is then
  recomputed from the FULL ordered history, so it never depends on arrival
  order."
  [state event]
  (let [event-id (:event-id event)]
    (if (nil? event-id)
      state
      (-> state
          (assoc-in [:dispositions event-id] (disposition event))
          with-accepted-head))))

(defn apply-lifecycle
  "Apply a run-lifecycle domain event to the state, returning a NEW state.

  `:status` started sets `:started-at`; completed/failed sets
  `:completed-at`. Lifecycle timestamps are authoritative for run wall-clock."
  [state {:keys [status occurred-at]}]
  (case status
    "started" (assoc-in state [:lifecycle :started-at] occurred-at)
    ("completed" "failed") (assoc-in state [:lifecycle :completed-at] occurred-at)
    state))

(defn apply-event
  "Dispatch a normalized domain event by `:kind` (\"usage\", \"attempt\",
  \"lifecycle\")."
  [state {:keys [kind] :as event}]
  (case kind
    "usage" (apply-usage state event)
    "attempt" (apply-attempt state event)
    "lifecycle" (apply-lifecycle state event)
    state))

(defn apply-events
  "Fold a sequence of domain events into a state."
  [state events]
  (reduce apply-event state events))

;; ---------------------------------------------------------------------------
;; Derived snapshots
;; ---------------------------------------------------------------------------

(defn latest-disposition
  "Return the node's latest disposition (by DOMAIN order), or nil."
  [state]
  (last (ordered-dispositions state)))

(defn contribution-accepted?
  "True when a contribution counts toward accepted spend.

  A POINTERED contribution (it carries `usage.pricing[attempt_id]`) counts
  iff its attempt is the current accepted head — per-attempt attribution.

  A POINTER-LESS contribution (a legacy fact that predates
  `usage.pricing[attempt_id]`) uses the documented legacy fallback: it counts
  iff the node's LATEST disposition (by domain order) is an accepted status.
  This preserves the pre-pointer node-level semantics for old facts without
  letting a pointer-less fact mask a per-attempt head."
  [head latest-disposition contribution]
  (let [pointer (:attempt-id contribution)]
    (if pointer
      (= pointer head)
      (accepted-status? (:status latest-disposition)))))

(defn node-metrics
  "Fold a node's accounting state into a metrics map.

  gross/estimated/actual/execution sum over ALL contributions; accepted sums
  only accepted contributions; wall is the max contribution wall."
  [state]
  (let [head (accepted-head state)
        latest (latest-disposition state)
        contributions (vals (:contributions state))]
    (reduce
     (fn [acc c]
       (-> acc
           (update :gross + (:gross c))
           (update :estimated + (:estimated c))
           (update :actual + (:actual c))
           (update :execution + (:execution c))
           (update :wall max (:wall c))
           (cond-> (contribution-accepted? head latest c)
             (update :accepted + (:gross c)))))
     {:gross 0.0 :accepted 0.0 :estimated 0.0 :actual 0.0
      :execution 0.0 :wall 0.0}
     contributions)))

;; ---------------------------------------------------------------------------
;; Run snapshot state (plain maps)
;; ---------------------------------------------------------------------------

(defn empty-run-state
  "Return an empty run accounting state: no node snapshots, empty lifecycle."
  []
  {:nodes {} :lifecycle {}})

(defn apply-run-node
  "Apply one node's current metrics snapshot to the run state, REPLACING the
  node's prior entry (re-emission replaces instead of double-counting)."
  [state node-id metrics]
  (if (nil? node-id)
    state
    (assoc-in state [:nodes node-id] metrics)))

(defn run-metrics
  "Fold a run accounting state (`:nodes` of per-node REPLACEMENT metric
  snapshots plus `:lifecycle`) into a run metrics map.

  gross/estimated/actual/execution/accepted sum over nodes; wall follows the
  run lifecycle elapsed wall-clock when both timestamps are present, otherwise
  the max node wall. The run `accepted` is the SUM of per-node accepted
  snapshots, never a single latest run status."
  [run-state]
  (let [summed (reduce
                (fn [acc m]
                  (-> acc
                      (update :gross + (:gross m))
                      (update :accepted + (:accepted m))
                      (update :estimated + (:estimated m))
                      (update :actual + (:actual m))
                      (update :execution + (:execution m))
                      (update :wall max (:wall m))))
                {:gross 0.0 :accepted 0.0 :estimated 0.0 :actual 0.0
                 :execution 0.0 :wall 0.0}
                (vals (:nodes run-state)))
        lifecycle (:lifecycle run-state)
        started (:started-at lifecycle)
        completed (:completed-at lifecycle)
        lifecycle-wall (when (and started completed)
                         (/ (double (- completed started)) 1000.0))]
    (assoc summed :wall (double (or lifecycle-wall (:wall summed))))))

(defn hour-metrics
  "Fold contributions into per-UTC-hour metrics for a user.

  Returns a map of hour-string → metrics map. Each contribution is bucketed by
  its ORIGINAL `usage.occurred_at` hour, so a late disposition updates the
  original usage hour without moving the whole node's cost. Accepted follows
  the same per-attempt head rule as `node-metrics`."
  [state]
  (let [head (accepted-head state)
        latest (latest-disposition state)]
    (reduce
     (fn [acc c]
       (let [hour (:hour c)]
         (if (nil? hour)
           acc
           (let [m (get acc hour {:gross 0.0 :accepted 0.0 :estimated 0.0
                                  :actual 0.0 :execution 0.0 :wall 0.0})]
             (assoc acc hour
                    (-> m
                        (update :gross + (:gross c))
                        (update :estimated + (:estimated c))
                        (update :actual + (:actual c))
                        (update :execution + (:execution c))
                        (update :wall max (:wall c))
                        (cond-> (contribution-accepted? head latest c)
                          (update :accepted + (:gross c)))))))))
     {}
     (vals (:contributions state)))))

;; ---------------------------------------------------------------------------
;; User-hour snapshot fold
;; ---------------------------------------------------------------------------

(defn user-hour-metrics
  "Fold per-node User-hour REPLACEMENT maps into one User-hour snapshot.

  `node-hours` is a map of node-id → (hour-string → metrics map), where each
  node's hour map is the REPLACEMENT view produced by `hour-metrics` (the
  Adapter replaces a node's whole hour map on re-emission before folding).
  Costs sum once per ORIGINAL hour across nodes; wall takes the MAXIMUM across
  nodes; accepted follows the per-node accepted totals. Because each node's
  entry replaces its predecessor, re-emission never double-counts."
  [node-hours]
  (reduce
   (fn [acc [_node-id hour-map]]
     (reduce
      (fn [acc [hour m]]
        (let [cur (get acc hour {:gross 0.0 :accepted 0.0 :estimated 0.0
                                 :actual 0.0 :execution 0.0 :wall 0.0})]
          (assoc acc hour
                 (-> cur
                     (update :gross + (:gross m))
                     (update :accepted + (:accepted m))
                     (update :estimated + (:estimated m))
                     (update :actual + (:actual m))
                     (update :execution + (:execution m))
                     (update :wall max (:wall m))))))
      acc
      hour-map))
   {}
   node-hours))
