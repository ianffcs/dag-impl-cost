(ns impl-dag.run-lifecycle
  "C03/P03: the Feature run lifecycle — ONE home for run identity, status
  transitions, stage/node facts, legacy metric reconciliation, node cost
  updates, begin/finish ordering, and event payload rules.

  A Feature run lifecycle is the ordered identity, status, node/stage facts,
  cost updates, and completion payloads for a Feature run.  This namespace
  owns that orchestration; `impl-dag.feature` keeps paths, layout,
  status-document shapes, and adaptive projection.

  Everything here ports impl_dag.py (:298-586) and feature_run.py behavior
  through the injected system and the `observability.io/FileSystem` adapter.
  Nothing here raises on telemetry failure: a failing emit must never affect
  DAG execution (Python parity)."
  (:require [clojure.string :as str]
            [impl-dag.cost :as cost]
            [impl-dag.feature :as feature]
            [impl-dag.observability :as obs]
            [observability.events :as events]
            [observability.io :as io]))

;; ---------------------------------------------------------------------------
;; Helpers
;; ---------------------------------------------------------------------------

(defn- with-fs [system fs]
  (if (:fs system) system (assoc system :fs fs)))

(defn- path-join
  "Join `dir` and `name` with the platform separator."
  [dir name]
  (-> dir
      str
      (str/replace #"/+$" "")
      (str java.io.File/separator name)))

(defn- env-outbox
  "OBS_OUTBOX_DIR from the injected env; empty counts as unset
  (Python settings.raw_setting)."
  [system]
  (let [v (get-in system [:env "OBS_OUTBOX_DIR"])]
    (when-not (str/blank? v) v)))

(defn- resolve-outbox
  "Outbox dir: OBS_OUTBOX_DIR, else the dir stamped on the feature, else
  <out-dir>/.observability (Python outbox_dir_for_feature)."
  [system out-dir feature]
  (obs/outbox-dir-for-feature out-dir
                              :explicit-outbox-dir (or (env-outbox system)
                                                       (get feature "outbox_dir"))))

(defn- seconds-since
  "Seconds elapsed from `start` to the injected clock's now, or nil."
  [system start]
  (when (and start (:clock system))
    (/ (.toNanos (java.time.Duration/between start (io/now (:clock system)))) 1e9)))

(defn- emit-fact!
  [system fs outbox-dir feature event-type payload]
  (obs/safe-emit-event fs outbox-dir event-type
                       (get feature "run_id") (get feature "user_id")
                       event-type payload (:clock system)))

;; ---------------------------------------------------------------------------
;; Run identity (Python impl_dag.py :298-319)
;; ---------------------------------------------------------------------------

(defn create-user-run-and-emit!
  "Create or retrieve a user run, store identity in the feature record, and
  emit a ``run:created`` event.

  Parameters
  ----------
  system : map
    The system map (must contain :clock, :uuids, :user-run-repository, and
    optionally :user-run-root and :filesystem for durable artifacts).
  fs : io/FileSystem
    The filesystem adapter (for event emission).
  out-dir : string
    The feature out-dir (for outbox resolution).
  feature : map
    The feature record (may already carry ``run_id``, ``user_id``,
    ``outbox_dir`` from a prior creation).
  user-id : string
    The user identifier.
  request-id : string
    The request identifier for idempotency.

  Returns the (possibly updated) feature record with ``run_id``, ``user_id``,
  and ``outbox_dir`` set.  When the system lacks the required adapters
  (no :clock, :uuids, or :user-run-repository), returns the feature unchanged.

  When safe-create-user-run fails (telemetry isolation), returns the feature
  unchanged — telemetry failure must not affect DAG execution.

  Python oracle: ``feature_run.safe_create_user_run(root, user_id, request_id)``
  + ``feature_run.emit_run_event(outbox_dir, feature_id, run_id, user_id, \"created\", payload)``"
  [system fs out-dir feature user-id request-id]
  (let [system (with-fs system fs)
        input {:user-id user-id :request-id request-id}
        result (obs/safe-create-user-run system input)]
    (if (and result (:ok? result))
      (let [run-id (str (get-in result [:run :run-id]))
            actual-user-id (get-in result [:run :user-id])
            outbox-dir (obs/outbox-dir-for-feature out-dir
                                                   :explicit-outbox-dir
                                                   (get-in result [:run :outbox-dir]))]
        ;; Emit unconditionally: the fact-key makes emission idempotent, and a
        ;; crash between run persistence and the outbox append would otherwise
        ;; lose run:created forever (retry sees created? = false).
        (obs/safe-emit-event fs outbox-dir
                             (str "run:" (get feature "id") ":created")
                             run-id actual-user-id
                             (str "run:" (get feature "id") ":created")
                             {:feature_id (get feature "id")
                              :run_id run-id
                              :user_id actual-user-id
                              :request_id request-id
                              :status "created"}
                             (:clock system))
        ;; Return enriched feature
        (assoc feature
               "run_id" run-id
               "user_id" actual-user-id
               "outbox_dir" outbox-dir))
      ;; Telemetry failure or missing adapters — return unchanged
      feature)))

(defn ensure-run-identity!
  "Persist the user-run identity for a feature exactly once (impl_dag.py
  :298-319).  `opts` {:user-id :request-id} are the CLI fallbacks; the
  feature's own user_id/request_id win.  When both are present and the feature
  has no run_id, creates (or retrieves, idempotently by request id) the user
  run, stamps run_id/user_id/outbox_dir on the feature and rewrites
  feature.json.  Otherwise (old run) returns the feature unchanged.  Never
  raises."
  [system _fs out-dir feature {:keys [user-id request-id]}]
  (let [system (with-fs system _fs)
        user-id (or (get feature "user_id") user-id)
        request-id (or (get feature "request_id") request-id)]
    (if (and (not (str/blank? user-id)) (not (str/blank? request-id))
             (nil? (get feature "run_id")))
      (try
        ;; Python passes out_dir as the user-run root (impl_dag.py:308), so
        ;; <out>/<run_id>/user-run.json and <out>/.observability/identity-map.json.
        (let [sys (cond-> (assoc system :user-run-root out-dir)
                    (and (:fs system) (not (:filesystem system))) (assoc :filesystem (:fs system)))
              result (obs/safe-create-user-run sys {:user-id user-id :request-id request-id})]
          (if (and result (:ok? result))
            (let [stamped (assoc feature
                                 "run_id" (str (get-in result [:run :run-id]))
                                 "user_id" (get-in result [:run :user-id])
                                 "outbox_dir" (obs/outbox-dir-for-feature
                                               out-dir :explicit-outbox-dir (env-outbox system)))]
              (feature/write-json sys (feature/feature-path out-dir) stamped)
              stamped)
            feature))
        (catch Exception e
          (obs/log-warn e "ensure-run-identity! failed")
          feature))
      feature)))

;; ---------------------------------------------------------------------------
;; Status transitions with lifecycle events (Python impl_dag.py :473-586)
;; ---------------------------------------------------------------------------

(defn set-run-status-with-events!
  "Update feature status and emit the run lifecycle event with Python payload
  semantics (impl_dag.py :473-586).

  `opts`:
    :profile :dispatch-mode :node-count  added to the \"started\" payload
    :run-start  Instant; completed/failed (without :error) carry
                duration_seconds = injected clock now - run-start
    :error      failure message; failed carries the truncated error instead of
                a duration
    :outbox-dir explicit outbox override; defaults to OBS_OUTBOX_DIR, the
                feature's stamped outbox_dir, or <out-dir>/.observability

  Cancelled and interrupted statuses (P02/C01) emit run:<fid>:cancelled and
  run:<fid>:interrupted terminal facts; emission is idempotent by fact key.

  The payload also keeps status/run_id/user_id because the run-lifecycle Avro
  schema's status field is non-nullable.  The outbox is resolved from
  OBS_OUTBOX_DIR (system :env), the feature's stamped outbox_dir, or
  <out-dir>/.observability, so legacy features emit too (run/user \"unknown\").
  Returns the updated feature."
  ([system fs out-dir feature status]
   (set-run-status-with-events! system fs out-dir feature status {}))
  ([system fs out-dir feature status opts]
   (let [system (with-fs system fs)
         clock (:clock system)
         updated (if clock
                   (feature/set-status-with-clock system out-dir feature status clock)
                   (feature/set-status system out-dir feature status))
         suffix (case status "running" "started" "done" "completed" "failed" "failed"
                  "cancelled" "cancelled" "interrupted" "interrupted" nil)]
     (when suffix
       (let [fid (get updated "id")
             duration (seconds-since system (:run-start opts))
             payload (cond-> {:feature_id fid
                              :run_id (get updated "run_id")
                              :user_id (get updated "user_id")
                              :status status}
                       (= suffix "started")
                       (merge (into {} (remove (comp nil? val))
                                    {:profile (:profile opts)
                                     :dispatch_mode (:dispatch-mode opts)
                                     :node_count (:node-count opts)}))
                       (= suffix "completed") (cond-> duration (assoc :duration_seconds duration))
                       (= suffix "failed")
                       (cond-> (some? (:error opts)) (assoc :error (events/truncate-error (str (:error opts)))))
                       (and (= suffix "failed") (nil? (:error opts)) duration)
                       (assoc :duration_seconds duration))]
         (emit-fact! system fs (or (:outbox-dir opts) (resolve-outbox system out-dir updated)) updated
                     (str "run:" fid ":" suffix) payload)))
     updated)))

(defn set-status-with-events
  "Update feature status and emit the corresponding run lifecycle event
  (legacy signature; same semantics as `set-run-status-with-events!` with a
  minimal system).

  Emits ``run:<feature-id>:started`` on \"running\",
  ``run:<feature-id>:completed`` on \"done\", and
  ``run:<feature-id>:failed`` on \"failed\".

  Returns the updated feature record.  When the feature lacks ``outbox_dir``
  the event goes to ``<out-dir>/.observability`` (Python parity).  Telemetry
  failure is isolated — a failing emit does not affect the status update."
  ([fs out-dir feature status]
   (set-run-status-with-events! {:fs fs} fs out-dir feature status {}))
  ([fs out-dir feature status clock]
   (set-run-status-with-events! {:fs fs :clock clock} fs out-dir feature status {})))

;; ---------------------------------------------------------------------------
;; Stage/node facts (Python impl_dag.py :321-532)
;; ---------------------------------------------------------------------------

(defn- stage-metric-payload [node stage m status]
  {"node_id" node "stage" stage
   "model" (get m "model")
   "input_tokens" (get m "input_tokens")
   "output_tokens" (get m "output_tokens")
   "duration_seconds" (get m "duration_seconds")
   "wall_seconds" (get m "duration_seconds")
   "estimated_cost_usd" nil "actual_cost_usd" nil
   "status" status "pricing" nil})

(defn publish-node-cost!
  "Write a concise whole-node cumulative cost update to stderr after an
  attempt completes. The caller supplies the routing decision and, for
  adaptive runs, the pinned manifest snapshot. Unknown price/usage/estimate
  stays unavailable; no missing amount is rendered as zero."
  [system _fs out-dir manifest routing node-id attempt-id]
  (try
    (let [system (with-fs system _fs)
          metrics (mapv #(cost/priced-metric % (cost/system-pricing-table system))
                        (feature/stage-metrics system out-dir manifest))
          estimate (get-in routing ["decisions" node-id "cost_estimate" "usd"])
          update (cost/whole-node-update metrics node-id estimate)
          amount (get update "cost_usd")
          delta (get update "delta_usd")
          money (fn [n] (if (number? n) (format "$%.6f" (double n)) "unavailable"))]
      (binding [*out* *err*]
        (println (str "cost-update node=" node-id " attempt=" attempt-id
                      " cost=" (money amount) " status=" (get update "cost_status")
                      " estimated=" (money estimate)
                      " deviation=" (if (some? delta)
                                      (str (if (neg? delta) "-" "+") (money (Math/abs (double delta))))
                                      "unavailable"))))
      update)
    (catch Exception exc
      (obs/log-warn exc "publish-node-cost! failed")
      nil)))

(defn- read-metrics-or-nil [system path]
  (try (feature/read-json system path false) (catch Exception _ nil)))

(defn reconcile-legacy-stage-metrics!
  "Reconcile plan/exec `<node>/<stage>.metrics.json` files against the outbox
  (impl_dag.py :321-369): a missing/unreadable file is skipped, status is
  \"success\" iff exit_code == 0.  Idempotent (fact-key per stage).  Never raises."
  [system fs out-dir feature nodes]
  (try
    (let [system (with-fs system fs)
          facts (vec (for [node nodes
                           stage ["plan" "exec"]
                           :let [m (read-metrics-or-nil
                                    system (path-join (feature/node-dir out-dir node) (str stage ".metrics.json")))]
                           :when (map? m)
                           :let [fk (obs/stage-metric-fact-key (get feature "id") node stage (get m "attempt"))]]
                       {:fact-key fk :event-type fk
                        :run-id (or (get feature "run_id") "unknown")
                        :user-id (or (get feature "user_id") "unknown")
                        :payload (stage-metric-payload node stage m
                                                       (if (= 0 (get m "exit_code")) "success" "failure"))}))]
      (when (seq facts)
        (obs/safe-reconcile-events fs (resolve-outbox system out-dir feature) facts (:clock system))))
    (catch Exception e
      (obs/log-warn e "reconcile-legacy-stage-metrics! failed")
      nil)))

(defn emit-stage-metric!
  "stage-metric:<fid>:<node>:<stage>[:attempt-<n>] (per attempt when the metrics
  file records one) from the stage's metrics file
  (impl_dag.py :372-404, :500-532).  Plan/exec read <node>/<stage>.metrics.json;
  stage \"verification\" reads <out-dir>/verification.metrics.json with node
  \"verification\".  Skips silently when the file is missing or unreadable.
  `status` is \"success\" or \"failure\".  Never raises."
  [system fs out-dir feature node stage status]
  (try
    (let [system (with-fs system fs)
          path (if (= stage "verification")
                 (path-join out-dir "verification.metrics.json")
                 (path-join (feature/node-dir out-dir node) (str stage ".metrics.json")))
          m (read-metrics-or-nil system path)]
      (when (map? m)
        (emit-fact! system fs (resolve-outbox system out-dir feature) feature
                    (obs/stage-metric-fact-key (get feature "id") node stage (get m "attempt"))
                    (stage-metric-payload node stage m status))))
    (catch Exception e (obs/log-warn e "emit-stage-metric! failed") nil)))

;; ---------------------------------------------------------------------------
;; Begin/finish ordering (Python impl_dag.py :298-319, :473-586)
;; ---------------------------------------------------------------------------

(defn begin-run!
  "Run start, in impl_dag.py order (:298-319, :473-483): ensure identity,
  reconcile legacy stage metrics, mark the feature running and emit
  run:<fid>:started (profile, dispatch_mode, node_count).  `opts`:
  {:user-id :request-id :profile :dispatch-mode :nodes}.  Returns
  {:feature <updated> :run-start <Instant>}; pass :run-start to
  finish-run!.  Production caller: the `run` command (OBS-14)."
  [system fs out-dir feature {:keys [profile dispatch-mode nodes] :as opts}]
  (let [system (with-fs system fs)
        feature (ensure-run-identity! system fs out-dir feature opts)
        _ (reconcile-legacy-stage-metrics! system fs out-dir feature nodes)
        run-start (when (:clock system) (io/now (:clock system)))
        updated (set-run-status-with-events! system fs out-dir feature "running"
                                             {:profile profile :dispatch-mode dispatch-mode
                                              :node-count (count nodes)})]
    {:feature updated :run-start run-start}))

(defn finish-run!
  "Run end: status \"done\" or \"failed\" with the Python completed/failed
  payload.  `opts` {:run-start :error}.  Returns the updated feature."
  [system fs out-dir feature status opts]
  (set-run-status-with-events! system fs out-dir feature status opts))

;; ---------------------------------------------------------------------------
;; Node completion facts (Python impl_dag.py :447-469)
;; ---------------------------------------------------------------------------

(defn emit-node-completed!
  "node:<fid>:<node>:completed with tokens summed over the node's stage
  metrics (impl_dag.py :447-459).  opts {:model :duration-seconds}."
  [system fs out-dir feature node {:keys [model duration-seconds]}]
  (try
    (let [system (with-fs system fs)
          metrics (feature/stage-metrics system (feature/node-dir out-dir node))
          total (fn [k] (reduce + 0 (map #(or (get % k) 0) metrics)))]
      (emit-fact! system fs (resolve-outbox system out-dir feature) feature
                  (str "node:" (get feature "id") ":" node ":completed")
                  {"node_id" node "model" model
                   "duration_seconds" duration-seconds
                   "input_tokens" (total "input_tokens")
                   "output_tokens" (total "output_tokens")}))
    (catch Exception e (obs/log-warn e "emit-node-completed! failed") nil)))

(defn emit-node-failed!
  "node:<fid>:<node>:failed with the truncated error (impl_dag.py :465-469)."
  [system fs feature node {:keys [model error out-dir]}]
  (try
    (emit-fact! system fs (resolve-outbox system (or out-dir (get feature "out_dir")) feature) feature
                (str "node:" (get feature "id") ":" node ":failed")
                {"node_id" node "model" model
                 "error" (events/truncate-error (str error))})
    (catch Exception e (obs/log-warn e "emit-node-failed! failed") nil)))
