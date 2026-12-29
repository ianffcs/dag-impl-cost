(ns impl-dag.observability
  "OBS-13: Telemetry failure isolation wrappers for the observability subsystem.

  Port of the Python ``feature_run.py`` safe_* helpers and the
  ``telemetry_isolated`` decorator.  Every safe_* wrapper catches all
  exceptions, logs a warning via ``*err*``, and returns nil (never raises).
  ``telemetry-isolated`` is a Clojure macro that wraps a function body in
  try/catch with the same contract.

  These wrappers depend on the newly ported
  ``observability.events/emit-event`` and ``observability.user-runs``
  functions from the OBS-13 events-emission-core and user-run-remaining-behavior
  nodes."
  (:require [clojure.set :as set]
            [clojure.string :as str]
            [observability.events :as events]
            [observability.user-runs :as user-runs]))

;; ---------------------------------------------------------------------------
;; Internal logging helper — no dependency on clojure.tools.logging
;; ---------------------------------------------------------------------------

(defn log-warn
  "Write a warning message to *err*.
  When an exception is provided, prints its message and stack trace."
  ([msg]
     (.write *err* (str "[observability] WARN: " msg "\n"))
     (.flush *err*))
  ([e msg]
     (.write *err* (str "[observability] WARN: " msg " -- " (.getMessage ^Throwable e) "\n"))
     (.printStackTrace ^Throwable e (java.io.PrintWriter. *err*))
     (.flush *err*)))

;; ---------------------------------------------------------------------------
;; outbox-dir-for-feature
;; ---------------------------------------------------------------------------

(defn outbox-dir-for-feature
  "Resolve the outbox directory for a feature run.

  Returns ``explicit-outbox-dir`` when it is a non-nil non-empty string,
  otherwise ``<out-dir>/.observability``.

  Performs NO filesystem mutation, NO user-run creation, and never raises
  for a missing identity.  This is the single resolver both old and new runs
  use.

  Python oracle: ``feature_run.outbox_dir_for_feature(out_dir, explicit_outbox_dir=None)``"
  [out-dir & {:keys [explicit-outbox-dir]}]
  (if (and explicit-outbox-dir (not (str/blank? explicit-outbox-dir)))
    explicit-outbox-dir
    (str out-dir "/.observability")))

;; ---------------------------------------------------------------------------
;; safe-emit-event
;; ---------------------------------------------------------------------------

(defn safe-emit-event
  "Emit an observability event, logging warnings on failure.

  Never raises — telemetry failure must not affect DAG execution.

  Parameters
  ----------
  fs : io/FileSystem
    The filesystem adapter.
  outbox-dir : string
    The outbox directory path.
  event-type : string
    Dot-separated event type, e.g. \"run:feat-1:started\".
  run-id : string
    UUID string or \"unknown\".
  user-id : string
    String or \"unknown\".
  fact-key : string
    Canonical fact-key string.
  payload : map
    Type-specific fields.

  Returns the allocated sequence number (int) on success, or nil on failure.

  Python oracle: ``feature_run.safe_emit_event(outbox_dir, event_type, run_id, user_id, fact_key, payload)``"
  ([fs outbox-dir event-type run-id user-id fact-key payload]
   (safe-emit-event fs outbox-dir event-type run-id user-id fact-key payload nil))
  ([fs outbox-dir event-type run-id user-id fact-key payload clock]
   (try
     (events/emit-event fs outbox-dir event-type (or run-id "unknown") (or user-id "unknown")
                        fact-key payload clock)
     (catch Exception e
       (log-warn e "emit-event failed")
       nil))))

;; ---------------------------------------------------------------------------
;; telemetry-isolated macro
;; ---------------------------------------------------------------------------

(defmacro telemetry-isolated
  "Wrap a function body so any exception is logged, never raised.

  Telemetry failure must not affect DAG execution, including programming
  errors inside helpers that build payloads before reaching ``safe-emit-event``.

  Usage:
    (defn my-telemetry-helper
      [arg1 arg2]
      (telemetry-isolated
        ;; body that may throw
        ...))

  Python oracle: ``feature_run.telemetry_isolated(fn)`` decorator."
  [& body]
  `(try
     ~@body
     (catch Exception e#
       (log-warn e# "telemetry-isolated function failed")
       nil)))

;; ---------------------------------------------------------------------------
;; safe-reconcile-events
;; ---------------------------------------------------------------------------

(defn safe-reconcile-events
  "Reconcile known facts against the outbox, logging warnings on failure.

  Never raises — telemetry failure must not affect DAG execution.

  Parameters
  ----------
  fs : io/FileSystem
    The filesystem adapter.
  outbox-dir : string
    The outbox directory path.
  known-facts : seq of maps
    Each map has at least :fact-key, :event-type, :run-id, :user-id, :payload.

  Returns the seq of emitted envelopes on success, or nil on failure.

  Python oracle: ``feature_run.safe_reconcile_events(outbox_dir, known_facts)``"
  ([fs outbox-dir known-facts]
   (safe-reconcile-events fs outbox-dir known-facts nil))
  ([fs outbox-dir known-facts clock]
   (try
     (events/reconcile-events fs outbox-dir known-facts clock)
     (catch Exception e
       (log-warn e "reconcile-events failed")
       nil))))

;; ---------------------------------------------------------------------------
;; safe-create-user-run
;; ---------------------------------------------------------------------------

(defn safe-create-user-run
  "Create or retrieve a user run, logging warnings on failure.

  Never raises — telemetry failure must not affect DAG execution.

  Parameters
  ----------
  system : map
    The system map containing :clock, :uuids, :user-run-repository, and
    optionally :user-run-root and :filesystem.
  input : map
    Map with :user-id and :request-id strings.

  Returns the result map on success, or nil on failure.

  Python oracle: ``feature_run.safe_create_user_run(root, user_id, request_id, explicit_outbox_dir=None)``"
  [system input]
  (try
    (user-runs/create-user-run! system input)
    (catch Exception e
      (log-warn e "create-user-run! failed")
      nil)))

;; ---------------------------------------------------------------------------
;; safe-update-user-run-status
;; ---------------------------------------------------------------------------

(defn safe-update-user-run-status
  "Update user-run status, logging warnings on failure.

  Never raises — telemetry failure must not affect DAG execution.

  Parameters
  ----------
  fs : io/FileSystem
    The filesystem adapter.
  root : string
    The user-run root directory.
  run-id : string
    The run UUID string.
  status : keyword
    The new status keyword (e.g. :running, :completed, :failed).

  Returns the updated record map on success, or nil on failure.

  Python oracle: ``feature_run.safe_update_user_run_status(root, run_id, status)``"
  [fs root run-id status]
  (try
    (user-runs/update-user-run-status! fs root run-id status)
    (catch Exception e
      (log-warn e "update-user-run-status! failed")
      nil)))

;; ---------------------------------------------------------------------------
;; user-run-identity
;; ---------------------------------------------------------------------------

(defn user-run-identity
  "Extract (run-id, user-id, outbox-dir) from a feature record map.

  Returns {:keys [run-id user-id outbox-dir]} where each value may be nil.
  Pure function with no side effects.

  Python oracle: ``feature_run.user_run_identity(feature)``"
  [feature]
  {:run-id     (get feature "run_id")
   :user-id    (get feature "user_id")
   :outbox-dir (get feature "outbox_dir")})

;; ---------------------------------------------------------------------------
;; enrich-status-with-identity
;; ---------------------------------------------------------------------------

(defn enrich-status-with-identity
  "Add run-id and user-id to a status document when available (non-nil).

  Returns the (possibly updated) status-doc.  Pure function with no side effects.

  Python oracle: ``feature_run.enrich_status_with_identity(status_doc, run_id, user_id)``"
  [status-doc run-id user-id]
  (cond-> status-doc
    run-id  (assoc "run_id" run-id)
    user-id (assoc "user_id" user-id)))

;; ---------------------------------------------------------------------------
;; enrich-verdict-with-identity
;; ---------------------------------------------------------------------------

(defn enrich-verdict-with-identity
  "Add run-id and user-id to a verdict when available (non-nil).

  Returns the (possibly updated) verdict.  Pure function with no side effects.

  Python oracle: ``feature_run.enrich_verdict_with_identity(verdict, run_id, user_id)``"
  [verdict run-id user-id]
  (cond-> verdict
    run-id  (assoc "run_id" run-id)
    user-id (assoc "user_id" user-id)))

;; ---------------------------------------------------------------------------
;; emit-run-event
;; ---------------------------------------------------------------------------

(defn emit-run-event
  "Emit a ``run:<feature-id>:<event-suffix>`` event.

  Parameters
  ----------
  fs : io/FileSystem
    The filesystem adapter.
  outbox-dir : string
    The outbox directory path.
  feature-id : string
    The feature identifier.
  run-id : string or nil
    UUID string or nil (defaults to \"unknown\").
  user-id : string or nil
    String or nil (defaults to \"unknown\").
  event-suffix : string
    The event suffix, e.g. \"started\", \"completed\".
  payload : map
    Type-specific fields.

  Returns the allocated sequence number (int) on success, or nil on failure.

  Python oracle: ``feature_run.emit_run_event(outbox_dir, feature_id, run_id, user_id, event_suffix, payload)``"
  [fs outbox-dir feature-id run-id user-id event-suffix payload]
  (let [fact-key (str "run:" feature-id ":" event-suffix)
        event-type fact-key]
    (safe-emit-event fs outbox-dir event-type run-id user-id fact-key payload)))

;; ---------------------------------------------------------------------------
;; emit-node-event
;; ---------------------------------------------------------------------------

(defn emit-node-event
  "Emit a ``node:<feature-id>:<node-id>:<event-suffix>`` event.

  Python oracle: ``feature_run.emit_node_event(outbox_dir, feature_id, node_id, run_id, user_id, event_suffix, payload)``"
  [fs outbox-dir feature-id node-id run-id user-id event-suffix payload]
  (let [fact-key (str "node:" feature-id ":" node-id ":" event-suffix)
        event-type fact-key]
    (safe-emit-event fs outbox-dir event-type run-id user-id fact-key payload)))

;; ---------------------------------------------------------------------------
;; emit-attempt-event
;; ---------------------------------------------------------------------------

(defn emit-attempt-event
  "Emit an ``attempt:<revision-id>:<attempt-id>:<event-suffix>`` event.

  Python oracle: ``feature_run.emit_attempt_event(outbox_dir, revision_id, attempt_id, run_id, user_id, event_suffix, payload)``"
  [fs outbox-dir revision-id attempt-id run-id user-id event-suffix payload]
  (let [fact-key (str "attempt:" revision-id ":" attempt-id ":" event-suffix)
        event-type fact-key]
    (safe-emit-event fs outbox-dir event-type run-id user-id fact-key payload)))

;; ---------------------------------------------------------------------------
;; emit-verification-event
;; ---------------------------------------------------------------------------

(defn emit-verification-event
  "Emit a ``verification:<revision-id>:<verification-attempt-id>:<event-suffix>`` event.

  Python oracle: ``feature_run.emit_verification_event(outbox_dir, revision_id, verification_attempt_id, run_id, user_id, event_suffix, payload)``"
  [fs outbox-dir revision-id verification-attempt-id run-id user-id event-suffix payload]
  (let [fact-key (str "verification:" revision-id ":" verification-attempt-id ":" event-suffix)
        event-type fact-key]
    (safe-emit-event fs outbox-dir event-type run-id user-id fact-key payload)))

;; ---------------------------------------------------------------------------
;; emit-speculative-event
;; ---------------------------------------------------------------------------

(defn emit-speculative-event
  "Emit a ``speculative:<node-id>:<attempt-id>:<event-suffix>`` event.

  Python oracle: ``feature_run.emit_speculative_event(outbox_dir, node_id, attempt_id, run_id, user_id, event_suffix, payload)``"
  [fs outbox-dir node-id attempt-id run-id user-id event-suffix payload]
  (let [fact-key (str "speculative:" node-id ":" attempt-id ":" event-suffix)
        event-type fact-key]
    (safe-emit-event fs outbox-dir event-type run-id user-id fact-key payload)))

;; ---------------------------------------------------------------------------
;; emit-promote-event
;; ---------------------------------------------------------------------------

(defn emit-promote-event
  "Emit a ``promote:<attempt-id>:<event-suffix>`` event.

  Python oracle: ``feature_run.emit_promote_event(outbox_dir, attempt_id, run_id, user_id, event_suffix, payload)``"
  [fs outbox-dir attempt-id run-id user-id event-suffix payload]
  (let [fact-key (str "promote:" attempt-id ":" event-suffix)
        event-type fact-key]
    (safe-emit-event fs outbox-dir event-type run-id user-id fact-key payload)))

;; ---------------------------------------------------------------------------
;; emit-reject-event
;; ---------------------------------------------------------------------------

(defn emit-reject-event
  "Emit a ``reject:<attempt-id>:<event-suffix>`` event.

  Python oracle: ``feature_run.emit_reject_event(outbox_dir, attempt_id, run_id, user_id, event_suffix, payload)``"
  [fs outbox-dir attempt-id run-id user-id event-suffix payload]
  (let [fact-key (str "reject:" attempt-id ":" event-suffix)
        event-type fact-key]
    (safe-emit-event fs outbox-dir event-type run-id user-id fact-key payload)))

;; ---------------------------------------------------------------------------
;; Stage metric fields
;; ---------------------------------------------------------------------------

(def stage-metric-fields
  "Set of required payload keys for stage-metric events.

  Python oracle: ``feature_run._STAGE_METRIC_FIELDS``"
  #{"node_id" "stage" "model" "input_tokens" "output_tokens"
    "duration_seconds" "wall_seconds" "estimated_cost_usd" "actual_cost_usd"
    "status" "pricing"})

;; ---------------------------------------------------------------------------
;; emit-stage-metric-event
;; ---------------------------------------------------------------------------

(defn emit-stage-metric-event
  "Emit a ``stage-metric:<feature-id>:<node-id>:<stage>[:attempt-<n>]`` event.

  The optional trailing `attempt` makes the key per attempt (see
  `stage-metric-fact-key`).

  ``stage`` must be one of \"plan\", \"exec\", or \"verification\".

  ``payload`` must be a dict containing exactly the stage-metric fields:
  node_id, stage, model, input_tokens, output_tokens, duration_seconds,
  wall_seconds, estimated_cost_usd, actual_cost_usd, status (\"success\" |
  \"failure\"), and pricing.

  Validates stage and payload fields before emission.  Raises an exception
  (not caught by telemetry-isolated) on invalid input — the caller is expected
  to wrap this in telemetry-isolated when appropriate.

  Returns the allocated sequence number (int) on success, or nil on failure.

  Python oracle: ``feature_run.emit_stage_metric_event(outbox_dir, feature_id, node_id, run_id, user_id, stage, payload)``"
  ([fs outbox-dir feature-id node-id run-id user-id stage payload]
   (emit-stage-metric-event fs outbox-dir feature-id node-id run-id user-id stage payload nil))
  ([fs outbox-dir feature-id node-id run-id user-id stage payload attempt]
  (when-not (contains? #{"plan" "exec" "verification"} stage)
    (throw (ex-info (str "stage must be 'plan', 'exec', or 'verification', got " (pr-str stage))
                    {:stage stage})))
  (let [payload-keys (set (keys payload))
        extra (set/difference payload-keys stage-metric-fields)
        missing (set/difference stage-metric-fields payload-keys)]
    (when (seq extra)
      (throw (ex-info (str "unexpected payload fields: " (sort extra))
                      {:extra extra})))
    (when (seq missing)
      (throw (ex-info (str "missing payload fields: " (sort missing))
                      {:missing missing})))
    (let [fact-key (cond-> (str "stage-metric:" feature-id ":" node-id ":" stage)
                     (some? attempt) (str ":attempt-" attempt))
          event-type fact-key]
      (safe-emit-event fs outbox-dir event-type run-id user-id fact-key payload)))))

;; ---------------------------------------------------------------------------
;; fact-key derivation helpers (pure, for testing)
;; ---------------------------------------------------------------------------

(defn run-fact-key
  "Derive the fact-key for a run event.

  Python oracle: ``f\"run:{feature_id}:{event_suffix}\"``"
  [feature-id event-suffix]
  (str "run:" feature-id ":" event-suffix))

(defn node-fact-key
  "Derive the fact-key for a node event.

  Python oracle: ``f\"node:{feature_id}:{node_id}:{event_suffix}\"``"
  [feature-id node-id event-suffix]
  (str "node:" feature-id ":" node-id ":" event-suffix))

(defn attempt-fact-key
  "Derive the fact-key for an attempt event.

  Python oracle: ``f\"attempt:{revision_id}:{attempt_id}:{event_suffix}\"``"
  [revision-id attempt-id event-suffix]
  (str "attempt:" revision-id ":" attempt-id ":" event-suffix))

(defn verification-fact-key
  "Derive the fact-key for a verification event.

  Python oracle: ``f\"verification:{revision_id}:{verification_attempt_id}:{event_suffix}\"``"
  [revision-id verification-attempt-id event-suffix]
  (str "verification:" revision-id ":" verification-attempt-id ":" event-suffix))

(defn speculative-fact-key
  "Derive the fact-key for a speculative event.

  Python oracle: ``f\"speculative:{node_id}:{attempt_id}:{event_suffix}\"``"
  [node-id attempt-id event-suffix]
  (str "speculative:" node-id ":" attempt-id ":" event-suffix))

(defn promote-fact-key
  "Derive the fact-key for a promote event.

  Python oracle: ``f\"promote:{attempt_id}:{event_suffix}\"``"
  [attempt-id event-suffix]
  (str "promote:" attempt-id ":" event-suffix))

(defn reject-fact-key
  "Derive the fact-key for a reject event.

  Python oracle: ``f\"reject:{attempt_id}:{event_suffix}\"``"
  [attempt-id event-suffix]
  (str "reject:" attempt-id ":" event-suffix))

(defn stage-metric-fact-key
  "Derive the fact-key for a stage-metric event.

  Python oracle: ``f\"stage-metric:{feature_id}:{node_id}:{stage}\"``.

  With an `attempt` (the stage runner's per-stage attempt counter, which keeps
  increasing across re-runs) the key gains a trailing ``:attempt-<n>`` segment so
  each attempt is its own fact: a retry/re-run with different metrics no longer
  collides with the stored fact, while an identical replay still dedupes.  A nil
  attempt yields the legacy key.  Consumers only match the ``stage-metric:``
  prefix, so the extra segment is compatible."
  ([feature-id node-id stage]
   (str "stage-metric:" feature-id ":" node-id ":" stage))
  ([feature-id node-id stage attempt]
   (cond-> (stage-metric-fact-key feature-id node-id stage)
     (some? attempt) (str ":attempt-" attempt))))