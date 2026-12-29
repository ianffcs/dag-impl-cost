(ns observability.io
  "OBS-02: Narrow IO protocols for the observability subsystem.

  Defines the minimal protocols for time, identity, persistence,
  offset tracking, event publishing, and schema registry operations.
  Each protocol has a single method with minimal surface area.

  Fakes are in `observability.fakes`.")

;; ---------------------------------------------------------------------------
;; Clock
;; ---------------------------------------------------------------------------

(defprotocol Clock
  "Abstract time source.  Production: (reify Clock (now [this] (Instant/now)))."
  (now [this] "Return the current java.time.Instant."))

;; ---------------------------------------------------------------------------
;; UuidGenerator
;; ---------------------------------------------------------------------------

(defprotocol UuidGenerator
  "Abstract UUID source.  Production: (reify UuidGenerator (next-uuid [this] (java.util.UUID/randomUUID)))."
  (next-uuid [this] "Return a java.util.UUID."))

;; ---------------------------------------------------------------------------
;; UserRunRepository
;; ---------------------------------------------------------------------------

(defprotocol UserRunRepository
  "Persistence for user runs.

  insert-run! returns {:ok? true :run <UserRun>} on success.  On a duplicate
  request-id the canonical JDBC adapter returns {:ok? true :created? false
  :run <existing UserRun>}; legacy adapters may instead return
  {:ok? false :error :duplicate-request-id} — callers that must resolve a
  duplicate deterministically (e.g. create-user-run!) fall back to
  find-run-by-request-id.

  settle-run-event! is the consumer projection settlement for one
  run-lifecycle event keyed by request-id.  It returns
  {:status <kw> :run <canonical UserRun>} where <kw> is:

    :created  — no stored row; the event created it
    :updated  — same run/user identity, newer-or-equal occurred-at;
                only status, event identity, and occurred_at advance
    :ignored  — same identity, strictly older occurred-at; no-op
    :rejected — conflicting run/user identity; the stored row is returned
                UNCHANGED (run/user identity can never be overwritten)"
  (insert-run! [this run] "Persist a user run.")
  (find-run [this run-id] "Look up a run by UUID.")
  (find-run-by-request-id [this request-id] "Look up a run by request-id string.")
  (settle-run-event! [this event]
    "Settle one projection event. `event` carries :request-id, :run-id,
    :user-id, :status, :event-id, and :occurred-at (Instant)."))

;; ---------------------------------------------------------------------------
;; OutboxOffsetStore
;; ---------------------------------------------------------------------------

(defprotocol OutboxOffsetStore
  "Persistent offset tracking for outbox sources."
  (read-offset [this source] "Read the last-processed offset for source.")
  (write-offset! [this source offset] "Persist a new offset for source."))

;; ---------------------------------------------------------------------------
;; EventPublisher
;; ---------------------------------------------------------------------------

(defprotocol EventPublisher
  "Abstract event publisher.  Production publishes to Kafka topics."
  (publish! [this topic event] "Publish an event to the given topic."))

;; ---------------------------------------------------------------------------
;; EventStore
;; ---------------------------------------------------------------------------

(defprotocol EventStore
  "Persistence for raw observability events."
  (insert-event! [this event] "Persist an event; returns the inserted record.")
  (find-event-by-id [this event-id] "Look up an event by UUID; returns nil when not found."))

;; ---------------------------------------------------------------------------
;; RollupStore
;; ---------------------------------------------------------------------------

(defprotocol RollupStore
  "Persistence for rollup projections."
  (upsert-node-rollup! [this run-id node-id metrics]
    "Upsert node-level rollup metrics.  metrics is a map with
     :gross-spend-usd, :accepted-spend-usd, :estimated-spend-usd,
     :actual-spend-usd, :execution-seconds, :wall-seconds.")
  (upsert-run-rollup! [this run-id metrics]
    "Upsert run-level rollup metrics.")
  (upsert-user-rollup! [this user-id period-start period-end metrics]
    "Upsert user-hourly rollup metrics."))

;; ---------------------------------------------------------------------------
;; ConsumerOffsetStore
;; ---------------------------------------------------------------------------

(defprotocol ConsumerOffsetStore
  "Persistent offset tracking for Kafka consumers."
  (read-consumer-offset [this topic partition group-id]
    "Read the last-committed offset for (topic, partition, group-id).
     Returns nil when no offset has been committed.")
  (write-consumer-offset! [this topic partition group-id offset]
    "Commit a new offset for (topic, partition, group-id).  Returns nil."))

;; ---------------------------------------------------------------------------
;; SchemaRegistry
;; ---------------------------------------------------------------------------

(defprotocol SchemaRegistry
  "Abstract schema registry.  Production talks to Confluent Schema Registry."
  (register-schema! [this subject schema] "Register a schema under a subject; returns an integer id.")
  (fetch-schema [this subject] "Fetch the latest schema for a subject."))

;; ---------------------------------------------------------------------------
;; FileSystem
;; ---------------------------------------------------------------------------

(defprotocol FileSystem
  "Minimal filesystem adapter for durable user-run artifacts.

  Production: a real-filesystem adapter (observability.filesystem).
  Tests: an in-memory adapter so durable behavior stays deterministic.

  Paths are absolute path strings.  Writes are atomic (temp + rename) so a
  crash never leaves a partially written artifact that a retry would treat
  as complete."
  (mkdirs! [this path]
    "Create `path` and any missing parents as a directory.  Returns path.")
  (write-atomic! [this path content]
    "Write `content` (a string) to `path` atomically (temp file + rename),
     creating parent directories.  Returns path.")
  (read-file [this path]
    "Return the file's content as a string, or nil when it does not exist.")
  (exists? [this path]
    "True when `path` exists (file or directory).")
  (delete! [this path]
    "Delete the file at `path`. Returns true when a file was deleted, false
     when nothing was deleted (missing or a directory).")
  (last-modified [this path]
    "Return the file's last-modification epoch millis, like
     java.io.File.lastModified; 0 when `path` does not exist.")
  (append-line! [this path line]
    "Append `line` followed by a newline to `path`, creating parent
     directories.  Returns path.")
  (acquire-lock! [this path]
    "Try to acquire an exclusive process-safe lock associated with `path`.
     Returns an opaque lock handle on success, or nil when the lock is
     currently held elsewhere.")
  (release-lock! [this handle]
    "Release a lock handle returned by acquire-lock!.  Returns nil.")
  (list-dir [this path]
    "List the contents of a directory.  Returns a map {:dirs [<subdir-names>]
     :files [<file-names>]} where names are basenames (not full paths).
     When `path` does not exist or is not a directory, returns nil."))

(defprotocol AdaptiveFileSystem
  "Owned path and durability operations for an adaptive run store."
  (canonical-path [this path] "Resolve an output directory against the working directory.")
  (private-directory! [this path]
    "Create `path` and any missing parents with mode 0700, set at creation.
     An existing directory keeps its mode. Return false when group or others
     have any access to `path`, true when they have none, and nil when the
     filesystem has no POSIX modes. Reject an existing non-directory.")
  (owned-directory! [this parent name exclusive?]
    "Create an owned direct child directory. Reject symlinks and non-directories.")
  (owned-directory? [this path] "True for an existing non-symlink directory.")
  (read-owned-file [this path] "Return UTF-8 content or nil. Reject symlinks and non-regular files.")
  (write-synced! [this path content] "Atomically write content and fsync file and containing directory.")
  (artifact-fingerprint [this root relative hash?]
    "Require a regular file in the attempt directory with no symlink components. Return SHA-256 when hash? is true.")
  (list-owned-payloads [this root]
    "Return sorted relative paths of regular files recursively under root.
     Reject symlinks and unsupported entries, including root components.")
  (delete-owned-payloads! [this root relative-paths]
    "Validate all relative paths, then delete regular files through owned
     directory descriptors without following symlinks. Return absolute paths.
     Missing files throw; the caller decides whether missing is tolerable."))
