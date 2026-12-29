(ns observability.user-runs
  "OBS-02/OBS-08/OBS-13: System-first operation for creating user runs.

  Wires together the IO protocols, Malli validation boundary, lifecycle
  kernel, and (when a durable root is injected) durable filesystem
  artifacts into a single entry point: `create-user-run!`.

  OBS-13: Adds identity-map-backed operations:
    update-user-run-status!, find-user-run-by-request-id,
    reconcile-identity-map, outbox-dir-for.

  IDENTITY (authoritative): the repository's unique request-id is the
  identity.  The run id is the UUID PERSISTED by the repository on the
  first insert; on a duplicate race the returned persisted run/UUID is
  adopted.  All artifacts (user-run.json, the outbox event, the MCP
  response) converge on that persisted UUID.

  DURABILITY (optional): when the system carries a `:user-run-root` and a
  `:filesystem` adapter, creation also writes
    <root>/<run-id>/user-run.json
    <root>/.observability/identity-map.json
  atomically and emits a `run:created` outbox event (fact key
  `user-run-created:<run-id>`; an intentional divergence from the Python
  oracle, which emits none, added for the OBS-08 contract), guarded by a
  process-safe lock, and returns `:out-dir`.  When
  no root/adapter is injected (deterministic fake tests) creation is
  DB-only and no `:out-dir` is returned."
  (:require [clojure.data.json :as json]
            [clojure.string :as str]
            [observability.boundary :as boundary]
            [observability.events :as events]
            [observability.io :as io]
            [observability.schema :as schema]))

;; ---------------------------------------------------------------------------
;; Missing adapter error
;; ---------------------------------------------------------------------------

(defn- missing-adapter-error
  "Return an ex-info for a missing adapter key."
  [key]
  (ex-info (str "Missing required adapter: " key)
           {:type ::missing-adapter :key key}))

;; ---------------------------------------------------------------------------
;; UserRunError — structured error for identity-map operations
;; ---------------------------------------------------------------------------

(defn user-run-error?
  "True when `ex` is a UserRunError."
  [ex]
  (and (instance? clojure.lang.ExceptionInfo ex)
       (= ::user-run-error (-> ex ex-data :type))))

(defn- user-run-error
  "Create a UserRunError ex-info with a message matching the Python oracle.
  The message format is: \"user run <run-id> not found at <path>\"."
  [run-id path]
  (ex-info (str "user run " run-id " not found at " path)
           {:type ::user-run-error}))

;; ---------------------------------------------------------------------------
;; Identity map helpers
;; ---------------------------------------------------------------------------

(defn- observability-dir
  "The .observability directory under root."
  [root]
  (str root "/.observability"))

(defn- identity-map-path
  "Path of the identity map: <root>/.observability/identity-map.json."
  [root]
  (str (observability-dir root) "/identity-map.json"))

(defn- identity-lock-path
  "Path of the identity map lock: <root>/.observability/identity.lock."
  [root]
  (str (observability-dir root) "/identity.lock"))

(defn- idempotency-key
  "Build the identity map key from user-id and request-id."
  [user-id request-id]
  (str user-id "::" request-id))

(defn- user-run-path
  "Path of the user-run.json for a run-id under root."
  [root run-id]
  (str root "/" run-id "/user-run.json"))

(defn- read-identity-map
  "Read the identity map from <root>/.observability/identity-map.json.

  Returns {} when the file is missing, empty, or contains invalid JSON.
  Never throws."
  [fs root]
  (let [path (identity-map-path root)]
    (if-let [content (io/read-file fs path)]
      (if (empty? (str/trim content))
        {}
        (try
          (json/read-str content)
          (catch Exception _
            {})))
      {})))

(defn- write-identity-map!
  "Write the identity map to <root>/.observability/identity-map.json
  with JSON indent, matching the Python oracle format."
  [fs root identity-map]
  (let [path (identity-map-path root)]
    (io/mkdirs! fs (observability-dir root))
    (io/write-atomic! fs path (str (json/write-str identity-map :indent true) "\n"))))

(defn- with-identity-lock
  "Run `f` holding the global identity-map lock (<root>/.observability/
  identity.lock).  Spins up to ~2s; throws when the lock is unavailable."
  [fs root f]
  (io/mkdirs! fs (observability-dir root))
  (let [lock (loop [attempt 0]
               (or (io/acquire-lock! fs (identity-lock-path root))
                   (when (< attempt 400)
                     (Thread/sleep 5)
                     (recur (inc attempt)))))]
    (when-not lock
      (throw (ex-info "could not acquire identity-map lock"
                      {:type ::identity-lock-unavailable :root root})))
    (try
      (f)
      (finally
        (io/release-lock! fs lock)))))

;; ---------------------------------------------------------------------------
;; Deterministic identity derived from the persisted run
;; ---------------------------------------------------------------------------

;; ---------------------------------------------------------------------------
;; Durable file layout
;; ---------------------------------------------------------------------------

(defn- run-dir
  "The durable directory for a run: <root>/<run-id>."
  [root run-id]
  (str root "/" run-id))

(defn- user-run-file
  "Path of the durable run record: <root>/<run-id>/user-run.json."
  [root run-id]
  (str (run-dir root run-id) "/user-run.json"))

(defn- lock-target
  "The lock target path guarding creation for a request-id.  The request-id
  is sanitized so it is safe as a filename component."
  [root request-id]
  (str root "/.locks/" (str/replace request-id #"[^A-Za-z0-9._-]" "_")))

(defn- run-record-json
  "Serialize the durable run record (snake_case wire keys, matching the
  documented user-run.json layout)."
  [run]
  (let [created (:created-at run)]
    (str (json/write-str {:schema_version (:schema-version run)
                          :run_id (str (:run-id run))
                          :user_id (:user-id run)
                          :request_id (:request-id run)
                          :created_at (if (instance? java.time.Instant created)
                                        (events/format-instant created)
                                        (str created))
                          :status (name (:status run))}
                         :indent true)
         "\n")))

(declare outbox-dir-for)

(defn- emit-created-event!
  "Emit the OBS-08 `run:created` event for `run` through events/emit-event:
  snake_case envelope, uuid5 event id of the fact key, written under
  outbox.lock with a real sequence number and the injected-clock timestamp.
  The fact key is fixed per run so retries replay idempotently.  Telemetry:
  never throws; a failure only logs a warning (run creation still succeeds)."
  [system fs root run]
  (try
    (let [run-id (str (:run-id run))]
      (events/emit-event fs (outbox-dir-for root run-id) "run:created"
                         run-id (:user-id run)
                         (str "user-run-created:" run-id)
                         {:run_id run-id
                          :user_id (:user-id run)
                          :request_id (:request-id run)
                          ;; Fixed: replay of an existing record must emit the
                          ;; same payload as the original run:created, not the
                          ;; run's current status.
                          :status "created"}
                         (:clock system)))
    (catch Exception e
      (binding [*out* *err*]
        (println "WARNING: run:created emit failed:" (.getMessage e)))
      nil)))

(defn- write-run-artifacts!
  "Write the durable artifacts for `run` under `root` using `fs`.

  user-run.json is written first (atomic), then the identity map entry, then
  the `run:created` event via `emit-created-event!` (idempotent, isolated).
  Returns the run directory.  Throws when a file write fails so the caller
  can report an honest error; a retry converges because all writes are
  idempotent."
  [system fs root run]
  (let [run-id (:run-id run)
        dir (run-dir root run-id)]
    (io/mkdirs! fs dir)
    (io/write-atomic! fs (user-run-file root run-id) (run-record-json run))
    ;; Read-modify-write of the shared identity map under the global identity
    ;; lock (Python `identity.lock`): concurrent creates must not lose entries.
    (with-identity-lock fs root
      (fn []
        (let [identity-map (read-identity-map fs root)
              key (idempotency-key (:user-id run) (:request-id run))]
          ;; Absent or stale (points at another run id): the persisted run is
          ;; authoritative, so (re)point the entry at it (Python self-heal).
          (when (not= (get identity-map key) (str run-id))
            (write-identity-map! fs root (assoc identity-map key (str run-id)))))))
    (emit-created-event! system fs root run)
    dir))

;; ---------------------------------------------------------------------------
;; Create user run
;; ---------------------------------------------------------------------------

(defn- build-run
  "Build a canonical UserRun map for a new insert."
  [run-id now input]
  {:schema-version 1
   :run-id run-id
   :user-id (:user-id input)
   :request-id (:request-id input)
   :created-at now
   :status :created})

(defn- conflicting-user-error
  "Structured error for a request-id whose persisted run has a different user."
  [persisted input]
  {:code :conflicting-user-id
   :message "request-id already exists for a different user"
   :details {:request-id (:request-id input)
             :persisted-user-id (:user-id persisted)
             :requested-user-id (:user-id input)}})

(defn- creation-error
  "Structured error for a durable write failure."
  [run e]
  {:code :durable-write-failed
   :message "failed to write durable user-run artifacts"
   :details {:run-id (str (:run-id run))
             :error (.getMessage ^Exception e)}})

(defn- reconcile-and-return
  "Given an existing/persisted `run`, write any missing durable artifacts
  (idempotently) and return the success map.  When no durable root is
  configured, returns the DB-only success map."
  [system run created?]
  (let [fs (:filesystem system)
        root (:user-run-root system)]
    (if (and fs root)
      (try
        (let [dir (write-run-artifacts! system fs root run)]
          {:ok? true :run run :created? created? :out-dir dir})
        (catch Exception e
          {:ok? false :errors (creation-error run e)}))
      {:ok? true :run run :created? created?})))

(declare read-user-run-json)

(defn- create-file-only-run!
  "Python `create_user_run` over the injected filesystem: under the identity
  lock, look up `user_id::request_id` in the identity map; return the run when
  its user-run.json is readable (created? false), else (absent entry or
  missing record: self-heal) create a fresh run, write user-run.json and
  repoint the map entry."
  [system input]
  (let [fs (:filesystem system)
        root (:user-run-root system)
        key (idempotency-key (:user-id input) (:request-id input))]
    (try
      (with-identity-lock fs root
        (fn []
          (let [identity-map (read-identity-map fs root)
                existing-id (get identity-map key)
                existing (when existing-id
                           (read-user-run-json fs (user-run-path root existing-id)))]
            (if existing
              (do
                ;; Replay run:created (fact key dedupes): a crash between the
                ;; identity-map write and the emit must not lose the event.
                (emit-created-event! system fs root existing)
                {:ok? true :run existing :created? false
                 :out-dir (run-dir root existing-id)})
              (let [run (build-run (io/next-uuid (:uuids system)) (io/now (:clock system)) input)
                    validation (boundary/validate schema/UserRun run)]
                (if-not (:ok? validation)
                  {:ok? false :errors (:errors validation)}
                  (let [run-id (:run-id run)
                        dir (run-dir root run-id)]
                    (io/mkdirs! fs dir)
                    (io/write-atomic! fs (user-run-file root run-id) (run-record-json run))
                    (write-identity-map! fs root (assoc identity-map key (str run-id)))
                    (emit-created-event! system fs root run)
                    {:ok? true :run run :created? true :out-dir dir})))))))
      (catch Exception e
        {:ok? false
         :errors {:code :durable-write-failed
                  :message "failed to create durable user run"
                  :details {:error (.getMessage ^Exception e)}}}))))

(defn create-user-run!
  "Create a user run, returning a result map.

  `system` is a closeable-map (or any map) containing at least:
    :clock        — an io/Clock
    :uuids        — an io/UuidGenerator
    :user-run-repository — an io/UserRunRepository
  and optionally, for durable artifacts:
    :user-run-root — root directory path string
    :filesystem    — an io/FileSystem adapter

  `input` is a map with :user-id and :request-id strings.

  Returns:
    {:ok? true :run <UserRun> :created? true  :out-dir <dir>}  — new run
    {:ok? true :run <UserRun> :created? false :out-dir <dir>}  — existing run
    {:ok? true :run <UserRun> :created? <bool>}               — DB-only (no root)
    {:ok? false :errors <humanized-errors>}                   — invalid input
    {:ok? false :errors <error-map>}                          — conflict/write failure

  Throws ex-info {:type ::missing-adapter :key <key>} when a required
  adapter is missing from the system."
  [system input]
  ;; Validate input before touching any adapters
  (let [validation (boundary/validate schema/CreateUserRunInput input)]
    (if-not (:ok? validation)
      {:ok? false :errors (:errors validation)}

      ;; Input is valid — resolve adapters
      (let [clock (or (:clock system) (throw (missing-adapter-error :clock)))
            uuids (or (:uuids system) (throw (missing-adapter-error :uuids)))
            fs (:filesystem system)
            root (:user-run-root system)
            repo  (or (:user-run-repository system)
                      (when-not (and fs root)
                        (throw (missing-adapter-error :user-run-repository))))
            request-id (:request-id input)]
        (cond
          ;; File-only durable path (no DB repository): the identity map is the
          ;; authority, keyed user_id::request_id, exactly like Python
          ;; create_user_run (the DB schema's UNIQUE(request_id) cannot express
          ;; that key, so the repository path below stays request-id keyed).
          (and (nil? repo) fs root)
          (create-file-only-run! system input)

          :else
        (if (and fs root)
          ;; Durable path: guard creation with a process-safe lock.
          (let [lock (loop [attempt 0]
                       (or (io/acquire-lock! fs (lock-target root request-id))
                           (when (< attempt 400)
                             (Thread/sleep 5)
                             (recur (inc attempt)))))]
            (if-not lock
              {:ok? false
               :errors {:code :lock-unavailable
                        :message "could not acquire creation lock"
                        :details {:request-id request-id}}}
              (try
                (let [existing (io/find-run-by-request-id repo request-id)]
                  (cond
                    ;; Existing run for this request-id
                    existing
                    (if (= (:user-id existing) (:user-id input))
                      (reconcile-and-return system existing false)
                      {:ok? false :errors (conflicting-user-error existing input)})

                    ;; No existing run — insert
                    :else
                    (let [run (build-run (io/next-uuid uuids) (io/now clock) input)
                          run-validation (boundary/validate schema/UserRun run)]
                      (if-not (:ok? run-validation)
                        {:ok? false :errors (:errors run-validation)}
                        (let [insert-result (io/insert-run! repo run)]
                          (if (:ok? insert-result)
                            ;; The persisted run is authoritative (may differ
                            ;; from `run` when we lost an insert race).
                            (let [persisted (:run insert-result)
                                  created? (get insert-result :created? true)]
                              (if (= (:user-id persisted) (:user-id input))
                                (reconcile-and-return system persisted created?)
                                {:ok? false
                                 :errors (conflicting-user-error persisted input)}))
                            {:ok? false :errors (:error insert-result)}))))))
                (finally
                  (io/release-lock! fs lock)))))

          ;; DB-only path (no durable root injected): original behavior.
          (if-let [existing (io/find-run-by-request-id repo request-id)]
            (if (= (:user-id existing) (:user-id input))
              {:ok? true :run existing :created? false}
              {:ok? false :errors (conflicting-user-error existing input)})
            (let [run (build-run (io/next-uuid uuids) (io/now clock) input)
                  run-validation (boundary/validate schema/UserRun run)]
              (if-not (:ok? run-validation)
                {:ok? false :errors (:errors run-validation)}
                (let [insert-result (io/insert-run! repo run)]
                  (if (:ok? insert-result)
                    (let [persisted (:run insert-result)]
                      (if (= (:user-id persisted) (:user-id input))
                        {:ok? true
                         :run persisted
                         :created? (get insert-result :created? true)}
                        {:ok? false
                         :errors (conflicting-user-error persisted input)}))
                    {:ok? false :errors (:error insert-result)})))))))))))

;; ---------------------------------------------------------------------------
;; OBS-13: Identity-map-backed operations
;; ---------------------------------------------------------------------------

(defn- read-raw-user-run
  "Read user-run.json as a raw string-keyed map (Python `_read_user_run`).
  Returns nil when the file is missing or is not valid JSON."
  [fs path]
  (when-let [content (io/read-file fs path)]
    (try
      (let [parsed (json/read-str content)]
        (when (map? parsed) parsed))
      (catch Exception _
        nil))))

(defn- read-user-run-json
  "Read a user-run.json file.  Returns nil when the file is missing or
  contains invalid JSON.  Uses the boundary decode transformer to convert
  snake_case JSON keys to kebab-case Clojure keywords.  A record that parses
  but fails schema decode throws (::user-run-decode-error) instead of being
  reported as missing."
  [fs path]
  (when-let [parsed (read-raw-user-run fs path)]
    (when (seq parsed)
      (let [decoded (boundary/decode schema/UserRun parsed)]
        (if (:ok? decoded)
          (:value decoded)
          (throw (ex-info (str "user run record at " path " does not match the UserRun schema")
                          {:type ::user-run-decode-error
                           :path path
                           :errors (:errors decoded)})))))))

(defn update-user-run-status!
  "Update the status of an existing user run.

  Reads <root>/<run-id>/user-run.json, updates the status field, and
  writes it back.  Throws a UserRunError (ex-info with ::user-run-error
  type) when the run file does not exist.

  Returns the updated raw record map (string wire keys, as Python)."
  [fs root run-id status]
  ;; Python: raw dict update, indent=2 + "\n"; unknown keys and the snake_case
  ;; wire keys are preserved (no decode/re-encode round trip).
  (let [path (user-run-path root run-id)
        raw (read-raw-user-run fs path)]
    (if (nil? raw)
      (throw (user-run-error run-id path))
      (let [updated (assoc raw "status" (if (keyword? status) (name status) status))]
        (io/write-atomic! fs path (str (json/write-str updated :indent true) "\n"))
        ;; Return the raw string-keyed wire map (Python returns the dict);
        ;; no decode, so timestamps keep their micros and the shape is stable.
        updated))))

(defn find-user-run-by-request-id
  "Find an existing user run by (user-id, request-id).

  Reads the identity map, resolves the run-id, then reads user-run.json.
  Returns the record map (keyword keys) or nil when not found."
  [fs root user-id request-id]
  (let [identity-map (read-identity-map fs root)
        key (idempotency-key user-id request-id)
        run-id (get identity-map key)]
    (when run-id
      (read-user-run-json fs (user-run-path root run-id)))))

(defn reconcile-identity-map
  "Reconcile the identity map against durable user-run.json files.

  Scans <root>/<run-id>/user-run.json for each entry in the identity map.
  Removes stale entries whose files are missing.  Writes the reconciled
  map back only when entries were removed.

  Returns the reconciled identity map."
  [fs root]
  (let [identity-map (read-identity-map fs root)
        valid (into {}
                    (remove (fn [[_ run-id]]
                              (not (io/exists? fs (user-run-path root run-id))))
                            identity-map))]
    (when (not= (count valid) (count identity-map))
      (write-identity-map! fs root valid))
    valid))

(defn outbox-dir-for
  "The outbox directory for a run.

  Precedence: explicit-outbox-dir > <root>/<run-id>/.observability."
  [root run-id & {:keys [explicit-outbox-dir]}]
  (if explicit-outbox-dir
    explicit-outbox-dir
    (str root "/" run-id "/.observability")))
