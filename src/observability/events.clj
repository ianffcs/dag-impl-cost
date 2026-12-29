(ns observability.events
  "OBS-02/OBS-13: Event schema definitions and outbox emission core.

  Defines the canonical event schemas (Envelope, Event dispatch with
  per-type payload schemas) consumed by the boundary layer for
  decode/validate at subsystem entry points.

  OBS-04: Adds OutboxLine schema for Python outbox wire format
  validation, event-type classification for Avro topic routing,
  and quarantine path helper.

  OBS-13: Adds deterministic event ID (UUID v5), payload sanitization,
  locked outbox append, event emission, reconciliation, and read."
  (:require [clojure.data.json :as json]
            [clojure.string :as str]
            [observability.io :as io])
  (:import [java.nio ByteBuffer]
           [java.nio.charset StandardCharsets]
           [java.time Instant ZoneOffset]
           [java.time.format DateTimeFormatter]
           [java.time ZonedDateTime]
           [java.util UUID]))

;; ---------------------------------------------------------------------------
;; Constants
;; ---------------------------------------------------------------------------

(def ^:private observability-namespace
  "Fixed UUID namespace for deterministic event IDs (UUID v5)."
  (UUID/fromString "d8f3e5a2-1b4c-4e7d-9a6f-3c2b1d0e8f7a"))

(def ^:private max-error-length
  "Maximum length for error/string truncation in event payloads."
  1024)

;; Content keys that carry prompt text, model output, source, or logs.
;; These never belong in telemetry.
(def ^:private content-keys
  #{"prompt" "brief" "content" "source" "stdout" "stderr" "log"})

;; Whole-word credential names.  Deliberately stricter than substring match.
(def ^:private secret-key-pattern
  #"(?i)(^|_)(api_?key|secret|password|passwd|token|credentials?|authorization|cookie)($|_)")

;; Semantic keys used for conflict detection — excludes time-varying and
;; ordering fields (occurred_at, sequence_number).
(def ^:private semantic-keys
  #{"schema_version" "event_id" "fact_key" "event_type" "run_id" "user_id" "payload"})

;; ---------------------------------------------------------------------------
;; Outbox path helpers
;; ---------------------------------------------------------------------------

(defn- outbox-path
  "Return the outbox JSONL path for an outbox directory."
  [outbox-dir]
  (str outbox-dir "/outbox.jsonl"))

(defn- lock-path
  "Return the lock file path for an outbox directory."
  [outbox-dir]
  (str outbox-dir "/outbox.lock"))

;; ---------------------------------------------------------------------------
;; Helper schemas
;; ---------------------------------------------------------------------------

(def non-blank-string
  "Schema for a non-blank string."
  [:and :string [:fn (fn [s] (seq (str/trim s)))]])

;; ---------------------------------------------------------------------------
;; Envelope schema
;; ---------------------------------------------------------------------------

(def Envelope
  "Schema for the event envelope that wraps every observability event.
  Keys use kebab-case keywords following Clojure convention."
  [:map
   [:event-id :uuid]
   [:event-type keyword?]
   [:schema-version [:= 1]]
   [:run-id :uuid]
   [:user-id [:or non-blank-string [:= :unknown]]]
   [:occurred-at inst?]
   [:payload map?]])

;; ---------------------------------------------------------------------------
;; Event payload schemas
;; ---------------------------------------------------------------------------

(def StageMetricsPayload
  "Schema for :stage/metrics event payload."
  [:map
   [:cost-usd [:maybe number?]]
   [:input-tokens nat-int?]
   [:output-tokens nat-int?]
   [:duration-ms nat-int?]])

(def ErrorOccurredPayload
  "Schema for :error/occurred event payload."
  [:map
   [:error/type keyword?]
   [:error/message string?]])

;; ---------------------------------------------------------------------------
;; Event schema (multi-dispatch on :event-type)
;; ---------------------------------------------------------------------------

(def Event
  "Multi-schema for observability events, dispatched on :event-type.

  Each event type has a :payload schema that validates the payload
  content.  Unknown event types fail validation."
  [:and
   [:map [:event-type keyword?]]
   [:multi {:dispatch :event-type}
    [:run/started     [:map [:payload [:map]]]]
    [:run/completed   [:map [:payload [:map]]]]
    [:run/failed      [:map [:payload [:map]]]]
    [:node/started    [:map [:payload [:map]]]]
    [:node/completed  [:map [:payload [:map]]]]
    [:node/failed     [:map [:payload [:map]]]]
    [:stage/metrics   [:map [:payload StageMetricsPayload]]]
    [:attempt/started   [:map [:payload [:map]]]]
    [:attempt/finished  [:map [:payload [:map]]]]
    [:attempt/accepted  [:map [:payload [:map]]]]
    [:attempt/promoted  [:map [:payload [:map]]]]
    [:attempt/rejected  [:map [:payload [:map]]]]
    [:verification/passed [:map [:payload [:map]]]]
    [:verification/failed [:map [:payload [:map]]]]
    [:error/occurred  [:map [:payload ErrorOccurredPayload]]]]])

;; ---------------------------------------------------------------------------
;; OBS-04: Outbox line schema (Python wire format)
;; ---------------------------------------------------------------------------

(def OutboxLine
  "Schema for a single line from the Python outbox JSONL file.

  Matches the real Python wire format with kebab-case keywords
  (decode-transformer handles snake→kebab conversion)."
  [:map
   [:schema-version [:= 1]]
   [:event-id :uuid]
   [:fact-key non-blank-string]
   [:event-type non-blank-string]
   [:run-id [:or :uuid [:= :unknown]]]
   [:user-id [:or non-blank-string [:= :unknown]]]
   [:occurred-at inst?]
   [:sequence-number pos-int?]
   [:payload map?]])

;; ---------------------------------------------------------------------------
;; OBS-04: Outbox line validation
;; ---------------------------------------------------------------------------

(defn validate-outbox-line
  "Validate a decoded outbox JSON line against OutboxLine schema.

  Takes a decoded Clojure map (from data.json or boundary/decode).
  Returns {:ok? true :value <decoded>} or {:ok? false :errors <humanized>}."
  [data]
  (let [boundary (requiring-resolve 'observability.boundary/decode)]
    (boundary OutboxLine data)))

;; ---------------------------------------------------------------------------
;; OBS-04: Event-type classification for Avro topic routing
;; ---------------------------------------------------------------------------

(defn classify-event-type
  "Classify an event-type string (colon-separated) into a topic keyword.

  Returns the topic keyword or :unknown.
  Prefix rules:
    run: or node:  → :run-lifecycle
    attempt:, verification:, speculative:, promote:, reject: → :attempts
    stage-metric:  → :usage
    anything else  → :unknown"
  [event-type]
  (cond
    (or (str/starts-with? event-type "run:")
        (str/starts-with? event-type "node:"))
    :run-lifecycle

    (or (str/starts-with? event-type "attempt:")
        (str/starts-with? event-type "verification:")
        (str/starts-with? event-type "speculative:")
        (str/starts-with? event-type "promote:")
        (str/starts-with? event-type "reject:"))
    :attempts

    (str/starts-with? event-type "stage-metric:")
    :usage

    :else :unknown))

;; ---------------------------------------------------------------------------
;; OBS-04: Quarantine path helper
;; ---------------------------------------------------------------------------

(defn quarantine-path
  "Return the quarantine path for a given outbox file.

  Places quarantine lines in a .observability subdirectory alongside
  the outbox file, e.g. <outbox-dir>/.observability/outbox.quarantine.jsonl."
  [outbox-path]
  (let [parent (str/replace outbox-path #"/[^/]+$" "")]
    (str parent "/.observability/outbox.quarantine.jsonl")))

;; ---------------------------------------------------------------------------
;; Public API
;; ---------------------------------------------------------------------------

(defn decode-event
  "Decode and validate `data` as an event.

  Validates against both the Envelope schema (for envelope fields
  like event-id, run-id, occurred-at) and the Event schema (for
  event-type dispatch and payload).  Delegates to
  `observability.boundary/decode` with the combined schema.

  Returns {:ok? true :value <decoded-event>} on success, or
          {:ok? false :errors <humanized-error-map>} on failure.
  Never throws."
  [data]
  (let [boundary (requiring-resolve 'observability.boundary/decode)]
    (boundary [:and Envelope Event] data)))

;; ===========================================================================
;; OBS-13: Deterministic event ID, payload sanitization, outbox emission
;; ===========================================================================

(defn deterministic-event-id
  "UUID v5 (SHA-1 namespace scheme) from the fixed observability namespace.

  Returns a java.util.UUID.  The same fact_key always produces the same
  event_id, making retries idempotent.

  Implements RFC 4122 Section 4.3 (name-based UUID with SHA-1):
  1. Convert namespace UUID to its 16 raw bytes (big-endian field order)
  2. Compute SHA-1(namespace_raw_bytes + name_utf8_bytes)
  3. Set version bits (bits 12-15 of time_hi_and_version) to 0101 (version 5)
  4. Set variant bits (top 2 bits of clock_seq_hi_and_reserved) to 10 (RFC 4122)
  5. Take first 16 bytes of the hash as the UUID"
  [fact-key]
  (let [;; Convert namespace UUID to raw 16 bytes (big-endian: msb then lsb)
        ns-uuid observability-namespace
        ns-msb (.getMostSignificantBits ns-uuid)
        ns-lsb (.getLeastSignificantBits ns-uuid)
        ns-bytes (byte-array 16)]
    (doto (ByteBuffer/allocate 8) (.putLong ns-msb) (.rewind) (.get ns-bytes 0 8))
    (doto (ByteBuffer/allocate 8) (.putLong ns-lsb) (.rewind) (.get ns-bytes 8 8))
    (let [name-bytes (.getBytes fact-key StandardCharsets/UTF_8)
          combined (byte-array (+ 16 (alength name-bytes)))]
      (System/arraycopy ns-bytes 0 combined 0 16)
      (System/arraycopy name-bytes 0 combined 16 (alength name-bytes))
      (let [digest (java.security.MessageDigest/getInstance "SHA-1")
            hash (.digest digest combined)
            uuid-bytes (byte-array 16)]
        (System/arraycopy hash 0 uuid-bytes 0 16)
        ;; Set version 5 on byte 6 (time_hi_and_version): clear top nibble, set to 0101
        (aset-byte uuid-bytes 6 (unchecked-byte
                                  (bit-or (bit-and (aget uuid-bytes 6) 0x0F) 0x50)))
        ;; Set RFC 4122 variant on byte 8 (clock_seq_hi_and_reserved): clear top 2 bits, set to 10
        (aset-byte uuid-bytes 8 (unchecked-byte
                                  (bit-or (bit-and (aget uuid-bytes 8) 0x3F) 0x80)))
        ;; Convert to two longs (big-endian)
        (let [msb (doto (ByteBuffer/allocate 8) (.put uuid-bytes 0 8) (.rewind))
              lsb (doto (ByteBuffer/allocate 8) (.put uuid-bytes 8 8) (.rewind))]
          (java.util.UUID. (.getLong msb) (.getLong lsb)))))))

(defn truncate-error
  "Truncate a string to max-error-length (1024) characters.

  Non-string values are converted to string first."
  [error]
  (let [s (if (string? error) error (str error))]
    (subs s 0 (min (count s) max-error-length))))

(defn- sensitive-key?
  "True when a string key is a content key or matches a credential pattern."
  [k]
  (let [kl (str/lower-case (name k))]
    (or (contains? content-keys kl)
        (boolean (re-find secret-key-pattern kl)))))

(defn sanitize-payload
  "Return a copy of `value` safe to persist in the outbox.

  Recursively drops content keys (prompt, brief, content, source, stdout,
  stderr, log) and credential-named keys, and truncates every string to
  max-error-length characters.  Deterministic, so reconciled and emitted
  copies of the same fact compare equal."
  [value]
  (cond
    (map? value)
    (into {} (for [[k v] value
                   :when (not (sensitive-key? (name k)))]
               [k (sanitize-payload v)]))

    (sequential? value)
    (mapv sanitize-payload value)

    (string? value)
    (truncate-error value)

    :else value))

(defn format-instant
  "Format `instant` exactly like Python's
  ``datetime.now(timezone.utc).isoformat()``: UTC offset rendered as
  \"+00:00\", fractional seconds as six digits only when the microsecond
  component is non-zero (Python omits them otherwise)."
  [^Instant instant]
  (let [zdt (ZonedDateTime/ofInstant instant ZoneOffset/UTC)
        micros (quot (.getNano zdt) 1000)
        base (.format zdt (DateTimeFormatter/ofPattern "yyyy-MM-dd'T'HH:mm:ss"))]
    (str base
         (when (pos? micros) (format ".%06d" micros))
         "+00:00")))

(defn build-envelope
  "Build a complete event envelope map.

  Parameters
  ----------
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
  sequence-number : int
    Monotonic per-run sequence number (1-based).  Pass 0 when the
    sequence number will be allocated by the append function.
  occurred-at : string, optional
    ISO-8601 timestamp string.  Defaults to the injected `clock`'s time
    (io/Clock), or the wall clock when no clock is given; always rendered
    with `format-instant`.
  "
  [event-type run-id user-id fact-key payload sequence-number & {:keys [occurred-at clock]}]
  (let [eid (deterministic-event-id fact-key)
        now-str (format-instant (if clock (io/now clock) (Instant/now)))]
    {"schema_version" 1
     "event_id" (str eid)
     "fact_key" fact-key
     "event_type" event-type
     "run_id" run-id
     "user_id" user-id
     "occurred_at" (or occurred-at now-str)
     "sequence_number" sequence-number
     ;; String keys, as read back from disk, so replay compares equal.
     "payload" (let [clean (sanitize-payload payload)]
                 (json/read-str (json/write-str clean)))}))

;; ---------------------------------------------------------------------------
;; Outbox reader / writer (lock-managed)
;; ---------------------------------------------------------------------------

(defn- write-json-compact
  "Serialize `value` to JSON exactly as the Python oracle does.

  The oracle writes with ``separators=(\",\", \":\")`` — no spaces after
  separators — so the on-disk bytes are compact.  Matching that here keeps
  byte-equality comparisons between an existing on-disk event and a freshly
  built envelope meaningful."
  [value]
  (json/write-str value :escape-slash false :key-fn name))

(defn outbox-error?
  "True when `ex` is an OutboxError."
  [ex]
  (and (instance? clojure.lang.ExceptionInfo ex)
       (= ::outbox-error (-> ex ex-data :type))))

(defn- outbox-error
  "Create an OutboxError ex-info."
  [msg]
  (ex-info msg {:type ::outbox-error}))

(defn- parse-outbox-line
  "Parse a single line from the outbox JSONL file.

  Returns a map with :action key:
    :add    — parsed event ready to add to the index
    :skip   — duplicate event_id with identical content, skip
    :partial — last line without trailing newline (partial write)

  Throws OutboxError on malformed non-trailing lines or conflicting
  duplicate event_id with different content."
  [line i n-lines events-by-id max-seq]
  ;; Only the JSON decode sits inside the try: OutboxErrors raised below
  ;; (missing keys, conflicting duplicate) must propagate unchanged.
  (let [parsed (try {:event (json/read-str line :key-fn str)}
                    (catch Exception _ nil))]
    (if-not parsed
      (if (< i (dec n-lines))
        (throw (outbox-error
                 (str "malformed non-trailing line at position "
                      i ": " (subs line 0 (min 200 (count line))))))
        {:action :partial :partial line})
      (let [event (:event parsed)
            _ (doseq [k ["event_id" "fact_key" "sequence_number"]]
                (when-not (and (map? event) (contains? event k))
                  (throw (outbox-error
                           (str "event at position " i " missing required key '" k "'")))))
            eid (get event "event_id")
            seq-num (get event "sequence_number")]
        (if-let [existing (get events-by-id eid)]
          (if (not= existing event)
            (throw (outbox-error
                     (str "conflicting duplicate event_id " eid
                          ": existing and new content differ")))
            {:action :skip})
          {:action :add
           :fk (get event "fact_key")
           :event event
           :eid eid
           :new-max (max max-seq seq-num)})))))

(defn- read-events-from-file
  "Read all complete events from an outbox file.

  Uses `fs` (io/FileSystem) to read the file, so it works with both real
  and fake filesystem adapters.

  Returns {:events-by-fact-key <map> :events-by-id <map>
           :max-sequence <int> :partial-trailing <string>}

  ``partial-trailing`` is the incomplete trailing bytes (if any) that should
  be overwritten on the next append."
  [fs path]
  (if-let [raw (io/read-file fs path)]
    (if (empty? raw)
      {:events-by-fact-key {} :events-by-id {} :max-sequence 0 :partial-trailing ""}
      (let [lines (str/split raw #"\n" -1)
            n-lines (count lines)]
        (loop [i 0
               events-by-fact-key {}
               events-by-id {}
               max-seq 0
               partial ""]
          (if (>= i n-lines)
            {:events-by-fact-key events-by-fact-key
             :events-by-id events-by-id
             :max-sequence max-seq
             :partial-trailing partial}
            (let [line (nth lines i)]
              (cond
                (empty? line)
                (recur (inc i) events-by-fact-key events-by-id max-seq partial)

                (and (= i (dec n-lines)) (not (str/ends-with? raw "\n")))
                ;; Last line, no trailing newline — treat as partial
                (recur (inc i) events-by-fact-key events-by-id max-seq line)

                :else
                (let [result (parse-outbox-line line i n-lines events-by-id max-seq)]
                  (case (:action result)
                    :skip
                    (recur (inc i) events-by-fact-key events-by-id max-seq partial)

                    :add
                    (recur (inc i)
                           (assoc events-by-fact-key (:fk result) (:event result))
                           (assoc events-by-id (:eid result) (:event result))
                           (:new-max result)
                           partial)

                    :partial
                    (recur (inc i) events-by-fact-key events-by-id max-seq (:partial result))))))))))
    {:events-by-fact-key {} :events-by-id {} :max-sequence 0 :partial-trailing ""}))

(defn- append-event
  "Append one event envelope to the outbox under the outbox lock.

  The caller MUST hold the outbox lock.  This function:
  1. Reads existing events (reindexing).
  2. Checks for conflicting duplicate event_id.
  3. Allocates the next sequence number.
  4. Writes the event (overwriting any partial trailing bytes).

  Returns the allocated sequence number."
  [fs outbox-dir envelope]
  (let [path (outbox-path outbox-dir)
        {:keys [events-by-fact-key events-by-id max-sequence partial-trailing]}
        (read-events-from-file fs path)
        fk (get envelope "fact_key")
        eid (get envelope "event_id")]
    (if-let [existing (get events-by-fact-key fk)]
      ;; Same fact_key already present: no-op when semantic content matches,
      ;; otherwise a conflict.  This is a real early return — the oracle uses
      ;; `return` here, so it must not fall through to the event_id check.
      (let [existing-clean (select-keys existing semantic-keys)
            incoming-clean (select-keys envelope semantic-keys)]
        (if (= existing-clean incoming-clean)
          (get existing "sequence_number")
          (throw (outbox-error
                   (str "fact_key '" fk "' already present with different content")))))
      ;; No existing fact_key — check for a conflicting duplicate event_id.
      (if-let [existing (get events-by-id eid)]
        (if (not= (write-json-compact existing)
                  (write-json-compact envelope))
          (throw (outbox-error
                   (str "conflicting duplicate event_id " eid
                        ": existing and new content differ")))
          (get existing "sequence_number"))
        ;; Allocate sequence number and write.
        (let [seq (inc max-sequence)
              envelope' (assoc envelope "sequence_number" seq)
              ;; io/append-line! appends the terminating newline itself.
              line (write-json-compact envelope')]
          (io/mkdirs! fs outbox-dir)
          (if (and (not (empty? partial-trailing))
                   (io/exists? fs path))
            ;; Overwrite partial trailing bytes (exactly those after the last
            ;; newline, as Python does): read, trim, write back, then append.
            (let [content (io/read-file fs path)
                  trimmed (subs content 0 (if-let [nl (str/last-index-of content "\n")] (inc nl) 0))]
              (io/write-atomic! fs path trimmed)
              (io/append-line! fs path line))
            ;; Normal append.
            (io/append-line! fs path line))
          seq)))))

(defn- acquire-outbox-lock
  "Acquire the outbox lock, blocking until it is available.

  The Python oracle uses ``fcntl.flock(LOCK_EX)``, which blocks until the
  lock is free.  The io/FileSystem protocol's ``acquire-lock!`` is
  non-blocking (returns nil when held), so retry with a short backoff until
  the lock is acquired or the deadline passes.  Throws OutboxError on
  timeout."
  [fs lock-path]
  (let [deadline (+ (System/currentTimeMillis) 30000)]
    (loop []
      (if-let [handle (io/acquire-lock! fs lock-path)]
        handle
        (if (< (System/currentTimeMillis) deadline)
          (do (Thread/sleep 2) (recur))
          (throw (outbox-error (str "could not acquire outbox lock: " lock-path))))))))

(defn emit-event
  "Emit one event to the outbox.

  Acquires the outbox lock, builds the envelope, appends, and returns
  the allocated sequence number.  Raises ex-info (type ::outbox-error) on
  conflicting duplicate.  Wrapped in try/catch by callers for telemetry
  failure isolation.

  Parameters
  ----------
  fs : io/FileSystem
    The filesystem adapter.
  outbox-dir : string
    The outbox directory path.
  event-type : string
    Dot-separated event type.
  run-id : string
    UUID string or \"unknown\".
  user-id : string
    String or \"unknown\".
  fact-key : string
    Canonical fact-key string.
  payload : map
    Type-specific fields.

  clock : io/Clock, optional
    Injected clock for occurred_at; wall clock when omitted.

  Returns the allocated sequence number (int)."
  ([fs outbox-dir event-type run-id user-id fact-key payload]
   (emit-event fs outbox-dir event-type run-id user-id fact-key payload nil))
  ([fs outbox-dir event-type run-id user-id fact-key payload clock]
   (let [lock-path (lock-path outbox-dir)
         handle (acquire-outbox-lock fs lock-path)]
     (try
       (let [envelope (build-envelope event-type run-id user-id fact-key payload 0
                                      :clock clock)]
         (append-event fs outbox-dir envelope))
       (finally
         (io/release-lock! fs handle))))))

(defn reconcile-events
  "Reconcile durable facts against the outbox.

  Parameters
  ----------
  fs : io/FileSystem
    The filesystem adapter.
  outbox-dir : string
    The outbox directory path.
  known-facts : seq of maps
    Each map has at least :fact-key, :event-type, :run-id, :user-id, :payload.
    May also have :occurred-at (string, ISO-8601).

  Returns
  -------
  seq of maps
    Envelopes for facts that were missing and have been emitted.

  Raises ex-info (type ::outbox-error) if a known fact conflicts with an
  existing outbox event.

  `clock` (optional io/Clock) supplies occurred_at for facts without their
  own :occurred-at; a fact's original :occurred-at is always preserved."
  ([fs outbox-dir known-facts]
   (reconcile-events fs outbox-dir known-facts nil))
  ([fs outbox-dir known-facts clock]
   (let [lock-path (lock-path outbox-dir)
         handle (acquire-outbox-lock fs lock-path)]
     (try
       (let [path (outbox-path outbox-dir)
             {:keys [events-by-fact-key]} (read-events-from-file fs path)
             emitted (volatile! [])]
         (doseq [fact known-facts]
           (let [fk (:fact-key fact)]
             (when-not (get events-by-fact-key fk)
               (let [envelope (build-envelope
                                (:event-type fact)
                                (:run-id fact)
                                (:user-id fact)
                                fk
                                (:payload fact)
                                0
                                :occurred-at (:occurred-at fact)
                                :clock clock)
                     seq-num (append-event fs outbox-dir envelope)
                     envelope' (assoc envelope "sequence_number" seq-num)]
                 (vswap! emitted conj envelope')))))
         @emitted)
       (finally
         (io/release-lock! fs handle))))))

(defn read-events
  "Read all complete events from the outbox.

  Reads through the `fs` (io/FileSystem) adapter so it works with both the
  real filesystem and the in-memory fake.  Returns a seq of event maps sorted
  by sequence_number.  Returns an empty seq when the outbox does not exist.
  Throws ex-info (type ::outbox-error) on a malformed non-trailing line, a
  conflicting duplicate event_id, or an event missing event_id / fact_key /
  sequence_number; an unterminated trailing line is ignored as a partial
  write.

  The 1-arity form reads through the real-filesystem adapter, matching the
  Python oracle's ``read_events(outbox_dir)`` signature."
  ([outbox-dir]
   (read-events ((requiring-resolve 'observability.filesystem/real-filesystem))
                outbox-dir))
  ([fs outbox-dir]
   (let [path (outbox-path outbox-dir)
         {:keys [events-by-fact-key]} (read-events-from-file fs path)]
     (sort-by #(get % "sequence_number" 0)
              (vals events-by-fact-key)))))