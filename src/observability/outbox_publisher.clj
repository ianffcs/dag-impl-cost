(ns observability.outbox-publisher
  "OBS-04: Outbox publication orchestrator.

  publish-outbox! is the main entry point:
  1. Discover outbox files
  2. For each file, read checkpoint offset
  3. Read complete lines after offset
  4. Parse, validate, classify, map to Avro, publish
  5. Quarantine invalid lines, retry on Kafka outage, surface schema errors"
  (:require [clojure.data.json :as json]
            [clojure.java.io :as io]
            [observability.events :as events]
            [observability.outbox-reader :as reader]
            [observability.io :as obs-io]))

;; ---------------------------------------------------------------------------
;; Helpers
;; ---------------------------------------------------------------------------

(defn- now-iso
  "Return current UTC time as ISO-8601 string."
  []
  (.toString (java.time.Instant/now)))

(defn- write-quarantine!
  "Append a quarantine record to the quarantine file.

  Quarantine is a SIDECAR record only: the original append-only outbox file
  and its lines are never deleted, rewritten, truncated, or moved — doing so
  would shift byte offsets and corrupt checkpoint identity.  Throws if the
  append fails so the caller can leave the line unacknowledged."
  [quarantine-file offset line-text errors]
  (let [record (json/write-str {:offset offset
                                :line line-text
                                :errors errors
                                :timestamp (now-iso)})
        f (io/file quarantine-file)]
    (.mkdirs (.getParentFile f))
    (spit f (str record "\n") :append true)))

(defn- retryable-exception?
  "Return true if the exception is a retriable Kafka error (transient, not data)."
  [^Exception e]
  (let [msg (.getMessage e)]
    (or (.contains msg "Timeout")
        (.contains msg "Connection refused")
        (.contains msg "NotEnoughReplicas")
        (.contains msg "NotEnoughReplicasAfterAppend")
        (.contains msg "NetworkException")
        (.contains msg "UnknownTopicOrPartition")
        (.contains msg "LeaderNotAvailable")
        (.contains msg "NOT_LEADER_OR_FOLLOWER")
        (.contains msg "KeeperErrorCode")
        (.contains msg "BrokerNotAvailable"))))

;; ---------------------------------------------------------------------------
;; Exponential backoff
;; ---------------------------------------------------------------------------

(def ^:private backoff-ms [100 500 2000 5000 10000])

(defn- retry-with-backoff
  "Retry `f` with exponential backoff on retriable exceptions.
  Returns {:ok? true :result <result>} or {:ok? false :error <exception>}."
  [f]
  (loop [delays backoff-ms]
    (let [result (try
                   {:ok? true :result (f)}
                   (catch Exception e
                     {:exception e}))]
      (if-let [e (:exception result)]
        (if (and (seq delays) (retryable-exception? e))
          (do
            (Thread/sleep (first delays))
            (recur (rest delays)))
          {:ok? false :error e})
        result))))

;; ---------------------------------------------------------------------------
;; publish-outbox!
;; ---------------------------------------------------------------------------

(defn publish-outbox!
  "Publish all pending outbox lines to Kafka.

  Parameters:
  - outbox-roots — collection of root directories to search for outbox files
  - offset-store — an OutboxOffsetStore instance
  - publisher — an EventPublisher instance

  Delivery is an ACKNOWLEDGED CONTIGUOUS PREFIX: the checkpoint offset only
  ever advances past lines that have been fully acknowledged (published to
  Kafka, or quarantined).  Processing stops at the first line that cannot be
  acknowledged, so a later line can never leapfrog an earlier unacknowledged
  one.  On the next call, reading resumes at the last acknowledged boundary
  and the unacknowledged line is retried.

  For each outbox file discovered:
  1. Read the last checkpoint offset
  2. Read complete lines after that offset, with each line's byte offsets
  3. For each line, in order:
     a. Parse JSON
     b. Validate against OutboxLine schema
     c. If invalid (permanently malformed): append a sidecar quarantine record
        with the line's byte offset and reason, then checkpoint that line's
        offset.  If the quarantine append itself fails, do NOT checkpoint —
        the line stays unacknowledged and is retried.
     d. If valid: classify event type → topic
     e. Map to Avro GenericRecord
     f. Publish via EventPublisher with retry on Kafka outage
     g. On success: advance the checkpoint to this line's end offset
     h. On transient/schema failure: do NOT quarantine, do NOT advance past
        this line, and stop processing further lines (no leapfrogging)
  4. Returns {:published <count> :quarantined <count> :errors <count>}"
  [outbox-roots offset-store publisher]
  (let [files (reader/discover-outbox-files outbox-roots)
        stats (atom {:published 0 :quarantined 0 :errors 0})]
    (doseq [file-path files]
      (let [offset (or (obs-io/read-offset offset-store file-path) 0)
            [entries _next-offset] (reader/read-complete-lines-with-offsets file-path offset)]
        (loop [remaining entries]
          (when-let [{:keys [line start end]} (first remaining)]
            (let [result (try
                           (let [parsed (json/read-str line :key-fn keyword)
                                 validation (events/validate-outbox-line parsed)]
                             (if-not (:ok? validation)
                               ;; Invalid line → quarantine (permanently malformed)
                               {:action :quarantine
                                :errors (:errors validation)}
                               ;; Valid line → classify, map, publish
                               (let [decoded (:value validation)
                                     event-type (:event-type decoded)
                                     topic (events/classify-event-type event-type)]
                                 (if (= :unknown topic)
                                   {:action :error}
                                   (let [publish-result
                                         (retry-with-backoff
                                          #(obs-io/publish! publisher topic decoded))]
                                     (if (:ok? publish-result)
                                       {:action :published}
                                       {:action :error}))))))
                           (catch Exception e
                             {:action :quarantine
                              :errors {:parse-error (.getMessage e)}}))]
              (case (:action result)
                :quarantine
                (let [qpath (events/quarantine-path file-path)
                      ;; Append the sidecar poison record durably FIRST, then
                      ;; checkpoint.  If the append fails, do NOT checkpoint —
                      ;; the line stays unacknowledged and is retried.
                      appended? (try
                                  (write-quarantine! qpath start line (:errors result))
                                  true
                                  (catch Exception _ false))]
                  (if appended?
                    (do
                      (swap! stats update :quarantined inc)
                      (observability.io/write-offset! offset-store file-path end)
                      (recur (rest remaining)))
                    ;; Quarantine append failed: stop so the line is retried
                    ;; on the next call (no leapfrogging).
                    (swap! stats update :errors inc)))

                :published
                (do
                  (observability.io/write-offset! offset-store file-path end)
                  (swap! stats update :published inc)
                  (recur (rest remaining)))

                :error
                (do
                  (swap! stats update :errors inc)
                  ;; Transient/schema failure: do not quarantine, do not advance
                  ;; past this line, and stop — later lines must not leapfrog.
                  nil)))))))
    @stats))
