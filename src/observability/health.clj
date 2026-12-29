(ns observability.health
  "OBS-06: Health check functions for the observability subsystem.

  Provides individual health checks for publisher lag, streams state,
  consumer lag, and database connectivity, plus an aggregated health-check
  function that combines all checks into a single map."
  (:require [clojure.string :as str]
            [observability.io :as io]
            [observability.outbox-reader :as outbox-reader])
  (:import [java.time Duration]
           [java.util Properties]
           [org.apache.kafka.clients.admin AdminClient AdminClientConfig
            OffsetSpec]
           [org.apache.kafka.clients.consumer OffsetAndMetadata]
           [org.apache.kafka.common TopicPartition]
           [javax.sql DataSource]))

;; ---------------------------------------------------------------------------
;; Publisher lag — outbox-based
;; ---------------------------------------------------------------------------

(defn publisher-lag
  "Compute publisher lag from the outbox.

  For each file from discover-outbox-files under configured roots,
  pending = (end of complete data) − checkpoint from OutboxOffsetStore.

  Returns {:ok? true :lag N :unit \"bytes\"} or {:ok? false :error ...}.

  The unit is bytes (the checkpoint unit used by read-complete-lines)."
  [config offset-store]
  (if-not offset-store
    {:ok? false :error "offset-store not available"}
    (try
      (let [outbox-roots (if (sequential? (:outbox/path config))
                           (:outbox/path config)
                           [(:outbox/path config)])
            files (outbox-reader/discover-outbox-files outbox-roots)
            total-lag (reduce (fn [acc file-path]
                                (let [checkpoint (or (io/read-offset offset-store file-path) 0)
                                      f (java.io.File. file-path)]
                                  (if (.exists f)
                                    (+ acc (- (.length f) checkpoint))
                                    acc)))
                              0 files)]
        {:ok? true :lag total-lag :unit "bytes"})
      (catch Exception e
        {:ok? false :error (.getMessage e)}))))

;; ---------------------------------------------------------------------------
;; Streams state
;; ---------------------------------------------------------------------------

(defn streams-state
  "Read the current KafkaStreams state.

  `system` is the built observability system map.  When the streams
  component is absent, returns {:status :disabled}.

  Only the RUNNING state is healthy.  CREATED/REBALANCING mean the runtime is
  still initializing (e.g. a transactional producer that cannot initialize
  transactions on a single broker) and must NOT be reported as ready — a
  REBALANCING Streams produces no rollups.

  Returns {:ok? true :state <state>} when RUNNING,
  {:ok? false :state <state> :error ...} otherwise,
  or {:status :disabled}.

  The :state value is normalized to a lower-case keyword (e.g. the Java
  KafkaStreams$State/RUNNING enum becomes :running) so the health result
  conforms to the keyword-typed HealthResult schema; a keyword state from a
  test fake is passed through unchanged."
  [system]
  (if-let [state-fn (:state system)]
    (try
      (let [raw (state-fn)
            ;; Normalize the production Java enum (KafkaStreams$State) to a
            ;; lower-case keyword; leave an already-keyword fake state as-is.
            state (if (keyword? raw)
                    raw
                    (keyword (str/lower-case (str raw))))
            running? (= :running state)]
        (if running?
          {:ok? true :state state}
          {:ok? false :state state
           :error (str "streams not running: " state)}))
      (catch Exception e
        {:ok? false :error (.getMessage e)}))
    {:status :disabled}))

;; ---------------------------------------------------------------------------
;; Consumer lag
;; ---------------------------------------------------------------------------

(defn- consumer-lag-for-group
  "Compute total lag for a single consumer group.

  Uses AdminClient to compare committed offsets with latest offsets.
  When the group has no committed offsets, returns {:status :unknown}.

  `admin` — an open AdminClient (caller manages lifecycle).
  `group-id` — consumer group id string.

  Returns {:ok? true :lag N} or {:ok? false :error ...}
  or {:status :unknown}."
  [^AdminClient admin group-id]
  (try
    (let [;; Get this group's committed offsets.  Kafka 3.9's
          ;; ListConsumerGroupOffsetsResult.all() returns a
          ;; Map<String, Map<TopicPartition, OffsetAndMetadata>> keyed by group
          ;; id — NOT a partition map — so it must not be treated as one.
          ;; partitionsToOffsetAndMetadata(group-id) returns the group's own
          ;; Map<TopicPartition, OffsetAndMetadata> future; block on it with a
          ;; timeout (the Duration overloads do not exist on this version).
          committed-future (.listConsumerGroupOffsets admin group-id)
          committed (.get (.partitionsToOffsetAndMetadata committed-future group-id)
                          5 java.util.concurrent.TimeUnit/SECONDS)
          topic-partitions (vec (keys committed))]
      (if (empty? topic-partitions)
        ;; The AdminClient query SUCCEEDED but the group has committed no
        ;; offsets.  There is no evidence the group is assigned and idle, so
        ;; this is reported as :unknown (never a fake 0-lag healthy) — health
        ;; turns it into :error, and readiness never accepts it.
        {:status :unknown}
        (let [;; Get latest offsets for each partition
              offset-specs (let [m (java.util.HashMap.)]
                             (doseq [^TopicPartition tp topic-partitions]
                               (.put m tp (OffsetSpec/latest)))
                             m)
              latest-future (.listOffsets admin offset-specs)
              latest-map (.get (.all latest-future) 5 java.util.concurrent.TimeUnit/SECONDS)
              ;; Compute total lag
              total-lag (reduce (fn [acc ^TopicPartition tp]
                                  (let [committed-offset (.offset ^OffsetAndMetadata (.get committed tp))
                                        latest-info (.get latest-map tp)
                                        latest-offset (if latest-info
                                                        (.offset ^org.apache.kafka.clients.admin.ListOffsetsResult$ListOffsetsResultInfo latest-info)
                                                        0)
                                        lag (- latest-offset committed-offset)]
                                    (+ acc (max lag 0))))
                                0 topic-partitions)]
          {:ok? true :lag total-lag})))
    (catch java.util.concurrent.TimeoutException e
      {:ok? false :error (str "timeout: " (.getMessage e))})
    (catch Exception e
      {:ok? false :error (.getMessage e)})))

(defn consumer-lag
  "Compute total lag for a consumer group.

  Uses AdminClient to compare committed offsets with latest offsets.

  A group with no committed offsets returns {:status :unknown} — an unknown
  group is never reported as healthy.  A group that cannot be queried at all
  (no bootstrap servers, or the query fails) also returns {:status :unknown};
  health-check reports either as :error.

  `config` — config map with :kafka/bootstrap-servers
  `group-id` — consumer group id string.

  Returns {:ok? true :lag N} or {:ok? false :error ...}
  or {:status :unknown}."
  [config group-id]
  (let [bootstrap-servers (:kafka/bootstrap-servers config)]
    (if-not bootstrap-servers
      {:status :unknown}
      (let [props (doto (Properties.)
                    (.put AdminClientConfig/BOOTSTRAP_SERVERS_CONFIG bootstrap-servers)
                    ;; Pending admin calls retire at the same 5s bound the
                    ;; futures below use; without this they keep the 60s
                    ;; default deadline and an unreachable broker stalls
                    ;; close for a full minute per call.  Kafka validates
                    ;; request.timeout.ms <= default.api.timeout.ms, so both
                    ;; are lowered together.
                    (.put AdminClientConfig/REQUEST_TIMEOUT_MS_CONFIG (int 4000))
                    (.put AdminClientConfig/DEFAULT_API_TIMEOUT_MS_CONFIG (int 5000)))
            admin (AdminClient/create props)]
        (try
          (consumer-lag-for-group admin group-id)
          (finally
            ;; Never the no-arg close: kafka-clients 3.9 maps it to
            ;; close(Duration.ofMillis(Long.MAX_VALUE)) — wait forever for
            ;; in-flight requests against an unreachable broker.
            (.close admin (Duration/ofSeconds 5))))))))

;; ---------------------------------------------------------------------------
;; Database connectivity
;; ---------------------------------------------------------------------------

(defn db-connectivity
  "Check database connectivity by running SELECT 1.

  `datasource` — javax.sql.DataSource.

  Returns {:ok? true} or {:ok? false :error ...}."
  [datasource]
  (try
    (with-open [conn (.getConnection ^DataSource datasource)]
      (with-open [stmt (.createStatement conn)]
        (.setQueryTimeout stmt 5)
        (with-open [rs (.executeQuery stmt "SELECT 1")]
          (if (.next rs)
            {:ok? true}
            {:ok? false :error "SELECT 1 returned no rows"}))))
    (catch Exception e
      {:ok? false :error (.getMessage e)})))

;; ---------------------------------------------------------------------------
;; Aggregated health check
;; ---------------------------------------------------------------------------

(defn health-check
  "Run all health checks and return an aggregated result map.

  `config` — full observability config map.
  `system` — built observability system map.
  `datasource` — javax.sql.DataSource (optional; nil skips db check).

  Returns a map like:
  {:publisher       {:status :ok :lag 0 :unit \"bytes\"}
   :streams         {:status :ok :state :running}
   :fact-consumer   {:status :ok :lag 0}
   :rollup-consumer {:status :ok :lag 0}
   :database        {:status :ok}}

  Any check that fails gets :status :error with :message.
  Missing components get :status :disabled.

  A consumer group with no committed offsets (or one that cannot be queried
  at all) is reported :status :error — never :ok — so an unknown group is
  never counted as fully healthy.  There is no fake 0-lag healthy state for
  an unproven group."
  [config system datasource]
  (let [offset-store (:offset-store system)
        ;; Consumer group ids default to the existing hardcoded values so
        ;; shared topics/data/groups are preserved; the system builder wires
        ;; the same ids onto the consumers.
        fact-group (or (:consumer/fact-group config) "obs-06-fact-consumer")
        rollup-group (or (:consumer/rollup-group config) "obs-06-rollup-consumer")
        publisher-result (if offset-store
                           (publisher-lag config offset-store)
                           {:status :disabled})
        streams-result (streams-state (or (:streams system) system))
        fact-consumer-result (consumer-lag config fact-group)
        rollup-consumer-result (consumer-lag config rollup-group)
        db-result (if datasource
                    (db-connectivity datasource)
                    {:status :disabled})]
    {:publisher (cond-> {:status (if (:ok? publisher-result) :ok :error)}
                  (contains? publisher-result :lag)
                  (assoc :lag (:lag publisher-result))
                  (contains? publisher-result :unit)
                  (assoc :unit (:unit publisher-result))
                  (:error publisher-result)
                  (assoc :message (:error publisher-result))
                  (= :disabled (:status publisher-result))
                  (assoc :status :disabled))
     :streams (cond-> {:status (cond
                                 (:ok? streams-result) :ok
                                 (= :disabled (:status streams-result)) :disabled
                                 :else :error)}
                (:state streams-result)
                (assoc :state (:state streams-result))
                (:error streams-result)
                (assoc :message (:error streams-result)))
     :fact-consumer (cond-> {:status (cond
                                       (:ok? fact-consumer-result) :ok
                                       (= :disabled (:status fact-consumer-result)) :disabled
                                       :else :error)}
                      (:lag fact-consumer-result)
                      (assoc :lag (:lag fact-consumer-result))
                      (:error fact-consumer-result)
                      (assoc :message (:error fact-consumer-result)))
     :rollup-consumer (cond-> {:status (cond
                                         (:ok? rollup-consumer-result) :ok
                                         (= :disabled (:status rollup-consumer-result)) :disabled
                                         :else :error)}
                        (:lag rollup-consumer-result)
                        (assoc :lag (:lag rollup-consumer-result))
                        (:error rollup-consumer-result)
                        (assoc :message (:error rollup-consumer-result)))
     :database (cond-> {:status (cond
                                  (:ok? db-result) :ok
                                  (= :disabled (:status db-result)) :disabled
                                  :else :error)}
                 (:error db-result)
                 (assoc :message (:error db-result)))}))
