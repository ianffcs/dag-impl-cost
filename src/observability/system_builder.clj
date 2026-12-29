(ns observability.system-builder
  "OBS-04: System builder that wires all observability components together.

  build-obs-system takes a Config map and returns a closeable-map with
  all production components: clock, UUIDs, schema registry, publisher,
  offset store, outbox reader, outbox publisher, async worker, and
  optional consumer worker."
  (:require [observability.consumer :as consumer]
            [observability.db :as db]
            [observability.filesystem :as filesystem]
            [observability.io :as io]
            [observability.local-consumer :as local-consumer]
            [observability.mcp :as mcp]
            [observability.nrepl-ops :as nrepl-ops]
            [observability.offset-store :as offset-store]
            [observability.outbox-publisher :as outbox-publisher]
            [observability.publisher :as publisher]
            [observability.queries :as queries]
            [observability.schema-registry :as schema-registry]
            [observability.streams :as streams]
            [observability.system :as system]
            [observability.topics :as topics])
  (:import [java.time Duration Instant]
           [java.util UUID]
           [org.apache.kafka.clients.admin AdminClient AdminClientConfig]
           [java.util Properties]))

;; ---------------------------------------------------------------------------
;; Production components
;; ---------------------------------------------------------------------------

(defn- production-clock
  "Create a production Clock using Instant/now."
  []
  (reify io/Clock
    (now [_] (Instant/now))))

(defn- production-uuids
  "Create a production UuidGenerator using UUID/randomUUID."
  []
  (reify io/UuidGenerator
    (next-uuid [_] (UUID/randomUUID))))

(defn- kafka-admin-client
  "Create a Kafka AdminClient from bootstrap servers string."
  [bootstrap-servers]
  (let [props (doto (Properties.)
                (.put AdminClientConfig/BOOTSTRAP_SERVERS_CONFIG bootstrap-servers))]
    (AdminClient/create props)))

;; ---------------------------------------------------------------------------
;; System builder
;; ---------------------------------------------------------------------------

(defn build-obs-system
  "Build a complete observability system from configuration.

  `config` — a map with keys matching observability.schema/Config:
    :kafka/bootstrap-servers  — Kafka bootstrap servers string
    :schema-registry/url      — Schema Registry URL
    :jdbc/url                 — JDBC URL (wires the pool when present)
    :jdbc/user                — JDBC user
    :jdbc/password            — JDBC password
    :topics                   — map of keyword→topic-name-string
    :outbox/path              — root path for outbox discovery
    :user-run/root            — optional durable user-run artifact root
    :streams                  — optional; when present, starts the Kafka
                                Streams rollup topology (requires
                                :streams/application-id in config)
    :consumer/fact-group      — optional fact-consumer group id
                                (default \"obs-06-fact-consumer\")
    :consumer/rollup-group    — optional rollup-consumer group id
                                (default \"obs-06-rollup-consumer\")
    :mcp                      — optional; starts the MCP HTTP server
    :nrepl                    — optional; starts the restricted nREPL server

  Returns a closeable-map with keys:
    :clock             — production Clock
    :uuids             — production UuidGenerator
    :schema-registry   — Confluent Schema Registry client
    :schema-ids        — map of topic→schema-id
    :publisher         — Kafka publisher (KafkaAvroSerializer)
    :offset-store      — file-backed offset store
    :outbox-reader     — (not a separate component; used by orchestrator)
    :outbox-publisher  — (not a separate component; used by orchestrator)
    :publisher-worker  — async worker calling publish-outbox! every 5 seconds
    :streams           — (optional) Kafka Streams runtime closeable-map
    :consumer-worker   — (optional) Kafka consumer worker for raw facts
    :rollup-consumer-worker — (optional) Kafka consumer worker for rollups
    :mcp-server        — (optional) MCP HTTP server component
    :nrepl-server      — (optional) restricted nREPL server component

  Consumer group ids default to the existing hardcoded values so shared
  topics/data/groups are preserved unless a caller overrides them.

  On close, components close in reverse construction order:
  nrepl → mcp → streams → rollup-consumer-worker → consumer-worker →
  publisher-worker → publisher → registry."
  [config]
  (let [bootstrap-servers (:kafka/bootstrap-servers config)
        schema-registry-url (:schema-registry/url config)
        outbox-root (:outbox/path config)
        topic-names (mapv name (keys (:topics config)))
        clock (production-clock)
        uuids (production-uuids)
        jdbc-url (:jdbc/url config)
        jdbc-user (:jdbc/user config)
        jdbc-password (:jdbc/password config)
        user-run-root (:user-run/root config)
        steps (cond-> [[:config (fn [_] config)]
                       [:clock (fn [_] clock)]
                       [:uuids (fn [_] uuids)]
                       ;; Durable user-run artifacts: wired only when a
                       ;; :user-run/root is configured.  The filesystem
                       ;; adapter writes atomically and locks creation.
                       (when user-run-root
                         [:filesystem (fn [_] (filesystem/real-filesystem))])
                       (when user-run-root
                         [:user-run-root (fn [_] user-run-root)])
                       [:schema-registry
                        (fn [_] (schema-registry/confluent-schema-registry schema-registry-url))]
                       [:schema-ids
                        (fn [system]
                          (let [ids (topics/register-all-schemas! (:schema-registry system))]
                            (when bootstrap-servers
                              (let [admin (kafka-admin-client bootstrap-servers)]
                                (try
                                  (topics/ensure-topics! admin topic-names)
                                  ;; Never the no-arg close: kafka-clients 3.9
                                  ;; maps it to close(MAX_VALUE) — wait forever
                                  ;; for in-flight requests against an
                                  ;; unreachable broker.
                                  (finally
                                    (.close admin (Duration/ofSeconds 5))))))
                            ids))]
                       ;; db-pool: only wired when :jdbc/url is present.
                       ;; The raw HikariDataSource is the owning pool
                       ;; (AutoCloseable — closed by start-system).
                       ;; Consumers use :datasource (non-owning wrapper)
                       ;; so the pool is closed exactly once.
                       (when jdbc-url
                         [:db-pool (fn [_]
                                    (let [ds (db/make-pool jdbc-url jdbc-user jdbc-password)]
                                      (try
                                        (db/run-migrations! ds)
                                        (catch Exception original
                                          (try
                                            (db/close-pool! ds)
                                            (catch Exception close-error
                                              (.addSuppressed original close-error)))
                                          (throw original)))
                                      ds))])
                       ;; datasource: non-owning delegating DataSource.
                       ;; Consumers resolve this for JDBC access; close is a no-op.
                       (when jdbc-url
                         [:datasource (fn [system]
                                        (db/non-owning-datasource
                                         (:db-pool system)))])
                       ;; user-run-repository: canonical adapter over the pool
                       (when jdbc-url
                         [:user-run-repository
                          (fn [system]
                            (queries/jdbc-user-run-repository
                             (:datasource system)))])
                       [:publisher (fn [_]
                                    ;; Wrap publisher + its producer closeable
                                    ;; so start-system can close the producer.
                                    (let [{:keys [publisher closeable]}
                                          (publisher/kafka-publisher
                                           {:bootstrap-servers bootstrap-servers
                                            :schema-registry-url schema-registry-url})]
                                      (reify java.lang.AutoCloseable
                                        (close [_]
                                          (.close ^java.lang.AutoCloseable closeable))
                                        io/EventPublisher
                                        (publish! [_ topic event]
                                          (io/publish! publisher topic event)))))]
                       [:offset-store (fn [_] (offset-store/file-offset-store outbox-root))]
                       ;; consumer-worker: only started when :jdbc/url AND :kafka/bootstrap-servers are present
                       (when (and jdbc-url bootstrap-servers)
                         [:consumer-worker
                          (fn [system]
                            (let [result (consumer/start-consumer!
                                          config
                                          (or (:consumer/fact-group config)
                                              "obs-06-fact-consumer")
                                          (:datasource system))]
                              (:closeable result)))])
                       ;; rollup-consumer-worker: only started when :jdbc/url AND :kafka/bootstrap-servers are present
                       (when (and jdbc-url bootstrap-servers)
                         [:rollup-consumer-worker
                          (fn [system]
                            (let [result (consumer/start-rollup-consumer!
                                          config
                                          (or (:consumer/rollup-group config)
                                              "obs-06-rollup-consumer")
                                          (:datasource system))]
                              (:closeable result)))])
                       [:publisher-worker
                        (fn [system]
                          ;; Wrap async-worker result so start-system can close it.
                          (let [worker (system/async-worker
                                        {:step-fn (fn []
                                                    (try
                                                      (outbox-publisher/publish-outbox!
                                                       [outbox-root] (:offset-store system) (:publisher system))
                                                      (Thread/sleep 5000)
                                                      (catch InterruptedException _
                                                        (throw (InterruptedException.)))
                                                      (catch Exception _
                                                        (Thread/sleep 5000))))
                                         :join-timeout-ms 10000})]
                            (reify java.lang.AutoCloseable
                              (close [_]
                                (let [c (:closeable worker)]
                                  (.close ^java.lang.AutoCloseable c))))))]
                       ;; P06/C05: periodic LOCAL replay fallback.  The after-run
                       ;; trigger is at-least-once; this worker re-runs the same
                       ;; local intake through the local EventPublisher adapter so
                       ;; interrupted runs and failed triggers converge without a
                       ;; new run.  Local checkpoints live under
                       ;; <outbox-root>/local-checkpoints — an offset namespace
                       ;; independent of the Kafka-side store at <outbox-root>.
                       (when (and jdbc-url outbox-root)
                         [:local-intake-worker
                          (fn [system]
                            (let [worker (system/async-worker
                                          {:step-fn (fn []
                                                      (try
                                                        (local-consumer/run-local-intake!
                                                         :outbox-roots [outbox-root]
                                                         :datasource (:datasource system)
                                                         :state-root (str outbox-root "/local-checkpoints"))
                                                        (Thread/sleep 5000)
                                                        (catch InterruptedException _
                                                          (throw (InterruptedException.)))
                                                        (catch Exception _
                                                          (Thread/sleep 5000))))
                                           :join-timeout-ms 10000})]
                              (reify java.lang.AutoCloseable
                                (close [_]
                                  (let [c (:closeable worker)]
                                    (.close ^java.lang.AutoCloseable c))))))])]
               (:streams config)
               (conj [:streams
                      (fn [_]
                        (streams/start-streams!
                         config
                         (streams/build-topology config)))]))
        steps (cond-> steps
                (:mcp config)
                (conj [:mcp-server #(mcp/start-mcp-server % (:mcp config))])
                (:nrepl config)
                (conj [:nrepl-server #(nrepl-ops/start-nrepl-server % (:nrepl config))]))
        steps (filterv some? steps)]
    (system/start-system steps)))
