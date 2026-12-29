(ns observability.core
  "OBS-01/OBS-08: observability infrastructure namespace and operational entrypoint.

  Provides the canonical Clojure entry point for the observability
  subsystem.  All OBS modules (OBS-02 REPL wiring, OBS-04 schema
  definitions, OBS-08 integration tests) live under this namespace
  hierarchy.

  OBS-08 adds an operational `-main` that starts exactly ONE observability
  application JVM containing every component — outbox publisher, Kafka
  Streams rollup topology, fact consumer, rollup consumer, database, MCP
  HTTP server and restricted nREPL — and exposes a readiness gate that
  reports every component healthy through the existing MCP
  `get_observability_health` operation (no invented HTTP endpoint).

  Configuration is read from the environment so the same entrypoint runs
  against the local disposable stack (compose.yaml) and against any other
  deployment:

    OBS_KAFKA_BOOTSTRAP_SERVERS   default localhost:9094
    OBS_SCHEMA_REGISTRY_URL       default http://localhost:18081
    OBS_JDBC_URL                  default jdbc:postgresql://localhost:15432/dag_impl_cost_obs
    OBS_JDBC_USER                 default dag_impl_cost_obs
    OBS_JDBC_PASSWORD             default dag_impl_cost_obs_dev
    OBS_OUTBOX_ROOT               default <state>/outbox
    OBS_USER_RUN_ROOT             default <state>/runs
    OBS_STREAMS_APPLICATION_ID    default obs-08-application
    OBS_STREAMS_STATE_DIR         default <state>/streams
    OBS_STREAMS_DSL_STORE         rocksdb | in-memory (default rocksdb, or
                                  in-memory where RocksDB JNI is missing)
    OBS_FACT_CONSUMER_GROUP       default obs-06-fact-consumer
    OBS_ROLLUP_CONSUMER_GROUP     default obs-06-rollup-consumer
    OBS_MCP_PORT                  default 0 (ephemeral)
    OBS_NREPL_PORT                default 0 (ephemeral)
    OBS_AUTH_TOKEN                optional bearer token for MCP/nREPL
    OBS_AUTH_TOKENS               optional JSON array of [token, user-id] pairs;
                                  set but blank is refused

  Without OBS_AUTH_TOKENS the service is in single-user mode: any accepted
  caller can use every operation on every user's data.  With it, each caller
  is the user of its token and sees only that user's runs and rollups; runs
  without an owner are not found.  It cannot be combined with OBS_AUTH_TOKEN.

  <state> is $XDG_STATE_HOME/dag-impl-cost-obs, or
  ~/.local/state/dag-impl-cost-obs when XDG_STATE_HOME is unset or relative.
  Starting with any of these defaults creates <state> with mode 0700, and
  fails when it is a symlink, belongs to another account or is open to other
  accounts.  Configured paths are used as given.

  Backward-compatible parameterization: consumer group ids default to the
  existing hardcoded values, so shared topics/data/groups are preserved
  unless a scenario overrides them."
  (:gen-class)
  (:require [clojure.data.json :as json]
            [clojure.string :as str]
            [observability.health :as health]
            [observability.private-root :as private-root]
            [observability.system :as system]
            [observability.system-builder :as builder]
            [observability.transport-security :as security])
  (:import [java.nio.file Files LinkOption Paths]))

(def version
  "Current observability subsystem version."
  "0.1.0")

(defn greeting
  "Return a greeting string for the given name."
  [name]
  (str "Hello from observability.core, " name "!"))

;; ---------------------------------------------------------------------------
;; Default topics
;; ---------------------------------------------------------------------------

(def default-topics
  "The canonical observability topic names."
  {:run-lifecycle "run-lifecycle"
   :attempts      "attempts"
   :usage         "usage"
   :errors        "errors"
   :user-runs     "user-runs"
   :rollups       "rollups"})

;; ---------------------------------------------------------------------------
;; Environment configuration
;; ---------------------------------------------------------------------------

(defn- env
  "Read an environment variable, returning nil when unset or blank."
  [k]
  (let [v (System/getenv k)]
    (when (and v (not (str/blank? v))) v)))

(defn- env-long
  "Read an environment variable as a long, or `default` when unset/invalid."
  [k default]
  (if-let [v (env k)]
    (try (Long/parseLong (str/trim v)) (catch Exception _ default))
    default))

(def ^:private default-directories
  "Config key -> its variable, directory under the private root, and the
  directory under java.io.tmpdir that earlier versions defaulted to."
  {:outbox/path {:variable "OBS_OUTBOX_ROOT" :directory "outbox" :old "obs-08-outbox"}
   :user-run/root {:variable "OBS_USER_RUN_ROOT" :directory "runs" :old "obs-08-runs"}
   :streams/state-dir {:variable "OBS_STREAMS_STATE_DIR" :directory "streams"
                       :old "obs-08-streams"}})

(defn- parse-auth-tokens
  "Parse OBS_AUTH_TOKENS into a map of token to user id. Pairs, unlike a JSON
  object, let a repeated token be refused. Errors never quote the value."
  [value]
  (let [pairs (try (json/read-str value :extra-data-fn (fn [& _] nil))
                   (catch Exception _ nil))]
    (when-not (and (vector? pairs) (every? #(and (vector? %) (= 2 (count %))) pairs))
      (throw (IllegalArgumentException.
              "OBS_AUTH_TOKENS must be a JSON array of [token, user-id] pairs")))
    (when-not (or (empty? pairs) (apply distinct? (map first pairs)))
      (throw (IllegalArgumentException. "OBS_AUTH_TOKENS repeats a token")))
    (into {} pairs)))

(defn config-from-env
  "Build the full observability config map from the environment.

  Returns a map conforming to observability.schema/Config plus the
  operational keys the system builder and entrypoint consume.  Every key
  has a working local default so `-main` runs with no environment at all.
  :private-root records the default root and which paths came from it, for
  start-application to prepare; nothing is created here."
  ([] (config-from-env (System/getenv)))
  ([environment]
   (let [get-env (fn [k] (let [v (get environment k)]
                           (when (and v (not (str/blank? v))) v)))
         get-long (fn [k d] (if-let [v (get-env k)]
                              (try (Long/parseLong (str/trim v)) (catch Exception _ d))
                              d))
         root (private-root/default-root environment)
         defaults (into {}
                        (for [[k {:keys [variable directory]}] default-directories
                              :when (nil? (get-env variable))]
                          [k (str root "/" directory)]))
         path (fn [k] (or (get defaults k)
                          (get-env (get-in default-directories [k :variable]))))
         auth-token (get environment "OBS_AUTH_TOKEN")
         auth-tokens (get environment "OBS_AUTH_TOKENS")]
     (cond-> {:kafka/bootstrap-servers (or (get-env "OBS_KAFKA_BOOTSTRAP_SERVERS")
                                           "localhost:9094")
              :schema-registry/url (or (get-env "OBS_SCHEMA_REGISTRY_URL")
                                       "http://localhost:18081")
              :jdbc/url (or (get-env "OBS_JDBC_URL")
                            "jdbc:postgresql://localhost:15432/dag_impl_cost_obs")
              :jdbc/user (or (get-env "OBS_JDBC_USER") "dag_impl_cost_obs")
              :jdbc/password (or (get-env "OBS_JDBC_PASSWORD") "dag_impl_cost_obs_dev")
              :topics default-topics
              :private-root {:root root :defaults defaults}
              :outbox/path (path :outbox/path)
              :user-run/root (path :user-run/root)
              :streams {:enabled? true
                        :application-id (or (get-env "OBS_STREAMS_APPLICATION_ID")
                                            "obs-08-application")
                        :state-dir (path :streams/state-dir)}
              :streams/application-id (or (get-env "OBS_STREAMS_APPLICATION_ID")
                                          "obs-08-application")
              :streams/state-dir (path :streams/state-dir)
              :streams/dsl-store (some-> (get-env "OBS_STREAMS_DSL_STORE") keyword)
              :consumer/fact-group (or (get-env "OBS_FACT_CONSUMER_GROUP")
                                       "obs-06-fact-consumer")
              :consumer/rollup-group (or (get-env "OBS_ROLLUP_CONSUMER_GROUP")
                                         "obs-06-rollup-consumer")
              :mcp {:port (get-long "OBS_MCP_PORT" 0)}
              :nrepl {:port (get-long "OBS_NREPL_PORT" 0)}}
       auth-token (assoc :auth/token auth-token)
       auth-tokens (assoc :auth/tokens (parse-auth-tokens auth-tokens))))))

;; ---------------------------------------------------------------------------
;; Readiness gate
;; ---------------------------------------------------------------------------

(defn readiness
  "Run the aggregated health check and report whether every component is
  healthy.

  `system` — a built observability system.
  `config` — the config the system was built from.

  Returns {:ready? <bool> :health <aggregated-map> :unhealthy [<keys>]}.
  A component is unhealthy when its :status is anything other than :ok —
  including :error, :disabled, and :unknown.  A disabled component is a
  failure for the operational entrypoint, and an unknown component (e.g. a
  consumer group the AdminClient cannot query) has produced no evidence it is
  working, so neither counts as ready."
  [system config]
  (let [health-map (health/health-check config system (:datasource system))
        unhealthy (vec (sort (keep (fn [[k v]]
                                     (when (not= :ok (:status v)) k))
                                   health-map)))]
    {:ready? (empty? unhealthy)
     :health health-map
     :unhealthy unhealthy}))

(defn wait-for-ready
  "Poll `readiness` until every component is healthy or `timeout-ms` elapses.

  Returns the final readiness map.  Never throws on an unhealthy component;
  the caller decides whether to fail."
  [system config timeout-ms]
  (let [deadline (+ (System/currentTimeMillis) timeout-ms)]
    (loop []
      (let [result (readiness system config)]
        (if (or (:ready? result) (>= (System/currentTimeMillis) deadline))
          result
          (do (Thread/sleep 1000) (recur)))))))

;; ---------------------------------------------------------------------------
;; Operational entrypoint
;; ---------------------------------------------------------------------------

(defn- prepare-default-directories!
  "Prepare the private root when `config` still uses a default path, and name
  any directory left at that path's old default."
  [config]
  (let [{:keys [root defaults]} (:private-root config)
        used (filter (fn [[k path]] (= path (get config k))) defaults)]
    (when (seq used)
      (private-root/prepare! root)
      (doseq [[k path] used
              :let [{:keys [variable old]} (get default-directories k)
                    old-path (Paths/get (System/getProperty "java.io.tmpdir")
                                        (into-array String [old]))]]
        (when (Files/exists old-path (into-array LinkOption [LinkOption/NOFOLLOW_LINKS]))
          (binding [*out* *err*]
            (println (str "obs-08: old default directory " old-path " is not used; now "
                          path " (set " variable " to choose)"))))))))

(defn start-application
  "Build and start the single observability application JVM.

  Returns the built closeable system.  Every component is active: the
  system builder fails (and rolls back) when any required component cannot
  start, so a returned system is one in which publisher, Streams, both
  consumers, the database pool, MCP and nREPL are all present.  Throws
  before building anything when a default directory would be unsafe or a
  token setting is invalid."
  [config]
  (security/auth-tokens {:config config} nil)
  (security/auth-token {:config config} nil)
  (prepare-default-directories! config)
  (builder/build-obs-system config))

(defn- report! [label value]
  (println (str label ": " (pr-str value)))
  (flush))

(defn -main
  "Operational entrypoint: start the one observability application JVM,
  wait for every component to become healthy, then block until the JVM
  receives a shutdown signal.

  Exits with status 1 when the system cannot be built or does not become
  ready within OBS_READY_TIMEOUT_MS (default 120000)."
  [& _args]
  (let [config (config-from-env)
        timeout-ms (env-long "OBS_READY_TIMEOUT_MS" 120000)]
    (report! "obs-08 config" (select-keys config
                                          [:kafka/bootstrap-servers
                                           :schema-registry/url
                                           :jdbc/url
                                           :outbox/path
                                           :user-run/root
                                           :streams/application-id
                                           :consumer/fact-group
                                           :consumer/rollup-group
                                           :mcp :nrepl]))
    (let [system (try
                   (start-application config)
                   (catch Exception e
                     (binding [*out* *err*]
                       (println "obs-08: failed to start application JVM:" (.getMessage e)))
                     (System/exit 1)))]
      (system/register-shutdown-hook! system)
      (let [ready (wait-for-ready system config timeout-ms)]
        (report! "obs-08 health" (:health ready))
        (report! "obs-08 mcp-port" (get-in system [:mcp-server :port]))
        (report! "obs-08 nrepl-port" (get-in system [:nrepl-server :port]))
        (if (:ready? ready)
          (do
            (report! "obs-08 ready" true)
            ;; Block forever; the shutdown hook closes the system.
            @(promise))
          (do
            (binding [*out* *err*]
              (println "obs-08: components not healthy:" (pr-str (:unhealthy ready))))
            (try (.close ^java.lang.AutoCloseable system) (catch Exception _))
            (System/exit 1)))))))
