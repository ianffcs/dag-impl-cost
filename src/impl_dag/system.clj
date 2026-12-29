(ns impl-dag.system
  "OBS-12: the injected IO system for the impl-dag CLI.

  One map carries every effectful seam so commands stay pure over it:

    :env    {string string}  the SHELL environment (never read directly)
    :fs     observability.io/FileSystem adapter (real in production, fake in tests)
    :fetch  0-arg fn -> sorted unique model ids from the router
    :clock  observability.io/Clock

  Optional keys (OBS-13 integration wiring):

    :user-run-root  string  root directory for user-run identity persistence
    :budget-recommender  fn  optional judgment-model budget decision adapter
    :outbox-root    string  root directory for the outbox (defaults to
                            <user-run-root>/<run-id>/.observability

  `config->system` is the primary constructor: it takes overrides and defaults
  to the real adapters, loading the env file (when `:load-env?`) through the
  system-first `impl-dag.config/load-config` before any adapter is built.
  The result is the `observability.system` closeable-map: closing it is
  atom-guarded (close-once) and releases only internally owned resources —
  today the decision-memory store, through
  `impl-dag.decision-memory/close-store`.  Injected caller-owned closeables
  (filesystems, stores, clocks, HTTP clients, providers) are never closed
  merely because they implement `AutoCloseable`.  Project-RAG stays lazy and
  caller-owned.  `make-system` remains as a compatibility delegate.

  The default
  `:fetch` is the production RouterFetch port: a 0-arg fn that GETs
  `<router_url>/v1/models` with java.net.http, 5s timeout, and returns the
  sorted unique non-empty `id` values of `data`.  When `SMALL_ROUTER_API_KEY`
  is set in `:env` the request is authenticated with
  `Authorization: Bearer *** the credential is never printed."
  (:require [clojure.data.json :as json]
            [clojure.string :as str]
            [impl-dag.config :as config]
            [impl-dag.decision-history :as decision-history]
            [impl-dag.decision-memory :as decision-memory]
            [impl-dag.errors :as errors]
            [impl-dag.router-client :as router]
            [impl-dag.kev :as kev]
            [impl-dag.model-facts :as model-facts]
            [impl-dag.process :as proc]
            [impl-dag.project-rag :as project-rag]
            [impl-dag.roles :as roles]
            [observability.filesystem :as fs]
            [observability.io :as io]
            [observability.system :as obs-system])
  (:import [java.time Instant]))

(defn real-clock
  "Production Clock backed by the system clock."
  []
  (reify io/Clock
    (now [_] (Instant/now))))

(defn real-uuids
  "Production UuidGenerator: random v4 UUIDs."
  []
  (reify io/UuidGenerator
    (next-uuid [_] (java.util.UUID/randomUUID))))

(defn- http-get [url token] (router/get! url token))

;; Resolved on use: impl-dag.catalog is most of the time this namespace took to
;; load, and only a fetch needs it. The CLI lists it as a command, so the JAR
;; still compiles it.
(defn- catalog-data [payload]
  ((requiring-resolve (quote impl-dag.catalog/response-data)) payload))

(defn router-fetch
  "Production RouterFetch port.  Returns a 0-arg fn that reads the router
  catalog at `<router-url>/v1/models` and yields the sorted unique non-empty
  `id` values of `data`.  The request is authenticated: when
  `SMALL_ROUTER_API_KEY` is set in `env`, it is sent as
  `Authorization: Bearer <key>`.  Any failure throws the errors base type with
  message `cannot read small-router catalog at <url>: <cause>`.  The credential
  is never printed."
  [env]
  (let [url (router/base-url env)
        token (router/token env)]
    (fn []
      (try
        (let [payload (json/read-str (http-get (str url "/v1/models") token))
              ids (->> (catalog-data payload)
                       (keep (fn [item] (let [id (get item "id")]
                                          (when-not (str/blank? (str id)) (str id)))))
                       distinct
                       sort
                       vec)]
          ids)
        (catch Exception exc
          (throw (errors/feature-run-error
                  (str "cannot read small-router catalog at " url ": " (ex-message exc)))))))))

(defn router-pricing-fetch
  "Explicit authenticated snapshot effect; consumers validate data using their injected clock."
  [env]
  (fn []
    (json/read-str (http-get (str (router/base-url env) "/v1/pricing") (router/token env)))))
(defn router-fetch-facts
  "A8: facts-returning sibling of `router-fetch`.  Returns a 0-arg fn that
  reads the same authorized `<router-url>/v1/models` listing (same credential
  handling, same error contract) and yields the full entries, sorted by exact
  id, unique and non-blank (see `impl-dag.model-facts/entries`).  Entries from
  an ids-only producer carry no facts: everything beyond the id is unknown.
  `router-fetch` is unchanged."
  [env]
  (let [url (router/base-url env)
        token (router/token env)]
    (fn []
      (try
        (model-facts/entries (catalog-data (json/read-str (http-get (str url "/v1/models") token))))
        (catch Exception exc
          (throw (errors/feature-run-error
                  (str "cannot read small-router catalog at " url ": " (ex-message exc)))))))))

(defn resolve-credential
  "Resolve an env:NAME credential reference from the injected environment.
  Raw values are returned to the requesting adapter and never copied to route
  metadata or diagnostics. Unsupported reference schemes fail closed."
  [env reference]
  (when-not (and (string? reference)
                 (re-matches #"env:[A-Za-z_][A-Za-z0-9_]*" reference))
    (throw (ex-info "unsupported credential reference" {:reference-type :unsupported})))
  (errors/blank->nil (get env (subs reference 4))))

(defn config->system
  "Build the injected system map as the `observability.system` closeable-map.

  Overrides win; unset keys default to the real adapters.  `:env` defaults to
  an empty map (callers pass the shell env explicitly).  `:load-env? true`
  loads the selected config file (`.env`/`.properties`, resolved by
  `impl-dag.config/load-config`) before any adapter is constructed,
  preserving shell precedence and `:env-from-file` provenance.

  Construction is dependency-ordered: config file, then project-evidence
  (project-RAG provider), credential, role config, the decision-memory store,
  decision backends, and the router fetch ports.  If a later step throws, the
  constructor rolls back by releasing the internally created decision-memory
  lock, then rethrows.

  Ownership is strict: a decision-memory store created here is released via
  `decision-memory/close-store` when the system closes (at most once); an
  injected `:decision-memory-store` (like every other injected adapter) is
  caller-owned and is never closed by the system.  Closing the system never
  touches injected `AutoCloseable`s.

  Optional keys `:user-run-root` and `:outbox-root` are passed
  through when present."
  ([] (config->system {}))
  ([{:keys [env fs fetch fetch-facts clock user-run-root outbox-root process budget-recommender
            role-config adapters tools credential manager-recommender
            project-root project-rag-provider project-rag-options load-env?
            decision-backends decision-memory-store uuids] :as options}]
   (let [fs (or fs (fs/real-filesystem))
         ;; 1. Config file first: every adapter below sees the merged env.
         loaded (when load-env? (config/load-config {:env (or env {}) :fs fs}))
         env (or (:env loaded) env {})
         root (some-> (or project-root (get env "PWD")) str)
         ;; 2. Project evidence: lazy provider, caller-owned lifetime.
         enabled? (not (contains? #{"0" "false" "off" "no" "disabled"}
                                  (str/lower-case (str (get env "IMPL_DAG_PROJECT_RAG" "on")))))
         provider (if (contains? options :project-rag-provider)
                    project-rag-provider
                    (when (and enabled? (not (str/blank? root)))
                      (project-rag/make-provider fs root project-rag-options)))
         _ (when (and provider (or (not (ifn? provider)) (coll? provider) (keyword? provider)))
             (errors/throw-error ":project-rag-provider must be a function or nil"))
         ;; 3. Credential and role adapters over the merged env.
         credential (or credential (fn [reference] (resolve-credential env reference)))
         role-config (or role-config (roles/config-from-env env))
         history-mode (decision-history/configured-mode env)
         memory-enabled? (decision-history/enabled? history-mode)
         ;; 4. Decision memory: internally owned unless injected.  Off
         ;; preserves legacy behavior and does not create or lock a store.
         internal-store (when-not (contains? options :decision-memory-store)
                          (when-let [memory-root (and memory-enabled?
                                                      (decision-memory/memory-root env))]
                            (decision-memory/open-store fs memory-root)))
         store (if (contains? options :decision-memory-store)
                 decision-memory-store
                 internal-store)]
     (try
       ;; 5. Decision backends, then the router fetch ports.
       (let [system {:env env
                     ;; OBS-14: real process runner (impl-dag.process/run-process);
                     ;; override with a fake in tests.  Agents are built from the
                     ;; system via impl-dag.stage/qwen-agent.
                     :process (or process proc/run-process)
                     :fs fs
                     :clock (or clock (real-clock))
                     ;; Production UUID source.  No :user-run-repository default:
                     ;; the file-only durable path (identity map under the
                     ;; out-dir) needs none; a DB repository stays opt-in.
                     :uuids (or uuids (real-uuids))
                     :role-config role-config
                     :credential credential
                     :decision-memory-store store
                     :adapters (or adapters {})
                     :decision-backends (cond-> (or decision-backends {})
                                          (not (or (contains? decision-backends "kev")
                                                   (contains? decision-backends :kev)
                                                   (contains? adapters :kev)))
                                          (merge (when-let [adapter (kev/adapter env)]
                                                   {"kev" adapter})))
                     :tools (or tools {})}
             system (cond-> (assoc system :fetch (or fetch (router-fetch env))
                                         :fetch-pricing (if (contains? options :fetch-pricing)
                                                          (:fetch-pricing options)
                                                          (when-not fetch (router-pricing-fetch env))))
                      (or fetch-facts (not fetch)) (assoc :fetch-facts (or fetch-facts (router-fetch-facts env))))]
         ;; Only internally owned resources are released on close; injected
         ;; closeables (store, fs, providers, ...) are caller-owned.
         (obs-system/closeable-map
          (cond-> system
            loaded (assoc :env-from-file (:from-file loaded))
            provider (assoc :project-rag-provider provider :project-root root)
            budget-recommender (assoc :budget-recommender budget-recommender)
            manager-recommender (assoc :manager-recommender manager-recommender)
            user-run-root (assoc :user-run-root user-run-root)
            outbox-root (assoc :outbox-root outbox-root))
          (fn [] (decision-memory/close-store internal-store))))
       (catch Exception rollback
         ;; Constructor rollback: release the internally owned lock before
         ;; propagating the original failure.
         (decision-memory/close-store internal-store)
         (throw rollback))))))

(defn make-system
  "Compatibility delegate to `config->system`; kept for existing callers."
  ([] (make-system {}))
  ([options] (config->system options)))
