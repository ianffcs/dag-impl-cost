(ns observability.operations
  "OBS-07: The single closed operation registry.

  Exactly seven operations, no eval or runtime tool registration. Each entry
  carries Malli input and result schemas, the handler fn, and accurate
  annotations.  Handlers validate input against the Malli schema BEFORE
  touching any adapter and return structured result maps — they never
  throw for validation failures.

  External (wire) operation names use underscores:
    create_user_run, get_user_run, get_run_rollup, list_node_rollups,
    get_user_rollup, list_attempts, get_observability_health.

  Domain keys inside results use kebab-case keywords per project convention."
  (:require [clojure.walk :as walk]
            [malli.core :as m]
            [malli.json-schema :as malli-json]
            [malli.error :as me]
            [clojure.string :as str]
            [observability.health :as health]
            [observability.io :as io]
            [observability.queries :as queries]
            [observability.schema :as schema]
            [observability.transport-security :as security]
            [observability.user-runs :as user-runs]))

;; ---------------------------------------------------------------------------
;; Domain schemas (kebab-case) — reuse observability.schema where they exist
;; ---------------------------------------------------------------------------

(def CreateUserRunInput schema/CreateUserRunInput)
(def UserRun schema/UserRun)

(def CreateResult
  "Successful creation payload, including the idempotency outcome and (when
  a durable root is configured) the real created directory path."
  [:map
   [:run UserRun]
   [:created? :boolean]
   [:out-dir {:optional true} [:maybe [:string {:min 1}]]]])

(def GetResult
  "Result of a get-* read: the found domain record or nil."
  [:maybe UserRun])

(def Rollup
  "A rollup record (node, run, or user-hourly).  All metric fields are
  doubles; identity fields depend on the rollup kind."
  [:map
   [:run-id {:optional true} [:maybe :string]]
   [:node-id {:optional true} [:maybe :string]]
   [:user-id {:optional true} [:maybe :string]]
   [:period-start {:optional true} [:maybe inst?]]
   [:period-end {:optional true} [:maybe inst?]]
   [:gross-spend-usd {:optional true} [:maybe number?]]
   [:accepted-spend-usd {:optional true} [:maybe number?]]
   [:estimated-spend-usd {:optional true} [:maybe number?]]
   [:actual-spend-usd {:optional true} [:maybe number?]]
   [:execution-seconds {:optional true} [:maybe number?]]
   [:wall-seconds {:optional true} [:maybe number?]]
   [:updated-at {:optional true} [:maybe inst?]]])

(def GetRollupResult
  "Result of get_run_rollup."
  [:maybe Rollup])

(def ListNodeRollupsInput
  [:map
   [:run-id [:string {:min 1}]]
   [:limit {:optional true} [:int {:min 1 :max 100}]]
   [:cursor {:optional true} [:string {:min 1}]]])

(def ListNodeRollupsResult
  [:map
   [:items [:vector Rollup]]
   [:next-cursor {:optional true} [:string {:min 1}]]])

(def GetUserRollupInput
  [:map
   [:user-id [:string {:min 1}]]
   [:period-start inst?]])

(def GetUserRollupResult
  "Result of get_user_rollup."
  [:maybe Rollup])

(def ListAttemptsInput
  [:map
   [:run-id [:string {:min 1}]]
   [:limit {:optional true} [:int {:min 1 :max 100}]]
   [:cursor {:optional true} [:and [:string {:min 1 :max 19}]
                             [:re #"^[1-9][0-9]*$"]]]])

(def Attempt
  "An attempt fact record."
  [:map
   [:id {:optional true} [:maybe :int]]
   [:event-id {:optional true} [:maybe :uuid]]
   [:run-id {:optional true} [:maybe :string]]
   [:attempt-type {:optional true} [:maybe :string]]
   [:revision {:optional true} [:maybe :string]]
   [:node-id {:optional true} [:maybe :string]]
   [:status {:optional true} [:maybe :keyword]]
   [:attributes {:optional true} [:maybe map?]]
   [:occurred-at {:optional true} [:maybe inst?]]])

(def ListAttemptsResult
  [:map
   [:items [:vector Attempt]]
   [:next-cursor {:optional true} [:string {:min 1}]]])

(def HealthResult
  "Result of get_observability_health — the aggregated health map.

  Every component's :status is one of :ok, :error or :disabled.  A consumer
  group with no committed offsets (or one that cannot be queried) is :error,
  never :ok.  :state is always a lower-case keyword (e.g. :running)."
  [:map-of :keyword [:map
                     [:status [:enum :ok :error :disabled]]
                     [:lag {:optional true} [:maybe :int]]
                     [:unit {:optional true} [:maybe :string]]
                     [:state {:optional true} [:maybe :keyword]]
                     [:message {:optional true} [:maybe :string]]]])

(def OpError
  "Structured error map."
  [:map
   [:code :keyword]
   [:message :string]
   [:details {:optional true} any?]])

(def OpResult
  "Every handler returns {:ok? true :result ...} or
  {:ok? false :error <OpError>}."
  [:or
   [:map [:ok? [:= true]] [:result any?]]
   [:map [:ok? [:= false]] [:error OpError]]])

;; ---------------------------------------------------------------------------
;; Registry
;; ---------------------------------------------------------------------------

(def registry
  "The closed operation registry: exactly seven operations.

  Each entry:
    :input-schema  — Malli schema for the operation input
    :result-schema — Malli schema for the operation result payload
    :handler       — (fn [system input] -> {:ok? ...})
    :annotations   — {:read-only? ... :idempotent? ...}

  Annotations semantics:
    read-only?  — the operation never mutates state
    idempotent? — repeating the call with the same input yields the same
                  state (create_user_run is idempotent-by-request-id but
                  NOT read-only; get_observability_health is read-only but
                  not meaningfully idempotent-tagged since it reports
                  volatile state — still safe to repeat, so idempotent? true)."
  {"create_user_run"
   {:input-schema  CreateUserRunInput
    :result-schema CreateResult
    :handler       (fn [system input]
                     (let [r (user-runs/create-user-run! system input)]
                       (if (:ok? r)
                         {:ok? true
                          :result (cond-> (select-keys r [:run :created?])
                                    (contains? r :out-dir) (assoc :out-dir (:out-dir r)))}
                         {:ok? false
                          :error {:code :validation
                                  :message "invalid create_user_run input"
                                  :details (:errors r)}})))
    :annotations   {:read-only? false :idempotent? true}}

   "get_user_run"
   {:input-schema  [:map [:run-id :uuid]]
    :result-schema GetResult
    :handler       (fn [system {:keys [run-id]}]
                     (let [r (queries/get-user-run system run-id)]
                       (if (:ok? r)
                         {:ok? true :result (:result r)}
                         r)))
    :annotations   {:read-only? true :idempotent? true}}

   "get_run_rollup"
   {:input-schema  [:map [:run-id [:string {:min 1}]]]
    :result-schema GetRollupResult
    :handler       (fn [system {:keys [run-id]}]
                     (let [r (queries/get-run-rollup system run-id)]
                       (if (:ok? r)
                         {:ok? true :result (:result r)}
                         r)))
    :annotations   {:read-only? true :idempotent? true}}

   "list_node_rollups"
   {:input-schema  ListNodeRollupsInput
    :result-schema ListNodeRollupsResult
    :handler       (fn [system {:keys [run-id limit cursor]}]
                     (let [r (queries/list-node-rollups system run-id limit cursor)]
                       (if (:ok? r)
                         {:ok? true
                          :result (merge {:items (:items r)}
                                         (when (contains? r :next-cursor)
                                           {:next-cursor (:next-cursor r)}))}
                         r)))
    :annotations   {:read-only? true :idempotent? true}}

   "get_user_rollup"
   {:input-schema  GetUserRollupInput
    :result-schema GetUserRollupResult
    :handler       (fn [system {:keys [user-id period-start]}]
                     (let [r (queries/get-user-rollup system user-id period-start)]
                       (if (:ok? r)
                         {:ok? true :result (:result r)}
                         r)))
    :annotations   {:read-only? true :idempotent? true}}

   "list_attempts"
   {:input-schema  ListAttemptsInput
    :result-schema ListAttemptsResult
    :handler       (fn [system {:keys [run-id limit cursor]}]
                     (let [r (queries/list-attempts system run-id limit cursor)]
                       (if (:ok? r)
                         {:ok? true
                          :result (merge {:items (:items r)}
                                         (when (contains? r :next-cursor)
                                           {:next-cursor (:next-cursor r)}))}
                         r)))
    :annotations   {:read-only? true :idempotent? true}}

   "get_observability_health"
   {:input-schema  [:map]
    :result-schema HealthResult
    :handler       (fn [system _]
                     (let [config (:config system)
                           ds (:datasource system)]
                       {:ok? true
                        :result (health/health-check config system ds)}))
    :annotations   {:read-only? true :idempotent? true}}})

(def operation-names
  "The exactly-seven external operation names."
  (vec (sort (keys registry))))

(defn known-operation?
  "True when `name` is one of the seven registered operations."
  [name]
  (contains? registry name))

;; ---------------------------------------------------------------------------
;; JSON-Schema generation
;; ---------------------------------------------------------------------------

(defn json-schema
  "Transform a Malli schema to JSON data, including regex pattern strings."
  [schema]
  (walk/postwalk #(if (instance? java.util.regex.Pattern %)
                   (.pattern ^java.util.regex.Pattern %) %)
                 (malli-json/transform schema)))

(defn json-schemas
  "Generate valid JSON Schema maps for all seven operations.

  Returns {\"op_name\" {:input-schema ... :output-schema ...}} — usable
  directly as MCP tools/list inputSchema/outputSchema."
  []
  (into {}
        (map (fn [[name entry]]
               [name
                {:input-schema  (json-schema (:input-schema entry))
                 :output-schema (json-schema (:result-schema entry))}]))
        registry))

;; ---------------------------------------------------------------------------
;; Dispatch
;; ---------------------------------------------------------------------------

(defn- validate-input
  "Validate `input` against the operation's Malli input schema.
  Returns {:ok? true :value value} or {:ok? false :errors humanized}."
  [entry input]
  (if (m/validate (:input-schema entry) input)
    {:ok? true :value input}
    {:ok? false :errors (me/humanize (m/explain (:input-schema entry) input))}))

;; ---------------------------------------------------------------------------
;; Ownership
;; ---------------------------------------------------------------------------

(defn direct-context
  "The context of an in-process call that names no caller: single-user mode, or
  no identity at all when the system is configured with a token map."
  [system]
  (when-not (security/auth-tokens system nil)
    {:single-user? true}))

(defn- request-prefix [user-id]
  (str "user-request:" (count user-id) ":" user-id ":"))

(defn- stored-request-id
  "The request id to store for `user-id`. Request ids are unique across users in
  user_runs, so a token user's id is stored with their prefix. An id the same
  user stored without the prefix, before the token map, stays in use."
  [system user-id request-id]
  (let [scoped (str (request-prefix user-id) request-id)
        find-run (if-let [repo (:user-run-repository system)]
                   #(io/find-run-by-request-id repo %)
                   (let [{fs :filesystem root :user-run-root} system]
                     (when (and fs root)
                       #(user-runs/find-user-run-by-request-id fs root user-id %))))]
    (if (and find-run
             (nil? (find-run scoped))
             (= user-id (:user-id (find-run request-id))))
      request-id
      scoped)))

(defn- caller-request-id [user-id run]
  (update run :request-id
          #(let [prefix (request-prefix user-id)]
             (if (str/starts-with? % prefix) (subs % (count prefix)) %))))

(defn- run-owner-check
  "Whether `user-id` owns the run: {:ok? true :result <bool>} or a query error.
  Stored run ids are UUIDs, so anything else is nobody's run."
  [system user-id run-id]
  (if (or (uuid? run-id) (parse-uuid run-id))
    (let [found (queries/get-user-run system run-id)]
      (cond-> found
        (:ok? found) (assoc :result (= user-id (:user-id (:result found))))))
    {:ok? true :result false}))

(defn- call-as-user
  "Run `handler` for `user-id`. Another user's data, and data without an owner,
  give the result of data that does not exist. An operation without a rule here
  is refused."
  [handler system op-name input user-id]
  (let [run-read (fn [not-found]
                   (let [owned (run-owner-check system user-id (:run-id input))]
                     (cond
                       (not (:ok? owned)) owned
                       (:result owned) (handler system input)
                       :else {:ok? true :result not-found})))]
    (case op-name
      "create_user_run"
      (if (= user-id (:user-id input))
        (let [result (handler system (update input :request-id
                                             #(stored-request-id system user-id %)))]
          (if (:ok? result)
            (update-in result [:result :run] #(caller-request-id user-id %))
            {:ok? false
             :error {:code :internal
                     :message "internal error"
                     :details {:operation op-name}}}))
        {:ok? false
         :error {:code :forbidden
                 :message "user-id must be the authenticated user"}})

      "get_user_run"
      (let [result (run-read nil)]
        (cond-> result
          (:result result) (update :result #(caller-request-id user-id %))))

      "get_run_rollup" (run-read nil)
      ("list_node_rollups" "list_attempts") (run-read {:items []})

      "get_user_rollup"
      (if (= user-id (:user-id input))
        (handler system input)
        {:ok? true :result nil})

      ;; Messages are exception texts, which can name another user's run path.
      "get_observability_health"
      (update (handler system input) :result update-vals #(dissoc % :message))

      {:ok? false
       :error {:code :forbidden :message "operation not available"}})))

(defn call
  "Dispatch an operation by external name.

  `system` — the built observability system (closeable-map).
  `op-name` — external underscore name, e.g. \"get_user_run\".
  `input` — operation input map (domain kebab-case keys).
  `context` — the authenticated caller, from transport-security/authenticator:
  {:user-id <id>} limits the call to that user's data; {:single-user? true}
  allows everything. A context with neither is refused. Without the argument
  the call is in single-user mode unless the system has a token map.

  Returns {:ok? true :result ...} or {:ok? false :error <Error>}.
  Unknown operations return a structured error — never throw.

  Handler results are validated against the declared Malli result schema
  after the handler returns.  Invalid results are returned as structured
  errors.  Exception messages are sanitized — internal details (paths,
  tokens, SQL) are never leaked to callers."
  ([system op-name input]
   (call system op-name input (direct-context system)))
  ([system op-name input context]
   (cond
     (not (known-operation? op-name))
     {:ok? false
      :error {:code :unknown-operation
              :message (str "unknown operation: " op-name)
              :details {:operation op-name}}}

     (not (or (:single-user? context) (security/owner? (:user-id context))))
     {:ok? false
      :error {:code :unauthorized
              :message "authentication required"}}

     :else
     (let [entry (get registry op-name)
           validation (validate-input entry input)]
       (if-not (:ok? validation)
         {:ok? false
          :error {:code :validation
                  :message (str "invalid input for " op-name)
                  :details (:errors validation)}}
         (try
           (let [result (if (:single-user? context)
                          ((:handler entry) system (:value validation))
                          (call-as-user (:handler entry) system op-name
                                        (:value validation) (:user-id context)))]
             (if (:ok? result)
               ;; Validate the result payload against the declared result schema
               (if (m/validate (:result-schema entry) (:result result))
                 result
                 {:ok? false
                  :error {:code :internal
                          :message "handler returned invalid result"
                          :details {:operation op-name}}})
               result))
           (catch Exception _
             {:ok? false
              :error {:code :internal
                      :message "internal error"
                      :details {:operation op-name}}})))))))
