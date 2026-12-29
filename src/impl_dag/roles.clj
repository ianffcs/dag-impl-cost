(ns impl-dag.roles
  "Role based agent and tool routing.

  A configuration contains provider registrations and role bindings. Provider
  registrations identify the real adapter implementation and name a credential
  reference; they never contain credential values. `resolve-role` receives
  system-owned credential and adapter functions, checks capabilities and tool
  grants, and returns an invocation closure plus a secret-free route record.
  No provider compatibility is inferred from a model name."
  (:require [clojure.string :as str]
            [clojure.set :as set]
            [clojure.data.json :as json]
            [impl-dag.stage :as stage]))

(def role-capabilities
  {:planner #{:agent/infer :agent/plan}
   :manager #{:agent/infer :agent/coordinate}
   :worker #{:agent/infer :agent/implement :tool/isolated-exec}
   :analyst #{:agent/infer :agent/analyze}
   :independent-verifier #{:agent/infer :agent/verify}
   :reporter #{:agent/infer :agent/report}})

(def coordination-role-names
  {"planner" :planner
   "manager" :manager
   "worker" :worker
   "analysis" :analyst
   "report" :reporter
   "verifier" :independent-verifier})

(defn coordination-role
  "Resolve an external coordination role name to the canonical role keyword."
  [role]
  (or (get coordination-role-names role)
      (when (contains? role-capabilities role) role)))

(def built-in-providers
  {"qwen-cli" {:adapter :qwen-cli
                :models :any
                :capabilities #{:agent/infer :agent/plan :agent/coordinate
                                :agent/implement :agent/analyze :agent/verify :agent/report}}})

(def default-config
  {:providers built-in-providers
   :roles {:planner {:provider "qwen-cli" :model "reasoning" :capabilities #{:agent/plan} :tools #{}}
           :manager {:provider "qwen-cli" :model "reasoning" :capabilities #{:agent/coordinate} :tools #{}}
           :worker {:provider "qwen-cli" :model "code" :capabilities #{:agent/implement} :tools #{:tool/isolated-exec}}
           :analyst {:provider "qwen-cli" :model "reasoning" :capabilities #{:agent/analyze} :tools #{}}
           :independent-verifier {:provider "qwen-cli" :model "verification" :capabilities #{:agent/verify} :tools #{}}
           :reporter {:provider "qwen-cli" :model "reasoning" :capabilities #{:agent/report} :tools #{}}}})

(defn- fail [message data]
  (throw (ex-info message (assoc data :type ::configuration-error))))

(defn validate-config
  "Validate provider declarations, role routes, and explicit role capabilities.
  Custom adapters are named keywords and are supplied at resolution time."
  [config]
  (let [{:keys [providers roles]} config]
    (when-not (map? providers) (fail "providers must be a map" {}))
    (when-not (map? roles) (fail "roles must be a map" {}))
    (doseq [[id provider] providers]
      (when-not (and (string? id) (seq id) (keyword? (:adapter provider)))
        (fail "provider requires a non-empty id and adapter keyword" {:provider id}))
      (when-not (or (= :any (:models provider))
                    (and (set? (:models provider)) (seq (:models provider))))
        (fail "provider must declare supported model ids" {:provider id}))
      (when-not (set? (:capabilities provider))
        (fail "provider capabilities must be a set" {:provider id})))
    (doseq [[role binding] roles]
      (when-not (contains? role-capabilities role)
        (fail "unknown role" {:role role}))
      (let [provider (get providers (:provider binding))]
        (when-not provider (fail "role references unknown provider" {:role role :provider (:provider binding)}))
        (when-not (string? (:model binding))
          (fail "role requires a model id" {:role role}))
        (when-not (or (= :any (:models provider))
                      (contains? (:models provider) (:model binding)))
          (fail "model is not registered for provider" {:role role :provider (:provider binding) :model (:model binding)}))
        (when-not (set? (:tools binding))
          (fail "role tools must be an explicit set" {:role role}))
        (when-not (contains? (:capabilities provider) :agent/infer)
          (fail "provider cannot perform agent inference" {:role role :provider (:provider binding)}))
        (when-not (set/subset? (disj (get role-capabilities role) :tool/isolated-exec)
                               (:capabilities provider))
          (fail "provider does not declare the role capability" {:role role :provider (:provider binding)}))
        (when-not (set/subset? (disj (get role-capabilities role) :agent/infer :tool/isolated-exec) (:capabilities binding))
          (fail "role assignment does not declare its required capability" {:role role}))
        (when-not (set/subset? (set/intersection (get role-capabilities role) #{:tool/isolated-exec}) (:tools binding))
          (fail "role is missing its required tool grant" {:role role}))
        (when (seq (set/difference (:tools binding) #{:tool/isolated-exec}))
          (fail "role grants an unknown tool" {:role role :tools (:tools binding)}))
        nil))
    (when-let [verifier (get roles :independent-verifier)]
      (when (some (fn [[role binding]]
                    (and (not= role :independent-verifier)
                         (= [(:provider verifier) (:model verifier)]
                            [(:provider binding) (:model binding)])))
                  roles)
        (fail "independent verifier must use a distinct provider/model route" {:role :independent-verifier})))
    config))

(defn config-from-env
  "Read optional IMPL_DAG_AGENT_CONFIG JSON and merge provider/role entries
  over built-in defaults. The JSON schema uses string keys and role names;
  capability and tool values are kebab-case strings. Credential values are
  forbidden: providers may specify only `credential_ref`."
  [env]
  (let [raw (get env "IMPL_DAG_AGENT_CONFIG")
        parsed (when-not (str/blank? raw)
                 (try (json/read-str raw :key-fn str)
                      (catch Exception _
                        (fail "IMPL_DAG_AGENT_CONFIG must be valid JSON" {}))))]
    (if-not parsed
      default-config
      (let [providers (reduce-kv
                       (fn [acc id p]
                         (when (or (contains? p "credential") (contains? p "api_key")
                                   (contains? p "token") (contains? p "secret"))
                           (fail "provider config must use credential_ref, never credential values" {:provider id}))
                         (assoc acc id {:adapter (some-> (get p "adapter") keyword)
                                        :models (if (= "*" (get p "models")) :any (set (get p "models" [])))
                                        :capabilities (set (map keyword (get p "capabilities" [])))
                                        :credential-ref (get p "credential_ref")}))
                       (:providers default-config) (get parsed "providers" {}))
            roles (reduce-kv
                   (fn [acc role binding]
                    (assoc acc (keyword role)
                            {:provider (get binding "provider")
                             :model (get binding "model")
                             :capabilities (set (map keyword (get binding "capabilities" [])))
                             :tools (set (map keyword (get binding "tools" [])))}))
                   (:roles default-config) (get parsed "roles" {}))]
        (validate-config {:providers providers :roles roles})))))

(defn route-summary
  "Secret-free route metadata suitable for attempt records and logs."
  [role binding provider]
  {:role role :provider (:provider binding) :adapter (:adapter provider)
   :model (:model binding) :tools (vec (sort-by name (:tools binding)))})

(defn route-summary-document
  "Secret-free string-keyed route document shared by UI and CLI readers."
  [role binding provider]
  (let [summary (route-summary role binding provider)]
    {"role" (name (:role summary))
     "provider" (:provider summary)
     "adapter" (some-> (:adapter summary) name)
     "model" (:model summary)
     "tools" (mapv name (:tools summary))}))

(defn- builtin-adapters [system]
  {:qwen-cli (stage/system-agent system)})

(defn resolve-role
  "Resolve `role` from config. `system` injects :credential (ref -> value),
  :adapters ({adapter-key {:invoke fn}}), and optionally :isolated-worker.
  Provider adapters receive {:prompt :model :resume :json-path :log-path
  :credential}; execution adapters receive {:argv :cwd :env}. Returns
  {:route ... :invoke fn}. Credentials are fetched only during invocation and
  are never included in route metadata or errors."
  [system config role]
  (validate-config config)
  (let [binding (get-in config [:roles role])]
    (when-not binding (fail "role has no assignment" {:role role}))
    (let [provider (get-in config [:providers (:provider binding)])
          adapters (merge (builtin-adapters system) (:adapters system))
          adapter (get adapters (:adapter provider))
          credential-ref (:credential-ref provider)
          credential-fn (:credential system)
          route (route-summary role binding provider)]
      (when-not (fn? adapter)
        (fail "provider adapter is unavailable" {:role role :provider (:provider binding) :adapter (:adapter provider)}))
      (when (and credential-ref (not (fn? credential-fn)))
        (fail "credential resolver is unavailable" {:role role :provider (:provider binding) :credential-ref credential-ref}))
      {:route route
       :invoke (if (= :qwen-cli (:adapter provider))
                 (fn [prompt _model resume json-path log-path]
                   (adapter prompt (:model binding) resume json-path log-path))
                 (fn [request]
                   (let [credential (when credential-ref (credential-fn credential-ref))]
                     (when (and credential-ref (str/blank? (str credential)))
                       (fail "provider credential is unavailable" {:role role :provider (:provider binding) :credential-ref credential-ref}))
                     (adapter (assoc request :model (:model binding) :credential credential :route route)))))})))

(defn resolve-tool
  "Resolve a named tool only when it is granted to the selected role. The
  returned function accepts the tool request and delegates to an injected
  system-owned tool adapter."
  [system config role tool]
  (validate-config config)
  (let [binding (get-in config [:roles role])
        adapter (get-in system [:tools tool])]
    (when-not binding (fail "role has no assignment" {:role role}))
    (when-not (contains? (:tools binding) tool)
      (fail "tool is not granted to role" {:role role :tool tool}))
    (when-not (fn? adapter) (fail "tool adapter is unavailable" {:role role :tool tool}))
    {:role role :tool tool
     :invoke (fn [request]
               (adapter (assoc request :role role
                               :model (:model binding)
                               :route (route-summary role binding
                                                     (get-in config [:providers (:provider binding)])))))}))

;; ---------------------------------------------------------------------------
;; Node 5: final-verifier-independence - verifier separation
;; ---------------------------------------------------------------------------
