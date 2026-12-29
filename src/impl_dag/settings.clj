(ns impl-dag.settings
  "OBS-12: pure port of `settings.py`.

  Settings are runtime defaults read from an env file (`.env`, or
  `IMPL_DAG_ENV_FILE`); the shell environment always wins (`setdefault`
  semantics).  Every function here takes the injected env map / filesystem —
  none read the process environment directly, so tests stay hermetic.

  This namespace owns the settings table: defaults, typed getters, source
  attribution, and judgment settings.  Configuration-file parsing and loading
  live in `impl-dag.config`; `parse-env` and `load-env` below are
  compatibility delegates to that single pipeline (resolved lazily so the
  namespaces avoid a load-time cycle, since `impl-dag.config` requires this
  namespace for the settings table and `env-file-path`).

  `source_of` attributes a value to `default`, `.env` (env file) or `env`
  (shell).  `config_rows` reports every known setting with its source and
  masks secret rows with `****`."
  (:require [clojure.string :as str]
            [impl-dag.errors :as errors]
            [impl-dag.paths :as paths]))

(def secret-words ["KEY" "TOKEN" "SECRET" "PASSWORD"])

;; (name, default, group); default nil means unset.
(def settings
  [["SMALL_ROUTER_URL" "http://127.0.0.1:8081" "router"]
   ["QWEN" "qwen" "stage program"]
   ["QWEN_EXTRA_ARGS" nil "stage program"]
   ["MAX_WALL_TIME" "10m" "stage program"]
   ["MAX_TOOL_CALLS" "100" "stage program"]
   ["IMPL_DAG_MODELS" nil "models"]
   ["IMPL_DAG_SHORTLIST_SIZE" "12" "models"]
   ["IMPL_DAG_PLAN_MODELS" nil "models"]
   ["IMPL_DAG_EXEC_MODELS" nil "models"]
   ["IMPL_DAG_VERIFY_MODELS" nil "models"]
   ["IMPL_DAG_AGENT_CONFIG" nil "agent roles"]
   ["MAX_PARALLEL" nil "workers"]
   ["MAX_PARALLEL_COST" "2" "workers"]
   ["MAX_PARALLEL_FAST" "4" "workers"]
   ["IMPL_DAG_MAX_NODES" nil "splits"]
   ["IMPL_DAG_LEDGER" nil "files"]
   ["IMPL_DAG_PRICING" nil "files"]
   ["JUDGMENT_MIN_CONFIDENCE" "0.50" "judgment thresholds"]
   ["JUDGMENT_MAX_BRIEF_REVISIONS" "2" "judgment thresholds"]
   ["JUDGMENT_MAX_DECOMPOSITION_REVISIONS" "2" "judgment thresholds"]
   ["JUDGMENT_MODE" "local" "judgment server"]
   ["JUDGMENT_BIN" "judgment-mcp-server" "judgment server"]
   ["JUDGMENT_DEVICE" "cpu" "judgment server"]
   ["JUDGMENT_MODELS" "multilingual" "judgment server"]
   ["JUDGMENT_PRELOAD" "1" "judgment server"]
   ["JUDGMENT_THREADS" "8" "judgment server"]
   ["JUDGMENT_SSH_HOST" nil "judgment remote"]
   ["JUDGMENT_SSH_USER" nil "judgment remote"]
   ["JUDGMENT_SSH_PORT" nil "judgment remote"]
   ["JUDGMENT_SSH_IDENTITY" nil "judgment remote"]
   ["JUDGMENT_SSH_JUMP" nil "judgment remote"]
   ["JUDGMENT_REMOTE_BIN" "judgment-mcp-server" "judgment remote"]
   ;; OBS-01: local observability infrastructure
   ["OBS_BOOTSTRAP_SERVERS" "localhost:9094" "observability"]
   ["OBS_SCHEMA_REGISTRY_URL" "http://localhost:18081" "observability"]
   ["OBS_JDBC_URL" "jdbc:postgresql://localhost:15432/dag_impl_cost_obs" "observability"]
   ["OBS_JDBC_USER" "dag_impl_cost_obs" "observability"]
   ["OBS_JDBC_PASSWORD" "dag_impl_cost_obs_dev" "observability"]
   ["OBS_OUTBOX_DIR" nil "observability"]
   ["OBS_MCP_PORT" nil "observability"]
   ["OBS_NREPL_PORT" nil "observability"]])

(def defaults (into {} (map (fn [[n d _]] [n d]) settings)))

(def judgment-server-env ["JUDGMENT_DEVICE" "JUDGMENT_MODELS" "JUDGMENT_PRELOAD" "JUDGMENT_THREADS"])

(def base-dir
  "The discovered skill root, retained as the checkout BASE_DIR compatibility
  value for callers that use the historical setting."
  (paths/skill-root {}))

(defn runtime-home [env]
  (paths/skill-root env))

(defn env-file-path
  "Resolve the env-file path.  `path` (when given) wins; else
  `IMPL_DAG_ENV_FILE` from `env`; else `<base-dir>/.env`."
  ([env] (env-file-path env nil))
  ([env path]
   (if path
     (str path)
     (or (errors/blank->nil (get env "IMPL_DAG_ENV_FILE"))
         (str (runtime-home env) java.io.File/separator ".env")))))

(defn parse-env
  "Compatibility delegate to `impl-dag.config/parse-env`, which owns the
  `.env` grammar and its exact Python-parity error text.  Kept so existing
  callers (and the architecture baseline) keep working while config-file
  parsing lives in `impl-dag.config`."
  [text label]
  ((requiring-resolve 'impl-dag.config/parse-env) text label))

(defn load-env
  "Compatibility delegate to the system-first `impl-dag.config/load-config`
  over {:env <env> :fs <fs>}, preserving the historical [env fs] /
  [env fs path] shape and the {:env :from-file :loaded-path} result.  The
  parser is selected from the resolved path's suffix, so an
  IMPL_DAG_ENV_FILE ending in `.properties` loads with the properties
  grammar; `.env` behavior is unchanged.  A missing file is a no-op."
  ([env fs] (load-env env fs nil))
  ([env fs path]
   ((requiring-resolve 'impl-dag.config/load-config) {:env env :fs fs} path)))

(defn raw-setting
  "Return the raw value for `name` from `env`, or `default` when unset/empty."
  ([env name] (raw-setting env name nil))
  ([env name default]
   (or (errors/blank->nil (get env name)) default)))

(defn py-repr
  "Python `repr()` for a string value: single-quoted, with backslash and single
  quote escaped.  Used to match Python error message text exactly (`{value!r}`)."
  [s]
  (let [s (str s)]
    (str "'" (-> s (str/replace "\\" "\\\\") (str/replace "'" "\\'")) "'")))

(defn int-setting
  ([env name] (int-setting env name nil))
  ([env name default]
   (let [value (raw-setting env name)]
     (cond
       (nil? value) default
       :else (try (Long/parseLong (str/trim value))
                  (catch NumberFormatException _
                    (throw (errors/feature-run-error
                            (str name " must be an integer, got " (py-repr value))))))))))

(defn float-setting
  ([env name] (float-setting env name nil))
  ([env name default]
   (let [value (raw-setting env name)]
     (cond
       (nil? value) default
       :else (try (Double/parseDouble (str/trim value))
                  (catch NumberFormatException _
                    (throw (errors/feature-run-error
                            (str name " must be a number, got " (py-repr value))))))))))

(defn list-setting
  ([env name] (list-setting env name nil))
  ([env name default]
   (let [value (raw-setting env name)]
     (if (nil? value)
       default
       (into [] (remove str/blank? (map str/trim (str/split value #","))))))))

(defn default-workers
  [env profile]
  (let [name (if (= profile "fast") "MAX_PARALLEL_FAST" "MAX_PARALLEL_COST")]
    (int-setting env name (Long/parseLong (get defaults name)))))

(def agent-env-setting
  "Comma separated names of extra variables to pass to agent child processes.
  Outside the `settings` table, which is pinned at 40 rows."
  "IMPL_DAG_AGENT_ENV")

(defn agent-env-names
  "The extra variable names the operator chose to pass to agents.  Each entry is
  one exact name; there is no wildcard."
  [env]
  (list-setting env agent-env-setting []))

(defn qwen-binary [env] (raw-setting env "QWEN" (get defaults "QWEN")))

(defn router-url [env] (raw-setting env "SMALL_ROUTER_URL" (get defaults "SMALL_ROUTER_URL")))

(defn shortlist-size [env]
  (int-setting env "IMPL_DAG_SHORTLIST_SIZE" (Long/parseLong (get defaults "IMPL_DAG_SHORTLIST_SIZE"))))

(defn max-parallel [env profile]
  (int-setting env "MAX_PARALLEL" (default-workers env profile)))

(defn source-of
  "Where `name` came from: `default`, `.env` (env file) or `env` (shell).
  `from-file` is the map of values the env file contributed."
  [env from-file name]
  (cond
    (not (contains? env name)) "default"
    (= (get from-file name) (get env name)) ".env"
    :else "env"))

(defn is-secret
  [name]
  (let [upper (str/upper-case name)]
    (boolean (some #(str/includes? upper %) secret-words))))

(defn config-rows
  "Every known setting as {name value source group}; secret rows masked."
  [env from-file]
  (mapv (fn [[name default group]]
          (let [source (source-of env from-file name)
                value (if (= source "default") default (get env name))
                value (if (and (some? value) (is-secret name)) "****" value)]
            {"name" name "value" value "source" source "group" group}))
        settings))

(defn judgment-server-env-map
  [env]
  (into {} (map (fn [name] [name (raw-setting env name (get defaults name))]) judgment-server-env)))

(defn- shlex-quote
  "POSIX shell single-quote, matching Python shlex.quote."
  [s]
  (let [s (str s)]
    (if (and (seq s) (every? #(re-matches #"[A-Za-z0-9_@%+=:,./-]" (str %)) s))
      s
      (str "'" (str/replace s "'" "'\"'\"'") "'"))))

(defn- shlex-join
  "Join tokens the way Python shlex.join does (space-separated, each quoted)."
  [tokens]
  (str/join " " (map shlex-quote tokens)))

(defn judgment-command
  "The MCP launch command for the judgment-model server.  Never executes anything."
  [env]
  (let [env-map (judgment-server-env-map env)
        mode (raw-setting env "JUDGMENT_MODE" "local")]
    (cond
      (= mode "local")
      (let [binary (raw-setting env "JUDGMENT_BIN" (get defaults "JUDGMENT_BIN"))]
        {"mode" mode
         "command" binary
         "args" []
         "env" env-map
         "line" (shlex-join (into ["env"] (conj (mapv (fn [[k v]] (str k "=" v)) env-map) binary)))})

      (not= mode "remote")
      (throw (errors/feature-run-error
              (str "JUDGMENT_MODE must be local or remote, got " (py-repr mode))))

      :else
      (let [host (raw-setting env "JUDGMENT_SSH_HOST")]
        (when-not host
          (throw (errors/feature-run-error "JUDGMENT_MODE=remote requires JUDGMENT_SSH_HOST")))
        (let [user (raw-setting env "JUDGMENT_SSH_USER")
              args (cond-> []
                     (raw-setting env "JUDGMENT_SSH_JUMP")
                     (into ["-J" (raw-setting env "JUDGMENT_SSH_JUMP")])

                     (raw-setting env "JUDGMENT_SSH_PORT")
                     (into ["-p" (raw-setting env "JUDGMENT_SSH_PORT")])

                     (raw-setting env "JUDGMENT_SSH_IDENTITY")
                     (into ["-i" (raw-setting env "JUDGMENT_SSH_IDENTITY")])

                     true
                     (into ["-o" "BatchMode=yes" "-o" "ServerAliveInterval=30"
                            (if user (str user "@" host) host)]))
              remote (str/join " "
                               (conj (mapv (fn [[k v]] (str k "=" (shlex-quote v))) env-map)
                                     (shlex-quote (raw-setting env "JUDGMENT_REMOTE_BIN"
                                                               (get defaults "JUDGMENT_REMOTE_BIN")))))
              args (conj args remote)]
          {"mode" mode "command" "ssh" "args" args "env" {}
           "line" (shlex-join (into ["ssh"] args))})))))
