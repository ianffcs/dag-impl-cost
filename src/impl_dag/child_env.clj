(ns impl-dag.child-env
  "The environment variables an agent child process may receive.

  An agent runs commands steered by task and repository text, so it gets named
  variables only.  Any other variable is dropped, silently and without a
  warning; the operator adds names with IMPL_DAG_AGENT_ENV (see
  `impl-dag.settings/agent-env-names`).

  Lanes: `:qwen` (the Qwen CLI, which calls the router), `:swe-http` (`bb swe
  run`, which calls the router) and `:swe-subagent` (`bb swe subagent`, which
  starts the kimi or claude CLI and strips provider credentials itself, so it
  gets none here)."
  (:require [impl-dag.settings :as settings]))

(def ^:private common
  (into
   []
   cat
   [;; find programs, the home directory and scratch space; terminal and time
    ["PATH" "HOME" "USER" "LOGNAME" "SHELL" "PWD" "TMPDIR" "TMP" "TEMP" "TZ"
     "TERM" "COLORTERM" "NO_COLOR" "CI"]
    ;; text encoding of prompts, files and tool output
    ["LANG" "LANGUAGE" "LC_ALL" "LC_COLLATE" "LC_CTYPE" "LC_MESSAGES" "LC_MONETARY"
     "LC_NUMERIC" "LC_TIME"]
    ;; relocated config, cache and state of git, mise, gh, claude and cge
    ["XDG_CONFIG_HOME" "XDG_CACHE_HOME" "XDG_DATA_HOME" "XDG_STATE_HOME" "XDG_RUNTIME_DIR"
     "XDG_CONFIG_DIRS" "XDG_DATA_DIRS"]
    ;; reach the model endpoint behind a proxy or a private CA
    ["HTTP_PROXY" "HTTPS_PROXY" "ALL_PROXY" "NO_PROXY"
     "http_proxy" "https_proxy" "all_proxy" "no_proxy"
     "SSL_CERT_FILE" "SSL_CERT_DIR" "NODE_EXTRA_CA_CERTS" "CURL_CA_BUNDLE"
     "REQUESTS_CA_BUNDLE" "GIT_SSL_CAINFO"]
    ;; git identity and config location (git-config values are not passed)
    ["GIT_AUTHOR_NAME" "GIT_AUTHOR_EMAIL" "GIT_COMMITTER_NAME" "GIT_COMMITTER_EMAIL" "EMAIL"
     "GIT_CONFIG_GLOBAL" "GIT_CONFIG_SYSTEM" "GIT_CONFIG_NOSYSTEM" "GIT_TERMINAL_PROMPT"]
    ;; mise shims and the toolchains a node's test command runs
    ["MISE_DATA_DIR" "MISE_CONFIG_DIR" "MISE_CACHE_DIR" "MISE_STATE_DIR" "MISE_ENV"
     "MISE_GLOBAL_CONFIG_FILE" "MISE_TRUSTED_CONFIG_PATHS"
     "JAVA_HOME" "JAVA_CMD" "JAVA_TOOL_OPTIONS" "JDK_JAVA_OPTIONS" "GRAALVM_HOME"
     "CLJ_CONFIG" "CLJ_CACHE" "GITLIBS" "NODE_OPTIONS" "VIRTUAL_ENV" "UV_CACHE_DIR"
     "GOPATH" "GOROOT" "GOCACHE" "GOMODCACHE" "GOFLAGS" "CARGO_HOME" "RUSTUP_HOME"
     "LD_LIBRARY_PATH"]]))

(def ^:private swe
  ;; rhizome stack location; the root swe reads at load time
  ["RHIZOME_STACK_MANIFEST" "SWE_WORKTREES_ROOT"])

(def ^:private lane-names
  {:qwen
   (into
    []
    cat
    [;; the model endpoint and its credential, under the names Qwen settings use
     ["OPENAI_API_KEY" "OPENAI_BASE_URL" "OPENAI_MODEL"
      "SMALL_ROUTER_URL" "SMALL_ROUTER_API_KEY" "SMALL_ROUTER_KEY_WORKSTATION"]
     ;; where the CLI finds its settings, and the header variable they expand
     ["QWEN_HOME" "QWEN_RUNTIME_DIR" "QWEN_CODE_TRUSTED_FOLDERS_PATH"
      "QWEN_CODE_MCP_APPROVALS_PATH" "QWEN_CODE_MEMORY_BASE_DIR" "QWEN_SYSTEM_MD"
      "QWEN_BYPASS_REDACT"]
     ;; limits and retries of an unattended run
     ["QWEN_CODE_API_TIMEOUT_MS" "QWEN_CODE_TOOL_EXECUTION_TIMEOUT_MS"
      "QWEN_CODE_MCP_TOOL_IDLE_TIMEOUT_MS" "QWEN_CODE_UNATTENDED_RETRY"
      "QWEN_CODE_MAX_OUTPUT_TOKENS" "QWEN_CODE_MAX_TOOL_CONCURRENCY"
      "QWEN_CODE_NO_RELAUNCH" "QWEN_CODE_LANG" "QWEN_TLS_INSECURE"]
     ;; protections the operator turned on; dropping them would weaken the run
     ["QWEN_SANDBOX" "QWEN_SANDBOX_IMAGE" "QWEN_SANDBOX_NET" "QWEN_SANDBOX_PROXY_COMMAND"
      "SEATBELT_PROFILE" "SANDBOX_FLAGS" "SANDBOX_MOUNTS" "SANDBOX_SET_UID_GID"
      "QWEN_USAGE_STATISTICS_ENABLED"]
     ;; an agent using the impl-dag skill runs bin/impl-dag
     ["IMPL_DAG_SKILL" "IMPL_DAG_HOME" "IMPL_DAG_LAUNCHER" "IMPL_DAG_FREEBSD_JDK_ROOT"]])

   :swe-http
   (into swe
         [;; the router, its credential, and where swe looks the credential up
          "SMALL_ROUTER_URL" "SMALL_ROUTER_KEY_WORKSTATION"
          "SWE_AUTHINFO" "SWE_GPG" "GNUPGHOME"
          ;; trace headers and the opt-in reload hook
          "RHIZOME_LOOP_ID" "RHIZOME_ATTEMPT" "SWE_RELOAD_URL"])

   :swe-subagent
   (into swe
         [;; which CLI and model a route starts, and where that CLI is logged in
          "SWE_SUBAGENT_ROUTES" "SWE_SUBAGENT_KIMI_EXEC" "SWE_SUBAGENT_KIMI_MODEL"
          "SWE_SUBAGENT_CLAUDE_EXEC" "SWE_SUBAGENT_CLAUDE_MODEL"
          "CLAUDE_CONFIG_DIR" "KIMI_CODE_HOME"])})

(defn child-env
  "The part of `env` that a child in `lane` receives: the common names, the
  lane's own names, and the names the operator added."
  [env lane]
  (select-keys env (concat common (lane-names lane) (settings/agent-env-names env))))
