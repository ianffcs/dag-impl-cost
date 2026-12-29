(ns impl-dag.child-env-test
  "The environment an agent child process receives, per lane.  Every value is a
  dummy; assertions report names, never values."
  (:require [clojure.set :as set]
            [clojure.string :as str]
            [clojure.test :refer [deftest is testing]]
            [impl-dag.adaptive-fixtures :as fx]
            [impl-dag.child-env :as child-env]
            [impl-dag.stage :as stage]
            [impl-dag.swe :as swe]))

(def ^:private secrets
  {"OBS_JDBC_PASSWORD" "dummy-jdbc-password"
   "OBS_JDBC_USER" "dummy-jdbc-user"
   "OBS_AUTH_TOKEN" "dummy-obs-token"
   "UNRELATED_TOKEN" "dummy-unrelated-token"
   "AWS_SECRET_ACCESS_KEY" "dummy-aws-secret"
   "GITHUB_TOKEN" "dummy-github-token"
   "MY_PLAIN_SETTING" "dummy-plain-value"})

(def ^:private router-credentials
  {"SMALL_ROUTER_API_KEY" "dummy-router-api-key"
   "SMALL_ROUTER_KEY_WORKSTATION" "dummy-router-workstation-key"})

(def ^:private runner-controls
  {"QWEN" "/bin/true" "QWEN_EXTRA_ARGS" "--debug" "MAX_WALL_TIME" "30m" "MAX_TOOL_CALLS" "9"})

(def ^:private base {"PATH" "/usr/bin:/bin" "HOME" "/home/dummy"})

(defn- qwen-env
  "The env the Qwen lane hands to its process runner."
  [env]
  (let [seen (atom nil)
        agent (stage/qwen-agent {:env env :process (fn [request] (reset! seen (:env request)) {:exit 0})})]
    (agent "prompt" "model-a" nil "/dev/null" "/dev/null")
    @seen))

(defn- swe-run
  "Run one failing node through the dispatcher lane in `mode`; the env its
  process got and the result.md it left."
  [mode env stdout]
  (fx/with-temp-dir
    (fn [dir]
      (spit (str dir "/bb.edn") "{}")
      (let [seen (atom nil)
            attempt (doto (java.io.File. (str dir) "attempt") .mkdirs)
            worker (swe/make-executor
                    {:worktree-dir "/work/repo" :dispatcher-dir (str dir) :mode mode
                     :test-command "make test" :profile "testing" :revision-id "revision-1"
                     :model-aliases {"model-a" "kimi-a"} :envelope "ENV" :env env
                     :run-process (fn [request]
                                    (reset! seen (:env request))
                                    {:exit 1 :stdout stdout :stderr ""})})]
        (is (thrown? clojure.lang.ExceptionInfo
                     (worker {"id" "node-1" "brief" "Implement one outcome" "model" "model-a"
                              "attempt_id" "attempt-1" "revision_id" "revision-1"
                              "writes" ["src/example.clj"] "deps" []}
                             {} (str attempt))))
        {:env @seen :report (slurp (str attempt "/result.md"))}))))

(def ^:private lanes
  {:qwen qwen-env
   :swe-subagent #(:env (swe-run "subagent" % ""))
   :swe-http #(:env (swe-run "http" % ""))})

(defn- names [env] (set (keys env)))

(deftest unlisted-variables-reach-no-lane
  (doseq [[lane run] lanes]
    (testing lane
      (let [child (names (run (merge base runner-controls secrets)))]
        (is (set/subset? (names base) child))
        (is (empty? (set/intersection (names secrets) child)))))))

(deftest router-credential-reaches-only-a-lane-that-calls-the-router
  (let [credentials #(set/intersection (names router-credentials)
                                       (names ((lanes %) (merge base router-credentials))))]
    (is (= (names router-credentials) (credentials :qwen)))
    (is (= #{"SMALL_ROUTER_KEY_WORKSTATION"} (credentials :swe-http)))
    (is (= #{} (credentials :swe-subagent)))))

(def ^:private needed
  "What each lane was seen to need, written out so that dropping a name from the
  allowlist fails here."
  (let [common ["PATH" "HOME" "USER" "LOGNAME" "SHELL" "TERM" "NO_COLOR" "TMPDIR" "TMP" "TEMP" "TZ"
                "LANG" "LC_ALL" "LC_CTYPE"
                "XDG_CONFIG_HOME" "XDG_CACHE_HOME" "XDG_DATA_HOME" "XDG_STATE_HOME" "XDG_RUNTIME_DIR"
                "HTTP_PROXY" "HTTPS_PROXY" "NO_PROXY" "http_proxy" "https_proxy" "no_proxy"
                "SSL_CERT_FILE" "SSL_CERT_DIR" "NODE_EXTRA_CA_CERTS"
                "GIT_AUTHOR_NAME" "GIT_AUTHOR_EMAIL" "GIT_COMMITTER_NAME" "GIT_COMMITTER_EMAIL"
                "GIT_CONFIG_GLOBAL" "JAVA_HOME" "GOPATH" "GOCACHE" "GOMODCACHE"
                "MISE_DATA_DIR" "MISE_CONFIG_DIR" "MISE_TRUSTED_CONFIG_PATHS"]]
    {:qwen (into common ["OPENAI_API_KEY" "OPENAI_BASE_URL" "OPENAI_MODEL" "SMALL_ROUTER_URL"
                         "QWEN_HOME" "QWEN_RUNTIME_DIR" "QWEN_BYPASS_REDACT" "QWEN_SANDBOX"
                         "IMPL_DAG_SKILL" "IMPL_DAG_LAUNCHER"])
     :swe-subagent (into common ["RHIZOME_STACK_MANIFEST" "SWE_WORKTREES_ROOT" "SWE_SUBAGENT_ROUTES"
                                 "SWE_SUBAGENT_KIMI_EXEC" "SWE_SUBAGENT_KIMI_MODEL"
                                 "SWE_SUBAGENT_CLAUDE_EXEC" "SWE_SUBAGENT_CLAUDE_MODEL" "CLAUDE_CONFIG_DIR"])
     :swe-http (into common ["RHIZOME_STACK_MANIFEST" "SWE_WORKTREES_ROOT" "SMALL_ROUTER_URL"
                             "SWE_AUTHINFO" "SWE_GPG" "GNUPGHOME" "RHIZOME_LOOP_ID" "RHIZOME_ATTEMPT"
                             "SWE_RELOAD_URL"])}))

(deftest needed-variables-reach-their-lane
  (doseq [[lane run] lanes]
    (testing lane
      (let [env (zipmap (needed lane) (map #(str "dummy-" %) (range)))]
        (is (= env (select-keys (run env) (keys env))))))))

(deftest runner-controls-stay-out-and-the-yolo-variable-stays-in
  (let [child (qwen-env (merge base runner-controls
                               {"IMPL_DAG_AGENT_ENV" (str/join "," (keys runner-controls))}))]
    (is (= "1" (get child "QWEN_CODE_SUPPRESS_YOLO_WARNING")))
    (is (empty? (set/intersection (names runner-controls) (names child))))))

(deftest operator-names-extra-variables-exactly
  (doseq [[lane run] lanes]
    (testing lane
      (let [extra #(set/intersection (names secrets)
                                     (names (run (merge base secrets {"IMPL_DAG_AGENT_ENV" %}))))]
        (is (= #{"MY_PLAIN_SETTING" "UNRELATED_TOKEN"} (extra " MY_PLAIN_SETTING, UNRELATED_TOKEN,,")))
        (is (= #{} (extra "")))
        (testing "no wildcard"
          (is (= #{} (extra "*,OBS_*,OBS_.*,UNRELATED"))))
        (testing "a named variable that is unset is not invented"
          (is (not (contains? (run (assoc base "IMPL_DAG_AGENT_ENV" "NOT_SET")) "NOT_SET"))))))))

(deftest a-secret-that-is-not-passed-on-is-still-redacted
  (doseq [mode ["subagent" "http"]]
    (testing mode
      (let [secret (secrets "OBS_JDBC_PASSWORD")
            {:keys [env report]} (swe-run mode (merge base secrets) (str "leak " secret " here"))]
        (is (not (contains? env "OBS_JDBC_PASSWORD")))
        (is (not (str/includes? report secret)))))))

(deftest unknown-lane-gets-no-lane-specific-variable
  (is (= (names base)
         (names (child-env/child-env (merge base secrets router-credentials) :unknown)))))
