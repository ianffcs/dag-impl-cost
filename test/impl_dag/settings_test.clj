(ns impl-dag.settings-test
  "OBS-12: settings parity tests against the Python oracle contracts."
  (:require [clojure.test :refer [deftest is testing]]
            [impl-dag.config :as impl-dag.config]
            [impl-dag.errors :as errors]
            [impl-dag.settings :as settings]
            [observability.fakes :as fakes]))

;; ---------------------------------------------------------------------------
;; Contract tables
;; ---------------------------------------------------------------------------

(deftest settings-table-shape
  (testing "40 settings rows, each (name default group)"
    (is (= 40 (count settings/settings)))
    (is (every? (fn [row] (and (= 3 (count row))
                               (string? (first row))
                               (string? (nth row 2))))
                settings/settings)))
  (testing "OBS_JDBC_PASSWORD is a secret; OBS_JDBC_USER is not"
    (is (settings/is-secret "OBS_JDBC_PASSWORD"))
    (is (not (settings/is-secret "OBS_JDBC_USER")))))

(deftest source-of-attribution
  (testing "default / .env / env attribution"
    (let [env {"B" "2" "C" "3"}
          from-file {"B" "2"}]
      (is (= "default" (settings/source-of env from-file "A")))
      (is (= ".env" (settings/source-of env from-file "B")))
      (is (= "env" (settings/source-of env from-file "C")))
      (is (= "default" (settings/source-of env from-file "MISSING"))))))

;; ---------------------------------------------------------------------------
;; config_rows
;; ---------------------------------------------------------------------------

(deftest config-rows-shape-and-masking
  (let [env {"MAX_WALL_TIME" "30m" "OBS_JDBC_PASSWORD" "supersecret"}
        rows (settings/config-rows env {})]
    (testing "40 rows with keys group/name/source/value"
      (is (= 40 (count rows)))
      (is (every? #(= #{"group" "name" "source" "value"} (set (keys %))) rows)))
    (testing "OBS_JDBC_PASSWORD masked to **** regardless of value"
      (let [row (first (filter #(= "OBS_JDBC_PASSWORD" (get % "name")) rows))]
        (is (= "****" (get row "value")))
        (is (= "env" (get row "source")))
        (is (= "observability" (get row "group")))))
    (testing "shell value attributed to env"
      (let [row (first (filter #(= "MAX_WALL_TIME" (get % "name")) rows))]
        (is (= "30m" (get row "value")))
        (is (= "env" (get row "source")))))
    (testing "unset setting reports its default and source default"
      (let [row (first (filter #(= "SMALL_ROUTER_URL" (get % "name")) rows))]
        (is (= "http://127.0.0.1:8081" (get row "value")))
        (is (= "default" (get row "source")))))
    (testing "a nil-default unset setting reports null"
      (let [row (first (filter #(= "IMPL_DAG_MODELS" (get % "name")) rows))]
        (is (nil? (get row "value")))
        (is (= "default" (get row "source")))))))

(deftest config-rows-env-file-precedence
  (testing "shell env wins over the env file (setdefault semantics)"
    (let [fs (:filesystem (fakes/fake-filesystem))
          _ (.write-atomic! fs "/tmp/x.env" "MAX_WALL_TIME=5m\nIMPL_DAG_PRICING=/file/pricing.json\n")
          loaded (settings/load-env {"MAX_WALL_TIME" "30m"} fs "/tmp/x.env")
          rows (settings/config-rows (:env loaded) (:from-file loaded))]
      (is (= "30m" (get (first (filter #(= "MAX_WALL_TIME" (get % "name")) rows)) "value")))
      (is (= "env" (get (first (filter #(= "MAX_WALL_TIME" (get % "name")) rows)) "source")))
      (is (= "/file/pricing.json" (get (first (filter #(= "IMPL_DAG_PRICING" (get % "name")) rows)) "value")))
      (is (= ".env" (get (first (filter #(= "IMPL_DAG_PRICING" (get % "name")) rows)) "source"))))))

;; ---------------------------------------------------------------------------
;; parse_env / load_env
;; ---------------------------------------------------------------------------

(deftest parse-env-edge-cases
  (let [text (str "\n# comment\nFOO=bar\nexport BAZ=qux\n"
                  "QUOTED=\"hello world\"\nSINGLE='a b'\n"
                  "TRAILING=value # comment\nHASH_IN=\"a # b\"\nEMPTY=\n")]
    (is (= {"FOO" "bar" "BAZ" "qux" "QUOTED" "hello world" "SINGLE" "a b"
            "TRAILING" "value" "HASH_IN" "a # b" "EMPTY" ""}
           (settings/parse-env text "x.env")))))

(deftest parse-env-malformed-raises-python-message
  (testing "malformed line, 1-based line number"
    (is (thrown-with-msg? clojure.lang.ExceptionInfo
                          #"malformed line, expected KEY=VALUE \(f\.env:1\)"
                          (settings/parse-env "not a line" "f.env"))))
  (testing "unterminated quote"
    (is (thrown-with-msg? clojure.lang.ExceptionInfo
                          #"unterminated or trailing text after quote \(f\.env:1\)"
                          (settings/parse-env "X='unterminated" "f.env"))))
  (testing "the raised error is the port's FeatureRunError base type"
    (is (errors/feature-run-error?
         (try (settings/parse-env "bad" "f.env")
              (catch clojure.lang.ExceptionInfo e e))))))

(deftest load-env-missing-file-is-noop
  (let [fs (:filesystem (fakes/fake-filesystem))
        loaded (settings/load-env {"A" "1"} fs "/tmp/absent.env")]
    (is (= {"A" "1"} (:env loaded)))
    (is (= {} (:from-file loaded)))
    (is (nil? (:loaded-path loaded)))))

;; ---------------------------------------------------------------------------
;; Stage 1: parse-env / load-env are compatibility delegates of
;; impl-dag.config (which owns config-file parsing and loading).  Behavior —
;; grammar, exact errors, precedence, result shape — is unchanged.
;; ---------------------------------------------------------------------------

(deftest parse-env-delegates-to-config-with-identical-results
  (let [text "# c\nexport A=\"b\"  # note\nB='d e'\nF=bare value\n"]
    (is (= (settings/parse-env text "x.env")
           (impl-dag.config/parse-env text "x.env"))))
  (is (= "malformed line, expected KEY=VALUE (x.env:1)"
         (try (settings/parse-env "BAD LINE" "x.env")
              (catch clojure.lang.ExceptionInfo e (ex-message e))))))

(deftest load-env-delegates-to-load-config-with-identical-results
  (let [fs (:filesystem (fakes/fake-filesystem))
        _ (.write-atomic! fs "/tmp/del.env" "MAX_WALL_TIME=5m\nONLY_FILE=1\n")
        shell {"MAX_WALL_TIME" "30m"}
        via-load-env (settings/load-env shell fs "/tmp/del.env")
        via-load-config (impl-dag.config/load-config {:env shell :fs fs} "/tmp/del.env")]
    (is (= via-load-config via-load-env))
    (is (= {"MAX_WALL_TIME" "30m" "ONLY_FILE" "1"} (:env via-load-env)))
    (is (= {"ONLY_FILE" "1"} (:from-file via-load-env)))
    (is (= "/tmp/del.env" (:loaded-path via-load-env)))))

(deftest load-env-selects-properties-grammar-by-suffix
  (testing "an IMPL_DAG_ENV_FILE ending in .properties loads with the
            properties parser (new capability; .env behavior unchanged)"
    (let [fs (:filesystem (fakes/fake-filesystem))
          _ (.write-atomic! fs "/tmp/app.properties" "a: 1\nb=2\n")
          loaded (settings/load-env {"IMPL_DAG_ENV_FILE" "/tmp/app.properties"} fs)]
      (is (= {"a" "1" "b" "2"} (:from-file loaded)))
      (is (= "/tmp/app.properties" (:loaded-path loaded))))))

;; ---------------------------------------------------------------------------
;; env-file path — the project root, not the source directory
;; ---------------------------------------------------------------------------

(deftest env-file-path-is-project-root-relative
  (testing "base-dir is the project root (holds deps.edn), matching Python BASE_DIR"
    (is (.isFile (java.io.File. settings/base-dir "deps.edn")))
    (is (= (str settings/base-dir java.io.File/separator ".env")
           (settings/env-file-path {}))))
  (testing "IMPL_DAG_ENV_FILE wins over the default"
    (is (= "/custom/x.env" (settings/env-file-path {"IMPL_DAG_ENV_FILE" "/custom/x.env"}))))
  (testing "an explicit path argument wins over everything"
    (is (= "/given/y.env"
           (settings/env-file-path {"IMPL_DAG_ENV_FILE" "/custom/x.env"} "/given/y.env")))))

;; ---------------------------------------------------------------------------
;; Credentials stay out of config_rows
;; ---------------------------------------------------------------------------

(deftest router-api-key-is-not-a-config-row
  (testing "SMALL_ROUTER_API_KEY is read for auth but never surfaced as a setting"
    (let [rows (settings/config-rows {"SMALL_ROUTER_API_KEY" "topsecret"} {})
          names (set (map #(get % "name") rows))]
      (is (= 40 (count rows)))
      (is (not (contains? names "SMALL_ROUTER_API_KEY")))
      (is (not-any? #(.contains (str %) "topsecret") rows)))))

;; ---------------------------------------------------------------------------
;; Typed getters
;; ---------------------------------------------------------------------------

(deftest typed-getters
  (is (= 12 (settings/shortlist-size {})))
  (is (= 7 (settings/int-setting {"IMPL_DAG_SHORTLIST_SIZE" "7"} "IMPL_DAG_SHORTLIST_SIZE")))
  (is (= 2 (settings/default-workers {} "cost")))
  (is (= 4 (settings/default-workers {} "fast")))
  (is (= 9 (settings/max-parallel {"MAX_PARALLEL" "9"} "cost")))
  (is (= 0.5 (settings/float-setting {"JUDGMENT_MIN_CONFIDENCE" "0.5"} "JUDGMENT_MIN_CONFIDENCE")))
  (is (= ["a" "b"] (settings/list-setting {"IMPL_DAG_MODELS" "a, b"} "IMPL_DAG_MODELS")))
  (is (= "qwen" (settings/qwen-binary {})))
  (is (= "http://127.0.0.1:8081" (settings/router-url {}))))

(deftest typed-getter-errors-use-python-repr
  (is (thrown-with-msg? clojure.lang.ExceptionInfo
                        #"IMPL_DAG_SHORTLIST_SIZE must be an integer, got 'abc'"
                        (settings/int-setting {"IMPL_DAG_SHORTLIST_SIZE" "abc"}
                                              "IMPL_DAG_SHORTLIST_SIZE")))
  (is (thrown-with-msg? clojure.lang.ExceptionInfo
                        #"JUDGMENT_MIN_CONFIDENCE must be a number, got 'x'"
                        (settings/float-setting {"JUDGMENT_MIN_CONFIDENCE" "x"}
                                                "JUDGMENT_MIN_CONFIDENCE"))))

;; ---------------------------------------------------------------------------
;; judgment_command
;; ---------------------------------------------------------------------------

(deftest judgment-command-local
  (let [result (settings/judgment-command {})]
    (is (= "local" (get result "mode")))
    (is (= "judgment-mcp-server" (get result "command")))
    (is (= [] (get result "args")))
    (is (= {"JUDGMENT_DEVICE" "cpu" "JUDGMENT_MODELS" "multilingual"
            "JUDGMENT_PRELOAD" "1" "JUDGMENT_THREADS" "8"} (get result "env")))
    (is (= "env JUDGMENT_DEVICE=cpu JUDGMENT_MODELS=multilingual JUDGMENT_PRELOAD=1 JUDGMENT_THREADS=8 judgment-mcp-server"
           (get result "line")))))

(deftest judgment-command-remote
  (let [result (settings/judgment-command {"JUDGMENT_MODE" "remote" "JUDGMENT_SSH_HOST" "example.com"
                                       "JUDGMENT_SSH_USER" "bob" "JUDGMENT_SSH_PORT" "2222"})]
    (is (= "ssh" (get result "command")))
    (is (= {} (get result "env")))
    (is (= "ssh -p 2222 -o BatchMode=yes -o ServerAliveInterval=30 bob@example.com 'JUDGMENT_DEVICE=cpu JUDGMENT_MODELS=multilingual JUDGMENT_PRELOAD=1 JUDGMENT_THREADS=8 judgment-mcp-server'"
           (get result "line")))))

(deftest judgment-command-errors
  (is (thrown-with-msg? clojure.lang.ExceptionInfo
                        #"JUDGMENT_MODE=remote requires JUDGMENT_SSH_HOST"
                        (settings/judgment-command {"JUDGMENT_MODE" "remote"})))
  (is (thrown-with-msg? clojure.lang.ExceptionInfo
                        #"JUDGMENT_MODE must be local or remote, got 'weird'"
                        (settings/judgment-command {"JUDGMENT_MODE" "weird"}))))
