(ns impl-dag.worker-config-test
  "Focused coverage for the worker_config seam: script/argv validation errors,
  generic isolated worker construction and metadata, reviewed tunable
  propagation, and router-versus-generic verifier selection.  End-to-end
  behavior stays covered by the adaptive-cli, standalone, and SWE suites
  through the real CLI."
  (:require [clojure.string :as str]
            [clojure.test :refer [deftest is testing]]
            [impl-dag.adaptive-fixtures :as fx]
            [impl-dag.errors :as errors]
            [impl-dag.stack-manifest :as stack-manifest]
            [impl-dag.worker-config :as worker-config]))

(defn- fails-with?
  "True when `thunk` throws a FeatureRunError whose message contains `msg`."
  [msg thunk]
  (try
    (thunk)
    false
    (catch clojure.lang.ExceptionInfo exc
      (and (errors/feature-run-error? exc)
           (str/includes? (ex-message exc) msg)))))

(deftest worker-executor-validates-argv
  (let [system (fx/make-system)]
    (testing "invalid JSON argv"
      (is (fails-with? "--executor-argv is not valid JSON"
                       #(worker-config/worker-executor system {"--executor-argv" "not json"} "executor"))))
    (testing "empty JSON array"
      (is (fails-with? "--executor-argv must be a non-empty JSON array of strings"
                       #(worker-config/worker-executor system {"--executor-argv" "[]"} "executor"))))
    (testing "non-string entries"
      (is (fails-with? "--verifier-argv must be a non-empty JSON array of strings"
                       #(worker-config/worker-executor system {"--verifier-argv" "[\"/usr/bin/true\", 7]"} "verifier"))))
    (testing "blank string entries"
      (is (fails-with? "--executor-argv must be a non-empty JSON array of strings"
                       #(worker-config/worker-executor system {"--executor-argv" "[\"  \"]"} "executor"))))
    (testing "script and argv are mutually exclusive"
      (is (fails-with? "executor accepts only one of --executor-script or --executor-argv"
                       #(worker-config/worker-executor system
                                                       {"--executor-script" "/tmp/x"
                                                        "--executor-argv" "[\"/usr/bin/true\"]"}
                                                       "executor"))))
    (testing "missing both"
      (is (fails-with? "verifier requires --verifier-script or --verifier-argv"
                       #(worker-config/worker-executor system {} "verifier"))))
    (testing "unreadable script"
      (is (fails-with? "cannot read executor script /no/such/script.py"
                       #(worker-config/worker-executor system {"--executor-script" "/no/such/script.py"} "executor"))))))

(deftest worker-executor-builds-generic-isolated-worker
  (let [system (fx/make-system)
        worker (worker-config/worker-executor system {"--executor-argv" "[\"/usr/bin/true\"]"} "executor")]
    (is (worker-config/configured-worker? {"--executor-argv" "[\"/usr/bin/true\"]"} "executor"))
    (is (not (worker-config/configured-worker? {} "executor")))
    (is (true? (:isolated worker)))
    (let [json-worker (worker-config/json-worker worker)]
      (is (true? (:isolated (meta json-worker))))
      (is (true? (:isolated? (meta json-worker)))))))

(deftest with-reviewed-tunables-merges-decision-fields-and-preserves-metadata
  (let [routing {"decisions" {"n1" {"exec_model" "m" "effort" "low" "temperature" 0.5
                                    "max_tokens" 128 "timeout_seconds" 90}}}
        seen (atom nil)
        worker (with-meta (fn [node _inputs _attempt-dir] (reset! seen node) {"status" "ok"})
                          {:isolated true :marker :kept})
        wrapped (worker-config/with-reviewed-tunables worker routing nil)]
    (is (= :kept (:marker (meta wrapped))))
    (is (= {"status" "ok"} (wrapped {"id" "n1"} {} "/tmp/attempt")))
    (is (= {"id" "n1" "effort" "low" "temperature" 0.5
            "max_tokens" 128 "timeout_seconds" 90}
           @seen))
    (testing "nil worker or non-map routing pass through untouched"
      (is (nil? (worker-config/with-reviewed-tunables nil routing)))
      (is (identical? worker (worker-config/with-reviewed-tunables worker nil))))))

(deftest selected-verify-refuses-router-with-script-worker
  (let [system (fx/make-system)]
    (is (fails-with? "--verifier-router cannot be combined with --verifier-script or --verifier-argv"
                     #(worker-config/selected-verify system {"--verifier-router" true
                                                             "--verifier-script" "/no/such.py"})))))

(deftest selected-executor-refuses-invalid-swe-options
  (let [system (fx/make-system)]
    (is (fails-with? "argument --swe-effort must be one of low, medium, high, xhigh, max"
                     #(worker-config/selected-executor system {"--executor-swe" true
                                                               "--swe-effort" "extreme"})))
    (is (fails-with? "argument --swe-temperature must be a finite number in [0, 2]"
                     #(worker-config/selected-executor system {"--executor-swe" true
                                                               "--swe-temperature" "3"})))
    (is (fails-with? "argument --swe-max-tokens must be a positive integer"
                     #(worker-config/selected-executor system {"--executor-swe" true
                                                               "--swe-max-tokens" "0"})))
    (is (fails-with? "argument --timeout must be an integer >= 90 seconds"
                     #(worker-config/selected-executor system {"--executor-swe" true
                                                               "--timeout" "60"})))
    (is (fails-with? "argument --swe-model-aliases must be EDN"
                     #(worker-config/selected-executor system {"--executor-swe" true
                                                               "--swe-model-aliases" "{{"})))))

(deftest selected-executor-does-not-read-stack-manifest-when-dispatcher-is-explicit
  (fx/with-temp-dir
    (fn [dir]
      (fx/write-file! (str dir "/bb.edn") "{}\n")
      (with-redefs [stack-manifest/swe-dispatcher-dir
                    (fn [_] (throw (ex-info "unexpected stack-manifest read" {})))]
        (is (ifn? (:executor (worker-config/selected-executor
                              (fx/make-system)
                              {"--executor-swe" true "--swe-dispatcher" dir}))))))))

(deftest swe-executor-options-builds-defaults-and-overrides-without-starting-workers
  (let [env {"SWE_DISPATCHER_DIR" "/env/dispatcher"}
        process (fn [& _] (throw (ex-info "process started" {})))
        fallback (fn [& _] (throw (ex-info "fallback started" {})))
        system {:env env :process process}]
    (testing "defaults keep adapter construction separate from option assembly"
      (let [options (worker-config/swe-executor-options
                     system {"--swe-worktree" "/worktree"} fallback "/manifest/dispatcher")]
        (is (= "/worktree" (:worktree-dir options)))
        (is (= "/env/dispatcher" (:dispatcher-dir options)))
        (is (= "subagent" (:mode options)))
        (is (= 300 (:timeout-seconds options)))
        (is (identical? fallback (:fallback options)))
        (is (identical? process (:run-process options)))
        (is (identical? env (:env options)))
        (is (not (contains? options :effort)))
        (is (not (contains? options :temperature)))
        (is (not (contains? options :max-tokens)))
        (is (not (contains? options :max-attempts)))))
    (testing "explicit flags override defaults and parse optional tunables"
      (let [options (worker-config/swe-executor-options
                     system
                     {"--swe-worktree" "/worktree"
                      "--swe-repo" "/repo"
                      "--swe-dispatcher" "/flag/dispatcher"
                      "--swe-mode" "http"
                      "--swe-backend" "kimi"
                      "--swe-test-command" "make test"
                      "--swe-profile" "implementation"
                      "--swe-artifacts-dir" "/artifacts"
                      "--swe-run-index" "/run-index"
                      "--swe-routes" "{\"kimi\" {}}"
                      "--timeout" "120"
                      "--swe-model-aliases" "{\"router/model\" \"cli/model\"}"
                      "--swe-effort" "low"
                      "--swe-temperature" "0.25"
                      "--swe-max-tokens" "512"
                      "--swe-max-attempts" "4"}
                     fallback "/manifest/dispatcher")]
        (is (= {:worktree-dir "/worktree"
                :repo-dir "/repo"
                :dispatcher-dir "/flag/dispatcher"
                :mode "http"
                :backend "kimi"
                :test-command "make test"
                :profile "implementation"
                :artifacts-dir "/artifacts"
                :run-index "/run-index"
                :routes "{\"kimi\" {}}"
                :timeout-seconds 120
                :model-aliases {"router/model" "cli/model"}
                :effort "low"
                :temperature 0.25
                :max-tokens 512
                :max-attempts 4}
               (select-keys options [:worktree-dir :repo-dir :dispatcher-dir :mode :backend
                                     :test-command :profile :artifacts-dir :run-index :routes
                                     :timeout-seconds :model-aliases :effort :temperature
                                     :max-tokens :max-attempts])))))))

(deftest verifier-fn-requires-verdict-artifact
  (let [system (fx/make-system)
        execute! (fn [_node _accepted _attempt-dir] {"artifacts" {} "metrics" {}})]
    (is (fails-with? "verifier must produce JSON artifact 'verdict'"
                     #((worker-config/verifier-fn execute! system)
                       {"id" "b"} {} "/no/such/attempt-dir")))))
