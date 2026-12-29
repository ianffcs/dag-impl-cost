(ns impl-dag.stage-runner-test
  "OBS-14 wave 1B: stage runner port (stage_runner.py) with a real process
  adapter.  Fake agents are Clojure fns; the Qwen adapter is exercised against a
  fake `qwen` sh script in a temp dir, never the real binary.

  Deferred oracle tests (need impl_dag.cmd_run, not yet ported):
  test_cmd_run_happy_path, node_failure_blocks_dependents, verifier_rejects,
  main_reports_stage_error_exit_2, cmd_run_cannot_accept_prior_verifier_files,
  cmd_run_records_adapter_exception_as_node_failure,
  test_impl_dag_qwen_uses_installed_agent."
  (:require [clojure.data.json :as json]
            [clojure.java.io :as io]
            [clojure.string :as str]
            [clojure.test :refer [deftest is testing use-fixtures]]
            [impl-dag.errors :as errors]
            [impl-dag.process :as process]
            [impl-dag.stage :as stage])
  (:import [java.nio.file Files]
           [java.nio.file.attribute FileAttribute]))

(def ^:private made-dirs (atom []))

(defn- tmp-dir []
  (let [d (str (Files/createTempDirectory "stage-test" (make-array FileAttribute 0)))]
    (swap! made-dirs conj d)
    d))

(defn- delete-tree! [path]
  (doseq [^java.io.File f (reverse (file-seq (io/file path)))]
    (.delete f)))

(use-fixtures :once
  (fn [t] (try (t) (finally (run! delete-tree! @made-dirs) (reset! made-dirs [])))))

(defn- fixture []
  (json/read-str (slurp "test/fixtures/python-contracts/stage_runner.json")))

(defn- write! [path content]
  (io/make-parents path)
  (spit path content))

(defn- paths [dir]
  {:json (str dir "/exec.json") :log (str dir "/exec.log")
   :done (str dir "/exec.done.md") :metrics (str dir "/exec.metrics.json")})

(defn- fake-agent
  "Agent writing `payload` to json-path and the done doc, returning `exit`."
  [{:keys [payload exit done? usage]
    :or {exit 0 done? true}} done-path]
  (fn [_prompt _model _resume json-path log-path]
    (when payload (write! json-path (if (string? payload) payload (json/write-str payload))))
    (when usage (write! json-path (json/write-str usage)))
    (write! log-path "log")
    (when done? (write! done-path "done"))
    exit))

(defn- tmp-dir-of [p] (str (.getParent (io/file (:json p))) "/"))

(defn- metrics [p] (json/read-str (slurp (:metrics p))))

(defn- run [agent p & [opts]]
  (stage/run-stage agent "PROMPT" "m1" (:json p) (:log p) (:done p) opts))

(deftest golden-contract
  (let [g (fixture)]
    (testing "token-usage"
      (is (= (get g "token_usage_flat") (stage/token-usage [{"usage" {"input_tokens" 3 "output_tokens" 4}}])))
      (is (= (get g "token_usage_prompt_completion")
             (stage/token-usage [{"usage" {"prompt_tokens" 7 "completion_tokens" 9}}])))
      (is (= (get g "token_usage_nested")
             (stage/token-usage [{"type" "x"} {"result" "R2" "message" {"usage" {"input_tokens" 7 "output_tokens" 9}}}])))
      (is (= {} (stage/token-usage [{"type" "x"}]))))
    (testing "last-json"
      (let [d (tmp-dir)
            f (str d "/exec.json")]
        (write! f (json/write-str [{"type" "a"} {"result" "R" "session_id" "S1"}]))
        (is (= (get g "last_json_list") (stage/last-json f)))
        (write! f (json/write-str {"result" "R" "session_id" "S2"}))
        (is (= (get g "last_json_object") (stage/last-json f)))
        (write! f "not json")
        (let [ex (try (stage/last-json f) nil (catch clojure.lang.ExceptionInfo e e))
              expected (get g "last_json_invalid")]
          (is (stage/stage-error? ex))
          (is (errors/feature-run-error? ex))
          (is (= (str/replace (get expected "message_prefix") "<TMP>" d)
                 (first (str/split (ex-message ex) #":" 2)))))))
    (testing "qwen command"
      (let [exp (get g "qwen_command")
            agent (stage/qwen-command {} "PROMPT" "m1" nil)]
        (is (= exp agent)))
      (is (= (get g "qwen_command_resume")
             (stage/qwen-command {} "PROMPT" "m1" "SESS"))))))

(deftest qwen-command-settings
  (is (= ["qwen" "-p" "P" "--model" "m1" "--yolo" "--max-wall-time" "10m"
          "--max-tool-calls" "100" "--output-format" "json"]
         (stage/qwen-command {} "P" "m1" nil)))
  (is (= ["/x/q" "-p" "P" "--model" "m1" "--yolo" "--max-wall-time" "30m"
          "--max-tool-calls" "7" "--output-format" "json"
          "--approval-mode" "yolo" "--note" "a b"]
         (stage/qwen-command {"QWEN" "/x/q" "MAX_WALL_TIME" "30m" "MAX_TOOL_CALLS" "7"
                              "QWEN_EXTRA_ARGS" "--approval-mode yolo --note 'a b'"}
                             "P" "m1" nil))))

(deftest run-stage-success-details
  (let [p (paths (tmp-dir))
        seen (atom nil)
        agent (fn [prompt model resume jp lp]
                (reset! seen [prompt model resume])
                ((fake-agent {:payload {"result" "RES" "session_id" "S2"
                                        "message" {"usage" {"input_tokens" 5 "output_tokens" 6}}}}
                             (:done p)) prompt model resume jp lp))
        sid (stage/run-stage agent "PROMPT" "m1" (:json p) (:log p) (:done p) {:resume "RS"})
        m (metrics p)]
    (is (= "S2" sid))
    (is (= "RS" (nth @seen 2)))
    (is (str/starts-with? (first @seen) "PROMPT\nWhen this stage is complete, write concise done-documentation to this exact path:\n"))
    (is (str/includes? (first @seen) (:done p)))
    (is (= "RES" (slurp (str/replace (:json p) #"\.json$" ".md"))))
    (is (= ["model" "stage" "duration_seconds" "input_tokens" "output_tokens" "exit_code"]
           (take 6 (keys m))))
    (is (= "exec" (get m "stage")))
    (is (= [5 6 0] [(get m "input_tokens") (get m "output_tokens") (get m "exit_code")]))
    (is (float? (get m "duration_seconds")))
    (is (= "success" (get m "failure_kind" "success")))))

(deftest run-stage-custom-result-path-and-null-usage
  (let [p (paths (tmp-dir))
        rp (str (tmp-dir) "/custom.md")]
    (is (= "S" (run (fake-agent {:payload {"result" "X" "session_id" "S"}} (:done p)) p {:result-path rp})))
    (is (= "X" (slurp rp)))
    (let [m (metrics p)]
      (is (nil? (get m "input_tokens")))
      (is (nil? (get m "output_tokens"))))))

(deftest run-stage-prompt-completion-tokens
  (let [p (paths (tmp-dir))]
    (run (fake-agent {:payload {"result" "X" "session_id" "S" "usage" {"prompt_tokens" 7 "completion_tokens" 9}}}
                     (:done p)) p)
    (is (= [7 9] ((juxt #(get % "input_tokens") #(get % "output_tokens")) (metrics p))))))

(deftest nonzero-exit-is-stage-failure
  (let [p (paths (tmp-dir))
        ex (try (run (fake-agent {:payload {"result" "x"} :exit 3} (:done p)) p) nil
                (catch clojure.lang.ExceptionInfo e e))]
    (is (stage/stage-error? ex))
    (is (= (str "Qwen stage failed with model m1; see " (:log p)) (ex-message ex)))
    (is (= 3 (get (metrics p) "exit_code")))
    (is (= :stage (:failure-kind (ex-data ex))))
    (is (= :nonzero-exit (:failure-reason (ex-data ex))))))

(deftest missing-and-blank-done-doc
  (let [p (paths (tmp-dir))
        ex (try (run (fake-agent {:payload {"result" "x"} :done? false} (:done p)) p) nil
                (catch clojure.lang.ExceptionInfo e e))]
    (is (= (str "stage did not create required done-documentation " (:done p)) (ex-message ex)))
    (is (= :stage (:failure-kind (ex-data ex)))))
  (let [p (paths (tmp-dir))
        agent (fn [_ _ _ jp _] (write! jp "{}") (write! (:done p) "  \n") 0)
        ex (try (run agent p) nil (catch clojure.lang.ExceptionInfo e e))]
    (is (= (str "stage did not create required done-documentation " (:done p)) (ex-message ex)))))

(deftest stale-done-doc-removed
  (let [p (paths (tmp-dir))]
    (write! (:done p) "stale")
    (is (thrown? clojure.lang.ExceptionInfo
                 (run (fake-agent {:payload {"result" "x"} :done? false} (:done p)) p)))
    (is (not (.exists (io/file (:done p)))))))

(deftest malformed-output-is-infrastructure
  (let [p (paths (tmp-dir))
        ex (try (run (fake-agent {:payload "not json"} (:done p)) p) nil
                (catch clojure.lang.ExceptionInfo e e))]
    (is (str/starts-with? (ex-message ex) "invalid Qwen JSON in"))
    (is (= :infrastructure (:failure-kind (ex-data ex))))
    (is (= :malformed-output (:failure-reason (ex-data ex))))
    (is (= "infrastructure" (get (metrics p) "failure_kind")))))

(deftest missing-json-is-infrastructure
  (let [p (paths (tmp-dir))
        ex (try (run (fake-agent {} (:done p)) p) nil
                (catch clojure.lang.ExceptionInfo e e))]
    (is (stage/stage-error? ex))
    (is (= :infrastructure (:failure-kind (ex-data ex))))
    (is (= :missing-output (:failure-reason (ex-data ex))))
    (is (.exists (io/file (:metrics p))))))

(deftest agent-throws-metrics-still-written
  (let [p (paths (tmp-dir))
        agent (fn [_ _ _ jp _]
                (write! jp (json/write-str {"usage" {"input_tokens" 13 "output_tokens" 8}}))
                (throw (ex-info "adapter crashed" {})))
        ex (try (run agent p) nil (catch clojure.lang.ExceptionInfo e e))
        m (metrics p)]
    (is (= "stage adapter failed for model m1: adapter crashed" (ex-message ex)))
    (is (= [13 8 nil] [(get m "input_tokens") (get m "output_tokens") (get m "exit_code")]))
    (is (= "adapter crashed" (get m "error")))
    (is (= :infrastructure (:failure-kind (ex-data ex))))
    (is (= :agent-exception (:failure-reason (ex-data ex))))))

(deftest timeout-and-cancel-are-infrastructure
  (doseq [[k reason] [[:timed-out? :timeout] [:cancelled? :cancelled]]]
    (let [p (paths (tmp-dir))
          agent (fn [_ _ _ _ lp] (write! lp "") {:exit 143 k true})
          ex (try (run agent p) nil (catch clojure.lang.ExceptionInfo e e))]
      (is (= :infrastructure (:failure-kind (ex-data ex))))
      (is (= reason (:failure-reason (ex-data ex))))
      (is (= "infrastructure" (get (metrics p) "failure_kind")))
      (is (= 143 (get (metrics p) "exit_code"))))))

(deftest unique-attempt-logs
  (let [p (paths (tmp-dir))
        agent (fn [tag] (fn [_ _ _ jp lp]
                          (write! jp (json/write-str {"result" tag "session_id" tag}))
                          (write! lp (str "log-" tag))
                          (write! (:done p) "d")
                          0))]
    (run (agent "one") p)
    (run (agent "two") p)
    (is (= "log-one" (slurp (str (tmp-dir-of p) "exec.attempt-1.log"))))
    (is (= "log-two" (slurp (str (tmp-dir-of p) "exec.attempt-2.log"))))
    (is (= "one" (get (json/read-str (slurp (str (tmp-dir-of p) "exec.attempt-1.json"))) "result")))
    (is (= "two" (get (json/read-str (slurp (:json p))) "result")))
    (is (= 2 (get (metrics p) "attempt")))
    (is (.exists (io/file (str (tmp-dir-of p) "exec.attempt-1.metrics.json"))))))

;; ---- OBS-14 wave 3 ---------------------------------------------------------

(defn- failure-of [agent p]
  (try (run agent p) nil (catch clojure.lang.ExceptionInfo e e)))

(deftest m1-malformed-qwen-output-is-rejected
  (doseq [[label payload] [["trailing garbage" "{\"result\":\"r\",\"session_id\":\"s\"} garbage"]
                           ["two concatenated objects" "{\"a\":1}{\"b\":2}"]
                           ["scalar 42" "42"]
                           ["null" "null"]
                           ["string" "\"hello\""]
                           ["list of scalars" "[1,2]"]
                           ["empty list" "[]"]
                           ["empty output" ""]]]
    (testing label
      (let [p (paths (tmp-dir))
            ex (failure-of (fake-agent {:payload payload} (:done p)) p)]
        (is (stage/stage-error? ex))
        (is (= :infrastructure (:failure-kind (ex-data ex))))
        (is (= :malformed-output (:failure-reason (ex-data ex))))
        (is (= "malformed-output" (get (metrics p) "failure_reason"))))))
  (testing "whitespace after the value is fine"
    (let [p (paths (tmp-dir))]
      (is (= "s" (run (fake-agent {:payload "  {\"result\":\"r\",\"session_id\":\"s\"}\n\n "} (:done p)) p)))))
  (testing "list whose last element is a map is accepted (oracle parity)"
    (let [p (paths (tmp-dir))]
      (is (= "s2" (run (fake-agent {:payload "[1,{\"result\":\"r\",\"session_id\":\"s2\"}]"} (:done p)) p)))))
  (testing "{} is a map: oracle yields empty session and empty result"
    (let [p (paths (tmp-dir))]
      (is (= "" (run (fake-agent {:payload "{}"} (:done p)) p)))
      (is (= "" (slurp (str (tmp-dir-of p) "exec.md")))))))

(deftest m2-qwen-budget-and-signal-exits-are-infrastructure
  (is (= 55 stage/qwen-budget-exit-code))
  (doseq [[code kind reason] [[55 :infrastructure :tool-interrupted]
                              [137 :infrastructure :signal]
                              [143 :infrastructure :signal]
                              [128 :infrastructure :signal]
                              [1 :stage :nonzero-exit]
                              [2 :stage :nonzero-exit]]]
    (testing (str "exit " code)
      (let [p (paths (tmp-dir))
            ex (failure-of (fake-agent {:payload {"result" "x"} :exit code} (:done p)) p)]
        (is (= kind (:failure-kind (ex-data ex))))
        (is (= reason (:failure-reason (ex-data ex))))
        (is (= code (get (metrics p) "exit_code")))
        (is (= (name kind) (get (metrics p) "failure_kind")))
        (is (= (name reason) (get (metrics p) "failure_reason")))))))

(deftest minor-stale-canonical-log-removed-before-attempt
  (let [p (paths (tmp-dir))]
    (write! (:log p) "STALE LOG")
    (write! (str (tmp-dir-of p) "exec.md") "STALE RESULT")
    (is (thrown? clojure.lang.ExceptionInfo
                 (run (fn [_ _ _ _ _] 1) p)))
    (is (not (.exists (io/file (:log p)))))
    (is (not (.exists (io/file (str (tmp-dir-of p) "exec.md")))))))

(deftest minor-stale-custom-result-path-removed-before-attempt
  (let [p (paths (tmp-dir))
        rp (str (tmp-dir-of p) "custom-result.md")]
    (write! rp "STALE")
    (is (thrown? clojure.lang.ExceptionInfo
                 (run (fn [_ _ _ _ _] 1) p {:result-path rp})))
    (is (not (.exists (io/file rp))))))

(deftest minor-thread-interrupt-is-cancelled-not-agent-exception
  (let [p (paths (tmp-dir))
        ex (try (run (fn [_ _ _ _ _] (throw (InterruptedException. "stop"))) p) nil
                (catch clojure.lang.ExceptionInfo e e))
        interrupted? (Thread/interrupted)]          ; clears the restored flag
    (is (= :infrastructure (:failure-kind (ex-data ex))))
    (is (= :cancelled (:failure-reason (ex-data ex))))
    (is (= "cancelled" (get (metrics p) "failure_reason")))
    (is interrupted? "the interrupt flag is restored for the caller")))

(deftest nit-metrics-json-keeps-oracle-key-order
  (let [p (paths (tmp-dir))]
    (is (thrown? clojure.lang.ExceptionInfo
                 (run (fn [_ _ _ _ _] (throw (ex-info "boom" {}))) p)))
    (let [keys-in-order (map second (re-seq #"(?m)^  \"([a-z_]+)\":" (slurp (:metrics p))))]
      (is (= ["model" "stage" "duration_seconds" "input_tokens" "output_tokens" "exit_code"
              "error" "attempt" "failure_kind" "failure_reason"]
             keys-in-order)))))

;; ---- Qwen adapter with a fake qwen script -------------------------------

(defn- fake-qwen [dir body]
  (let [f (str dir "/qwen")]
    (write! f (str "#!/bin/sh\n" body "\n"))
    (.setExecutable (io/file f) true)
    f))

(defn- system-for [dir qwen extra]
  {:env (merge {"QWEN" qwen "FAKE_DIR" dir "IMPL_DAG_AGENT_ENV" "FAKE_DIR" "PATH" "/usr/bin:/bin"
                "MAX_WALL_TIME" "30m" "MAX_TOOL_CALLS" "9"} extra)
   :process process/run-process})

(deftest qwen-adapter-env-isolation-and-argv
  (let [dir (tmp-dir)
        q (fake-qwen dir (str "env > \"$FAKE_DIR/env.txt\"\n"
                              "printf '%s\\n' \"$@\" > \"$FAKE_DIR/args.txt\"\n"
                              "echo '{\"result\":\"R\",\"session_id\":\"S\"}'\n"
                              "echo oops >&2"))
        p (paths dir)
        agent (stage/qwen-agent (system-for dir q {}))
        sid (run (fn [pr m r jp lp]
                   (write! (:done p) "d")
                   (agent pr m r jp lp)) p)
        env-lines (str/split-lines (slurp (str dir "/env.txt")))
        args (str/split-lines (slurp (str dir "/args.txt")))]
    (is (= "S" sid))
    (is (some #{"QWEN_CODE_SUPPRESS_YOLO_WARNING=1"} env-lines))
    (is (some #{(str "FAKE_DIR=" dir)} env-lines))
    (testing "runner controls do not reach the child"
      (is (not-any? #(re-find #"^(QWEN|MAX_WALL_TIME|MAX_TOOL_CALLS|QWEN_EXTRA_ARGS)=" %) env-lines)))
    (testing "parent JVM env not leaked"
      (is (not-any? #(re-find #"^(HOME|USER)=" %) env-lines)))
    (testing "argv built from typed settings"
      (is (= ["-p"] (take 1 args)))
      (is (= ["--max-wall-time" "30m" "--max-tool-calls" "9"]
             (->> args (drop-while #(not= "--max-wall-time" %)) (take 4)))))
    (is (str/includes? (slurp (:log p)) "oops"))))

(deftest qwen-adapter-timeout-kills-tree-and-writes-metrics
  (let [dir (tmp-dir)
        q (fake-qwen dir "sleep 300 &\nsleep 300")
        p (paths dir)
        agent (stage/qwen-agent (system-for dir q {}) {:timeout-ms 500 :grace-ms 200})
        ex (try (run (fn [pr m r jp lp] (write! (:done p) "d") (agent pr m r jp lp)) p) nil
                (catch clojure.lang.ExceptionInfo e e))]
    (is (= :infrastructure (:failure-kind (ex-data ex))))
    (is (= :timeout (:failure-reason (ex-data ex))))
    (is (= "infrastructure" (get (metrics p) "failure_kind")))))

(deftest qwen-adapter-missing-binary-is-infrastructure
  (let [dir (tmp-dir)
        p (paths dir)
        agent (stage/qwen-agent (system-for dir (str dir "/nope") {}))
        ex (try (run agent p) nil (catch clojure.lang.ExceptionInfo e e))]
    (is (= :infrastructure (:failure-kind (ex-data ex))))
    (is (.exists (io/file (:metrics p))))))

(deftest qwen-adapter-nonzero-exit-passes-through
  (let [dir (tmp-dir)
        q (fake-qwen dir "echo '{}'\nexit 4")
        p (paths dir)
        agent (stage/qwen-agent (system-for dir q {}))
        ex (try (run (fn [pr m r jp lp] (write! (:done p) "d") (agent pr m r jp lp)) p) nil
                (catch clojure.lang.ExceptionInfo e e))]
    (is (= :stage (:failure-kind (ex-data ex))))
    (is (= 4 (get (metrics p) "exit_code")))))

;; ---- OBS-14 wave 4 ----

(deftest w4-last-json-trailing-whitespace-is-json-whitespace-only
  (let [dir (tmp-dir)]
    (doseq [[label tail ok?] [["space/tab/LF/CR" " \t\n\r" true]
                              ["U+2028" " " false]
                              ["NBSP" " " false]
                              ["vertical tab" "\u000b" false]
                              ["form feed" "\f" false]]]
      (let [f (str dir "/j.json")]
        (spit f (str "{\"a\":1}" tail))
        (testing label
          (if ok?
            (is (= {"a" 1} (stage/last-json f)))
            (is (thrown? clojure.lang.ExceptionInfo (stage/last-json f)))))))))

(defn- process-returning [info]
  (fn [{:keys [stdout-path]}]
    (write! stdout-path (json/write-str {"result" "R" "session_id" "S"}))
    info))

(defn- run-with-process [dir info]
  (let [p (paths dir)
        agent (stage/qwen-agent {:env {"QWEN" "/bin/true" "PATH" "/usr/bin:/bin"}
                                 :process (process-returning info)})
        r (try (run (fn [pr m rs jp lp] (write! (:done p) "d") (agent pr m rs jp lp)) p)
               (catch clojure.lang.ExceptionInfo e e))]
    [p r]))

(deftest w4-survivors-and-orphans-reach-stage-metrics
  (let [[p r] (run-with-process (tmp-dir) {:exit 0 :survivors [111 222] :orphans-killed [7 8 9]})
        m (metrics p)]
    (is (= "S" r))
    (is (= [111 222] (get m "survivors")))
    (is (= 3 (get m "orphans_killed")))
    (testing "appended after the existing ordered keys"
      (is (= ["model" "stage" "duration_seconds" "input_tokens" "output_tokens" "exit_code"
              "attempt" "survivors" "orphans_killed"]
             (map second (re-seq #"(?m)^  \"([a-z_]+)\":" (slurp (:metrics p)))))))))

(deftest w4-no-survivor-keys-without-process-info
  (let [p (paths (tmp-dir))]
    (run (fn [_ _ _ jp _] (write! jp "[{\"result\":\"R\"}]") (write! (:done p) "d") 0) p)
    (is (not (contains? (metrics p) "survivors")))
    (is (not (contains? (metrics p) "orphans_killed")))))

(deftest w4-spawn-failed-is-infrastructure-spawn-failed
  (let [[p r] (run-with-process (tmp-dir) {:exit nil :spawn-failed? true :spawn-error "bad interpreter /x"})]
    (is (= :infrastructure (:failure-kind (ex-data r))))
    (is (= :spawn-failed (:failure-reason (ex-data r))))
    (is (= "spawn-failed" (get (metrics p) "failure_reason")))
    (is (str/includes? (ex-message r) "bad interpreter"))))

(deftest w4-bad-shebang-qwen-is-spawn-failed-not-nonzero-exit
  (let [dir (tmp-dir)
        q (str dir "/qwen")
        _ (write! q "#!/nonexistent/interp\necho hi\n")
        _ (.setExecutable (io/file q) true)
        p (paths dir)
        agent (stage/qwen-agent (system-for dir q {}))
        ex (try (run (fn [pr m r jp lp] (write! (:done p) "d") (agent pr m r jp lp)) p) nil
                (catch clojure.lang.ExceptionInfo e e))]
    (is (= :infrastructure (:failure-kind (ex-data ex))))
    (is (= :spawn-failed (:failure-reason (ex-data ex))))))

(deftest w4-missing-binary-stays-missing-binary
  (let [dir (tmp-dir)
        p (paths dir)
        agent (stage/qwen-agent (system-for dir (str dir "/nope") {}))
        ex (try (run agent p) nil (catch clojure.lang.ExceptionInfo e e))]
    (is (= :missing-binary (:failure-reason (ex-data ex))))))

(deftest w4-nonexistent-cwd-is-spawn-failed
  (let [dir (tmp-dir)
        q (fake-qwen dir "echo '{}'")
        p (paths dir)
        agent (stage/qwen-agent (system-for dir q {}) {:cwd "/nonexistent-implproc-cwd"})
        ex (try (run (fn [pr m r jp lp] (write! (:done p) "d") (agent pr m r jp lp)) p) nil
                (catch clojure.lang.ExceptionInfo e e))]
    (is (= :spawn-failed (:failure-reason (ex-data ex))))))

;; ---- OBS-14 wave 2: test_impl_dag_qwen_uses_installed_agent ----

(deftest test-impl-dag-qwen-uses-installed-agent
  ;; the system's installed :agent is what stage/system-agent hands the runner
  ;; (Python: monkeypatch impl_dag.AGENT); the real qwen binary is never spawned.
  (let [calls (atom 0)
        installed (fn [_ _ _ jp _]
                    (swap! calls inc)
                    (write! jp (json/write-str [{"type" "result" "result" "ok" "session_id" "sess-1"}]))
                    0)
        dir (tmp-dir)
        done (str dir "/done.md")
        agent (stage/system-agent {:env {} :agent installed})]
    (is (identical? installed agent))
    (is (= "sess-1" (stage/run-stage (fn [pr m r jp lp] (write! done "d") (agent pr m r jp lp))
                                     "prompt" "m" (str dir "/exec.json") (str dir "/exec.log") done)))
    (is (= 1 @calls))))

;; ---- OBS-14 wave 5: per-generation usage ----

(deftest metrics-record-per-generation-usage
  (let [p (paths (tmp-dir))
        g1 {"input_tokens" 10 "output_tokens" 1}
        g2 {"input_tokens" 20 "output_tokens" 2}
        payload [{"type" "assistant" "message" {"usage" g1}}
                 {"type" "x"}
                 {"type" "assistant" "message" {"usage" g2}}
                 {"type" "result" "result" "R" "session_id" "S"}]]
    (run (fake-agent {:payload payload} (:done p)) p)
    (let [m (metrics p)]
      (is (= [g1 g2] (get m "generations")))
      ;; summed/latest fields unchanged (parity)
      (is (= 20 (get m "input_tokens")))
      (is (= 2 (get m "output_tokens"))))))

(deftest metrics-record-the-cached-part-of-the-input
  (let [usage-of (fn [usage]
                   (let [p (paths (tmp-dir))
                         agent (fn [_ _ _ json-path _]
                                 (write! json-path (json/write-str [{"type" "result" "result" "ok" "usage" usage}]))
                                 (write! (:done p) "done")
                                 0)]
                     (run agent p)
                     (metrics p)))]
    (is (= 80 (get (usage-of {"input_tokens" 100 "output_tokens" 5 "cache_read_input_tokens" 80 "total_tokens" 105})
                   "cached_tokens")))
    (testing "Claude Code reports the cached part beside input_tokens"
      (is (= {"input_tokens" 107 "output_tokens" 5 "cached_tokens" 80 "cache_write_tokens" 7}
             (select-keys (usage-of {"input_tokens" 20 "output_tokens" 5 "cache_read_input_tokens" 80
                                     "cache_creation_input_tokens" 7})
                          ["input_tokens" "output_tokens" "cached_tokens" "cache_write_tokens"]))))
    (is (nil? (get (usage-of {"input_tokens" 100 "output_tokens" 5 "cache_read_input_tokens" 80}) "input_tokens"))
        "a format that cannot be told gives no input count")
    (is (not (contains? (usage-of {"input_tokens" 100 "output_tokens" 5}) "cached_tokens"))
        "unknown is not zero")))
