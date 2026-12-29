(ns impl-dag.run-test
  "OBS-14 wave 2: the `run` command through the real command entry with a
  ScriptedAgent (port of tests/test_stage_runner.py cmd_run tests) plus the
  fake-qwen-script scenarios through the real process adapter."
  (:require [clojure.data.json :as json]
            [clojure.java.io :as io]
            [clojure.string :as str]
            [clojure.test :refer [deftest is testing]]
            [impl-dag.cli :as cli]
            [impl-dag.feature :as feature]
            [impl-dag.run :as run]
            [impl-dag.scripted-agent :as sa :refer [build-out-dir! node scripted-agent temp-dir]]
            [impl-dag.system :as system]
            [observability.fakes :as fakes]
            [observability.io :as obs-io]))

(defn- rj [path] (json/read-str (slurp path)))

(defn- sys-with [agent & {:as extra}]
  (merge (system/make-system {:env {} :fetch (fn [] sa/default-models)})
         (when agent {:agent agent})
         extra))

(defn- args [dir & more]
  (into ["--profile" "cost" "--out-dir" dir "--routing" "routing.json"] more))

(defn- invoke
  "Run `run` through the command; returns {:exit :out :err :error}."
  [system argv]
  (let [out (java.io.StringWriter.) err (java.io.StringWriter.)]
    (binding [*out* out *err* err]
      (try {:exit (run/command (sa/in-worktree system argv) argv) :out (str out) :err (str err)}
           (catch clojure.lang.ExceptionInfo e
             {:error (ex-message e) :ex e :out (str out) :err (str err)})))))

(def ^:private rejected "DAG did not complete with passing independent verification")

(defn- outbox-events
  "Decoded events from the legacy default outbox <dir>/.observability."
  [dir]
  (let [f (io/file dir ".observability" "outbox.jsonl")]
    (if (.isFile f)
      (map #(json/read-str %) (filter seq (str/split-lines (slurp f))))
      [])))

(deftest p02-legacy-done-run-emits-exactly-one-terminal-fact-last
  (let [dir (build-out-dir! (temp-dir))
        {:keys [agent]} (scripted-agent)
        r (invoke (sys-with agent) (args dir))
        feat (rj (str dir "/feature.json"))
        evs (outbox-events dir)
        fid (get feat "id")
        terminal (filter #(= (str "run:" fid ":completed") (get % "event_type")) evs)]
    (is (= 0 (:exit r)) (str r))
    (is (= 1 (count terminal))
        "exactly one terminal lifecycle fact is emitted on the legacy lane")
    (is (every? #(< (get % "sequence_number") (get (first terminal) "sequence_number"))
                (remove #(or (str/starts-with? (get % "event_type") "verification:")
                             (= (str "run:" fid ":completed") (get % "event_type")))
                        evs))
        "the terminal fact follows all stage/attempt facts")))

(deftest p02-legacy-terminal-fact-preserved-on-resume-replay
  (let [dir (build-out-dir! (temp-dir))
        {:keys [agent]} (scripted-agent)
        r1 (invoke (sys-with agent) (args dir))
        fid (get (rj (str dir "/feature.json")) "id")
        terminal-1 (filter #(= (str "run:" fid ":completed") (get % "event_type"))
                           (outbox-events dir))
        _ (is (= 0 (:exit r1)))
        _ (is (= 1 (count terminal-1)))
        {:keys [agent]} (scripted-agent)
        r2 (invoke (sys-with agent) (args dir))
        terminal-2 (filter #(= (str "run:" fid ":completed") (get % "event_type"))
                           (outbox-events dir))]
    (is (= 0 (:exit r2)) (str r2))
    (is (= 1 (count terminal-2))
        "resume replay does not duplicate the terminal fact")
    (is (= (select-keys (first terminal-1) ["event_id" "occurred_at" "payload"])
           (select-keys (first terminal-2) ["event_id" "occurred_at" "payload"]))
        "fact-key dedupe preserves one event and the original run timing")))

(deftest p06-legacy-terminal-run-invokes-configured-local-intake-once
  (testing "P06-B1: any terminal legacy run invokes the local intake exactly
            once after terminal projection; guard failures invoke nothing"
    (let [{:keys [agent]} (scripted-agent)
          calls (atom [])
          intake (fn [_system out-dir] (swap! calls conj out-dir))]
      (testing "done run"
        (let [dir (build-out-dir! (temp-dir))
              r (invoke (sys-with agent :local-intake intake) (args dir))]
          (is (= 0 (:exit r)) (str r))
          (is (= [dir] @calls)
              "local intake invoked exactly once, after terminal projection")))
      (testing "failed run (terminal state too)"
        (reset! calls [])
        (let [dir (build-out-dir! (temp-dir))
              {:keys [agent]} (scripted-agent {["a" "exec"] {:exit-code 1}})
              r (invoke (sys-with agent :local-intake intake) (args dir))]
          (is (= rejected (:error r)))
          (is (= [dir] @calls)
              "a failed run is terminal: local intake still ran exactly once")))
      (testing "guard failure: run never began, no intake"
        (reset! calls [])
        (let [dir (build-out-dir! (temp-dir) :review? false)
              {:keys [agent]} (scripted-agent)
              r (invoke (sys-with agent :local-intake intake) (args dir))]
          (is (= "DAG requires an accepted Judgment semantic review in dag-review.json" (:error r)))
          (is (empty? @calls)))))))

(deftest cmd-run-happy-path
  (let [dir (build-out-dir! (temp-dir))
        {:keys [agent calls]} (scripted-agent)
        r (invoke (sys-with agent) (args dir))
        st (rj (str dir "/status.json"))
        feat (rj (str dir "/feature.json"))]
    (is (= 0 (:exit r)) (str r))
    (is (= "done" (get-in st ["nodes" "a" "state"])))
    (is (= "done" (get-in st ["nodes" "b" "state"])))
    (is (= "passed" (get-in st ["verification" "state"])))
    (is (= "done" (get feat "status")))
    (is (contains? feat "started_at"))
    (is (contains? feat "completed_at"))
    (is (.isFile (io/file dir "dag/index.html")))
    (is (= [["a" "plan" "pm"] ["a" "exec" "em1"] ["b" "exec" "em2"]
            [(.getName (io/file dir)) "verification" "vm"]]
           (sa/call-summary calls)))
    (is (= "sess-1" (:resume (second @calls))))
    (is (nil? (:resume (nth @calls 2))))
    (is (= "feat-20261211-fixture-abcd1234" (str/trim (slurp (str dir "/feat-20261211-fixture-abcd1234-done.md")))))
    (is (str/includes? (:out r) (str "done: a -> " dir "/a/exec.md")))
    (is (str/includes? (:out r) "verification: passed with vm"))
    (is (str/includes? (:out r) "dispatch: serial (judgment); done=2 failed=0 blocked=0"))))

(deftest node-failure-blocks-dependents
  (let [dir (build-out-dir! (temp-dir))
        {:keys [agent calls]} (scripted-agent {["a" "exec"] {:exit-code 1}})
        r (invoke (sys-with agent) (args dir))
        st (rj (str dir "/status.json"))]
    (is (= rejected (:error r)))
    (is (= "failed" (get-in st ["nodes" "a" "state"])))
    (is (= "blocked" (get-in st ["nodes" "b" "state"])))
    (is (str/includes? (get-in st ["nodes" "a" "error"]) "Qwen stage failed with model em1"))
    (is (= "stage" (get-in st ["nodes" "a" "failure_kind"])) "test failure distinct from infrastructure")
    (is (= "pending" (get-in st ["verification" "state"])))
    (is (= "failed" (get (rj (str dir "/feature.json")) "status")))
    (is (= (into [["a" "plan" "pm"]] (repeat 5 ["a" "exec" "em1"])) (sa/call-summary calls))
        "plan runs once; exec retries 5x on the only ladder model before failing")
    (is (= 5 (get-in st ["nodes" "a" "attempts"])))
    (is (str/includes? (:err r) "failed: a:"))))

;; ---- OBS-14 wave 3 ----------------------------------------------------------

(def ^:private pos {"kind" "positive" "command" "make test" "exit_code" 0 "observed" "all green"})
(def ^:private neg {"kind" "negative" "command" "make test BAD=1" "exit_code" 1 "observed" "red as expected"})

(deftest m3-verifier-checks-are-recorded-on-pass
  (let [dir (build-out-dir! (temp-dir))
        {:keys [agent]} (scripted-agent)
        r (invoke (sys-with agent) (args dir))
        st (rj (str dir "/status.json"))]
    (is (= 0 (:exit r)) (str r))
    (is (= [pos neg] (get-in st ["verification" "checks"])))))

(deftest m3-implemented-true-without-valid-checks-is-rejected
  (doseq [[label checks]
          [["missing" :omit]
           ["empty" []]
           ["not a list" {"kind" "positive"}]
           ["only positive" [pos]]
           ["only negative" [neg]]
           ["blank command" [(assoc pos "command" "  ") neg]]
           ["missing command" [(dissoc pos "command") neg]]
           ["string exit code" [(assoc pos "exit_code" "0") neg]]
           ["boolean exit code" [(assoc pos "exit_code" true) neg]]
           ["float exit code" [(assoc pos "exit_code" 0.5) neg]]
           ["bad kind" [(assoc pos "kind" "maybe") neg]]
           ["non-object check" ["make test" neg]]]]
    (testing label
      (let [dir (build-out-dir! (temp-dir))
            {:keys [agent]} (scripted-agent {"verification" {:checks checks}})
            r (invoke (sys-with agent) (args dir))
            st (rj (str dir "/status.json"))]
        (is (= rejected (:error r)))
        (is (= "failed" (get-in st ["verification" "state"])))
        (is (str/includes? (get-in st ["verification" "error"]) "lacks valid check evidence"))))))

(deftest m3-implemented-false-needs-no-checks
  (let [dir (build-out-dir! (temp-dir))
        {:keys [agent]} (scripted-agent {"verification" {:implemented false :checks :omit}})
        r (invoke (sys-with agent) (args dir))]
    (is (= rejected (:error r)))
    (is (str/includes? (get-in (rj (str dir "/status.json")) ["verification" "error"])
                       "independent verifier rejected"))))

(defn- outbox-text
  "Concatenated text of every file under <dir>/.observability."
  [dir]
  (->> (file-seq (io/file dir ".observability"))
       (filter #(.isFile ^java.io.File %))
       (map slurp)
       (str/join "\n")))

(deftest w4-bigint-exit-code-verdict-fails-with-failure-metric
  (let [dir (build-out-dir! (temp-dir))
        big (bigint "99999999999999999999")
        {:keys [agent]} (scripted-agent {"verification" {:checks [pos (assoc neg "exit_code" big)]}})
        r (invoke (sys-with agent) (args dir))
        st (rj (str dir "/status.json"))
        text (outbox-text dir)]
    (is (= rejected (:error r)))
    (is (= "failed" (get-in st ["verification" "state"])))
    (is (str/includes? (get-in st ["verification" "error"]) "lacks valid check evidence"))
    (is (str/includes? (get-in st ["verification" "error"]) "0 to 255"))
    (is (re-find #"stage-metric:[^\"]*:verification:verification" text))
    (is (str/includes? text "failure") "verification failure metric emitted")))

(deftest w4-verification-passed-event-carries-checks
  (let [dir (build-out-dir! (temp-dir))
        {:keys [agent]} (scripted-agent)
        r (invoke (sys-with agent) (args dir))
        text (outbox-text dir)]
    (is (= 0 (:exit r)) (str r))
    (is (str/includes? text "make test BAD=1") "negative check command in verification event payload")
    (is (str/includes? text "red as expected"))))

(deftest minor-stale-plan-does-not-satisfy-planner
  (let [dir (build-out-dir! (temp-dir))
        _ (io/make-parents (str dir "/a/plan.md"))
        _ (spit (str dir "/a/plan.md") "STALE PLAN")
        {:keys [agent calls]} (scripted-agent {["a" "plan"] {:plan nil}})
        r (invoke (sys-with agent) (args dir))
        st (rj (str dir "/status.json"))]
    (is (= rejected (:error r)))
    (is (= "failed" (get-in st ["nodes" "a" "state"])))
    (is (str/includes? (get-in st ["nodes" "a" "error"]) "planner did not create"))
    (is (= [["a" "plan" "pm"]] (sa/call-summary calls)))))

(deftest verifier-rejects
  (let [dir (build-out-dir! (temp-dir))
        {:keys [agent]} (scripted-agent {"verification" {:implemented false}})
        r (invoke (sys-with agent) (args dir))
        st (rj (str dir "/status.json"))]
    (is (= rejected (:error r)))
    (is (= "failed" (get-in st ["verification" "state"])))
    (is (str/includes? (get-in st ["verification" "error"]) "independent verifier rejected"))
    (is (str/includes? (:err r) "verification failed:"))
    (is (= "failed" (get (rj (str dir "/feature.json")) "status")))))

(deftest verdict-with-issues-is-rejected
  (let [dir (build-out-dir! (temp-dir))
        agent (fn [prompt model resume jp lp]
                (let [r ((:agent (scripted-agent)) prompt model resume jp lp)
                      v (second (re-find #"Write JSON to this exact path:\n(.+)" prompt))]
                  (when (and v (re-find #"Independently verify" prompt)) (spit v (json/write-str {"implemented" true "evidence" "e" "issues" ["open"]})))
                  r))
        r (invoke (sys-with agent) (args dir))]
    (is (= rejected (:error r)))
    (is (str/includes? (get-in (rj (str dir "/status.json")) ["verification" "error"]) "rejected"))))

(deftest main-reports-stage-error-exit-2
  (let [dir (build-out-dir! (temp-dir))
        {:keys [agent]} (scripted-agent {["a" "exec"] {:exit-code 1}})
        err (java.io.StringWriter.)
        code (binding [*out* (java.io.StringWriter.) *err* err]
               (cli/main ["run" "--profile" "cost" "--out-dir" dir "--routing" "routing.json"]
                         (sys-with agent)))]
    (is (= 2 code))
    (is (str/includes? (str err) (str "ERROR: " rejected)))))

(deftest cmd-run-cannot-accept-prior-verifier-files
  (let [dir (build-out-dir! (temp-dir))
        _ (spit (str dir "/verification-verdict.json")
                (json/write-str {"implemented" true "evidence" "stale" "issues" []}))
        _ (spit (str dir "/feat-20261211-fixture-abcd1234-done.md") "feat-20261211-fixture-abcd1234\n")
        {:keys [agent]} (scripted-agent {"verification" {:write-verdict false :feature-doc false}})
        r (invoke (sys-with agent) (args dir))]
    (is (= rejected (:error r)))
    (is (= "failed" (get-in (rj (str dir "/status.json")) ["verification" "state"])))
    (is (not (.exists (io/file dir "verification-verdict.json"))))
    (is (not (.exists (io/file dir "feat-20261211-fixture-abcd1234-done.md"))))))

(deftest cmd-run-records-adapter-exception-as-node-failure
  (let [dir (build-out-dir! (temp-dir))
        inner (:agent (scripted-agent))
        agent (fn [prompt model resume jp lp]
                (let [r (inner prompt model resume jp lp)]
                  (if (and (str/starts-with? (.getName (io/file jp)) "exec.")
                           (str/ends-with? (str (.getParentFile (io/file jp))) "/a"))
                    (throw (ex-info "adapter crashed after usage" {}))
                    r)))
        r (invoke (sys-with agent) (args dir))
        st (rj (str dir "/status.json"))
        m (rj (str dir "/a/exec.metrics.json"))]
    (is (= rejected (:error r)))
    (is (= "failed" (get-in st ["nodes" "a" "state"])))
    (is (str/includes? (get-in st ["nodes" "a" "error"]) "adapter crashed after usage"))
    (is (= "infrastructure" (get-in st ["nodes" "a" "failure_kind"])))
    (is (= [10 5] [(get m "input_tokens") (get m "output_tokens")]))))

(deftest guards-before-any-dispatch
  (testing "missing accepted review: zero agent calls"
    (let [dir (build-out-dir! (temp-dir) :review? false)
          {:keys [agent calls]} (scripted-agent)
          r (invoke (sys-with agent) (args dir))]
      (is (= "DAG requires an accepted Judgment semantic review in dag-review.json" (:error r)))
      (is (empty? @calls))))
  (testing "active adaptive revision"
    (let [dir (build-out-dir! (temp-dir))
          _ (io/make-parents (str dir "/.adaptive/manifest.json"))
          _ (spit (str dir "/.adaptive/manifest.json") (json/write-str {"active_revision" "r1"}))
          {:keys [agent calls]} (scripted-agent)
          r (invoke (sys-with agent) (args dir))]
      (is (str/includes? (:error r) "active adaptive revision"))
      (is (empty? @calls))))
  (testing "model absent from router: zero calls"
    (let [dir (build-out-dir! (temp-dir))
          {:keys [agent calls]} (scripted-agent)
          r (invoke (sys-with agent :fetch (fn [] ["pm" "em1"])) (args dir))]
      (is (str/includes? (:error r) "model ids absent from small-router: em2, vm"))
      (is (empty? @calls))))
  (testing "verifier equals an exec model"
    (let [dir (build-out-dir! (temp-dir) :verifier "em2")
          {:keys [agent calls]} (scripted-agent)
          r (invoke (sys-with agent) (args dir))]
      (is (str/includes? (:error r) "verification_model must differ"))
      (is (empty? @calls))))
  (testing "verifier equals a plan model (stricter than oracle)"
    (let [dir (build-out-dir! (temp-dir) :verifier "pm")
          {:keys [agent calls]} (scripted-agent)
          r (invoke (sys-with agent) (args dir))]
      (is (str/includes? (:error r) "verification_model must differ"))
      (is (empty? @calls))))
  (testing "invalid cost estimate contract"
    (let [dir (build-out-dir! (temp-dir)
                              :decisions (assoc-in sa/oracle-decisions ["b" "cost_estimate"]
                                                   {"status" "estimated" "usd" -1}))
          {:keys [agent calls]} (scripted-agent)
          r (invoke (sys-with agent) (args dir))]
      (is (str/includes? (:error r) "non-negative numeric cost_estimate.usd"))
      (is (empty? @calls))))
  (testing "max-parallel must be positive (parallel mode)"
    (let [dir (build-out-dir! (temp-dir) :mode "parallel")
          {:keys [agent calls]} (scripted-agent)
          r (invoke (sys-with agent) (args dir "--max-parallel" "0"))]
      (is (= "max_parallel must be positive" (:error r)))
      (is (empty? @calls))))
  (testing "invalid reviewed tunables: rejected by the routing contract before any dispatch"
    (doseq [[field value] [["effort" "ultra"] ["temperature" 3.0] ["max_tokens" 0] ["timeout_seconds" 60]]]
      (let [dir (build-out-dir! (temp-dir)
                                :decisions (assoc-in sa/oracle-decisions ["a" field] value))
            {:keys [agent calls]} (scripted-agent)
            r (invoke (sys-with agent) (args dir))]
        (is (re-find #"invalid tunables" (:error r)) (str field "=" value ": " (:error r)))
        (is (re-find (re-pattern field) (:error r)))
        (is (empty? @calls) (str "no dispatch for " field "=" value)))))
  (testing "valid reviewed tunables do not disturb the legacy lane"
    (let [dir (build-out-dir! (temp-dir)
                              :decisions (-> sa/oracle-decisions
                                             (assoc-in ["a" "effort"] "high")
                                             (assoc-in ["a" "timeout_seconds"] 600)))
          {:keys [agent]} (scripted-agent)
          r (invoke (sys-with agent) (args dir))]
      (is (= 0 (:exit r)) (str r))
      (let [execution (rj (str dir "/execution-decision.json"))]
        (is (= "high" (get-in execution ["decisions" "a" "effort"])))
        (is (= 600 (get-in execution ["decisions" "a" "timeout_seconds"])))
        (is (= "em1" (get-in execution ["decisions" "a" "exec_model"])))))))

(defn- set-mtime! [path ms] (.setLastModified (io/file path) ms))

(deftest resume-only-with-current-done-doc
  (let [dir (build-out-dir! (temp-dir))
        {:keys [agent]} (scripted-agent)
        _ (invoke (sys-with agent) (args dir))
        _ (is (= "done" (get (rj (str dir "/feature.json")) "status")))
        run2 (fn [mutate]
               (mutate)
               (let [{:keys [agent calls]} (scripted-agent)
                     r (invoke (sys-with agent) (args dir))]
                 (assoc r :calls (sa/call-summary calls))))]
    (testing "all current: only verification runs, nothing re-dispatched"
      (let [r (run2 (fn []))]
        (is (= 0 (:exit r)))
        (is (= ["verification"] (mapv second (:calls r))))))
    (testing "stale (older than dag.json) done doc is not resumed"
      (let [r (run2 #(set-mtime! (str dir "/a/done.md") 1000))]
        (is (= [["a" "plan"] ["a" "exec"] ["b" "exec"] ["verification"]]
               (mapv (fn [[n s]] (if (= s "verification") ["verification"] [n s])) (:calls r))))))
    (testing "empty done doc is not resumed"
      (let [r (run2 #(spit (str dir "/b/done.md") ""))]
        (is (= [["b" "exec"]] (mapv (fn [[n s]] [n s]) (butlast (:calls r)))))))
    (testing "done state but done doc missing is not resumed"
      (let [r (run2 #(.delete (io/file dir "b/done.md")))]
        (is (= [["b" "exec"]] (mapv (fn [[n s]] [n s]) (butlast (:calls r)))))))))

(deftest malformed-output-is-infrastructure-failure
  (let [dir (build-out-dir! (temp-dir))
        {:keys [agent]} (scripted-agent {["a" "exec"] (fn [call]
                                                         (spit (:json-path call) "not json")
                                                         {:write-json false})})
        r (invoke (sys-with agent) (args dir))
        st (rj (str dir "/status.json"))]
    (is (= rejected (:error r)))
    (is (= "infrastructure" (get-in st ["nodes" "a" "failure_kind"])))))

(deftest unrelated-written-state-failed-sibling-and-stalled
  ;; a graph that cannot stall through `run` (cycles are rejected by load-dag):
  ;; the scheduler-level stalled test lives in dag_scheduler_test.clj.
  (let [dir (build-out-dir! (temp-dir)
                            :nodes [(node "a") (node "b" :deps ["a"]) (node "c" :deps ["b"])]
                            :decisions {"a" (#'sa/decision) "b" (#'sa/decision) "c" (#'sa/decision)})
        {:keys [agent]} (scripted-agent {["a" "exec"] {:exit-code 1}})
        r (invoke (sys-with agent) (args dir))
        st (rj (str dir "/status.json"))]
    (is (= ["failed" "blocked" "blocked"]
           (mapv #(get-in st ["nodes" % "state"]) ["a" "b" "c"])))
    (is (str/includes? (:out r) "failed=1 blocked=2"))))

;; ------------------------------------------------- real process adapter

(defn- fake-qwen!
  "Write an executable sh script standing in for the qwen binary.  `body` runs
  after the prompt/done-path parse; vars: $prompt, $done."
  [dir body]
  (let [path (str dir "/fake-qwen.sh")]
    (spit path
          (str "#!/bin/sh\n"
               "[ \"$1\" = \"--resume\" ] && shift 2\n"
               "prompt=\"$2\"\n"
               "done=$(printf '%s\\n' \"$prompt\" | grep -A1 'write concise done-documentation to this exact path:' | tail -n 1)\n"
               "verdict=$(printf '%s\\n' \"$prompt\" | grep -A1 'Write JSON to this exact path:' | tail -n 1)\n"
               "fdoc=$(printf '%s\\n' \"$prompt\" | grep -A1 'write the final feature done-documentation to this exact path:' | tail -n 1)\n"
               "fid=$(printf '%s\\n' \"$prompt\" | grep '^FEATURE ID:' | head -n 1 | sed 's/^FEATURE ID: //')\n"
               body))
    (.setExecutable (io/file path) true)
    path))

(def ^:private happy-body
  (str "[ -n \"$ENVDUMP\" ] && env > \"$ENVDUMP\"\n"
       "printf 'done\\n' > \"$done\"\n"
       "if [ -n \"$verdict\" ] && [ -z \"$fdoc\" ]; then printf '{\"checks\": [{\"what\": \"t\", \"observed\": \"ok\", \"passed\": true}], \"changed_files\": [], \"remaining_issues\": []}' > \"$verdict\"; fi\n"
       "if [ -n \"$verdict\" ] && [ -n \"$fdoc\" ]; then printf '{\"implemented\": true, \"evidence\": \"ok\", \"issues\": [], \"checks\": [{\"kind\": \"positive\", \"command\": \"t\", \"exit_code\": 0, \"observed\": \"ok\"}, {\"kind\": \"negative\", \"command\": \"t bad\", \"exit_code\": 1, \"observed\": \"red\"}]}' > \"$verdict\"; printf '%s\\n' \"$fid\" > \"$fdoc\"; fi\n"
       "printf '[{\"type\":\"result\",\"result\":\"ok\",\"session_id\":\"s\",\"usage\":{\"input_tokens\":1,\"output_tokens\":2}}]'\n"))

(deftest real-process-adapter-happy-run-and-env-isolation
  (let [dir (build-out-dir! (temp-dir)
                            :nodes [(node "a")]
                            :decisions {"a" (#'sa/decision)})
        script (fake-qwen! (temp-dir) happy-body)
        dump (str dir "/env.txt")
        sys (system/make-system {:env {"QWEN" script "MAX_WALL_TIME" "30s" "QWEN_EXTRA_ARGS" ""
                                       "MAX_TOOL_CALLS" "7" "ENVDUMP" dump "IMPL_DAG_AGENT_ENV" "ENVDUMP"
                                       "PATH" (System/getenv "PATH")}
                                 :fetch (fn [] sa/default-models)})
        r (invoke sys (args dir))
        env-lines (set (str/split-lines (slurp dump)))]
    (is (= 0 (:exit r)) (str r))
    (is (= "passed" (get-in (rj (str dir "/status.json")) ["verification" "state"])))
    (is (contains? env-lines "QWEN_CODE_SUPPRESS_YOLO_WARNING=1"))
    (is (not-any? #(re-find #"^(QWEN|MAX_WALL_TIME|MAX_TOOL_CALLS|QWEN_EXTRA_ARGS)=" %) env-lines)
        "runner controls do not leak to the child")))

(deftest real-process-timeout-is-infrastructure-failure-and-keeps-metrics
  (let [dir (build-out-dir! (temp-dir) :nodes [(node "a")] :decisions {"a" (#'sa/decision)})
        script (fake-qwen! (temp-dir) "sleep 30\n")
        sys (system/make-system {:env {"QWEN" script "MAX_WALL_TIME" "1s" "PATH" (System/getenv "PATH")}
                                 :fetch (fn [] sa/default-models)})
        t0 (System/nanoTime)
        r (invoke (assoc sys :wall-grace-ms 300) (args dir))
        st (rj (str dir "/status.json"))
        m (rj (str dir "/a/exec.metrics.json"))]
    (is (< (/ (- (System/nanoTime) t0) 1e9) 20))
    (is (= rejected (:error r)))
    (is (= "infrastructure" (get-in st ["nodes" "a" "failure_kind"])))
    (is (str/includes? (get-in st ["nodes" "a" "error"]) "timed out"))
    (is (= "timeout" (get m "failure_reason")))))

(deftest real-process-cancellation-stops-the-tree
  (let [dir (build-out-dir! (temp-dir) :nodes [(node "a")] :decisions {"a" (#'sa/decision)})
        script (fake-qwen! (temp-dir) "sleep 30 &\nwait\n")
        cancel (promise)
        sys (assoc (system/make-system {:env {"QWEN" script "PATH" (System/getenv "PATH")}
                                        :fetch (fn [] sa/default-models)})
                   :cancel cancel)
        _ (future (Thread/sleep 800) (deliver cancel true))
        r (invoke sys (args dir))
        st (rj (str dir "/status.json"))]
    (is (= rejected (:error r)))
    (is (= "infrastructure" (get-in st ["nodes" "a" "failure_kind"])))
    (is (str/includes? (get-in st ["nodes" "a" "error"]) "cancelled"))
    (is (.isFile (io/file dir "a/exec.metrics.json")))))

;; ------------------------------------------------- C06/P04: FileSystem seam

(defn- fake-resume-world
  "Fake FileSystem with a done a -> b -> c chain whose documents are all
  current (dag mtime 5000, done docs 6000+). Returns {:fs fs :state state}
  rooted at \"/out\"."
  []
  (let [{:keys [filesystem state]} (fakes/fake-filesystem)
        out "/out"]
    (obs-io/write-atomic! filesystem (feature/status-path out)
                          (json/write-str {"nodes" {"a" {"state" "done"}
                                                    "b" {"state" "done"}
                                                    "c" {"state" "done"}}}))
    (obs-io/write-atomic! filesystem (feature/dag-path out) "{}")
    (doseq [[i id] (map-indexed vector ["a" "b" "c"])]
      (obs-io/write-atomic! filesystem (feature/done-doc-path out id) (str id " done"))
      (obs-io/write-atomic! filesystem (feature/exec-result-path out id) (str id " exec"))
      (swap! state assoc-in [:mtimes (feature/done-doc-path out id)] (+ 6000 i)))
    (swap! state assoc-in [:mtimes (feature/dag-path out)] 5000)
    {:fs filesystem :state state}))

(def ^:private chain-nodes {"a" {"deps" []} "b" {"deps" ["a"]} "c" {"deps" ["b"]}})

(deftest resumable-honors-fake-mtimes
  (testing "P04-B1: all current done nodes resume through the fake FileSystem"
    (let [{:keys [fs]} (fake-resume-world)]
      (is (= #{"a" "b" "c"} (set (keys (run/resumable {:fs fs} "/out" chain-nodes)))))))
  (testing "a done doc older than dag.json is not resumed"
    (let [{:keys [fs state]} (fake-resume-world)]
      (swap! state assoc-in [:mtimes (feature/done-doc-path "/out" "b")] 1000)
      (is (= #{"a"} (set (keys (run/resumable {:fs fs} "/out" chain-nodes)))))))
  (testing "stale dependency chains remain excluded"
    (let [{:keys [fs state]} (fake-resume-world)]
      (swap! state assoc-in [:mtimes (feature/done-doc-path "/out" "b")] 1000)
      (is (= #{"a"} (set (keys (run/resumable {:fs fs} "/out" chain-nodes)))))
      (is (not (contains? (run/resumable {:fs fs} "/out" chain-nodes) "c"))
          "c depends on stale b, so c cannot resume either")))
  (testing "an empty done doc is not resumed"
    (let [{:keys [fs]} (fake-resume-world)]
      (obs-io/write-atomic! fs (feature/done-doc-path "/out" "b") "")
      (is (= #{"a"} (set (keys (run/resumable {:fs fs} "/out" chain-nodes)))))))
  (testing "a missing exec result is not resumed"
    (let [{:keys [fs]} (fake-resume-world)]
      (obs-io/delete! fs (feature/exec-result-path "/out" "b"))
      (is (= #{"a"} (set (keys (run/resumable {:fs fs} "/out" chain-nodes)))))))
  (testing "P04-B2: deletion through the seam removes stale evidence"
    (let [{:keys [fs]} (fake-resume-world)]
      (is (true? (obs-io/delete! fs (feature/done-doc-path "/out" "b"))))
      (is (= #{"a"} (set (keys (run/resumable {:fs fs} "/out" chain-nodes))))))))

;; ---- verifier remarks are not defects

(defn- verdict-step
  "A verification step whose passing verdict is extended with `extra`."
  [extra]
  (fn [call]
    {:write-verdict false
     :writes {(:verdict-path call)
              (json/write-str (merge {"implemented" true "evidence" "ok" "issues" []
                                      "checks" (:checks sa/default-step)}
                                     extra))}}))

(deftest verifier-remarks-are-kept-and-shown-without-rejecting-the-run
  (let [dir (build-out-dir! (temp-dir))
        remark "gate <e2e> already failed on the base"
        {:keys [agent]} (scripted-agent {"verification" (verdict-step {"remarks" [remark]})})
        r (invoke (sys-with agent) (args dir))]
    (is (= 0 (:exit r)) (str r))
    (is (= [remark] (get-in (rj (str dir "/status.json")) ["verification" "remarks"])))
    (is (= [remark] (get (rj (str dir "/verification-verdict.json")) "remarks")))
    (is (str/includes? (slurp (str dir "/dag/index.html"))
                       "gate &lt;e2e&gt; already failed on the base"))))

(deftest any-verdict-issue-still-rejects-the-run
  (let [dir (build-out-dir! (temp-dir))
        {:keys [agent]} (scripted-agent {"verification" (verdict-step {"issues" ["wrong total"] "remarks" ["note"]})})
        r (invoke (sys-with agent) (args dir))]
    (is (= rejected (:error r)))
    (is (= "failed" (get-in (rj (str dir "/status.json")) ["verification" "state"])))
    (is (str/includes? (slurp (str dir "/dag/index.html")) "note"))))

(deftest a-verdict-without-remarks-stays-valid
  (let [dir (build-out-dir! (temp-dir))
        {:keys [agent]} (scripted-agent {"verification" (verdict-step {})})]
    (is (= 0 (:exit (invoke (sys-with agent) (args dir)))))
    (is (not (contains? (get (rj (str dir "/status.json")) "verification") "remarks")))
    (is (not (str/includes? (slurp (str dir "/dag/index.html")) "Verifier remarks")))))

;; ---- the listed checks are compared with the verifier's own session log

(defn- tool-call [id tool input] {"type" "assistant" "message" {"content" [{"type" "tool_use" "id" id "name" tool "input" input}]}})
(defn- tool-result [id error? text]
  {"type" "user" "message" {"content" [{"type" "tool_result" "tool_use_id" id "is_error" error? "content" text}]}})

(defn- shell-events [& commands]
  (mapcat (fn [i c] [(tool-call (str "t" i) "run_shell_command" {"command" c})
                     (tool-result (str "t" i) false "ok")])
          (range) commands))

(defn- with-log
  "Verification step that passes and leaves `events` (a fn of the call or a
  seq) as its session output."
  [events]
  (fn [call]
    {:write-json false
     :writes {(:json-path call)
              (json/write-str (concat [{"type" "system"}]
                                      (if (fn? events) (events call) events)
                                      [{"type" "result" "result" "ok" "session_id" "s"}]))}}))

(defn- verification-of [events]
  (let [dir (build-out-dir! (temp-dir))
        {:keys [agent]} (scripted-agent {"verification" (with-log events)})
        r (invoke (sys-with agent) (args dir))]
    (assoc (get (rj (str dir "/status.json")) "verification")
           :exit (:exit r) :html (slurp (str dir "/dag/index.html")))))

(deftest a-positive-check-that-was-never-run-rejects-the-verdict
  (testing "no test ran at all"
    (let [v (verification-of (shell-events "ls" "cat README.md"))]
      (is (nil? (:exit v)))
      (is (= "failed" (get v "state")))
      (is (str/includes? (str (get v "error")) "never ran: make test"))
      (is (str/includes? (:html v) "never ran: make test"))))
  (testing "writing the command into the verdict is not running it"
    (let [v (verification-of (fn [call]
                               (concat (shell-events (str "cat > " (:verdict-path call) " <<'EOF'\n{\"command\": \"make test\"}\nEOF") "ls")
                                       [(tool-call "w" "write_file" {"file_path" (:verdict-path call) "content" "make test"})])))]
      (is (= "failed" (get v "state")) "the shell quoted it, the file tool wrote it: neither ran it")))
  (testing "a refused call is not a run"
    (is (= "failed" (get (verification-of [(tool-call "t" "run_shell_command" {"command" "make test"})
                                           (tool-result "t" true "denied by policy")])
                         "state")))))

(deftest checks-found-in-the-log-pass-and-are-recorded
  (doseq [events [(shell-events "cd /w &&  make test 2>&1 | tail -5" "make test BAD=1")
                  ;; Claude Code names its shell tool differently
                  (concat [(tool-call "a" "Bash" {"command" "make test"}) (tool-result "a" false "ok")
                           (tool-call "b" "Bash" {"command" "make test BAD=1"}) (tool-result "b" true "Exit Code: 2")])]]
    (let [v (verification-of events)]
      (is (= 0 (:exit v)))
      (is (= {"status" "checked"
              "commands" [{"kind" "positive" "command" "make test" "ran" "yes"}
                          {"kind" "negative" "command" "make test BAD=1" "ran" "yes"}]}
             (get v "check_runs"))))))

(deftest what-the-log-cannot-tell-is-recorded-and-does-not-fail
  (doseq [[label events reason] [["no tool calls" [] "holds no tool calls"]
                                 ["another tool may have run it"
                                  [(tool-call "t" "task" {"prompt" "verify"}) (tool-result "t" false "ok")]
                                  "tools that may run commands were used: task"]
                                 ["a script holds it"
                                  (concat [(tool-call "w" "write_file" {"file_path" "/tmp/c.sh" "content" "make test\n"})]
                                          (shell-events "sh /tmp/c.sh"))
                                  "does not show the command"]]]
    (testing label
      (let [v (verification-of events)]
        (is (= 0 (:exit v)))
        (is (= "not checked" (get-in v ["check_runs" "status"])))
        (is (str/includes? (str (get-in v ["check_runs" "reason"])) reason))
        (is (str/includes? (:html v) "not checked"))))))

(deftest a-negative-check-described-in-prose-does-not-fail
  (let [v (verification-of (shell-events "make test"))]
    (is (= 0 (:exit v)))
    (is (= "partly checked" (get-in v ["check_runs" "status"])))
    (is (= ["yes" "not checked"] (map #(get % "ran") (get-in v ["check_runs" "commands"]))))))
