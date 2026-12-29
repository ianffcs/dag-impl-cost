(ns impl-dag.standalone-adaptive-test
  "Offline `adaptive run --standalone`: generic isolated workers execute a
  reviewed DAG with zero model-catalog, facts, router, or decision-backend
  calls, while model-service flags and invalid review/verdicts fail closed."
  (:require [clojure.data.json :as json]
            [clojure.java.io :as jio]
            [clojure.string :as str]
            [clojure.test :refer [deftest is testing]]
            [impl-dag.adaptive-cli :as adaptive-cli]
            [impl-dag.adaptive-fixtures :as fx]
            [impl-dag.decision-backends :as decision-backends]
            [impl-dag.executor :as executor]
            [impl-dag.revisions :as revisions]
            [impl-dag.role-election :as role-election]
            [impl-dag.run-store :as run-store]
            [impl-dag.runner :as runner]))

(defn- isolation-available? []
  (:ok? (executor/default-capability-probe "/usr/bin/bwrap")))

(def ^:private executor-script
  (str "import json, os, sys\n"
       "req = json.load(sys.stdin)\n"
       "node = req['node']\n"
       "out = os.path.join(req['output_dir'], 'result.txt')\n"
       "with open(out, 'w') as f:\n"
       "    f.write(node['id'] + '|' + str(node.get('model')) + '|' + str(node.get('timeout_seconds')))\n"
       "print(json.dumps({'artifacts': {'result': 'result.txt'}, "
       "'metrics': {'input_tokens': 2, 'output_tokens': 3}}))\n"))

(def ^:private verifier-pass-script
  (str "import json, os, sys\n"
       "req = json.load(sys.stdin)\n"
       "checked = 0\n"
       "for dep, record in req.get('inputs', {}).items():\n"
       "    for label, path in record.get('artifacts', {}).items():\n"
       "        with open(path) as f:\n"
       "            if not f.read():\n"
       "                raise SystemExit(3)\n"
       "        checked += 1\n"
       "verdict = {'implemented': True, "
       "'evidence': 'checked %d artifacts' % checked, 'issues': []}\n"
       "with open(os.path.join(req['output_dir'], 'verdict.json'), 'w') as f:\n"
       "    json.dump(verdict, f)\n"
       "print(json.dumps({'artifacts': {'verdict': 'verdict.json'}, 'metrics': {}}))\n"))

(def ^:private verifier-reject-script
  (str "import json, os, sys\n"
       "req = json.load(sys.stdin)\n"
       "verdict = {'implemented': False, 'evidence': 'negative check failed', "
       "'issues': ['invariant broken']}\n"
       "with open(os.path.join(req['output_dir'], 'verdict.json'), 'w') as f:\n"
       "    json.dump(verdict, f)\n"
       "print(json.dumps({'artifacts': {'verdict': 'verdict.json'}, 'metrics': {}}))\n"))

(def ^:private verifier-malformed-script
  (str "import json, os, sys\n"
       "req = json.load(sys.stdin)\n"
       "with open(os.path.join(req['output_dir'], 'verdict.json'), 'w') as f:\n"
       "    json.dump({'implemented': 'yes', 'evidence': '', 'issues': []}, f)\n"
       "print(json.dumps({'artifacts': {'verdict': 'verdict.json'}, 'metrics': {}}))\n"))

(defn- script-file! [dir name content]
  (let [path (str dir "/" name)]
    (fx/write-file! path content)
    path))

(defn- label-routing [& ids]
  {"dispatch_mode" "serial"
   "verification_model" "label-only-verifier"
   "decisions" (into {}
                     (map-indexed
                      (fn [i id]
                        [id {"needs_plan" false
                             "exec_model" (str "label-only-exec-" i)
                             "time_estimates" {"cost" 15 "fast" 5}
                             "cost_estimate" {"status" "unavailable"
                                               "usd" nil
                                               "reason" "standalone has no live pricing"}}])
                      ids))})

(defn- seed-active! [system dir dag routing]
  (let [store (run-store/run-store system dir)]
    (revisions/activate! system store (fx/reviewed dag routing) nil)
    store))

(defn- poisoned-system
  "System whose model catalog, facts, pricing, HTTP, manager, and decision
  ports all record an invocation and throw if ever called."
  [dir calls]
  (let [poison (fn [label]
                 (fn [& _]
                   (swap! calls conj label)
                   (throw (ex-info (str "model service called: " (name label)) {}))))]
    (assoc (fx/make-system)
           :env {"PATH" "/usr/bin:/bin"
                 "OBS_OUTBOX_DIR" (str dir "/outbox")
                 "IMPL_DAG_DECISION_BACKEND" "judgment"}
           :fetch (poison :fetch)
           :fetch-facts (poison :fetch-facts)
           :fetch-pricing (poison :fetch-pricing)
           :http (poison :http)
           :manager-recommender (poison :manager-recommender)
           :decision-backends {"judgment" (poison :decision-judgment)
                               "laya" (poison :decision-laya)
                               "kev" (poison :decision-kev)})))

(defn- run-captured [system argv]
  (let [out (java.io.StringWriter.)
        err (java.io.StringWriter.)]
    (binding [*out* out *err* err]
      (let [exit (adaptive-cli/command system argv)]
        {:exit exit :out (str out) :err (str err)}))))

(defn- run-thrown [system argv]
  (try
    (run-captured system argv)
    nil
    (catch clojure.lang.ExceptionInfo exc
      (ex-message exc))))

(deftest standalone-end-to-end-runs-with-zero-model-service-calls
  (when (isolation-available?)
    (fx/with-temp-dir
      (fn [dir]
        (let [calls (atom [])
              election-calls (atom 0)
              recommend-calls (atom 0)
              system (poisoned-system dir calls)
              dag (fx/dag-of (fx/node "n1" []) (fx/node "n2" ["n1"]))
              routing (label-routing "n1" "n2")
              exec-path (script-file! dir "exec.py" executor-script)
              ver-path (script-file! dir "verify.py" verifier-pass-script)]
          (seed-active! system dir dag routing)
          (with-redefs [role-election/start!
                        (fn [& _]
                          (swap! election-calls inc)
                          (throw (ex-info "role election ran" {})))
                        decision-backends/recommend
                        (fn [& _]
                          (swap! recommend-calls inc)
                          (throw (ex-info "decision backend ran" {})))]
            (let [{:keys [exit out err]} (run-captured system ["run" "--standalone"
                                                              "--out-dir" dir
                                                              "--executor-script" exec-path
                                                              "--verifier-script" ver-path])
                  result (try (json/read-str out) (catch Exception _ nil))
                  manifest (run-store/load-manifest system (run-store/run-store system dir))]
              (is (= 0 exit) (str "expected standalone run to finish done:\n" out "\n" err))
              (is (= "done" (get result "status")))
              (is (= "passed" (get-in result ["manifest" "verification" "state"])))
              (is (= "label-only-verifier" (get-in result ["manifest" "verification" "model"])))
              (is (= 2 (count (get manifest "accepted"))) "both DAG nodes were accepted")
              (is (false? (.exists (jio/file (str dir "/role-election-adapt.json"))))
                  "no role election file is written")))
            (is (= 0 @election-calls) "role election was never invoked")
            (is (= 0 @recommend-calls) "decision backend recommend was never invoked")
            (is (empty? @calls) (str "zero model service ports called, got: " @calls)))))))

(deftest standalone-routing-models-are-labels-only
  (when (isolation-available?)
    (fx/with-temp-dir
      (fn [dir]
        (let [calls (atom [])
              system (poisoned-system dir calls)
              dag (fx/dag-of (fx/node "only" []))
              routing (assoc-in (label-routing "only") ["decisions" "only" "timeout_seconds"] 90)
              exec-path (script-file! dir "exec.py" executor-script)]
          (seed-active! system dir dag routing)
          (let [{:keys [exit out err]} (run-captured system ["run" "--standalone"
                                                            "--out-dir" dir
                                                            "--executor-script" exec-path
                                                            "--verifier-argv"
                                                            (json/write-str ["python3" "-c" verifier-pass-script])])]
            (is (= 0 exit) (str out "\n" err))
            (let [manifest (run-store/load-manifest system (run-store/run-store system dir))
                  attempts (vals (get manifest "attempts"))
                  exec-models (into #{} (map #(get % "model"))
                                    (remove #(= "__verification__" (get % "node_id")) attempts))]
              (is (= #{"label-only-exec-0"} exec-models)
                  "routing exec_model label is recorded verbatim, not resolved")
              (let [attempt-id (get-in manifest ["accepted" "only"])
                    artifact (get-in manifest ["attempts" attempt-id "artifacts" "result"])]
                (is (str/ends-with? (slurp (str dir "/.adaptive/attempts/" attempt-id "/" artifact))
                                    "|90")
                    "reviewed timeout_seconds reaches the standalone worker"))))
          (is (empty? @calls)))))))

(deftest standalone-refuses-incompatible-flags-before-dispatch
  (doseq [[extra expected-flag]
          [[["--executor-swe"] "--executor-swe"]
           [["--swe-worktree" "/tmp/w"] "--swe-worktree"]
           [["--swe-mode" "http"] "--swe-mode"]
           [["--verifier-router"] "--verifier-router"]
           [["--auto-split"] "--auto-split"]
           [["--auto-split" "--review-repairs"] "--auto-split"]
           [["--yolo"] "--yolo"]
           [["--ralph"] "--ralph"]
           [["--ralph-max-iterations" "2"] "--ralph-max-iterations"]
           [["--ralph-models" "a,b"] "--ralph-models"]
           [["--judgment-command" "printf {}"] "--judgment-command"]
           [["--split-model" "m"] "--split-model"]
           [["--split-review-model" "m"] "--split-review-model"]
           [["--max-children" "3"] "--max-children"]
           [["--max-brief-revisions" "1"] "--max-brief-revisions"]
           [["--max-split-revisions" "1"] "--max-split-revisions"]
           [["--max-splits" "1"] "--max-splits"]
           [["--max-split-depth" "1"] "--max-split-depth"]
           [["--max-split-redos" "1"] "--max-split-redos"]
           [["--readiness-threshold" "0.8"] "--readiness-threshold"]
           [["--success-threshold" "0.8"] "--success-threshold"]
           [["--max-escalations" "1"] "--max-escalations"]
           [["--retries-per-tier" "laya"] "--retries-per-tier"]
           [["--retry-budget-adapter"] "--retry-budget-adapter"]
           [["--verifier-temperature" "0.2"] "--verifier-temperature"]
           [["--verifier-max-tokens" "100"] "--verifier-max-tokens"]]]
    (fx/with-temp-dir
      (fn [dir]
        (let [calls (atom [])
              dispatched (atom false)
              system (poisoned-system dir calls)
              exec-path (script-file! dir "exec.py" executor-script)
              ver-path (script-file! dir "verify.py" verifier-pass-script)
              _ (seed-active! system dir (fx/dag-of (fx/node "n1" [])) (label-routing "n1"))
              argv (into ["run" "--standalone" "--out-dir" dir
                          "--executor-script" exec-path
                          "--verifier-script" ver-path]
                         extra)
              message (with-redefs [runner/run! (fn [& _] (reset! dispatched true))]
                        (run-thrown system argv))]
          (testing (str "rejects " (str/join " " extra))
            (is (some? message) "standalone must refuse the flag by throwing")
            (is (str/includes? (or message "") expected-flag) (str "message: " message))
            (is (str/includes? (or message "") "--standalone") (str "message: " message))
            (is (false? @dispatched) "runner/run! was never reached")
            (is (empty? @calls))))))))

(deftest standalone-flag-refusal-precedes-review-and-election-gates
  (fx/with-temp-dir
    (fn [dir]
      (let [calls (atom [])
            election-calls (atom 0)
            system (poisoned-system dir calls)
            message (with-redefs [role-election/start! (fn [& _] (swap! election-calls inc) nil)]
                      (run-thrown system ["run" "--standalone" "--out-dir" dir
                                          "--yolo"
                                          "--executor-argv" "[\"/usr/bin/true\"]"
                                          "--verifier-argv" "[\"/usr/bin/true\"]"]))]
        (is (str/includes? (str message) "--yolo"))
        (is (zero? @election-calls))
        (is (empty? @calls))))))

(deftest standalone-requires-generic-executor-and-verifier-workers
  (fx/with-temp-dir
    (fn [dir]
      (let [calls (atom [])
            dispatched (atom false)
            system (poisoned-system dir calls)
            exec-argv (json/write-str ["python3" "-c" executor-script])
            ver-argv (json/write-str ["python3" "-c" verifier-pass-script])
            exec-path (script-file! dir "exec.py" executor-script)
            _ (seed-active! system dir (fx/dag-of (fx/node "n1" [])) (label-routing "n1"))
            check-throw (fn [args pattern]
                          (let [message (with-redefs [runner/run! (fn [& _] (reset! dispatched true))]
                                          (run-thrown system (into ["run" "--standalone" "--out-dir" dir] args)))]
                            (is (some? message))
                            (is (re-find pattern (str message)) (str "message was: " message))))]
        (check-throw ["--verifier-argv" ver-argv] #"generic executor worker")
        (check-throw ["--executor-argv" exec-argv] #"generic verifier worker")
        (check-throw ["--executor-script" exec-path "--executor-argv" exec-argv
                      "--verifier-argv" ver-argv]
                     #"accepts only one of")
        (check-throw ["--executor-argv" "not-json" "--verifier-argv" ver-argv]
                     #"not valid JSON")
        (is (false? @dispatched) "runner/run! never dispatched")
        (is (empty? @calls))))))

(deftest standalone-rejects-tampered-review-digest-before-dispatch
  (fx/with-temp-dir
    (fn [dir]
      (let [calls (atom [])
            dispatched (atom false)
            system (poisoned-system dir calls)
            store (seed-active! system dir (fx/dag-of (fx/node "n1" [])) (label-routing "n1"))
            _ (run-store/update! system store #(update-in % ["revisions" 0 "dag" "nodes" 0 "brief"]
                                                         (constantly "tampered")))
            message (with-redefs [runner/run! (fn [& _] (reset! dispatched true))]
                      (run-thrown system ["run" "--standalone" "--out-dir" dir
                                          "--executor-argv" "[\"/usr/bin/true\"]"
                                          "--verifier-argv" "[\"/usr/bin/true\"]"]))]
        (is (some? message) "tampered active revision must fail integrity check")
        (is (false? @dispatched))
        (is (empty? @calls))))))

(deftest standalone-verification-rejection-and-malformation-fail-closed
  (when (isolation-available?)
    (testing "a rejected independent verdict finishes the run as rejected with exit 2"
      (fx/with-temp-dir
        (fn [dir]
          (let [calls (atom [])
                system (poisoned-system dir calls)
                exec-path (script-file! dir "exec.py" executor-script)
                ver-path (script-file! dir "reject.py" verifier-reject-script)]
            (seed-active! system dir (fx/dag-of (fx/node "n1" [])) (label-routing "n1"))
            (let [{:keys [exit out]} (run-captured system ["run" "--standalone" "--out-dir" dir
                                                          "--executor-script" exec-path
                                                          "--verifier-script" ver-path])
                  manifest (run-store/load-manifest system (run-store/run-store system dir))]
              (is (= 2 exit) out)
              (is (= "rejected" (get-in manifest ["verification" "state"])))
              (is (false? (get-in manifest ["verification" "implemented"]))))
            (is (empty? @calls))))))
    (testing "a structurally invalid verdict throws instead of passing"
      (fx/with-temp-dir
        (fn [dir]
          (let [calls (atom [])
                system (poisoned-system dir calls)
                exec-path (script-file! dir "exec.py" executor-script)
                ver-path (script-file! dir "bad.py" verifier-malformed-script)]
            (seed-active! system dir (fx/dag-of (fx/node "n1" [])) (label-routing "n1"))
            (let [message (run-thrown system ["run" "--standalone" "--out-dir" dir
                                              "--executor-script" exec-path
                                              "--verifier-script" ver-path])
                  manifest (run-store/load-manifest system (run-store/run-store system dir))]
              (is (some? message))
              (is (str/includes? (str message) "invalid verdict"))
              (is (not= "passed" (get-in manifest ["verification" "state"]))))
            (is (empty? @calls))))))))

(deftest standalone-wires-static-proposals-without-model-services
  (fx/with-temp-dir
    (fn [dir]
      (let [calls (atom [])
            system (poisoned-system dir calls)
            proposal (fx/reviewed (fx/dag-of (fx/node "n1" [])) (label-routing "n1"))
            proposal-path (script-file! dir "proposal.json" (json/write-str proposal))
            captured (atom nil)]
        (seed-active! system dir (fx/dag-of (fx/node "n1" [])) (label-routing "n1"))
        (with-redefs [runner/run!
                      (fn [sys _store opts]
                        (reset! captured {:system sys :options opts})
                        {"status" "done" "manifest" {}})]
          (let [{:keys [exit]} (run-captured system ["run" "--standalone" "--out-dir" dir
                                                    "--proposal" proposal-path
                                                    "--executor-argv" "[\"/usr/bin/true\"]"
                                                    "--verifier-argv" "[\"/usr/bin/true\"]"])
                {:keys [system options]} @captured]
            (is (= 0 exit))
            (is (nil? (:role-election options)))
            (is (nil? (:breaking-planning-model options)))
            (is (nil? (:manager-recommender options)))
            (is (false? (:yolo? options)))
            (is (nil? (:fetch system)))
            (is (nil? (:fetch-facts system)))
            (is (nil? (:fetch-pricing system)))
            (is (true? ((:repair-available? options))))
            (is (= proposal ((:proposer options) {} {} {}))
                "static proposal is served from disk without a model call")
            (is (false? ((:repair-available? options)))))
        (is (empty? @calls)))))))

(deftest model-assisted-run-keeps-role-election-and-elected-model-injection
  (fx/with-temp-dir
    (fn [dir]
      (let [election-calls (atom 0)
            captured (atom nil)
            system (fx/make-system)]
        (seed-active! system dir (fx/dag-of (fx/node "n1" [])) (fx/routing-for "n1"))
        (with-redefs [role-election/start!
                      (fn [& _]
                        (swap! election-calls inc)
                        {:election {:breaking_planning {:model "elected-plan-model"}
                                    :revisor {:model "elected-revisor"}}})
                      runner/run!
                      (fn [_ _ opts]
                        (reset! captured opts)
                        {"status" "done" "manifest" {}})]
          (let [{:keys [exit]} (run-captured system ["run" "--out-dir" dir
                                                    "--executor-argv" "[\"/usr/bin/true\"]"
                                                    "--verifier-argv" "[\"/usr/bin/true\"]"])]
            (is (= 0 exit))
            (is (= 1 @election-calls) "ordinary run still performs role election")
            (is (= "elected-plan-model" (:breaking-planning-model @captured)))
            (is (= "elected-revisor" (get-in (:role-election @captured) [:revisor :model])))))))))
