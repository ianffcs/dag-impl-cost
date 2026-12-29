(ns impl-dag.standalone-example-test
  "Hermetic tests for examples/standalone, its digest-bound review, the Python
  stdlib worker/verifier contracts, and offline --standalone execution."
  (:require [clojure.data.json :as json]
            [clojure.java.io :as io]
            [clojure.java.shell :as shell]
            [clojure.string :as str]
            [clojure.test :refer [deftest is testing]]
            [impl-dag.adaptive-fixtures :as fx]
            [impl-dag.cli :as cli]
            [impl-dag.document :as document]
            [impl-dag.errors :as errors]
            [impl-dag.executor :as executor]
            [impl-dag.judgment :as judgment]
            [impl-dag.revisions :as revisions]
            [impl-dag.system :as system])
  (:import [java.io StringWriter]))

(def ^:private example-dir
  (io/file "examples" "standalone"))

(def ^:private feature-id "feat-20261228-standalone-0a11ce")

(def ^:private bwrap-ok?
  (delay (:ok? (executor/default-capability-probe "bwrap"))))

(defn- read-json [path]
  (json/read-str (slurp path)))

(defn- write-json! [path value]
  (io/make-parents (io/file path))
  (spit path (str (json/write-str value :indent 2) "\n")))

(defn- write-text! [path content]
  (io/make-parents (io/file path))
  (spit path content))

(defn- example-dag [] (read-json (io/file example-dir "dag.json")))
(defn- example-routing [] (read-json (io/file example-dir "routing.json")))
(defn- example-review [] (read-json (io/file example-dir "review.json")))

(defn- seed-run-dir!
  "Copy example inputs into a fresh run directory without mutating sources."
  [dir]
  (let [run-dir (str (io/file dir "run"))]
    (.mkdirs (io/file run-dir))
    (io/copy (io/file example-dir "dag.json") (io/file run-dir "dag.json"))
    (io/copy (io/file example-dir "routing.json") (io/file run-dir "routing.json"))
    (io/copy (io/file example-dir "review.json") (io/file run-dir "dag-review.json"))
    (write-json! (io/file run-dir "feature.json")
                 {"id" feature-id
                  "task" "Standalone example hermetic test"
                  "profile" "cost"
                  "done_documentation" (str run-dir "/" feature-id "-done.md")})
    {:run-dir run-dir
     :dag-path (str run-dir "/dag.json")
     :routing-path (str run-dir "/routing.json")
     :review-path (str run-dir "/dag-review.json")}))

(defn- offline-system
  "Real filesystem system with poisoned model/router seams and an unreachable
  router URL, returning [system counters]. Counters map seam keyword -> atom."
  ([]
   (let [counters {:fetch (atom 0) :fetch-facts (atom 0) :fetch-pricing (atom 0)
                   :http (atom 0) :manager (atom 0)}
         poison (fn [k] (fn [& _]
                          (swap! (get counters k) inc)
                          (throw (errors/feature-run-error (str "offline test: forbidden adapter " k)))))
         env {"PATH" "/usr/bin:/bin"
              "HOME" "/nonexistent"
              "IMPL_DAG_PROJECT_RAG" "0"
              "SMALL_ROUTER_URL" "http://127.0.0.1:1"}
         base (system/make-system {:env env})]
     [(-> base
          (assoc :env env)
          (dissoc :fetch :fetch-facts :fetch-pricing)
          (assoc :fetch (poison :fetch)
                 :fetch-facts (poison :fetch-facts)
                 :fetch-pricing (poison :fetch-pricing)
                 :http (poison :http)
                 :manager-recommender (poison :manager)))
      counters])))

(defn- run-cli
  "Run impl-dag.cli/main against system, capturing stdout/stderr."
  [sys argv]
  (let [out (StringWriter.)
        err (StringWriter.)
        code (binding [*out* out *err* err]
               (try
                 (cli/main argv sys)
                 (catch clojure.lang.ExceptionInfo e
                   (if (errors/feature-run-error? e)
                     (do (.write ^java.io.Writer *err* (str "ERROR: " (ex-message e) "\n")) 2)
                     (throw e)))))]
    {:code code :out (str out) :err (str err)}))

(defn- activate-example! [sys {:keys [run-dir dag-path routing-path review-path]}]
  (let [r (run-cli sys ["adaptive" "activate" "--out-dir" run-dir
                        "--dag" dag-path "--routing" routing-path "--review" review-path])]
    (is (= 0 (:code r)) (str "activate failed: " (:err r)))))

(defn- accepted-attempts-by-node [manifest]
  (let [by-id (get manifest "attempts")]
    (into {}
          (for [[node-id attempt-id] (get manifest "accepted")]
            [node-id (get by-id attempt-id)]))))

(deftest example-inputs-and-review-digest-are-exact
  (is (.exists example-dir) "examples/standalone must exist in the checkout")
  (let [dag (example-dag)
        routing (example-routing)
        review (example-review)
        [_ nodes] (document/validate-dag-document dag)
        parsed-routing (judgment/parse-routing routing (keys nodes))
        expected-digest (revisions/digest dag routing)]
    (testing "small two-node DAG with draft -> report dependency"
      (is (= #{"draft" "report"} (set (keys nodes))))
      (is (= ["draft"] (get-in nodes ["report" "deps"]))))
    (testing "routing is schema-valid offline and keeps verifier identity separate"
      (is (= "standalone-verifier-label" (judgment/verification-model parsed-routing)))
      (is (every? #(not= % (judgment/verification-model parsed-routing))
                  (map #(judgment/exec-model (judgment/decision parsed-routing %)) (keys nodes)))))
    (testing "cost estimates are explicitly unavailable, never zero"
      (doseq [[node-id decision] (get routing "decisions")]
        (let [ce (get decision "cost_estimate")]
          (is (= "unavailable" (get ce "status")) node-id)
          (is (nil? (get ce "usd")) node-id)
          (is (not (str/blank? (get ce "reason"))) node-id))))
    (testing "accepted review binds the exact canonical digest of example inputs"
      (is (= "accept" (get review "decision")))
      (is (= expected-digest (get review "digest")))
      (let [bundle (revisions/build-bundle dag routing review)]
        (is (= expected-digest (get bundle "id")))
        (is (= expected-digest (get bundle "digest"))))
      (is (thrown? clojure.lang.ExceptionInfo
                   (revisions/build-bundle (assoc-in dag ["nodes" 0 "brief"] "changed brief")
                                           routing review))))))

(defn- run-verifier-direct! [bundle inputs tag dir]
  (let [out (str (io/file dir (str "verify-" tag)))
        verify-script (str (io/file example-dir "verifier.py"))]
    (.mkdirs (io/file out))
    (let [req {"node" {"id" "__verification__" "kind" "verification" "bundle" bundle}
               "inputs" inputs "workdir" (str (io/file dir (str "vw-" tag))) "output_dir" out}
          proc (shell/sh "python3" verify-script :in (json/write-str req))]
      (is (zero? (:exit proc)) (:err proc))
      (let [resp (json/read-str (:out proc))
            verdict-file (io/file out (get-in resp ["artifacts" "verdict"]))]
        (is (.isFile verdict-file))
        [(read-json verdict-file) resp]))))

(deftest python-workers-demonstrate-io-artifacts-metrics-and-checks
  (let [dir (fx/temp-dir)
        bundle (revisions/build-bundle (example-dag) (example-routing) (example-review))
        exec-script (str (io/file example-dir "executor.py"))]
    (try
      (let [draft-out (str (io/file dir "draft-out"))
            draft-req {"node" {"id" "draft" "brief" "Draft brief" "deps" [] "writes" []
                               "model" "standalone-executor-label"}
                       "inputs" {} "workdir" (str (io/file dir "draft-work")) "output_dir" draft-out}
            _ (.mkdirs (io/file draft-out))
            draft-proc (shell/sh "python3" exec-script :in (json/write-str draft-req))
            draft-resp (json/read-str (:out draft-proc))]
        (is (zero? (:exit draft-proc)) (:err draft-proc))
        (is (map? draft-resp))
        (is (= {"text" "result.txt" "json" "result.json"} (get draft-resp "artifacts")))
        (is (map? (get draft-resp "metrics")))
        (is (nil? (get-in draft-resp ["metrics" "cost_usd"])))
        (is (= 0 (get-in draft-resp ["metrics" "input_files_read"])))
        (is (str/includes? (slurp (io/file draft-out "result.txt")) "hello from node draft"))

        (let [staged (str (io/file dir "staged"))
              _ (.mkdirs (io/file staged))
              draft-text-staged (str (io/file staged "draft-text.txt"))
              draft-json-staged (str (io/file staged "draft-json.json"))
              _ (do (io/copy (io/file draft-out "result.txt") (io/file draft-text-staged))
                    (io/copy (io/file draft-out "result.json") (io/file draft-json-staged)))
              draft-inputs {"draft" {"attempt_id" "att-draft" "model" "standalone-executor-label"
                                     "artifacts" {"text" draft-text-staged "json" draft-json-staged}}}
              report-out (str (io/file dir "report-out"))
              _ (.mkdirs (io/file report-out))
              report-req {"node" {"id" "report" "brief" "Report brief" "deps" ["draft"] "writes" []
                                  "model" "standalone-executor-label"}
                          "inputs" draft-inputs
                          "workdir" (str (io/file dir "report-work")) "output_dir" report-out}
              report-proc (shell/sh "python3" exec-script :in (json/write-str report-req))]
          (is (zero? (:exit report-proc)) (:err report-proc))
          (let [report-json (read-json (io/file report-out "result.json"))
                expected-draft-sha (revisions/sha256-hex (slurp draft-text-staged))
                report-text-staged (str (io/file staged "report-text.txt"))
                report-json-staged (str (io/file staged "report-json.json"))
                _ (do (io/copy (io/file report-out "result.txt") (io/file report-text-staged))
                      (io/copy (io/file report-out "result.json") (io/file report-json-staged)))
                accepted-inputs (assoc draft-inputs
                                       "report" {"attempt_id" "att-report"
                                                 "model" "standalone-executor-label"
                                                 "artifacts" {"text" report-text-staged
                                                              "json" report-json-staged}})]
            (is (= expected-draft-sha
                   (get-in report-json ["inputs" "draft" "artifacts" "text" "sha256"])))

            (testing "positive verification produces implemented verdict and positive/negative checks"
              (let [[verdict resp] (run-verifier-direct! bundle accepted-inputs "good" dir)
                    parsed (judgment/parse-verdict verdict)
                    checks (judgment/parse-verdict-checks verdict)]
                (is (:implemented parsed))
                (is (empty? (:issues parsed)))
                (is (not (str/blank? (:evidence parsed))))
                (is (= 2 (count checks)))
                (is (= #{"positive" "negative"} (set (map #(get % "kind") checks))))
                (is (nil? (get-in resp ["metrics" "cost_usd"])))))

            (testing "missing accepted node is independently rejected with valid verdict shape"
              (let [[verdict _] (run-verifier-direct! bundle (dissoc accepted-inputs "report") "missing" dir)
                    parsed (judgment/parse-verdict verdict)]
                (is (false? (:implemented parsed)))
                (is (some #(str/includes? % "report") (:issues parsed)))
                (is (not (str/blank? (:evidence parsed))))
                (judgment/parse-verdict-checks verdict)))

            (testing "tampered text artifact content is rejected"
              (let [tampered (str (io/file dir "tampered.txt"))
                    _ (spit tampered "tampered content without the expected marker\n")
                    bad-inputs (assoc-in accepted-inputs ["draft" "artifacts" "text"] tampered)
                    [verdict _] (run-verifier-direct! bundle bad-inputs "tampered" dir)]
                (is (false? (get verdict "implemented")))
                (is (seq (get verdict "issues"))))))))
      (finally
        (fx/delete-tree! dir)))))

(deftest standalone-validate-preflight-run-succeeds-without-model-adapters
  (if-not @bwrap-ok?
    (is true "bubblewrap unavailable; skipped isolated standalone end-to-end test")
    (fx/with-temp-dir
      (fn [dir]
        (let [inputs (seed-run-dir! dir)
              {:keys [run-dir routing-path]} inputs
              [sys counters] (offline-system)
              v (run-cli sys ["validate" "--standalone" "--profile" "cost"
                              "--out-dir" run-dir "--routing" routing-path])
              p (run-cli sys ["preflight" "--standalone" "--profile" "cost"
                              "--out-dir" run-dir "--routing" "routing.json"])]
          (is (= 0 (:code v)) (:err v))
          (is (str/includes? (:out v) "valid DAG: 2 nodes; routing valid"))
          (is (= 0 (:code p)) (:err p))
          (let [pf (read-json (io/file run-dir "preflight-result.json"))]
            (is (= "passed" (get pf "status")))
            (is (some #{"routing-identity"} (get pf "checks")))
            (is (not (some #{"model-eligibility"} (get pf "checks")))))

          (activate-example! sys inputs)
          (let [r (run-cli sys ["adaptive" "run" "--standalone" "--out-dir" run-dir
                                "--executor-script" (str (io/file example-dir "executor.py"))
                                "--verifier-script" (str (io/file example-dir "verifier.py"))])]
            (is (= 0 (:code r)) (str (:err r) "\n" (:out r)))
            (let [result (json/read-str (:out r))
                  manifest (read-json (io/file run-dir ".adaptive" "manifest.json"))
                  verification (get manifest "verification")]
              (is (= "done" (get result "status")))
              (is (= "passed" (get verification "state")))
              (is (true? (get verification "implemented")))
              (judgment/parse-verdict-checks verification)
              (is (= #{"draft" "report"} (set (keys (get manifest "accepted")))))
              (let [attempts (accepted-attempts-by-node manifest)]
                (doseq [[node-id attempt] attempts]
                  (let [metrics (get attempt "metrics")
                        artifacts (get attempt "artifacts")]
                    (is (contains? artifacts "text") node-id)
                    (is (contains? artifacts "json") node-id)
                    (is (map? (get attempt "artifact_hashes")) node-id)
                    (is (nil? (get metrics "cost_usd")) node-id)
                    (is (number? (get metrics "duration_seconds")) node-id)
                    (is (.isFile (io/file run-dir ".adaptive" "attempts" (get attempt "id")
                                          (get artifacts "text")))))))))

          (testing "projections exist and reflect completion"
            (is (= "done" (get (read-json (io/file run-dir "feature.json")) "status")))
            (is (.isFile (io/file run-dir "status.json")))
            (is (true? (get (read-json (io/file run-dir "verification-verdict.json")) "implemented"))))

          (testing "zero model/router adapters were called"
            (doseq [[k counter] counters]
              (is (zero? @counter) (str "adapter should not be called: " k))))

          (testing "non-standalone validate still enforces live catalog membership"
            (let [v2 (run-cli sys ["validate" "--profile" "cost"
                                   "--out-dir" run-dir "--routing" routing-path])]
              (is (= 2 (:code v2)))
              (is (pos? @(:fetch counters))))))))))

(deftest standalone-fails-closed-on-stale-review-rejection-and-malformed-workers
  (if-not @bwrap-ok?
    (is true "bubblewrap unavailable; skipped isolated fail-closed tests")
    (let [exec-script (str (io/file example-dir "executor.py"))
          verifier-script (str (io/file example-dir "verifier.py"))]
      (testing "stale review digest refused by standalone validate and activate"
        (fx/with-temp-dir
          (fn [dir]
            (let [{:keys [run-dir dag-path routing-path review-path]} (seed-run-dir! dir)
                  [sys counters] (offline-system)]
              (write-json! review-path (assoc (example-review) "digest" (apply str (repeat 64 "0"))))
              (let [v (run-cli sys ["validate" "--standalone" "--profile" "cost"
                                    "--out-dir" run-dir "--routing" routing-path])
                    a (run-cli sys ["adaptive" "activate" "--out-dir" run-dir
                                    "--dag" dag-path "--routing" routing-path "--review" review-path])]
                (is (= 2 (:code v)))
                (is (= 2 (:code a)))
                (is (str/includes? (:err a) "review digest does not match")))
              (is (zero? @(:fetch counters)))))))

      (testing "verifier rejection ends run as rejected with exit 2 and no repair calls"
        (fx/with-temp-dir
          (fn [dir]
            (let [inputs (seed-run-dir! dir)
                  {:keys [run-dir]} inputs
                  [sys counters] (offline-system)
                  reject-verifier (io/file dir "reject_verifier.py")]
              (write-text! reject-verifier
                           (str "import json, pathlib, sys\n"
                                "req = json.loads(sys.stdin.read())\n"
                                "out = pathlib.Path(req['output_dir'])\n"
                                "v = {'implemented': False, 'evidence': 'deliberate negative test rejection', 'issues': ['forced defect']}\n"
                                "(out / 'verdict.json').write_text(json.dumps(v))\n"
                                "print(json.dumps({'artifacts': {'verdict': 'verdict.json'}, 'metrics': {'cost_usd': None}}))\n"))
              (activate-example! sys inputs)
              (let [r (run-cli sys ["adaptive" "run" "--standalone" "--out-dir" run-dir
                                    "--executor-script" exec-script
                                    "--verifier-script" (str reject-verifier)])]
                (is (= 2 (:code r)) (:err r))
                (let [manifest (read-json (io/file run-dir ".adaptive" "manifest.json"))
                      result (json/read-str (:out r))]
                  (is (= "rejected" (get result "status")))
                  (is (= "rejected" (get-in manifest ["verification" "state"])))
                  (is (= ["forced defect"] (get-in manifest ["verification" "issues"])))))
              (is (zero? @(:fetch counters)))))))

      (testing "non-JSON executor stdout fails closed without accepting attempts"
        (fx/with-temp-dir
          (fn [dir]
            (let [inputs (seed-run-dir! dir)
                  {:keys [run-dir]} inputs
                  [sys counters] (offline-system)
                  bad-exec (io/file dir "bad_exec.py")]
              (write-text! bad-exec "print('not json at all')\n")
              (activate-example! sys inputs)
              (let [r (run-cli sys ["adaptive" "run" "--standalone" "--out-dir" run-dir
                                    "--executor-script" (str bad-exec)
                                    "--verifier-script" verifier-script])
                    manifest (read-json (io/file run-dir ".adaptive" "manifest.json"))]
                (is (= 2 (:code r)))
                (is (empty? (get manifest "accepted")))
                (is (not= "passed" (get-in manifest ["verification" "state"]))))
              (is (zero? @(:fetch counters)))))))

      (testing "verifier verdict with non-boolean implemented fails closed with exit 2"
        (fx/with-temp-dir
          (fn [dir]
            (let [inputs (seed-run-dir! dir)
                  {:keys [run-dir]} inputs
                  [sys _] (offline-system)
                  bad-ver (io/file dir "bad_verifier.py")]
              (write-text! bad-ver
                           (str "import json, pathlib, sys\n"
                                "req = json.loads(sys.stdin.read())\n"
                                "out = pathlib.Path(req['output_dir'])\n"
                                "(out / 'verdict.json').write_text(json.dumps({'implemented': 'yes', 'evidence': 'bad type'}))\n"
                                "print(json.dumps({'artifacts': {'verdict': 'verdict.json'}, 'metrics': {}}))\n"))
              (activate-example! sys inputs)
              (let [r (run-cli sys ["adaptive" "run" "--standalone" "--out-dir" run-dir
                                    "--executor-script" exec-script
                                    "--verifier-script" (str bad-ver)])]
                (is (= 2 (:code r)))
                (is (str/includes? (:err r) "implemented boolean")))))))

      (testing "incompatible model-service flags are refused before dispatch"
        (fx/with-temp-dir
          (fn [dir]
            (let [inputs (seed-run-dir! dir)
                  {:keys [run-dir]} inputs
                  [sys _] (offline-system)
                  marker (str (io/file dir "worker-was-spawned"))
                  marker-exec (io/file dir "marker_exec.py")]
              (write-text! marker-exec
                           (str "open(" (json/write-str marker) ", 'w').write('ran')\nprint('{}')\n"))
              (activate-example! sys inputs)
              (doseq [extra [["--verifier-router"] ["--yolo"] ["--auto-split"]
                             ["--executor-swe"] ["--judgment-command" "true"]]]
                (let [r (run-cli sys (into ["adaptive" "run" "--standalone" "--out-dir" run-dir
                                            "--executor-script" (str marker-exec)
                                            "--verifier-script" verifier-script]
                                           extra))]
                  (is (= 2 (:code r)) (str "expected refusal for " extra))
                  (is (str/includes? (:err r) "--standalone") (:err r))))
              (is (not (.exists (io/file marker))) "refused flags must fail before worker dispatch"))))))))

(deftest run-sh-script-uses-temp-copy-and-completes-end-to-end
  (if-not @bwrap-ok?
    (is true "bubblewrap unavailable; skipped run.sh end-to-end test")
    (let [dir (fx/temp-dir)
          wrapper (io/file dir "impl-dag-source.sh")
          root (System/getProperty "user.dir")]
      (try
        (write-text! wrapper
                     (str "#!/bin/sh\ncd \"" root "\"\nexec clojure -M:cli -m impl-dag.cli \"$@\"\n"))
        (.setExecutable wrapper true false)
        (let [before-snapshot (into {}
                                    (for [f (.listFiles example-dir) :when (.isFile f)]
                                      [(.getName f) (slurp f)]))
              env (dissoc (merge (into {} (System/getenv))
                                 {"IMPL_DAG_BIN" (.getAbsolutePath wrapper)
                                  "KEEP_RUN_DIR" "1"
                                  "SMALL_ROUTER_URL" "http://127.0.0.1:1"})
                          "OBS_JDBC_URL" "IMPL_DAG_WORK_ID")
              result (shell/sh "sh" (str (io/file example-dir "run.sh")) :env env)
              printed (some-> (re-find #"Standalone run complete\. Inspect outputs under: (\S+)"
                                       (:out result)) second)]
          (is (zero? (:exit result)) (str "run.sh failed:\n" (:out result) "\n" (:err result)))
          (try
            (is (some? printed) "run.sh prints its temporary run directory")
            (when printed
              (let [run-dir (io/file printed)]
                (is (.isDirectory run-dir))
                (is (not= (.getCanonicalFile run-dir)
                          (.getCanonicalFile example-dir)))
                (is (= "passed" (get (read-json (io/file run-dir "preflight-result.json")) "status")))
                (is (= "done" (get (read-json (io/file run-dir "feature.json")) "status")))
                (let [manifest (read-json (io/file run-dir ".adaptive" "manifest.json"))]
                  (is (= "passed" (get-in manifest ["verification" "state"])))
                  (is (= #{"draft" "report"} (set (keys (get manifest "accepted"))))))))
            (finally
              (when printed (fx/delete-tree! printed))))
          (is (= before-snapshot
                 (into {} (for [f (.listFiles example-dir) :when (.isFile f)] [(.getName f) (slurp f)])))
              "run.sh must never mutate source example files"))
        (finally
          (fx/delete-tree! dir))))))
