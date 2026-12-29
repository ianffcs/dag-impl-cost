(ns impl-dag.standalone-validation-test
  "Offline `--standalone` validation and preflight: model/catalog/decision
  adapters must never be called, while structural, version, review, write,
  revision-integrity, evidence, and verifier identity checks stay intact."
  (:require [clojure.string :as str]
            [clojure.test :refer [deftest is testing]]
            [impl-dag.cli :as cli]
            [impl-dag.document :as document]
            [impl-dag.feature :as feature]
            [impl-dag.preflight :as preflight]
            [impl-dag.revisions :as revisions]
            [impl-dag.system :as system]
            [impl-dag.validate :as validate]
            [observability.fakes :as fakes]
            [observability.io :as io]))

(def ^:private out-dir "/run")

(defn- dag-doc []
  {"task" "offline work"
   "nodes" [{"id" "a" "brief" "Node A" "deps" [] "writes" ["src/a.clj"]}
            {"id" "b" "brief" "Node B" "deps" ["a"] "writes" ["src/b.clj"]}]})

(defn- routing-doc
  ([] (routing-doc {}))
  ([overrides]
   (merge
    {"version" 1
     "dispatch_mode" "parallel"
     "verification_model" "offline-verifier-label"
     "decisions" {"a" {"needs_plan" false
                       "exec_model" "offline-exec-label"
                       "time_estimates" {"cost" 15 "fast" 5}
                       "cost_estimate" {"status" "unavailable" "usd" nil
                                        "reason" "local worker; no model price"}}
                  "b" {"needs_plan" false
                       "exec_model" "offline-exec-label"
                       "time_estimates" {"cost" 15 "fast" 5}
                       "cost_estimate" {"status" "unavailable" "usd" nil
                                        "reason" "local worker; no model price"}}}}
    overrides)))

(defn- forbidden-adapters
  "A system over a fake fs whose catalog, pricing, facts, decision, and
  planner adapters record any call and throw an AssertionError (an Error, so
  catch-Exception fallback paths cannot silently swallow the violation)."
  []
  (let [calls (atom [])
        boom (fn [label]
               (fn [& args]
                 (swap! calls conj [label args])
                 (throw (java.lang.AssertionError. (str "forbidden adapter called: " label)))))
        fs (:filesystem (fakes/fake-filesystem))
        sys (-> (system/make-system
                 {:env {}
                  :fs fs
                  :fetch (boom :fetch)
                  :fetch-pricing (boom :fetch-pricing)
                  :fetch-facts (boom :fetch-facts)
                  :decision-backends {"kev" (boom :kev)
                                      :kev (boom :kev-kw)
                                      "judgment" (boom :judgment-backend)}
                  :adapters {:kev (boom :adapter-kev)
                             :decision (boom :adapter-decision)}
                  :budget-recommender (boom :budget-recommender)
                  :manager-recommender (boom :manager-recommender)})
                (assoc :worktree "/worktree"))]
    [sys calls]))

(defn- write-json! [sys path value]
  (feature/write-json sys path value))

(defn- seed-run!
  "Seed feature, DAG, review (with current digest), and routing into fake fs.
  Returns the routing map."
  [sys & {:keys [routing review-digest]
          :or {routing (routing-doc)}}]
  (let [fs (:fs sys)
        dag (dag-doc)
        fid "feat-20261228-standalone-abc123"]
    (io/mkdirs! fs out-dir)
    (io/mkdirs! fs "/worktree")
    (write-json! sys (feature/feature-path out-dir)
                 {"id" fid
                  "task" "offline work"
                  "done_documentation" (str out-dir "/" fid "-done.md")})
    (write-json! sys (feature/dag-path out-dir) dag)
    (write-json! sys (feature/review-path out-dir)
                 {"approved" true
                  "digest" (if (some? review-digest)
                             review-digest
                             (revisions/digest dag routing))})
    (write-json! sys (str out-dir "/routing.json") routing)
    routing))

(defn- run-capture [f]
  (let [out (java.io.StringWriter.)
        err (java.io.StringWriter.)
        result (binding [*out* out *err* err]
                 (try
                   {:code (f)}
                   (catch clojure.lang.ExceptionInfo exc
                     {:error (ex-message exc)})))]
    (assoc result :out (str out) :err (str err))))

;; ---------------------------------------------------------------------------
;; Offline happy paths, zero adapter calls
;; ---------------------------------------------------------------------------

(deftest validate-standalone-never-calls-catalog-or-decision-adapters
  (let [[sys calls] (forbidden-adapters)
        _ (seed-run! sys)
        result (run-capture #(validate/command sys ["--profile" "cost" "--out-dir" out-dir
                                                    "--routing" (str out-dir "/routing.json")
                                                    "--standalone"]))]
    (is (= 0 (:code result)))
    (is (= "valid DAG: 2 nodes; routing valid\n" (:out result)))
    (is (empty? @calls))))

(deftest validate-standalone-routing-relative-to-cwd
  (let [[sys calls] (forbidden-adapters)
        _fs (:fs sys)
        routing (seed-run! sys)
        _ (write-json! sys "/elsewhere/custom.json" routing)
        result (run-capture #(validate/run sys ["--profile" "cost" "--out-dir" out-dir
                                                "--routing" "/elsewhere/custom.json"
                                                "--standalone"]))]
    (is (= 0 (:code result)))
    (is (empty? @calls))))

(deftest preflight-standalone-passes-offline-with-honest-check-labels
  (let [[sys calls] (forbidden-adapters)
        _ (seed-run! sys)
        result (run-capture #(preflight/command sys ["--profile" "cost" "--out-dir" out-dir
                                                     "--routing" "routing.json"
                                                     "--standalone"]))
        record (feature/read-json sys (str out-dir "/preflight-result.json") false)]
    (is (= 0 (:code result)))
    (is (= "preflight passed\n" (:out result)))
    (is (= "passed" (get record "status")))
    (is (= ["required-artifacts" "routing-identity" "dirty-worktree"
            "revision-integrity" "execution-evidence"]
           (get record "checks")))
    (is (not (some #{"model-eligibility"} (get record "checks"))))
    (is (empty? @calls))))

(deftest preflight-standalone-via-cli-main
  (let [[sys calls] (forbidden-adapters)
        _ (seed-run! sys)
        out (java.io.StringWriter.)
        err (java.io.StringWriter.)
        code (binding [*out* out *err* err]
               (cli/main ["preflight" "--profile" "cost" "--out-dir" out-dir
                          "--routing" "routing.json" "--standalone"] sys))]
    (is (= 0 code) (str err))
    (is (empty? @calls))))

(deftest standalone-skips-inventory-but-keeps-local-input-freshness
  (let [[sys calls] (forbidden-adapters)
        _fs (:fs sys)]
    (seed-run! sys)
    (testing "model inventory fingerprint is not compared offline"
      (write-json! sys (feature/planner-decision-path out-dir)
                   {"freshness" {"model_fingerprint" "0"
                                 "decision_backend" "judgment"
                                 "provider_policy" "balanced"}})
      (is (= 0 (validate/command sys ["--profile" "cost" "--out-dir" out-dir
                                      "--routing" (str out-dir "/routing.json")
                                      "--standalone"]))))
    (testing "local decision backend and provider policy changes still fail"
      (write-json! sys (feature/planner-decision-path out-dir)
                   {"freshness" {"model_fingerprint" "0"
                                 "decision_backend" "kev"
                                 "provider_policy" "balanced"}})
      (let [result (run-capture #(validate/command sys ["--profile" "cost" "--out-dir" out-dir
                                                        "--routing" (str out-dir "/routing.json")
                                                        "--standalone"]))]
        (is (nil? (:code result)))
        (is (.contains ^String (:error result) "planning decisions are stale"))))
    (is (empty? @calls))))

;; ---------------------------------------------------------------------------
;; Non-standalone defaults and legacy arities unchanged
;; ---------------------------------------------------------------------------

(deftest non-standalone-validate-still-enforces-catalog
  (let [[sys calls] (forbidden-adapters)
        _ (seed-run! sys)]
    ;; Throwing catalog fetch propagates out of require-models uncaught.
    (is (thrown-with-msg? AssertionError #"forbidden adapter called: :fetch"
          (validate/command sys ["--profile" "cost" "--out-dir" out-dir
                                 "--routing" (str out-dir "/routing.json")])))
    (is (= 1 (count @calls)))
    ;; Normal catalog lacking the label rejects it.
    (let [sys2 (assoc sys :fetch (fn [] ["offline-verifier-label"]))
          result (run-capture #(validate/command sys2 ["--profile" "cost" "--out-dir" out-dir
                                                       "--routing" (str out-dir "/routing.json")]))]
      (is (= "model ids absent from small-router: offline-exec-label" (:error result))))))

(deftest non-standalone-preflight-still-enforces-catalog-and-labels
  (let [[sys calls] (forbidden-adapters)
        _ (seed-run! sys)]
    (is (thrown-with-msg? AssertionError #"forbidden adapter"
          (preflight/preflight-checks sys out-dir "cost" "routing.json" nil)))
    (is (seq @calls)))
  (let [[sys _] (forbidden-adapters)
        _fs (:fs sys)
        _ (seed-run! sys)
        sys2 (assoc sys :fetch (fn [] ["offline-verifier-label"]))]
    (is (thrown-with-msg? Exception #"absent"
          (preflight/gate! sys2 out-dir "cost" "routing.json" nil)))
    (let [record (feature/read-json sys (str out-dir "/preflight-result.json") false)]
      (is (= "failed" (get record "status")))))
  (let [[sys _] (forbidden-adapters)
        _fs (:fs sys)
        _ (seed-run! sys)
        sys2 (assoc sys :fetch (fn [] ["offline-verifier-label" "offline-exec-label"]))]
    (is (preflight/gate! sys2 out-dir "cost" "routing.json" nil))
    (is (some #{"model-eligibility"}
              (get (feature/read-json sys (str out-dir "/preflight-result.json") false) "checks")))))

(deftest standalone-flag-name-in-a-value-does-not-enable-offline-mode
  (let [[sys calls] (forbidden-adapters)
        _fs (:fs sys)
        routing (seed-run! sys)]
    (write-json! sys "--standalone" routing)
    (is (thrown-with-msg? AssertionError #"forbidden adapter called: :fetch"
                          (validate/command sys ["--profile" "cost" "--out-dir" out-dir
                                                 "--routing=--standalone"])))
    (is (= 1 (count @calls))))
  (let [[sys calls] (forbidden-adapters)
        _fs (:fs sys)
        routing (seed-run! sys)]
    (write-json! sys (str out-dir "/--standalone") routing)
    (is (thrown-with-msg? AssertionError #"forbidden adapter called: :fetch"
                          (preflight/command sys ["--profile" "cost" "--out-dir" out-dir
                                                  "--routing=--standalone"])))
    (is (= 1 (count @calls)))))

(deftest validate-cli-is-strict-while-direct-run-keeps-legacy-defaults
  (let [[sys calls] (forbidden-adapters)
        fs (:fs sys)]
    (write-json! sys (feature/dag-path ".") (dag-doc))
    (io/mkdirs! fs "/worktree")
    (let [direct (run-capture #(validate/run sys []))
          missing-profile (run-capture #(validate/command sys ["--out-dir" out-dir]))]
      (is (= 0 (:code direct)) (str direct))
      (is (= "valid DAG: 2 nodes\n" (:out direct)))
      (is (str/includes? (str (:error missing-profile)) "required: --profile"))
      (is (empty? @calls)))))

(deftest legacy-helper-arities-preserved
  (let [[sys calls] (forbidden-adapters)
        _fs (:fs sys)
        _routing (seed-run! sys)
        [_ nodes] (document/validate-dag-document (dag-doc))]
    ;; 4-arity load-routing checks fetch as before
    (is (thrown-with-msg? Exception #"absent"
          (validate/load-routing (assoc sys :fetch (fn [] ["offline-verifier-label"]))
                                 nodes (str out-dir "/routing.json"))))
    ;; 4-arity standalone load-routing ignores fetch entirely (nil fetch allowed)
    (is (= ["offline-verifier-label" "offline-exec-label"]
           (:models (validate/load-routing (assoc sys :fetch nil)
                                           nodes (str out-dir "/routing.json") {:standalone true}))))
    ;; 5-arity preflight-checks and 5-arity gate! still work
    (let [sys2 (assoc sys :fetch (fn [] ["offline-verifier-label" "offline-exec-label"]))]
      (is (some? (preflight/preflight-checks sys2 out-dir "cost" "routing.json" nil)))
      (is (some? (preflight/gate! sys2 out-dir "cost" "routing.json" nil))))
    (is (empty? @calls))))

;; ---------------------------------------------------------------------------
;; Checks that must STILL fail in standalone mode
;; ---------------------------------------------------------------------------

(deftest standalone-rejects-verifier-sharing-exec-model
  (let [[sys calls] (forbidden-adapters)
        _fs (:fs sys)
        bad (assoc (routing-doc) "verification_model" "offline-exec-label")]
    (seed-run! sys :routing bad)
    (is (= "verification_model must differ from every execution model"
           (:error (run-capture #(validate/command sys ["--profile" "cost" "--out-dir" out-dir
                                                        "--routing" (str out-dir "/routing.json")
                                                        "--standalone"])))))
    (is (= "verification_model must differ from every execution model"
           (:error (run-capture #(preflight/command sys ["--profile" "cost" "--out-dir" out-dir
                                                         "--routing" "routing.json"
                                                         "--standalone"])))))
    (is (empty? @calls))))

(deftest standalone-rejects-unsupported-routing-version-and-shape
  (let [[sys calls] (forbidden-adapters)
        _fs (:fs sys)
        bad-version (assoc (routing-doc) "version" 2)]
    (seed-run! sys)
    (write-json! sys (str out-dir "/routing.json") bad-version)
    (is (.contains ^String (:error (run-capture #(validate/command sys ["--profile" "cost" "--out-dir" out-dir
                                                                         "--routing" (str out-dir "/routing.json")
                                                                         "--standalone"])))
                   "Unsupported routing contract version"))
    (let [missing-node (assoc (routing-doc) "decisions"
                              (dissoc (get (routing-doc) "decisions") "b"))]
      (seed-run! sys :routing missing-node)
      (is (.contains ^String (:error (run-capture #(preflight/command sys ["--profile" "cost" "--out-dir" out-dir
                                                                           "--routing" "routing.json"
                                                                           "--standalone"])))
                     "routing missing nodes")))
    (is (empty? @calls))))

(deftest standalone-rejects-stale-or-unbound-review-digest
  (let [[sys calls] (forbidden-adapters)
        _fs (:fs sys)]
    (seed-run! sys :review-digest "stale-digest")
    (is (.contains ^String (:error (run-capture #(validate/command sys ["--profile" "cost" "--out-dir" out-dir
                                                                         "--routing" (str out-dir "/routing.json")
                                                                         "--standalone"])))
                   "approval is stale"))
    (write-json! sys (feature/review-path out-dir) {"approved" true})
    (is (.contains ^String (:error (run-capture #(validate/command sys ["--profile" "cost" "--out-dir" out-dir
                                                                         "--routing" (str out-dir "/routing.json")
                                                                         "--standalone"])))
                   "approval does not name the digest"))
    (is (empty? @calls))))

(deftest standalone-rejects-escaping-write-paths
  (let [[sys calls] (forbidden-adapters)
        _fs (:fs sys)
        bad-dag {"task" "offline work"
                 "nodes" [{"id" "a" "brief" "Node A" "deps" [] "writes" ["../escape.txt"]}
                          {"id" "b" "brief" "Node B" "deps" ["a"] "writes" ["src/b.clj"]}]}
        routing (routing-doc)]
    (seed-run! sys)
    (write-json! sys (feature/dag-path out-dir) bad-dag)
    (write-json! sys (feature/review-path out-dir)
                 {"approved" true "digest" (revisions/digest bad-dag routing)})
    (is (.contains ^String (:error (run-capture #(validate/command sys ["--profile" "cost" "--out-dir" out-dir
                                                                         "--routing" (str out-dir "/routing.json")
                                                                         "--standalone"])))
                   "leaves the worktree"))
    (is (.contains ^String (:error (run-capture #(preflight/command sys ["--profile" "cost" "--out-dir" out-dir
                                                                         "--routing" "routing.json"
                                                                         "--standalone"])))
                   "leaves the worktree"))
    (is (empty? @calls))))

(deftest standalone-preflight-keeps-artifact-revision-and-evidence-checks
  (let [[sys calls] (forbidden-adapters)
        fs (:fs sys)]
    ;; Missing dag-review.json fails in preflight standalone
    (seed-run! sys)
    (io/delete! fs (feature/review-path out-dir))
    (is (.contains ^String (:error (run-capture #(preflight/command sys ["--profile" "cost" "--out-dir" out-dir
                                                                         "--routing" "routing.json"
                                                                         "--standalone"])))
                   "required artifact missing: dag-review.json"))
    ;; Revision-integrity: malformed feature id fails
    (seed-run! sys)
    (write-json! sys (feature/feature-path out-dir)
                 {"id" "bad-id" "task" "t" "done_documentation" (str out-dir "/bad-id-done.md")})
    (is (.contains ^String (:error (run-capture #(preflight/command sys ["--profile" "cost" "--out-dir" out-dir
                                                                         "--routing" "routing.json"
                                                                         "--standalone"])))
                   "must match feat-"))
    ;; Execution evidence: exec.md present without done doc fails
    (seed-run! sys)
    (write-json! sys (feature/feature-path out-dir)
                 {"id" "feat-20261228-standalone-abc123" "task" "t"
                  "done_documentation" (str out-dir "/feat-20261228-standalone-abc123-done.md")})
    (io/mkdirs! fs "/worktree/src")
    (io/write-atomic! fs "/worktree/src/a.clj" "(ns a)")
    (io/mkdirs! fs (feature/node-dir out-dir "a"))
    (io/write-atomic! fs (feature/exec-result-path out-dir "a") "ran")
    (is (.contains ^String (:error (run-capture #(preflight/command sys ["--profile" "cost" "--out-dir" out-dir
                                                                         "--routing" "routing.json"
                                                                         "--standalone"])))
                   "no done-documentation"))
    (is (empty? @calls))))
