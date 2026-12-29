(ns impl-dag.ledger-record-test
  "OBS-18 record/summary effects: locked JSONL, verified inputs and recovery."
  (:require [clojure.data.json :as json]
            [clojure.string :as str]
            [clojure.test :refer [deftest is]]
            [impl-dag.cost :as cost]
            [impl-dag.feature :as feature]
            [impl-dag.ledger :as ledger]
            [impl-dag.run :as legacy-run]
            [observability.fakes :as fakes]
            [observability.io :as io]))

(defn- fixture-system []
  (let [fake (fakes/fake-filesystem)
        fs (:filesystem fake)
        clock (:clock (fakes/fake-clock (java.time.Instant/parse "2026-11-18T12:00:00Z")))
        env {"IMPL_DAG_PRICING" "/out/pricing.json"}
        system {:fs fs :clock clock :env env}]
    (io/mkdirs! fs "/out")
    (io/mkdirs! fs "/out/node-a")
    (io/write-atomic! fs "/out/pricing.json"
                      (json/write-str {"m1" {"input_per_million" 1.0 "output_per_million" 2.0}
                                       "m2" {"input_per_million" 1.0 "output_per_million" 2.0}}))
    (feature/write-json system "/out/feature.json"
                        {"id" "feature-1" "task" "record ledger" "status" "done"
                         "profile" "cost" "started_at" "2026-11-18T11:00:00Z"
                         "completed_at" "2026-11-18T11:01:00Z"})
    (feature/write-json system "/out/status.json"
                        {"verification" {"state" "passed"}})
    (feature/write-json system "/out/routing.json"
                        {"profile" "cost" "dispatch_mode" "parallel"
                         "decisions" {"node-a" {"time_estimates" {"cost" 2}
                                                  "cost_estimate" {"usd" 0.5}}}})
    (feature/write-json system "/out/planner-decision.json" {"strategy" "vertical"})
    (feature/write-json system "/out/classification.json"
                        {"domain" "api" "size" "s" "risk" "low" "complexity" "low"
                         "feature_weight" 2
                         "model_bets" {"m1" {"outcome" "good" "weight" 2 "rationale" "fits"}
                                       "m2" {"outcome" "wrong" "weight" 1 "rationale" "slow"}}})
    (feature/write-json system "/out/node-a/exec.metrics.json"
                        {"stage" "exec" "model" "m1" "duration_seconds" 60
                         "input_tokens" 1000 "output_tokens" 500 "cached_tokens" 0})
    (feature/write-json system "/out/node-a/plan.metrics.json"
                        {"stage" "plan" "model" "m2" "duration_seconds" 30
                         "input_tokens" 500 "output_tokens" 100 "cached_tokens" 0})
    {:system system
     :fs fs
     :fake fake}))

(deftest record-feature-writes-locked-entry-and-all-model-bets
  (let [{:keys [system fs]} (fixture-system)
        entry (ledger/record-feature system "/out" "/out/classification.json" "/out/ledger.jsonl")
        entries (ledger/read-entries fs "/out/ledger.jsonl")
        saved-feature (feature/read-json system "/out/feature.json")]
    (is (= [entry] entries))
    (is (= 2 (count (get entry "model_bets"))))
    (is (= #{"m1" "m2"} (set (map #(get % "model") (get entry "model_bets")))))
    (is (= "measured" (get-in entry ["actual" "cost_status"])))
    (is (= "/out/ledger.jsonl" (get saved-feature "ledger")))
    (is (= (get entry "classification") (get saved-feature "classification")))
    (is (= (ledger/summarize entries) (ledger/ledger-summary fs "/out/ledger.jsonl")))))

(deftest record-feature-attributes-the-feature-verifier-bet
  (let [{:keys [system]} (fixture-system)
        _ (feature/write-json system "/out/verification.metrics.json"
                              {"stage" "verification" "model" "m2" "duration_seconds" 20
                               "input_tokens" 300 "output_tokens" 50})
        entry (ledger/record-feature system "/out" "/out/classification.json" "/out/ledger.jsonl")
        verify-bet (first (filter #(= "verification" (get % "stage")) (get entry "model_bets")))]
    (is (= "__verification__" (get verify-bet "node_id")))
    (is (= "m2" (get verify-bet "model")))))

(deftest record-feature-loads-pricing-table-once
  (let [{:keys [system]} (fixture-system)
        original cost/pricing-table
        calls (atom 0)]
    (with-redefs [cost/pricing-table (fn [fs env]
                                       (swap! calls inc)
                                       (original fs env))]
      (ledger/record-feature system "/out" "/out/classification.json" "/out/ledger.jsonl"))
    (is (= 1 @calls))))

(deftest record-feature-rejects-unverified-and-duplicate
  (let [{:keys [system fs]} (fixture-system)]
    (feature/write-json system "/out/status.json" {"verification" {"state" "failed"}})
    (is (= "only independently verified done features can enter the ledger"
           (try (ledger/record-feature system "/out" "/out/classification.json" "/out/ledger.jsonl")
                nil
                (catch clojure.lang.ExceptionInfo exc (ex-message exc)))))
    (feature/write-json system "/out/status.json" {"verification" {"state" "passed"}})
    (ledger/record-feature system "/out" "/out/classification.json" "/out/ledger.jsonl")
    (is (= "feature already recorded: feature-1"
           (try (ledger/record-feature system "/out" "/out/classification.json" "/out/ledger.jsonl")
                nil
                (catch clojure.lang.ExceptionInfo exc (ex-message exc)))))
    (is (str/blank? (io/read-file fs "/out/.ledger-writeback.json"))
        "a rejected duplicate must not leave recovery state")))

(deftest record-feature-recovers-interrupted-writeback
  (let [{:keys [system fs]} (fixture-system)
        entry (ledger/record-feature system "/out" "/out/classification.json" "/out/ledger.jsonl")
        before (feature/read-json system "/out/feature.json")]
    ;; Simulate interruption after the JSONL append but before feature writeback.
    (feature/write-json system "/out/feature.json" (dissoc before "actual" "classification" "ledger"))
    (io/write-atomic! fs "/out/.ledger-writeback.json"
                      (str (json/write-str {"entry" entry}) "\n"))
    ;; Recovery replays the durable entry without revalidating current inputs.
    (feature/write-json system "/out/classification.json" {"invalid" true})
    (feature/write-json system "/out/node-a/exec.metrics.json" {"stage" "bad"})
    (let [recovered (ledger/record-feature system "/out" "/out/classification.json" "/out/ledger.jsonl")]
      (is (= entry recovered))
      (is (= 1 (count (ledger/read-entries fs "/out/ledger.jsonl"))))
      (is (= "/out/ledger.jsonl" (get (feature/read-json system "/out/feature.json") "ledger"))))))

(deftest concurrent-append-records-a-feature-once
  (let [fs (:filesystem (fakes/fake-filesystem))
        entry {"feature_id" "concurrent"}
        results (doall (repeatedly 12
                                   #(future
                                      (try (ledger/append-if-absent fs "/ledger.jsonl" entry)
                                           :appended
                                           (catch clojure.lang.ExceptionInfo _ :duplicate)))))]
    (is (= 1 (count (filter #(= :appended @%) results))))
    (is (= 11 (count (filter #(= :duplicate @%) results))))
    (is (= [entry] (ledger/read-entries fs "/ledger.jsonl")))))

(deftest summary-command-prints-json-without-creating-a-missing-ledger
  (let [{:keys [system fs]} (fixture-system)
        output (with-out-str
                 (is (= 0 (ledger/command system ["summary" "--ledger" "/out/missing.jsonl"]))))]
    (is (= {"feature_count" 0 "models" {}} (json/read-str output)))
    (is (not (io/exists? fs "/out/missing.jsonl")))))

(deftest legacy-run-waits-for-ledger-output-lock
  (let [fs (:filesystem (fakes/fake-filesystem))
        out-dir "/obs18-legacy-lock-test"
        lock-path (str out-dir "/.ledger-record.lock")
        held (io/acquire-lock! fs lock-path)
        started (promise)
        worker (future
                 (deliver started true)
                 (try
                   (legacy-run/run {:fs fs :env {} :fetch (fn [] ["m"])
                                    :clock (:clock (fakes/fake-clock
                                                    (java.time.Instant/parse "2026-11-18T12:00:00Z")))}
                                   ["--profile" "cost" "--out-dir" out-dir
                                    "--routing" "routing.json" "--model" "m"
                                    "--strategy" "vertical" "--task" "task"])
                   :unexpected-success
                   (catch clojure.lang.ExceptionInfo _ :run-failed)))]
    @started
    (Thread/sleep 50)
    (is (not (realized? worker)) "legacy run should block while ledger holds the output lock")
    (io/release-lock! fs held)
    (is (= :run-failed (deref worker 1000 :timed-out)))))

(deftest ledger-record-waits-for-legacy-output-lock-across-ledger-overrides
  (let [{:keys [system fs]} (fixture-system)
        held (io/acquire-lock! fs "/out/.ledger-record.lock")
        worker (future
                 (ledger/record-feature system "/out" "/out/classification.json"
                                        "/out/override-ledger.jsonl"))]
    (Thread/sleep 50)
    (is (not (realized? worker)) "ledger record must use the output lock independent of --ledger")
    (io/release-lock! fs held)
    (is (= "feature-1" (get (deref worker 1000 {}) "feature_id")))
    (is (= 1 (count (ledger/read-entries fs "/out/override-ledger.jsonl"))))))

(deftest new-entries-state-the-precision-of-their-cost
  (let [{:keys [system fs]} (fixture-system)
        record (fn [ledger] (ledger/record-feature system "/out" "/out/classification.json" ledger))
        precision (fn [entry] [(get-in entry ["actual" "cost_status"])
                               (get-in entry ["actual" "cost_precision"])
                               (set (map #(get % "cost_precision") (get entry "model_bets")))])]
    (is (= ["measured" "exact" #{"exact"}] (precision (record "/out/exact.jsonl"))))
    (io/write-atomic! fs "/out/pricing.json"
                      (json/write-str {"m1" {"input_per_million" 1.0 "output_per_million" 2.0
                                             "cached_input_per_million" 0.1}
                                       "m2" {"input_per_million" 1.0 "output_per_million" 2.0}}))
    (feature/write-json system "/out/node-a/exec.metrics.json"
                        {"stage" "exec" "model" "m1" "duration_seconds" 60
                         "input_tokens" 1000 "output_tokens" 500 "cached_tokens" 900})
    (let [entry (record "/out/cached.jsonl")]
      (is (= ["measured" "exact" #{"exact"}] (precision entry)))
      ;; m1: 100 * 1.0 + 900 * 0.1 + 500 * 2.0; m2: 500 * 1.0 + 100 * 2.0
      (is (< (abs (- 0.00189 (get-in entry ["actual" "cost_usd"]))) 1e-12)))
    (feature/write-json system "/out/node-a/plan.metrics.json"
                        {"stage" "plan" "model" "m2" "duration_seconds" 30
                         "input_tokens" 500 "output_tokens" 100})
    (is (= ["upper_bound" "upper_bound" #{"exact" "upper_bound"}] (precision (record "/out/unknown.jsonl"))))))

(deftest estimates-learn-from-exact-costs-first
  (let [entry (fn [cost precision]
                (let [state #(cond-> % precision (assoc "cost_precision" precision))]
                  {"profile" "cost" "classification" {"domain" "api" "size" "s"}
                   "actual" (state {"duration_seconds" 60 "cost_usd" cost})
                   "model_bets" [(state {"model" "m" "outcome" "good" "weight" 1 "cost_usd" cost})]}))
        learned (fn [& entries]
                  (let [p (ledger/predict-from-entries entries {"domain" "api" "size" "s"} "cost"
                                                       (java.time.Instant/parse "2026-12-24T00:00:00Z"))
                        m (get-in p ["model_stats" "m"])]
                    [(get p "predicted_cost_usd") (get p "cost_precision")
                     (get m "median_cost_usd") (get m "cost_precision") (get m "bets")]))]
    (is (= [1.5 nil 1.5 nil 3] (learned (entry 4.5 nil) (entry 1.5 "exact") (entry 6.0 "upper_bound"))))
    (is (= [4.5 "upper_bound" 4.5 "upper_bound" 1] (learned (entry 4.5 nil)))
        "an entry written before cached pricing is an upper bound")))

;; ---------------------------------------------------------------------------
;; Side-effect evidence against the baseline fake (observability.fakes)
;; ---------------------------------------------------------------------------

(defn- log-paths [log op]
  (vec (keep #(when (= op (first %)) (second %)) log)))

(deftest append-if-absent-acquires-and-releases-exactly-its-ledger-lock
  (let [fake (fakes/fake-filesystem)
        fs (:filesystem fake)
        entry {"feature_id" "fx-1"}]
    (ledger/append-if-absent fs "/out/ledger.jsonl" entry)
    (let [log (fakes/effect-log fake)]
      (is (= ["/out/ledger.jsonl.lock"] (log-paths log :acquire))
          "exactly one acquire, on the canonical ledger lock path")
      (is (= ["/out/ledger.jsonl.lock"] (log-paths log :release))
          "the lock is released exactly once, after the append")
      (is (= ["/out/ledger.jsonl"] (log-paths log :append))
          "exactly one append, to the ledger itself")
      (is (empty? (:locks @(:state fake))) "no lock remains held")
      (is (every? #(str/starts-with? (str (second %)) "/out/") log)
          "no effect escapes the ledger's own paths (no ambient I/O)"))))

(deftest duplicate-append-leaves-no-trace-and-still-releases-its-lock
  (let [fake (fakes/fake-filesystem)
        fs (:filesystem fake)
        entry {"feature_id" "fx-dup"}]
    (ledger/append-if-absent fs "/out/ledger.jsonl" entry)
    (let [n (count (fakes/effect-log fake))]
      (is (thrown-with-msg? clojure.lang.ExceptionInfo #"feature already recorded: fx-dup"
                            (ledger/append-if-absent fs "/out/ledger.jsonl" entry)))
      (let [tail (drop n (fakes/effect-log fake))]
        (is (empty? (filter #(contains? #{:append :write} (first %)) tail))
            "a rejected duplicate performs no writes or appends")
        (is (= (set (log-paths (vec tail) :acquire))
               (set (log-paths (vec tail) :release)))
            "the failed attempt still releases every lock it acquired")
        (is (empty? (:locks @(:state fake))) "no lock remains held after the failure")
        (is (= [entry] (ledger/read-entries fs "/out/ledger.jsonl"))
            "the ledger content is unchanged by the rejected duplicate")))))
