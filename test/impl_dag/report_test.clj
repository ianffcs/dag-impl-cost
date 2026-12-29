(ns impl-dag.report-test
  "OBS-12: report and render tests.

  Tests cover:
  - render-html writes a static results document
  - template reads exactly the pinned top-level keys
  - template does no arithmetic on costs (matching Python test_template_does_no_arithmetic_on_costs)
  - render-report builds the expected keys with injected fs adapter"
  (:require [clojure.test :refer [deftest is testing]]
            [clojure.data.json :as json]
            [clojure.java.io :as io]
            [clojure.string :as str]
            [impl-dag.cost :as cost]
            [impl-dag.render :as render]
            [impl-dag.report :as report]
            [impl-dag.revisions :as revisions]
            [impl-dag.run-store :as run-store]
            [impl-dag.system :as system]
            [impl-dag.adaptive-fixtures :as adaptive-fixtures]
            [observability.fakes :as fakes]
            [observability.filesystem :as fs]))

;; ---------------------------------------------------------------------------
;; Helpers
;; ---------------------------------------------------------------------------

(defn- project-root
  []
  (or (System/getProperty "impl-dag.project-root")
      (System/getenv "IMPL_DAG_PROJECT_ROOT")
      "."))

(defn- read-template
  []
  (slurp (io/file (project-root) "dag-template.html")))

(defn- template-keys
  "Top-level DATA.<key> names the template reads."
  [template]
  (set (map second (re-seq #"DATA\??\.(\w+)" template))))

(def real-fs (fs/real-filesystem))

;; ---------------------------------------------------------------------------
;; Template key contract
;; ---------------------------------------------------------------------------

(deftest template-reads-exactly-the-pinned-top-level-keys
  (let [keys (template-keys (read-template))
        ;; The interactive template also reads the richer payload keys that
        ;; report/render-report already produces (stage metrics, feature-level
        ;; actuals, provenance, and live pass history).  The Python oracle's
        ;; template_pinned_keys fixture describes the Python-side template and
        ;; deliberately stays pinned to its original 12 keys.
        expected #{"dag" "routing" "status" "ledger_entry" "node_measurements"
                    "feature" "profile" "planner" "review"
                    "totals" "prior" "node_deviations" "live"
                    "metrics" "actual" "generated_at" "out_dir"
                    "graph_history"}]
    (is (= expected keys)
        (str "Template reads: " (pr-str keys) ", expected: " (pr-str expected)))))

(deftest template-does-no-arithmetic-on-costs
  (let [template (read-template)]
    (is (not (str/includes? template "reduce(")))
    (is (not (str/includes? template "knownPrior")))
    (is (not (str/includes? template "item.stage_count")))
    (is (not (str/includes? template "estimatedCost+")))))

;; ---------------------------------------------------------------------------
;; render-html injects the payload
;; ---------------------------------------------------------------------------

(deftest render-html-writes-layered-results-without-client-code
  (let [out-dir (str (System/getProperty "java.io.tmpdir") "/report-test-" (java.util.UUID/randomUUID))
        report {"dag" {"task" "Result <script>" "nodes" [{"id" "next" "deps" ["first"]}
                                                         {"id" "first" "deps" []}]}
                "status" {"nodes" {"first" {"state" "done"}
                                   "next" {"state" "failed" "error" "Bad <output>"}}}}
        result (render/render-html real-fs out-dir report)
        html (slurp result)]
    (try
      (is (str/ends-with? result "/dag/index.html"))
      (is (str/includes? html "Result &lt;script&gt;"))
      (is (str/includes? html "Bad &lt;output&gt;"))
      (is (str/includes? html "2 nodes · 1 edge · 1 done · 1 failed"))
      (is (< (str/index-of html "Layer 1") (str/index-of html "Layer 2")))
      (is (not (str/includes? html "<script")))
      (is (not (str/includes? html "Launch forward pass")))
      (finally
        (doseq [f (reverse (file-seq (io/file out-dir)))]
          (.delete f))))))

;; ---------------------------------------------------------------------------
;; render-report builds the expected keys
;; ---------------------------------------------------------------------------

(deftest render-graph-requires-and-injects-reviewed-live-state
  (let [out-dir (str (System/getProperty "java.io.tmpdir") "/graph-render-" (java.util.UUID/randomUUID))
        sys (system/make-system)
        store (run-store/run-store sys out-dir)
        dag {"task" "render graph" "nodes" [{"id" "a" "brief" "A" "deps" [] "writes" []}]}
        routing {"dispatch_mode" "serial" "verification_model" "verify"
                 "decisions" {"a" {"needs_plan" false "exec_model" "worker"
                                    "time_estimates" {"cost" 15 "fast" 5}
                                    "cost_estimate" {"status" "estimated" "usd" 1 "basis" "test"}}}}
        id (revisions/digest dag routing)
        revision {"id" id "digest" id "parent" nil "dag" dag "routing" routing
                  "review" {"decision" "accept" "digest" id}}
        _ (run-store/update! sys store #(assoc % "active_revision" id "revisions" [revision]))
        target (render/render-graph sys out-dir)
        html (slurp target)]
    (is (str/ends-with? target "/dag/live.html"))
    (is (str/includes? html "const DATA ="))
    (is (str/includes? html "\"live\":\"graph\""))))

(deftest render-report-builds-minimal-payload
  (testing "render-report builds a map with all required keys when only dag.json exists"
    (let [out-dir (str (System/getProperty "java.io.tmpdir") "/report-test-" (java.util.UUID/randomUUID))
          dag-file (io/file out-dir "dag.json")]
      (try
        (.mkdirs (io/file out-dir))
        (spit dag-file (json/write-str {"task" "t" "nodes" [{"id" "a" "brief" "A" "deps" [] "writes" ["x"]}]}))
        (let [result (report/render-report real-fs out-dir "cost" :pricing-table {} :clock (:clock (fakes/fake-clock (java.time.Instant/parse "2026-11-15T02:17:24Z"))))]
          (is (string? (get result "generated_at")))
          (is (= "cost" (get result "profile")))
          (is (nil? (get result "feature")))
          (is (map? (get result "dag")))
          (is (nil? (get result "planner")))
          (is (nil? (get result "review")))
          (is (nil? (get result "routing")))
          (is (nil? (get result "status")))
          (is (nil? (get result "verification")))
          (is (nil? (get result "ledger_entry")))
          (is (nil? (get result "prior_costs")))
          (is (= [] (get result "metrics")))
          (is (= {} (get result "node_measurements")))
          (is (map? (get result "totals")))
          (is (map? (get result "prior")))
          (is (map? (get result "node_deviations"))))
        (finally
          (doseq [f (reverse (file-seq (io/file out-dir)))]
            (when (.isFile f) (.delete f))
            (when (.isDirectory f) (.delete f))))))))

(deftest render-report-missing-dag-raises
  (testing "a missing dag.json raises a DagError, matching the Python oracle's load_dag"
    (let [out-dir (str (System/getProperty "java.io.tmpdir") "/report-test-" (java.util.UUID/randomUUID))]
      (try
        (.mkdirs (io/file out-dir))
        (is (thrown? clojure.lang.ExceptionInfo
                     (report/render-report real-fs out-dir "cost" :pricing-table {} :clock (:clock (fakes/fake-clock (java.time.Instant/parse "2026-11-15T02:17:24Z"))))))
        (finally
          (doseq [f (reverse (file-seq (io/file out-dir)))]
            (when (.isFile f) (.delete f))
            (when (.isDirectory f) (.delete f))))))))
(deftest render-report-matches-python-path-order-and-node-defaults
  (testing "metrics follow pathlib part-wise order (a/ before a.attempt1/) and dag nodes carry defaulted deps/writes"
    (let [out-dir (str (System/getProperty "java.io.tmpdir") "/report-test-" (java.util.UUID/randomUUID))
          metric (fn [dir tokens]
                   (.mkdirs (io/file out-dir dir))
                   (spit (io/file out-dir dir "exec.metrics.json")
                         (json/write-str {"stage" "exec" "model" "m" "duration_seconds" 1.0
                                          "input_tokens" tokens "output_tokens" 1})))]
      (try
        (.mkdirs (io/file out-dir))
        (spit (io/file out-dir "dag.json")
              (json/write-str {"task" "t" "nodes" [{"id" "a" "brief" "A"}]}))
        (metric "a.attempt1" 1)
        (metric "a" 2)
        (let [result (report/render-report real-fs out-dir "cost" :pricing-table {} :clock (:clock (fakes/fake-clock (java.time.Instant/parse "2026-11-15T02:17:24Z"))))]
          (is (= ["a" "a.attempt1"] (mapv #(get % "node_id") (get result "metrics"))))
          (is (= [2 1] (mapv #(get % "input_tokens") (get result "metrics"))))
          (is (= [{"id" "a" "brief" "A" "deps" [] "writes" []}]
                 (get-in result ["dag" "nodes"]))))
        (finally
          (doseq [f (reverse (file-seq (io/file out-dir)))]
            (.delete f)))))))

(deftest render-report-uses-pinned-active-adaptive-routing
  (adaptive-fixtures/with-temp-dir
   (fn [out-dir]
     (let [dag (adaptive-fixtures/dag-of (adaptive-fixtures/node "active" []))
           routing (adaptive-fixtures/routing-for "active")
           bundle (adaptive-fixtures/reviewed dag routing)
           manifest {"active_revision" (get bundle "id") "revisions" [bundle]
                     "attempts" {} "accepted" {} "verification" {}}
           stale-dag {"task" "stale" "nodes" [{"id" "stale" "brief" "stale"}]}
           stale-routing {"dispatch_mode" "serial" "decisions" {"stale" {}}}]
       (spit (io/file out-dir "dag.json") (json/write-str stale-dag))
       (spit (io/file out-dir "routing.json") (json/write-str stale-routing))
       (.mkdirs (io/file out-dir ".adaptive"))
       (spit (io/file out-dir ".adaptive" "manifest.json") (json/write-str manifest))
       (let [result (report/render-report real-fs out-dir "cost"
                                          :pricing-table {}
                                          :clock (:clock (fakes/fake-clock
                                                          (java.time.Instant/parse "2026-11-15T02:17:24Z"))))]
         (is (= ["active"] (mapv #(get % "id") (get-in result ["dag" "nodes"]))))
         (is (contains? (get-in result ["routing" "decisions"]) "active"))
         (is (not (contains? (get-in result ["routing" "decisions"]) "stale"))))))))

(deftest render-report-preserves-legacy-prior-and-adds-ledger-aligned-actual-combined
  (adaptive-fixtures/with-temp-dir
   (fn [out-dir]
     (let [node-dir (io/file out-dir "a")]
       (.mkdirs node-dir)
       (spit (io/file out-dir "dag.json")
             (json/write-str {"task" "t" "nodes" [{"id" "a" "brief" "A"}]}))
       (spit (io/file out-dir "routing.json")
             (json/write-str {"decisions" {"a" {"cost_estimate" {"usd" 0.05}}}}))
       (spit (io/file out-dir "prior-costs.json")
             (json/write-str {"items" [{"id" "prior" "cost_status" "actual" "cost_usd" 0.2}]}))
       (spit (io/file node-dir "exec.metrics.json")
             (json/write-str {"stage" "exec" "model" "m" "duration_seconds" 60
                              "input_tokens" 100000 "output_tokens" 0 "cached_tokens" 0}))
       (let [result (report/render-report real-fs out-dir "cost"
                                          :pricing-table {"m" {"input_per_million" 1
                                                              "output_per_million" 0}}
                                          :clock (:clock (fakes/fake-clock
                                                          (java.time.Instant/parse "2026-11-15T02:17:24Z"))))]
         (is (= 0.25 (get-in result ["prior" "combined_usd"])))
         (is (= "measured" (get-in result ["actual" "cost_status"])))
         (is (= 0.1 (get-in result ["actual" "cost_usd"])))
         (is (= {"stage_cost_usd" 0.1 "prior_cost_usd" 0.2
                 "cost_usd" 0.30000000000000004 "cost_status" "actual"}
                (get result "combined"))))))))


(deftest node-measurements-preserve-missing-duration-and-cost
  (is (= {"node-a" {"minutes" nil "cost_usd" nil}}
         (cost/node-measurements [{"node_id" "node-a" "stage" "exec"}] []))))

;; ---------------------------------------------------------------------------
;; report-figures — derived numbers for the HTML template
;; ---------------------------------------------------------------------------

(def ^:private report-fixture
  (delay (json/read-str (slurp "test/fixtures/python-contracts/report.json"))))

(defn- payload
  [{:keys [nodes decisions states bets measurements prior]}]
  (let [nodes (or nodes ["a" "b"])
        decisions (or decisions {})
        states (or states {})
        bets (or bets [])
        measurements (or measurements {})]
    {"dag" {"nodes" (mapv (fn [n] {"id" n}) nodes)}
     "routing" {"decisions" decisions}
     "status" {"nodes" states}
     "ledger_entry" {"model_bets" bets}
     "node_measurements" measurements
     "prior_costs" (if (some? prior) {"items" prior} nil)}))

(defn- decision
  "Build a routing decision matching Python's test_report.decision()."
  ([cost-est fast-est usd]
   (let [d {"time_estimates" {}}]
     (cond-> d
       (some? cost-est) (assoc-in ["time_estimates" "cost"] cost-est)
       (some? fast-est) (assoc-in ["time_estimates" "fast"] fast-est)
       (not= usd :absent) (assoc "cost_estimate" {"usd" usd}))))
  ([cost-est fast-est]
   (decision cost-est fast-est :absent)))

(deftest report-totals-sum-time-estimates
  (let [figures (report/report-figures
                 (payload {:decisions {"a" (decision 5 2 0.5)
                                       "b" (decision 7 nil 0.25)}}))
        expected (get @report-fixture "totals_sum_time_estimates")]
    (is (= (get expected "totals") (get figures "totals")))))

(deftest report-totals-pending-unavailable
  (let [figures (report/report-figures
                 (payload {:nodes ["a" "b" "c"]
                           :decisions {"a" (decision 1 1 0.5)
                                       "b" (decision 1 1 nil)}}))
        totals (get figures "totals")]
    (is (= 1 (get totals "cost_pending")))       ; c has no decision
    (is (= 1 (get totals "cost_unavailable")))   ; b has cost_estimate.usd null
    (is (< (Math/abs (- 0.5 (get totals "estimated_cost_usd"))) 0.001))))

(deftest report-totals-empty-dag
  (let [figures (report/report-figures {"dag" {"nodes" []}})
        expected (get @report-fixture "totals_empty_dag")]
    (is (= (get expected "totals") (get figures "totals")))
    (is (= (get expected "prior") (get figures "prior")))
    (is (= (get expected "node_deviations") (get figures "node_deviations")))))

(deftest report-prior-prefers-actual
  (let [prior [{"label" "k1" "cost_status" "mixed" "actual_cost_usd" 0.1 "cost_usd" 9}
               {"label" "k2" "cost_status" "actual" "cost_usd" 0.2}
               {"label" "k3" "cost_status" "partial" "cost_usd" 0.3}
               {"label" "k4" "cost_status" "estimated" "cost_usd" 0.4}
               {"label" "k5" "cost_status" "actual" "cost_usd" nil}]
        figures (report/report-figures
                 (payload {:decisions {"a" (decision 1 1 1.0)
                                       "b" (decision 1 1 2.0)}
                           :prior prior}))
        expected (get @report-fixture "prior_prefers_actual")]
    (is (< (Math/abs (- (get expected "known_usd") (get-in figures ["prior" "known_usd"]))) 0.001))
    (is (< (Math/abs (- (get expected "combined_usd") (get-in figures ["prior" "combined_usd"]))) 0.001))))

(deftest report-prior-combined-none
  (let [prior [{"label" "k" "cost_status" "actual" "cost_usd" 0.2}]
        figures (report/report-figures
                 (payload {:decisions {"a" (decision 1 1 1.0)}
                           :prior prior}))
        expected (get @report-fixture "prior_combined_none")]
    (is (= (get expected "combined_usd") (get-in figures ["prior" "combined_usd"])))
    (is (= (get expected "known_usd") (get-in figures ["prior" "known_usd"])))))

(deftest report-prior-legacy-stage-count
  (let [prior [{"label" "old" "cost_status" "actual" "cost_usd" 0.1 "stage_count" 3}
               {"label" "new" "cost_status" "actual" "cost_usd" 0.1 "iteration_count" 2 "stage_count" 9}
               {"label" "none" "cost_status" "estimated" "cost_usd" nil}]
        figures (report/report-figures (payload {:prior prior}))
        expected (get @report-fixture "prior_legacy_stage_count")]
    (is (= (get expected "items") (get-in figures ["prior" "items"])))))

(deftest report-prior-missing-costs-file
  (let [figures (report/report-figures (payload {:prior nil}))
        expected (get @report-fixture "prior_missing_costs_file")]
    (is (= (get expected "items") (get-in figures ["prior" "items"])))
    (is (= (get expected "known_usd") (get-in figures ["prior" "known_usd"])))))

(defn- deviation-payload
  "Build a report payload for a single-node deviation test, matching
  Python's test_report.deviation() helper."
  [measurement usd state bets]
  (payload {:nodes ["a"]
            :decisions (if (= usd "nodecision") {}
                         {"a" (decision 1 1 usd)})
            :states {"a" {"state" state}}
            :bets (or bets [])
            :measurements (if measurement {"a" measurement} {})}))

(deftest report-deviation-pending-no-measurement
  (let [figures (report/report-figures (deviation-payload nil 0.5 "done" []))
        expected (get @report-fixture "deviation_pending_no_measurement")]
    (is (= (get expected "status") (get-in figures ["node_deviations" "a" "status"])))))

(deftest report-deviation-pending-running
  (let [figures (report/report-figures (deviation-payload {"minutes" 1 "cost_usd" 0.5} 0.5 "running" []))
        expected (get @report-fixture "deviation_pending_running")]
    (is (= (get expected "status") (get-in figures ["node_deviations" "a" "status"])))))

(deftest report-deviation-unavailable-no-cost
  (let [figures (report/report-figures (deviation-payload {"minutes" 1 "cost_usd" nil} 0.5 "done" []))
        expected (get @report-fixture "deviation_unavailable_no_cost")]
    (is (= (get expected "status") (get-in figures ["node_deviations" "a" "status"])))))

(deftest report-deviation-unavailable-no-estimate
  (let [figures (report/report-figures (deviation-payload {"minutes" 1 "cost_usd" 0.5} nil "done" []))
        expected (get @report-fixture "deviation_unavailable_no_estimate")]
    (is (= (get expected "status") (get-in figures ["node_deviations" "a" "status"])))))

(deftest report-deviation-unavailable-no-decision
  (let [figures (report/report-figures (deviation-payload {"minutes" 1 "cost_usd" 0.5} "nodecision" "done" []))
        expected (get @report-fixture "deviation_unavailable_no_decision")]
    (is (= (get expected "status") (get-in figures ["node_deviations" "a" "status"])))))

(deftest report-deviation-delta-percent-positive
  (let [figures (report/report-figures (deviation-payload {"minutes" 1 "cost_usd" 0.75} 0.5 "done" []))
        expected (get @report-fixture "deviation_delta_percent_positive")]
    (is (= (get expected "status") (get-in figures ["node_deviations" "a" "status"])))
    (is (= (get expected "delta_usd") (get-in figures ["node_deviations" "a" "delta_usd"])))
    (is (= (get expected "percent") (get-in figures ["node_deviations" "a" "percent"])))))

(deftest report-deviation-delta-percent-negative
  (let [figures (report/report-figures (deviation-payload {"minutes" 1 "cost_usd" 0.25} 0.5 "failed" []))
        expected (get @report-fixture "deviation_delta_percent_negative")]
    (is (= (get expected "status") (get-in figures ["node_deviations" "a" "status"])))
    (is (= (get expected "delta_usd") (get-in figures ["node_deviations" "a" "delta_usd"])))
    (is (= (get expected "percent") (get-in figures ["node_deviations" "a" "percent"])))))

(deftest report-deviation-zero-estimate
  (let [figures (report/report-figures (deviation-payload {"minutes" 1 "cost_usd" 0.1} 0 "done" []))
        expected (get @report-fixture "deviation_zero_estimate")]
    (is (= (get expected "status") (get-in figures ["node_deviations" "a" "status"])))
    (is (= (get expected "percent") (get-in figures ["node_deviations" "a" "percent"])))))

(deftest report-deviation-measured-by-bet
  (let [figures (report/report-figures (deviation-payload {"minutes" 1 "cost_usd" 0.5} 0.5 "running" [{"node_id" "a"}]))
        expected (get @report-fixture "deviation_measured_by_bet")]
    (is (= (get expected "status") (get-in figures ["node_deviations" "a" "status"])))
    (is (= (get expected "delta_usd") (get-in figures ["node_deviations" "a" "delta_usd"])))))

;; ---------------------------------------------------------------------------
;; Captured selection — pinned DAG/routing/manifest bypasses re-read
;; ---------------------------------------------------------------------------

(deftest render-report-captured-selection-uses-pinned-revision
  (testing "captured selection uses the supplied DAG/routing/manifest even when
  the filesystem would return a different revision"
    (adaptive-fixtures/with-temp-dir
     (fn [out-dir]
       (let [;; Captured revision (the one we want the report to use)
             captured-dag (adaptive-fixtures/dag-of (adaptive-fixtures/node "captured" []))
             captured-routing (adaptive-fixtures/routing-for "captured")
             captured-bundle (adaptive-fixtures/reviewed captured-dag captured-routing)
             captured-manifest {"active_revision" (get captured-bundle "id")
                                "revisions" [captured-bundle]
                                "attempts" {} "accepted" {} "verification" {}}
             ;; Stale manifest on disk (different revision — the report must NOT use it)
             stale-dag {"task" "stale" "nodes" [{"id" "stale" "brief" "stale"}]}
             stale-routing {"dispatch_mode" "serial"
                             "verification_model" "verifier"
                             "decisions" {"stale" {"needs_plan" false
                                                    "exec_model" "exec"
                                                    "time_estimates" {"cost" 15 "fast" 5}
                                                    "cost_estimate" {"status" "estimated" "usd" 0.1 "basis" "test"}}}}
             stale-bundle (adaptive-fixtures/reviewed stale-dag stale-routing)
             stale-manifest {"active_revision" (get stale-bundle "id")
                             "revisions" [stale-bundle]
                             "attempts" {} "accepted" {} "verification" {}}]
         ;; Write the stale manifest to disk
         (.mkdirs (io/file out-dir ".adaptive"))
         (spit (io/file out-dir ".adaptive" "manifest.json") (json/write-str stale-manifest))
         ;; Write a dag.json that would also be stale
         (spit (io/file out-dir "dag.json") (json/write-str stale-dag))
         ;; Call render-report with captured-selection pointing to the captured revision
         (let [result (report/render-report real-fs out-dir "cost"
                                            :pricing-table {}
                                            :clock (:clock (fakes/fake-clock
                                                            (java.time.Instant/parse "2026-11-15T02:17:24Z")))
                                            :captured-selection {:dag captured-dag
                                                                 :routing captured-routing
                                                                 :manifest captured-manifest})]
           ;; The report must use the captured DAG, not the stale one on disk
           (is (= ["captured"] (mapv #(get % "id") (get-in result ["dag" "nodes"])))
               "captured DAG nodes are used, not stale filesystem nodes")
           (is (contains? (get-in result ["routing" "decisions"]) "captured")
               "captured routing decisions are used")
           (is (not (contains? (get-in result ["routing" "decisions"]) "stale"))
               "stale routing decisions are absent")
           ;; Authorization must be absent (captured bundle has no authorization)
           (is (nil? (get result "authorization")))))))))

(deftest render-report-captured-selection-with-authorization
  (testing "captured selection carries authorization through to the report"
    (adaptive-fixtures/with-temp-dir
     (fn [out-dir]
       (let [dag (adaptive-fixtures/dag-of (adaptive-fixtures/node "auth-node" []))
             routing (adaptive-fixtures/routing-for "auth-node")
             bundle (adaptive-fixtures/reviewed dag routing)
             manifest {"active_revision" (get bundle "id")
                       "revisions" [bundle]
                       "attempts" {} "accepted" {} "verification" {}}
             authorization {"kind" "yolo" "digest" (get bundle "id")}]
         (.mkdirs (io/file out-dir ".adaptive"))
         (spit (io/file out-dir ".adaptive" "manifest.json")
               (json/write-str {"active_revision" "stale" "revisions" []}))
         (let [result (report/render-report real-fs out-dir "cost"
                                            :pricing-table {}
                                            :clock (:clock (fakes/fake-clock
                                                            (java.time.Instant/parse "2026-11-15T02:17:24Z")))
                                            :captured-selection {:dag dag
                                                                 :routing routing
                                                                 :manifest manifest
                                                                 :authorization authorization})]
           (is (= authorization (get result "authorization"))
               "captured authorization is present in the report")))))))

(deftest render-report-captured-selection-passes-manifest-to-stage-metrics
  (testing "captured manifest is passed to stage-metrics so accepted attempts
  come from the captured revision, not a re-read"
    (adaptive-fixtures/with-temp-dir
     (fn [out-dir]
       (let [dag (adaptive-fixtures/dag-of (adaptive-fixtures/node "m" []))
             routing (adaptive-fixtures/routing-for "m")
             bundle (adaptive-fixtures/reviewed dag routing)
             revision-id (get bundle "id")
             ;; Captured manifest with an accepted attempt
             attempt-id "attempt-1"
             captured-manifest {"active_revision" revision-id
                                "revisions" [bundle]
                                "attempts" {attempt-id {"state" "done"
                                                        "node_id" "m"
                                                        "stage" "exec"
                                                        "model" "m1"
                                                        "revision_id" revision-id
                                                        "metrics" {"input_tokens" 500
                                                                   "output_tokens" 100
                                                                   "duration_seconds" 30.0}}}
                                "accepted" {attempt-id revision-id}
                                "verification" {}}
             ;; Stale manifest on disk with different attempt data
             stale-manifest {"active_revision" "stale-id"
                             "revisions" []
                             "attempts" {"stale-attempt" {"state" "done"
                                                          "node_id" "m"
                                                          "stage" "exec"
                                                          "model" "m0"
                                                          "revision_id" "stale-id"
                                                          "metrics" {"input_tokens" 999
                                                                     "output_tokens" 999
                                                                     "duration_seconds" 999.0}}}
                             "accepted" {} "verification" {}}]
         ;; Write stale manifest to disk
         (.mkdirs (io/file out-dir ".adaptive"))
         (spit (io/file out-dir ".adaptive" "manifest.json") (json/write-str stale-manifest))
         ;; Write minimal dag.json so the non-adaptive path works
         (spit (io/file out-dir "dag.json")
               (json/write-str {"task" "t" "nodes" [{"id" "m" "brief" "M"}]}))
         (let [result (report/render-report real-fs out-dir "cost"
                                            :pricing-table {"m1" {"input_per_million" 1
                                                                  "output_per_million" 1}}
                                            :clock (:clock (fakes/fake-clock
                                                            (java.time.Instant/parse "2026-11-15T02:17:24Z")))
                                            :captured-selection {:dag dag
                                                                 :routing routing
                                                                 :manifest captured-manifest})
               metrics (get result "metrics")]
           ;; Must have exactly one metric (the captured attempt)
           (is (= 1 (count metrics)))
           (is (= 500 (get (first metrics) "input_tokens"))
               "captured attempt input_tokens, not stale")
           (is (= "m1" (get (first metrics) "model"))
               "captured attempt model, not stale")
           ;; Cost must reflect captured metrics
           (is (= (/ (+ (* 500 1) (* 100 1)) 1000000.0)
                  (get (first metrics) "cost_usd"))
               "cost_usd derived from captured metrics")))))))

(deftest render-report-legacy-call-still-works
  (testing "legacy render-report calls (no :captured-selection) continue to work unchanged"
    (let [out-dir (str (System/getProperty "java.io.tmpdir") "/report-test-" (java.util.UUID/randomUUID))
          dag-file (io/file out-dir "dag.json")]
      (try
        (.mkdirs (io/file out-dir))
        (spit dag-file (json/write-str {"task" "t" "nodes" [{"id" "a" "brief" "A" "deps" [] "writes" ["x"]}]}))
        (let [result (report/render-report real-fs out-dir "cost" :pricing-table {} :clock (:clock (fakes/fake-clock (java.time.Instant/parse "2026-11-15T02:17:24Z"))))]
          (is (string? (get result "generated_at")))
          (is (= "cost" (get result "profile")))
          (is (nil? (get result "feature")))
          (is (map? (get result "dag")))
          (is (nil? (get result "planner")))
          (is (nil? (get result "review")))
          (is (nil? (get result "routing")))
          (is (nil? (get result "status")))
          (is (nil? (get result "verification")))
          (is (nil? (get result "ledger_entry")))
          (is (nil? (get result "prior_costs")))
          (is (= [] (get result "metrics")))
          (is (= {} (get result "node_measurements")))
          (is (map? (get result "totals")))
          (is (map? (get result "prior")))
          (is (map? (get result "node_deviations"))))
        (finally
          (doseq [f (reverse (file-seq (io/file out-dir)))]
            (when (.isFile f) (.delete f))
            (when (.isDirectory f) (.delete f))))))))

(deftest render-report-captured-selection-is-read-only
  (testing "captured selection does not write or initialize anything"
    (adaptive-fixtures/with-temp-dir
     (fn [out-dir]
       (let [dag (adaptive-fixtures/dag-of (adaptive-fixtures/node "ro" []))
             routing (adaptive-fixtures/routing-for "ro")
             bundle (adaptive-fixtures/reviewed dag routing)
             manifest {"active_revision" (get bundle "id")
                       "revisions" [bundle]
                       "attempts" {} "accepted" {} "verification" {}}]
         ;; Do NOT create .adaptive directory — captured selection should not need it
         (spit (io/file out-dir "dag.json")
               (json/write-str {"task" "t" "nodes" [{"id" "ro" "brief" "R"}]}))
         (let [result (report/render-report real-fs out-dir "cost"
                                            :pricing-table {}
                                            :clock (:clock (fakes/fake-clock
                                                            (java.time.Instant/parse "2026-11-15T02:17:24Z")))
                                            :captured-selection {:dag dag
                                                                 :routing routing
                                                                 :manifest manifest})]
           ;; The report must use captured values
           (is (= ["ro"] (mapv #(get % "id") (get-in result ["dag" "nodes"]))))
           ;; No .adaptive directory was created by the call
           (is (not (.exists (io/file out-dir ".adaptive")))
               "captured selection must not create .adaptive directory")))))))

;; ---------------------------------------------------------------------------
;; gate_results — not_run defaults
;; ---------------------------------------------------------------------------

(deftest gate-results-returns-not-run-defaults-when-no-gate-files-exist
  (testing "gate_results returns not_run for all gates when no result files exist"
    (let [out-dir (str (System/getProperty "java.io.tmpdir") "/report-test-" (java.util.UUID/randomUUID))]
      (try
        (.mkdirs (io/file out-dir))
        (spit (io/file out-dir "dag.json")
              (json/write-str {"task" "t" "nodes" [{"id" "a" "brief" "A" "deps" [] "writes" []}]}))
        (let [result (report/render-report real-fs out-dir "cost"
                                            :pricing-table {}
                                            :clock (:clock (fakes/fake-clock
                                                            (java.time.Instant/parse "2026-11-15T02:17:24Z"))))
              gates (get result "gate_results")]
          (is (map? gates) "gate_results is a map")
          (is (= {"status" "not_run"} (get gates "preflight")))
          (is (= {"status" "not_run"} (get gates "policy_gates")))
          (is (= {"status" "not_run"} (get gates "write_scope_audit")))
          (is (= {"status" "not_run"} (get gates "verdict_gate")))
          (is (= {"status" "not_run"} (get gates "grilling"))))
        (finally
          (doseq [f (reverse (file-seq (io/file out-dir)))]
            (when (.isFile f) (.delete f))
            (when (.isDirectory f) (.delete f))))))))

(deftest gate-results-reads-existing-gate-files
  (testing "gate_results reads status from existing gate result files"
    (let [out-dir (str (System/getProperty "java.io.tmpdir") "/report-test-" (java.util.UUID/randomUUID))]
      (try
        (.mkdirs (io/file out-dir))
        (spit (io/file out-dir "dag.json")
              (json/write-str {"task" "t" "nodes" [{"id" "a" "brief" "A" "deps" [] "writes" []}]}))
        (spit (io/file out-dir "preflight-result.json")
              (json/write-str {"status" "passed" "checks" 3}))
        (spit (io/file out-dir "policy-gates-result.json")
              (json/write-str {"status" "passed" "gates" 2}))
        (spit (io/file out-dir "write-scope-result.json")
              (json/write-str {"status" "passed" "nodes_audited" 1}))
        (spit (io/file out-dir "verdict-gate-result.json")
              (json/write-str {"status" "passed" "verdicts" 1}))
        (let [result (report/render-report real-fs out-dir "cost"
                                            :pricing-table {}
                                            :clock (:clock (fakes/fake-clock
                                                            (java.time.Instant/parse "2026-11-15T02:17:24Z"))))
              gates (get result "gate_results")]
          (is (= {"status" "passed" "checks" 3} (get gates "preflight")))
          (is (= {"status" "passed" "gates" 2} (get gates "policy_gates")))
          (is (= {"status" "passed" "nodes_audited" 1} (get gates "write_scope_audit")))
          (is (= {"status" "passed" "verdicts" 1} (get gates "verdict_gate"))))
        (finally
          (doseq [f (reverse (file-seq (io/file out-dir)))]
            (when (.isFile f) (.delete f))
            (when (.isDirectory f) (.delete f))))))))

;; ---------------------------------------------------------------------------
;; grilling — not_run and completed
;; ---------------------------------------------------------------------------

(deftest grilling-returns-not-run-when-no-grilling-files-exist
  (testing "grilling returns not_run when no grilling artifacts exist"
    (let [out-dir (str (System/getProperty "java.io.tmpdir") "/report-test-" (java.util.UUID/randomUUID))]
      (try
        (.mkdirs (io/file out-dir))
        (spit (io/file out-dir "dag.json")
              (json/write-str {"task" "t" "nodes" [{"id" "a" "brief" "A" "deps" [] "writes" []}]}))
        (let [result (report/render-report real-fs out-dir "cost"
                                            :pricing-table {}
                                            :clock (:clock (fakes/fake-clock
                                                            (java.time.Instant/parse "2026-11-15T02:17:24Z"))))]
          (is (= {"status" "not_run"} (get result "grilling"))))
        (finally
          (doseq [f (reverse (file-seq (io/file out-dir)))]
            (when (.isFile f) (.delete f))
            (when (.isDirectory f) (.delete f))))))))

(deftest grilling-reads-completed-verdict
  (testing "grilling returns completed status with verdict details when verdict file exists"
    (let [out-dir (str (System/getProperty "java.io.tmpdir") "/report-test-" (java.util.UUID/randomUUID))]
      (try
        (.mkdirs (io/file out-dir))
        (spit (io/file out-dir "dag.json")
              (json/write-str {"task" "t" "nodes" [{"id" "a" "brief" "A" "deps" [] "writes" []}]}))
        (spit (io/file out-dir "grilling-questions.md")
              "Question 1: Is the DAG sound?\n\nQuestion 2: Are there missing deps?")
        (spit (io/file out-dir "grilling-verdict.json")
              (json/write-str {"judgment" "accepted" "confidence" 0.72
                               "evidence" "All questions answered"
                               "respondent_model" "gpt-4o-mini"}))
        (let [result (report/render-report real-fs out-dir "cost"
                                            :pricing-table {}
                                            :clock (:clock (fakes/fake-clock
                                                            (java.time.Instant/parse "2026-11-15T02:17:24Z"))))
              grilling (get result "grilling")]
          (is (= "completed" (get grilling "status")))
          (is (= 2 (get grilling "question_count")))
          (is (= "accepted" (get grilling "judgment")))
          (is (= 0.72 (get grilling "confidence")))
          (is (= "All questions answered" (get grilling "evidence")))
          (is (= "gpt-4o-mini" (get grilling "respondent_model"))))
        (finally
          (doseq [f (reverse (file-seq (io/file out-dir)))]
            (when (.isFile f) (.delete f))
            (when (.isDirectory f) (.delete f))))))))

;; ---------------------------------------------------------------------------
;; revision_lineage — absent and populated
;; ---------------------------------------------------------------------------

(deftest revision-lineage-returns-empty-map-when-no-lineage-files-exist
  (testing "revision_lineage returns an empty map when no lineage files exist"
    (let [out-dir (str (System/getProperty "java.io.tmpdir") "/report-test-" (java.util.UUID/randomUUID))]
      (try
        (.mkdirs (io/file out-dir))
        (spit (io/file out-dir "dag.json")
              (json/write-str {"task" "t" "nodes" [{"id" "a" "brief" "A" "deps" [] "writes" []}]}))
        (let [result (report/render-report real-fs out-dir "cost"
                                            :pricing-table {}
                                            :clock (:clock (fakes/fake-clock
                                                            (java.time.Instant/parse "2026-11-15T02:17:24Z"))))]
          (is (= {} (get result "revision_lineage"))))
        (finally
          (doseq [f (reverse (file-seq (io/file out-dir)))]
            (when (.isFile f) (.delete f))
            (when (.isDirectory f) (.delete f))))))))

(deftest revision-lineage-reads-populated-lineage-files
  (testing "revision_lineage reads limits, criteria drift, coverage acceptance, tuning provenance, and parent output"
    (let [out-dir (str (System/getProperty "java.io.tmpdir") "/report-test-" (java.util.UUID/randomUUID))]
      (try
        (.mkdirs (io/file out-dir))
        (spit (io/file out-dir "dag.json")
              (json/write-str {"task" "t" "nodes" [{"id" "a" "brief" "A" "deps" [] "writes" []}]}))
        (spit (io/file out-dir "revision-limits.json")
              (json/write-str {"brief_only_revisions" ["r1"] "decomposition_revisions" []}))
        (spit (io/file out-dir "criteria-drift.json")
              (json/write-str {"criteria" {"c1" {"planned" "X" "actual" "Y" "drift_detected" true "resolution" "updated"}}}))
        (spit (io/file out-dir "coverage-acceptance.json")
              (json/write-str {"decisions" [{"parent_node" "a" "child_node" "b" "accepted" true "rationale" "ok"}]}))
        (spit (io/file out-dir "tuning-provenance.json")
              (json/write-str {"tuning_parameters" {"temp" 0.7} "user_approved" true "approved_at" "2026-12-11T00:00:00Z"}))
        (spit (io/file out-dir "parent-output-directory") "/path/to/parent\n")
        (let [result (report/render-report real-fs out-dir "cost"
                                            :pricing-table {}
                                            :clock (:clock (fakes/fake-clock
                                                            (java.time.Instant/parse "2026-11-15T02:17:24Z"))))
              lineage (get result "revision_lineage")]
          (is (map? (get lineage "limits")))
          (is (= ["r1"] (get-in lineage ["limits" "brief_only_revisions"])))
          (is (map? (get lineage "criteria_drift")))
          (is (map? (get lineage "coverage_acceptance")))
          (is (map? (get lineage "tuning_provenance")))
          (is (= "/path/to/parent" (get lineage "parent_output"))))
        (finally
          (doseq [f (reverse (file-seq (io/file out-dir)))]
            (when (.isFile f) (.delete f))
            (when (.isDirectory f) (.delete f))))))))

;; ---------------------------------------------------------------------------
;; per_node flags
;; ---------------------------------------------------------------------------

(deftest per-node-flags-reflect-file-existence
  (testing "per_node has_verdict/has_done_doc/has_exec_result/writes_exist reflect actual file state"
    (let [out-dir (str (System/getProperty "java.io.tmpdir") "/report-test-" (java.util.UUID/randomUUID))]
      (try
        (.mkdirs (io/file out-dir))
        (spit (io/file out-dir "dag.json")
              (json/write-str {"task" "t" "nodes" [{"id" "a" "brief" "A" "deps" [] "writes" ["out.txt"]}
                                                    {"id" "b" "brief" "B" "deps" ["a"] "writes" []}]}))
        ;; Create some but not all files for node "a"
        (.mkdirs (io/file out-dir "a"))
        (spit (io/file out-dir "a" "verdict.json") (json/write-str {"decision" "accept"}))
        (spit (io/file out-dir "a" "done.md") "# done")
        (spit (io/file out-dir "out.txt") "output")
        (let [result (report/render-report real-fs out-dir "cost" :worktree out-dir
                                            :pricing-table {}
                                            :clock (:clock (fakes/fake-clock
                                                            (java.time.Instant/parse "2026-11-15T02:17:24Z"))))
              per-node (get-in result ["gate_results" "per_node"])]
          ;; Node "a" has verdict, done-doc, no exec-result, writes exist
          (let [node-a (get per-node "a")]
            (is (true? (get node-a "has_verdict")))
            (is (true? (get node-a "has_done_doc")))
            (is (false? (get node-a "has_exec_result")))
            (is (true? (get node-a "writes_exist"))))
          ;; Node "b" has no files, empty writes list → writes_exist is nil
          (let [node-b (get per-node "b")]
            (is (false? (get node-b "has_verdict")))
            (is (false? (get node-b "has_done_doc")))
            (is (false? (get node-b "has_exec_result")))
            (is (nil? (get node-b "writes_exist")))))
        (finally
          (doseq [f (reverse (file-seq (io/file out-dir)))]
            (when (.isFile f) (.delete f))
            (when (.isDirectory f) (.delete f))))))))

;; ---------------------------------------------------------------------------
;; Gate results / grilling / lineage sections in the rendered report
;; ---------------------------------------------------------------------------

(defn- render-to-string [report]
  (let [out-dir (str (System/getProperty "java.io.tmpdir") "/report-test-" (java.util.UUID/randomUUID))]
    (try (slurp (render/render-html real-fs out-dir report))
         (finally (doseq [f (reverse (file-seq (io/file out-dir)))] (.delete f))))))

(deftest render-html-shows-gate-grilling-and-lineage-sections
  (let [html (render-to-string
              {"dag" {"task" "T" "nodes" [{"id" "a" "deps" []}]}
               "status" {"nodes" {"a" {"state" "done"}}}
               "gate_results" {"preflight" {"status" "failed" "error" "dirty <tree>"}
                               "policy-gates" {"status" "not_run"}}
               "grilling" {"status" "completed" "judgment" "sound" "confidence" 0.9}
               "revision_lineage" {"r1" {}}})]
    (is (str/includes? html "Gate results"))
    (is (str/includes? html "preflight"))
    (is (str/includes? html "dirty &lt;tree&gt;"))
    (is (not (str/includes? html "policy-gates")) "not_run gates are omitted")
    (is (str/includes? html "Cost-profile grilling"))
    (is (str/includes? html "sound"))
    (is (str/includes? html "Revision lineage"))))

(deftest render-html-omits-empty-gate-sections
  (let [html (render-to-string
              {"dag" {"task" "T" "nodes" [{"id" "a" "deps" []}]}
               "status" {"nodes" {}}
               "gate_results" {"preflight" {"status" "not_run"}}
               "grilling" {"status" "not_run"}
               "revision_lineage" {}})]
    (is (not (str/includes? html "Gate results")))
    (is (not (str/includes? html "Cost-profile grilling")))
    (is (not (str/includes? html "Revision lineage")))))
