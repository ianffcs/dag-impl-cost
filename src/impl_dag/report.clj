(ns impl-dag.report
  "OBS-12: build the full report data map that the HTML template renders.

  `render-report` is the main entry point: it reads all documents from
  `out-dir` through an injected FileSystem adapter, prices stage metrics,
  computes node measurements and report figures, and returns the complete
  report map.

  `render-report` also accepts an optional `:captured-selection` map
  containing `:dag`, `:routing`, `:manifest` (and optionally `:authorization`)
  to skip re-reading the adaptive manifest.  When supplied, the captured
  DAG, routing, and manifest are used directly; the function never reads
  the adaptive manifest or re-derives the active revision.  Legacy calls
  (without `:captured-selection`) continue unchanged.

  Architecture decision: this function takes an `fs` adapter for file reads
  and returns a map — it does NOT write files.  Template injection and file
  writing are owned by `impl-dag.render`."
  (:require [clojure.data.json :as json]
            [clojure.java.io :as io]
            [clojure.string :as str]
            [impl-dag.cost :as cost]
            [impl-dag.document :as document]
            [impl-dag.feature :as feature]
            [impl-dag.iteration-cost :as iteration-cost]
            [impl-dag.judgment :as judgment]
            [impl-dag.revision-integrity :as revision-integrity]
            [impl-dag.revisions :as revisions]
            [impl-dag.write-paths :as write-paths]
            [observability.io :as obs-io]))

;; ---------------------------------------------------------------------------
;; Helpers
;; ---------------------------------------------------------------------------

(defn- read-json
  "Read a JSON file at `path` through `fs`, returning nil if the file
  does not exist."
  [fs path]
  (try
    (when (obs-io/exists? fs path)
      (let [content (obs-io/read-file fs path)]
        (when content
          (json/read-str content))))
    (catch Exception _
      nil)))

;; ---------------------------------------------------------------------------
;; Report figures — derived numbers for the HTML template
;; ---------------------------------------------------------------------------

(defn- known-prior-usd
  "Sum of known prior USD from a prior-costs item.

  Prefers actual_cost_usd; falls back to cost_usd when cost_status is
  actual or partial and cost_usd is a number."
  [item]
  (cond
    (cost/is-number (get item "actual_cost_usd")) (get item "actual_cost_usd")
    (and (#{"actual" "partial"} (get item "cost_status"))
         (cost/is-number (get item "cost_usd"))) (get item "cost_usd")
    :else 0))

(defn- with-iteration-count
  "Legacy prior items carry stage_count where newer ones carry
  iteration_count."
  [item]
  (let [count (or (get item "iteration_count") (get item "stage_count"))]
    (assoc item "iteration_count" count)))

(defn- node-deviations
  [report nodes decisions]
  (let [states (get-in report ["status" "nodes"] {})
        bets (get-in report ["ledger_entry" "model_bets"] [])
        measurements (get report "node_measurements" {})]
    (reduce
     (fn [result node]
       (let [node-id (get node "id")
             values (get measurements node-id)
             recorded (some #(= (get % "node_id") node-id) bets)
             finished (contains? #{"done" "failed"}
                                 (get-in states [node-id "state"]))]
         (if (or (nil? values) (not (or recorded finished)))
           (assoc result node-id {"status" "pending" "delta_usd" nil "percent" nil})
           (let [decision (get decisions node-id {})
                 estimated (judgment/estimated-usd decision)]
             (if (or (nil? (get values "cost_usd")) (not (cost/is-number estimated)))
               (assoc result node-id {"status" "unavailable" "delta_usd" nil "percent" nil})
               (let [delta (- (get values "cost_usd") (double estimated))]
                 (assoc result node-id
                        {"status" "ok"
                         "delta_usd" delta
                         "percent" (if (and estimated (not (zero? estimated)))
                                     (* (/ delta (double estimated)) 100.0)
                                     nil)})))))))
     {}
     nodes)))

(defn report-figures
  "Every derived number the HTML template displays, from the raw report
  payload: {:totals, :prior, :node_deviations}.  Missing optional documents
  count as empty."
  [report]
  (let [nodes (-> (get report "dag") (get "nodes") (or []))
        decisions (-> (get report "routing") (get "decisions") (or {}))
        totals (reduce
                (fn [acc node]
                  (let [decision (get decisions (get node "id") {})
                        times (get decision "time_estimates" {})
                        estimate (judgment/cost-estimate decision)]
                    (-> acc
                        (update "serial_cost_minutes" + (or (get times "cost") 0))
                        (update "serial_fast_minutes" + (or (get times "fast") 0))
                        (cond-> (nil? estimate)
                          (update "cost_pending" inc)
                          (and (some? estimate) (cost/is-number (get estimate "usd")))
                          (update "estimated_cost_usd" + (get estimate "usd"))
                          (and (some? estimate) (not (cost/is-number (get estimate "usd"))))
                          (update "cost_unavailable" inc)))))
                {"serial_cost_minutes" 0 "serial_fast_minutes" 0
                 "estimated_cost_usd" 0 "cost_pending" 0 "cost_unavailable" 0}
                nodes)
        prior-items (-> (get report "prior_costs") (get "items") (or []))
        known (cost/py-sum (map known-prior-usd prior-items))
        complete (and (seq prior-items)
                      (zero? (get totals "cost_pending"))
                      (zero? (get totals "cost_unavailable")))]
    {"totals" totals
     "prior" {"known_usd" known
              "combined_usd" (if complete
                               (+ (get totals "estimated_cost_usd") known)
                               nil)
              "items" (mapv with-iteration-count prior-items)}
     "node_deviations" (node-deviations report nodes decisions)}))

;; ---------------------------------------------------------------------------
;; Gate results collector (port of _collect_gate_results, impl_dag.py 148-200)
;; ---------------------------------------------------------------------------

(defn- gate-status
  "Check whether a gate result file exists and read its status.
  Port of _gate_status (impl_dag.py 202-210)."
  [fs out-dir name]
  (let [path (str (str/replace (str out-dir) #"/+$" "")
                  java.io.File/separator name "-result.json")]
    (if-not (obs-io/exists? fs path)
      {"status" "not_run"}
      (let [result (read-json fs path)]
        (if (nil? result)
          {"status" "not_run"}
          result)))))

(defn- collect-grilling-status
  "Collect cost-profile grilling gate status from the output directory.
  Port of _collect_grilling_status (impl_dag.py 212-232)."
  [fs out-dir]
  (let [questions-path (feature/grilling-questions-path out-dir)
        verdict-path (feature/grilling-verdict-path out-dir)]
    (if (and (not (obs-io/exists? fs questions-path))
             (not (obs-io/exists? fs verdict-path)))
      {"status" "not_run"}
      (let [status (atom {"status" "completed"})]
        (when (obs-io/exists? fs questions-path)
          (let [text (obs-io/read-file fs questions-path)]
            (when text
              (swap! status assoc "question_count"
                     (count (filter (fn [line]
                                      (let [trimmed (str/trim line)]
                                        (and (seq trimmed)
                                             (not (str/starts-with? trimmed "You are"))
                                             (not (str/starts-with? trimmed "Output"))
                                             (not (str/starts-with? trimmed "TASK:"))
                                             (not (str/starts-with? trimmed "NODES:")))))
                                    (str/split-lines text)))))))
        (when (obs-io/exists? fs verdict-path)
          (let [verdict (read-json fs verdict-path)]
            (when verdict
              (swap! status assoc
                     "judgment" (get verdict "judgment" "unknown")
                     "confidence" (get verdict "confidence")
                     "evidence" (get verdict "evidence" "")
                     "respondent_model" (get verdict "respondent_model" "unknown")))))
        @status))))

(defn- collect-gate-results
  "Collect gate results: preflight, policy gates, write-scope audits,
  verdict gating, and grilling status from the output directory.
  Also collects per-node verdict/done-doc/exec-result/writes status.
  Port of _collect_gate_results (impl_dag.py 148-200).

  `worktree` is where relative writes live; when nil it is the one preflight
  recorded for this run. \"writes_exist\" is nil when a write cannot be placed."
  [fs out-dir nodes worktree]
  (let [node-ids (mapv #(get % "id") nodes)
        worktree (or worktree (get (gate-status fs out-dir "preflight") "worktree"))
        gates {"preflight" (gate-status fs out-dir "preflight")
               "policy_gates" (gate-status fs out-dir "policy-gates")
               "write_scope_audit" (gate-status fs out-dir "write-scope")
               "verdict_gate" (gate-status fs out-dir "verdict-gate")
               "grilling" (collect-grilling-status fs out-dir)}]
    ;; Per-node write-scope and verdict status
    (loop [remaining node-ids
           per-node {}]
      (if (empty? remaining)
        (assoc gates "per_node" per-node)
        (let [node-id (first remaining)
              verdict-path (feature/node-verdict-path out-dir node-id)
              done-path (feature/done-doc-path out-dir node-id)
              exec-path (feature/exec-result-path out-dir node-id)
              node-writes (get (first (filter #(= (get % "id") node-id) nodes)) "writes" [])
              write-paths (try (mapv #(write-paths/resolve-write worktree node-id %) node-writes)
                               (catch clojure.lang.ExceptionInfo _ nil))
              writes-exist (when (seq write-paths)
                             (every? #(obs-io/exists? fs %) write-paths))]
          (recur (rest remaining)
                 (assoc per-node node-id
                        {"has_verdict" (obs-io/exists? fs verdict-path)
                         "has_done_doc" (obs-io/exists? fs done-path)
                         "has_exec_result" (obs-io/exists? fs exec-path)
                         "writes_exist" writes-exist})))))))

;; ---------------------------------------------------------------------------
;; Revision lineage collector (port of _collect_revision_lineage, impl_dag.py 234-260)
;; ---------------------------------------------------------------------------

(defn- collect-revision-lineage
  "Collect revision lineage artifacts: limits, criteria drift,
  coverage acceptance, and tuning provenance.
  Port of _collect_revision_lineage (impl_dag.py 234-260)."
  [fs out-dir]
  (let [revisions (atom {})]
    (doseq [[key path-fn] [["limits" revision-integrity/revision-limits-path]
                           ["criteria_drift" revision-integrity/criteria-drift-path]
                           ["coverage_acceptance" revision-integrity/coverage-acceptance-path]
                           ["tuning_provenance" revision-integrity/tuning-provenance-path]]]
      (let [data (read-json fs (path-fn out-dir))]
        (when data
          (swap! revisions assoc key data))))
    ;; Parent output lineage
    (let [parent-file (revision-integrity/parent-output-path out-dir)]
      (when (obs-io/exists? fs parent-file)
        (let [text (obs-io/read-file fs parent-file)]
          (when text
            (swap! revisions assoc "parent_output" (str/trim text))))))
    @revisions))

;; ---------------------------------------------------------------------------
;; Render report — builds the full report map
;; ---------------------------------------------------------------------------

(defn render-report
  "Build the full report data map that the HTML template reads.

  Reads all documents from `out-dir` through `fs`, prices stage metrics
  against `pricing-table`, computes node measurements and report figures.

  The DAG is loaded and validated through `document/load-dag`, matching the
  Python oracle's `load_dag(out_dir)` call: a missing or invalid `dag.json`
  raises a DagError instead of rendering a degenerate report.

  Optional keyword arg `:captured-selection` — a map with keys `:dag`,
  `:routing`, `:manifest` (and optionally `:authorization`) — skips the
  adaptive manifest read and uses the captured values directly.  The
  captured manifest is passed through to `feature/stage-metrics` so accepted
  attempts come from the captured revision.  Legacy calls without
  `:captured-selection` continue unchanged.

  Returns a map with keys: generated_at, profile, out_dir, feature, dag,
  planner, review, routing, status, verification, ledger_entry,
  prior_costs, metrics, node_measurements, totals, prior, node_deviations."
  [fs out-dir profile & {:keys [pricing-table env clock captured-selection worktree]}]
  (let [env (or env {})
        sys {:fs fs :env env :clock clock}
        pricing-table (or pricing-table (cost/pricing-table fs env))
        now (obs-io/now clock)
        out-dir-str (str out-dir)
        base (fn [p] (str (io/file out-dir-str p)))
        feature (read-json fs (base "feature.json"))
        ;; Resolve the adaptive manifest and active revision, or use a
        ;; captured selection when supplied.  A captured selection skips
        ;; the adaptive manifest read entirely: the caller's DAG, routing,
        ;; manifest and authorization are used verbatim.
        {:keys [dag routing manifest authorization]}
        (if captured-selection
          (let [cs captured-selection]
            {:dag (:dag cs)
             :routing (:routing cs)
             :manifest (:manifest cs)
             :authorization (:authorization cs)})
          (let [adaptive-path (feature/adaptive-manifest-path out-dir-str)
                adaptive-manifest (when (obs-io/exists? fs adaptive-path)
                                    (feature/read-json sys adaptive-path false))
                active-revision (revisions/checked-active adaptive-manifest)
                [dag _] (if active-revision
                          (document/validate-dag-document (get (first active-revision) "dag"))
                          (document/load-dag sys out-dir-str))
                authorization (when active-revision (get (first active-revision) "authorization"))
                routing (or (some-> active-revision second :raw)
                            (read-json fs (base "routing.json")))]
            {:dag dag
             :routing routing
             :manifest adaptive-manifest
             :authorization authorization}))
        planner (read-json fs (base "planner-decision.json"))
        review (read-json fs (base "dag-review.json"))
        status (read-json fs (base "status.json"))
        verification (read-json fs (base "verification-verdict.json"))
        ledger-entry (read-json fs (base "ledger-entry.json"))
        prior-costs (read-json fs (base "prior-costs.json"))
        metrics (mapv #(cost/priced-metric % pricing-table)
                      (feature/stage-metrics sys out-dir-str manifest))
        node-measurements (cost/node-measurements
                           metrics
                           (get ledger-entry "model_bets" []))
        dag-nodes (get dag "nodes" [])
        gate-results (collect-gate-results fs out-dir-str dag-nodes worktree)
        grilling-status (collect-grilling-status fs out-dir-str)
        revision-lineage (collect-revision-lineage fs out-dir-str)
        report {"generated_at" (cost/format-instant now)
                "profile" profile
                "out_dir" out-dir-str
                "feature" feature
                "dag" dag
                "planner" planner
                "review" review
                "authorization" authorization
                "routing" routing
                "status" status
                "verification" verification
                "ledger_entry" ledger-entry
                "prior_costs" prior-costs
                "metrics" metrics
                "node_measurements" node-measurements
                "gate_results" gate-results
                "grilling" grilling-status
                "revision_lineage" revision-lineage}
        actual (cost/actual-cost-summary metrics)
        figures (assoc (report-figures report) "actual" actual)
        figures (if (some? prior-costs)
                  (let [summary (iteration-cost/prior-cost-summary prior-costs)
                        prior-figures (merge (get figures "prior") summary)]
                    (assoc figures
                           "prior" prior-figures
                           "combined" (cost/combined-cost actual summary)))
                  figures)]
    (merge report figures)))
