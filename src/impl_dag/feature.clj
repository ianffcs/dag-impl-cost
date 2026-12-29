(ns impl-dag.feature
  "OBS-13: Port of `feature_run.py` path builders and JSON I/O.

  Path builders are pure functions of `out-dir` (a string path).
  Effectful operations take `system` first and bind the injected
  `observability.io/FileSystem` adapter from `(:fs system)` internally,
  so tests stay deterministic and in-memory.

  Architecture decision: every function here is a pure port of the
  corresponding Python function in feature_run.py.  No new logic, no
  new abstraction — the Python source is the oracle."
  (:require [clojure.data.json :as json]
            [clojure.string :as str]
            [impl-dag.contract-versions :as versions]
            [impl-dag.errors :as errors]
            [impl-dag.judgment :as judgment]
            [impl-dag.revisions :as revisions]
            [observability.events :as events]
            [observability.io :as io])
  (:import [java.lang.management ManagementFactory]))

;; ---------------------------------------------------------------------------
;; Helpers
;; ---------------------------------------------------------------------------

(defn- path-join
  "Join `dir` and `name` with the platform separator."
  [dir name]
  (-> dir
      str
      (str/replace #"/+$" "")
      (str java.io.File/separator name)))

;; ---------------------------------------------------------------------------
;; Path builders
;; ---------------------------------------------------------------------------

(defn feature-path
  "Return the path to `<out-dir>/feature.json`."
  [out-dir]
  (path-join out-dir "feature.json"))

(defn status-path
  "Return the path to `<out-dir>/status.json`."
  [out-dir]
  (path-join out-dir "status.json"))

(defn dag-path
  "Return the path to `<out-dir>/dag.json`."
  [out-dir]
  (path-join out-dir "dag.json"))

(defn planner-decision-path
  "Return the path to `<out-dir>/planner-decision.json`."
  [out-dir]
  (path-join out-dir "planner-decision.json"))

(defn execution-decision-path
  "Return the path to `<out-dir>/execution-decision.json`."
  [out-dir]
  (path-join out-dir "execution-decision.json"))

(defn dispatch-decision-path
  "Return the path to `<out-dir>/dispatch-decision.json`."
  [out-dir]
  (path-join out-dir "dispatch-decision.json"))

(defn verifier-decision-path
  "Return the path to `<out-dir>/verifier-decision.json`."
  [out-dir]
  (path-join out-dir "verifier-decision.json"))

(defn review-path
  "Return the path to `<out-dir>/dag-review.json`."
  [out-dir]
  (path-join out-dir "dag-review.json"))

(defn routing-path
  "Return the path to `<out-dir>/routing.json`."
  [out-dir]
  (path-join out-dir "routing.json"))

(defn grilling-questions-path
  "Return the path to `<out-dir>/grilling-questions.md`."
  [out-dir]
  (path-join out-dir "grilling-questions.md"))

(defn grilling-answers-path
  "Return the path to `<out-dir>/grilling-answers.md`."
  [out-dir]
  (path-join out-dir "grilling-answers.md"))

(defn grilling-verdict-path
  "Return the path to `<out-dir>/grilling-verdict.json`."
  [out-dir]
  (path-join out-dir "grilling-verdict.json"))

(defn verdict-path
  "Return the path to `<out-dir>/verification-verdict.json`."
  [out-dir]
  (path-join out-dir "verification-verdict.json"))

(defn ledger-entry-path
  "Return the path to `<out-dir>/ledger-entry.json`."
  [out-dir]
  (path-join out-dir "ledger-entry.json"))

(defn prior-costs-path
  "Return the path to `<out-dir>/prior-costs.json`."
  [out-dir]
  (path-join out-dir "prior-costs.json"))

(defn prediction-path
  "Return the path to `<out-dir>/prediction.json`."
  [out-dir]
  (path-join out-dir "prediction.json"))

(defn feature-done-path
  "Return the path to `<out-dir>/<feature-id>-done.md`."
  [out-dir feature-id]
  (path-join out-dir (str feature-id "-done.md")))

(defn adaptive-manifest-path
  "Return the path to `<out-dir>/.adaptive/manifest.json`."
  [out-dir]
  (path-join (path-join out-dir ".adaptive") "manifest.json"))

(defn node-dir
  "Return the path to `<out-dir>/<node-id>`."
  [out-dir node-id]
  (path-join out-dir node-id))

(defn exec-result-path
  "Return the path to `<out-dir>/<node-id>/exec.md`."
  [out-dir node-id]
  (path-join (node-dir out-dir node-id) "exec.md"))

(defn done-doc-path
  "Return the path to `<out-dir>/<node-id>/done.md`."
  [out-dir node-id]
  (path-join (node-dir out-dir node-id) "done.md"))

(defn node-verdict-path
  "Return the path to `<out-dir>/<node-id>/verdict.json`."
  [out-dir node-id]
  (path-join (node-dir out-dir node-id) "verdict.json"))

(defn report-dir
  "Return the path to `<out-dir>/dag`."
  [out-dir]
  (path-join out-dir "dag"))

(defn brief-path
  "Return the path to `<out-dir>/<node-id>/brief.md`."
  [out-dir node-id]
  (path-join (node-dir out-dir node-id) "brief.md"))

(defn plan-doc-path
  "Return the path to `<out-dir>/<node-id>/plan.md`."
  [out-dir node-id]
  (path-join (node-dir out-dir node-id) "plan.md"))

(defn plan-result-path
  "Return the path to `<out-dir>/<node-id>/plan-result.md`."
  [out-dir node-id]
  (path-join (node-dir out-dir node-id) "plan-result.md"))

(defn planning-done-path
  "Return the path to `<directory>/planning-done.md`."
  [directory]
  (path-join directory "planning-done.md"))

(defn verification-done-path
  "Return the path to `<out-dir>/verification-done.md`."
  [out-dir]
  (path-join out-dir "verification-done.md"))

(defn stage-json-path
  "Return the path to `<directory>/<stage>.json`."
  [directory stage]
  (path-join directory (str stage ".json")))

(defn stage-log-path
  "Return the path to `<directory>/<stage>.log`."
  [directory stage]
  (path-join directory (str stage ".log")))

;; ---------------------------------------------------------------------------
;; JSON I/O
;; ---------------------------------------------------------------------------

(defn read-json
  "Read a JSON file at `path` through the system's `:fs` adapter.

  When `required` is true (default), a missing file or invalid JSON throws a
  FeatureRunError naming the path.  When `required` is false, returns nil
  for a missing file and throws only on invalid JSON."
  ([system path] (read-json system path true))
  ([system path required]
   (let [fs (:fs system)]
     (if (and (not required) (not (io/exists? fs path)))
       nil
       (let [content (io/read-file fs path)]
         (if (nil? content)
           (if required
             (errors/throw-error (str "invalid or missing JSON " path ": file not found"))
             nil)
           (try
             (let [parsed (json/read-str content)
                   kind ({"dag.json" :dag "routing.json" :routing "dag-review.json" :review}
                         (last (str/split (str path) #"/")))]
               (if kind (versions/check! kind parsed) parsed))
             (catch Exception exc
               (when (errors/feature-run-error? exc) (throw exc))
               (let [label (if required "invalid or missing JSON" "invalid JSON in")]
                 (errors/throw-error (str label " " path ": " (ex-message exc))))))))))))

(defn write-json
  "Write `value` as indented JSON to `path` through the system's `:fs`
  adapter, atomically.

  Mirrors the Python `write_json(path, value)` which writes
  `json.dumps(value, indent=2) + \"\\n\"`."
  [system path value]
  (io/write-atomic! (:fs system) path (str (json/write-str value {:indent 2}) "\n")))

;; ---------------------------------------------------------------------------
;; Feature identity
;; ---------------------------------------------------------------------------

(defn new-feature-id
  "Generate a feature ID from `task` (a string), matching the Python oracle.

  Format: feat-YYYYMMDD-<slug>-<pid-hex>
  Where slug = first 5 lowercase alphanumeric tokens of task joined by dashes.
  The date is the current local date.
  The pid-hex suffix is the JVM process PID in hex."
  [task]
  (let [date (java.time.LocalDate/now)
        date-str (format "%04d%02d%02d" (.getYear date) (.getMonthValue date) (.getDayOfMonth date))
        tokens (take 5 (re-seq #"[a-z0-9]+" (str/lower-case task)))
        slug (if (seq tokens) (str/join "-" tokens) "feature")
        pid-hex (format "%x" (-> (ManagementFactory/getRuntimeMXBean) .getName
                                 (str/split #"@") first Long/parseLong))]
    (str "feat-" date-str "-" slug "-" pid-hex)))

(defn new-feature-id-with-clock
  "Generate a feature ID using an injected `clock` (io/Clock).

  Same format as `new-feature-id` but uses the clock's `now` for the date
  so tests stay deterministic.  The clock returns a java.time.Instant;
  the date is extracted in the system timezone."
  [clock task]
  (let [instant (io/now clock)
        local-date (.atZone instant (java.time.ZoneId/systemDefault))
        date-str (format "%04d%02d%02d" (.getYear local-date) (.getMonthValue local-date) (.getDayOfMonth local-date))
        tokens (take 5 (re-seq #"[a-z0-9]+" (str/lower-case task)))
        slug (if (seq tokens) (str/join "-" tokens) "feature")
        pid-hex (format "%x" (-> (ManagementFactory/getRuntimeMXBean) .getName
                                 (str/split #"@") first Long/parseLong))]
    (str "feat-" date-str "-" slug "-" pid-hex)))

;; ---------------------------------------------------------------------------
;; Feature loading and status
;; ---------------------------------------------------------------------------

(defn load-feature
  "Read and validate the feature record from `out-dir` through the system's `:fs` adapter.

  The feature must carry its `id` and `done_documentation` path.
  Returns the feature map on success.
  Throws a FeatureRunError when missing or incomplete.

  Mirrors Python `load_feature(out_dir)` (feature_run.py:180)."
  [system out-dir]
  (let [feature (read-json system (feature-path out-dir) false)]
    (if (and feature
             (not (nil? (get feature "id")))
             (not= "" (get feature "id"))
             (not (nil? (get feature "done_documentation")))
             (not= "" (get feature "done_documentation")))
      feature
      (errors/throw-error "missing feature identity; create the DAG with the plan command"))))

(defn set-status
  "Update the status of a feature record and rewrite feature.json atomically.

  Stamps `started_at` on 'running' and `completed_at` on 'done'.
  The feature map is mutated (in Clojure, a new map is written) and
  persisted through the system's `:fs` adapter.

  Mirrors Python `set_status(out_dir, feature, status)` (feature_run.py:188)."
  [system out-dir feature status]
  (let [now (events/format-instant (java.time.Instant/now))
        updated (cond-> (assoc feature "status" status)
                  (= status "running") (assoc "started_at" now)
                  (= status "done") (assoc "completed_at" now))]
    (write-json system (feature-path out-dir) updated)
    updated))

(defn set-status-with-clock
  "Like `set-status` but uses an injected `clock` (io/Clock) for the timestamp.

  The clock returns a java.time.Instant; the ISO string is derived from it
  (Python isoformat, `+00:00`) so tests stay deterministic."
  [system out-dir feature status clock]
  (let [now (events/format-instant (io/now clock))
        updated (cond-> (assoc feature "status" status)
                  (= status "running") (assoc "started_at" now)
                  (= status "done") (assoc "completed_at" now))]
    (write-json system (feature-path out-dir) updated)
    updated))

(defn status-document
  "Build the status document map from a feature's components.

  `routing` is a Routing map (from impl-dag.judgment) with accessors
  `dispatch-mode`, `dispatch-decision`, etc.
  `nodes` is a map of node-id -> node-state map.
  `verification` is a map (may be empty).

  Mirrors Python `status_document(feature_id, profile, routing, nodes, verification)`
  (feature_run.py:114)."
  [feature-id profile routing nodes verification]
  {"feature_id" feature-id
   "profile" profile
   "dispatch_mode" (judgment/dispatch-mode routing)
   "dispatch_decision" (judgment/dispatch-decision routing)
   "nodes" nodes
   "verification" verification})

;; ---------------------------------------------------------------------------
;; Adaptive projection
;; ---------------------------------------------------------------------------

(defn active-revision
  "Resolve the active revision from an adaptive `manifest` dict.

  Returns the matching revision map.
  Throws a FeatureRunError when the active revision is missing or
  unresolvable.

  Mirrors Python `_active_revision(manifest)` (feature_run.py:202).

  Delegates to `revisions/active-entry` for the raw lookup, wrapping
  the result in a FeatureRunError for existing callers and tests."
  [manifest]
  (or (revisions/active-entry manifest)
      (errors/throw-error "cannot project a run without an active reviewed revision")))

(defn- project
  "Write the full legacy document set from an adaptive `manifest` dict.

  Writes feature.json, dag.json, routing.json, dag-review.json,
  planner-decision.json (when absent), status.json, verdict.json, and
  (when `status` is \"done\") the done-documentation and verification-done.md.

  Returns the updated feature record.

  Mirrors Python `_project(out_dir, manifest, status, final)`
  (feature_run.py:210)."
  [system out-dir manifest status final clock]
  (let [revision (active-revision manifest)
        dag (versions/emit :dag (get revision "dag"))
        review (versions/emit :review (get revision "review"))
        authorization (get revision "authorization")
        node-ids (set (map #(get % "id") (get dag "nodes")))
        routing-doc (versions/emit :routing (get revision "routing"))
        _ (when (nil? routing-doc)
            (errors/throw-error "revision has no routing document"))
        routing (impl-dag.judgment/parse-routing routing-doc node-ids)
        now (events/format-instant (if clock (io/now clock) (java.time.Instant/now)))
        existing-feature (read-json system (feature-path out-dir) false)
        task (or (get existing-feature "task") (get dag "task") "Adaptive DAG run")
        feature-id (or (get existing-feature "id") (new-feature-id task))
        profile (or (get existing-feature "profile") (impl-dag.judgment/profile routing))
        done-path (or (get existing-feature "done_documentation")
                      (feature-done-path out-dir feature-id))
        ;; Python: feature.update({...}) keeps every other existing key.
        feature (atom (merge (dissoc existing-feature "authorization")
                             {"id" feature-id
                              "task" task
                              "profile" profile
                             "done_documentation" done-path}))]
    (when authorization (swap! feature assoc "authorization" authorization))
    ;; Apply status — mirror Python _project logic:
    ;;   if status is not None:
    ;;     feature["status"] = status
    ;;     if status == "running": feature["started_at"] = now
    ;;     if status == "done": feature["completed_at"] = now
    ;;     else: feature.pop("completed_at", None)
    ;;     feature.setdefault("started_at", now)
    ;;   else:
    ;;     feature.setdefault("status", "planned")
    (when (some? status)
      (swap! feature assoc "status" status)
      (when (= status "running")
        (swap! feature assoc "started_at" now))
      (if (= status "done")
        (swap! feature assoc "completed_at" now)
        (swap! feature dissoc "completed_at"))
      ;; setdefault started_at
      (swap! feature #(if (nil? (get % "started_at")) (assoc % "started_at" now) %)))
    (when (nil? status)
      (swap! feature #(if (nil? (get % "status")) (assoc % "status" "planned") %)))
    ;; Write documents
    (write-json system (feature-path out-dir) @feature)
    (write-json system (dag-path out-dir) dag)
    (write-json system (routing-path out-dir) routing-doc)
    (write-json system (review-path out-dir) review)
    (when-not (io/exists? (:fs system) (planner-decision-path out-dir))
      (write-json system (planner-decision-path out-dir)
                  {"source" "adaptive-reviewed-bundle"
                   "revision_id" (get revision "id")
                   "feature_id" feature-id
                   "profile" profile}))
    ;; Build status document
    (let [verification (merge {"model" (impl-dag.judgment/verification-model routing)}
                              (get manifest "verification" {}))
          accepted (get manifest "accepted" {})
          nodes (into {} (for [node (get dag "nodes")]
                           (let [node-id (get node "id")
                                 attempt-id (get accepted node-id)]
                             {node-id (cond-> {"state" (if attempt-id "done"
                                                          (if final "failed" "pending"))}
                                        attempt-id (assoc "attempt_id" attempt-id))})))
          status-doc (status-document feature-id profile routing nodes verification)]
      (write-json system (status-path out-dir) status-doc)
      ;; Write verdict
      (let [verdict-keys (select-keys verification #{"implemented" "evidence" "issues" "remarks"})]
        (when (seq verdict-keys)
          (write-json system (verdict-path out-dir) verdict-keys)))
      ;; Write done documentation
      (when (= status "done")
        (let [done-text (str "# Feature complete: " feature-id "\n\n"
                             "Task: " task "\n\n"
                             "Revision: `" (get revision "id") "`\n\n"
                             "Independent verification evidence: "
                             (get verification "evidence" "") "\n")]
          (io/mkdirs! (:fs system) (.getParent (java.io.File. done-path)))
          (io/write-atomic! (:fs system) done-path done-text)
          (io/write-atomic! (:fs system) (verification-done-path out-dir) done-text))))
    @feature))

(defn begin-adaptive
  "Project the active revision's legacy documents and mark the feature running.

  Returns the feature record (the caller records its id in the manifest).

  Mirrors Python `begin_adaptive(out_dir, manifest)` (feature_run.py:266)."
  ([system out-dir manifest]
   (begin-adaptive system out-dir manifest nil))
  ([system out-dir manifest clock]
   (project system out-dir manifest "running" false clock)))

(defn project-adaptive
  "Write the legacy document set (feature.json, dag, routing, review,
  planner-decision, status, verdict) from an adaptive manifest dict.

  `status`=nil refreshes the views and leaves the feature status alone
  (after a promotion).  A final status (\"done\", \"failed\", ...) also stamps
  the feature and, when \"done\", publishes the done documents.

  Returns the feature record.

  Mirrors Python `project_adaptive(out_dir, manifest, status=None)`
  (feature_run.py:272)."
  [system out-dir manifest & [status clock]]
  (project system out-dir manifest status (some? status) clock))

(defn walk-dir
  "Recursively walk `dir` through the system's `:fs` adapter, returning a lazy seq of file paths.

  Skips directories named \".adaptive\" and their descendants.
  Files are returned as absolute path strings.

  Mirrors the Python `os.walk(out_dir)` traversal in
  `feature_run.py:stage_metrics()`."
  [system dir]
  (let [fs (:fs system)]
    (letfn [(walk [dir]
              (when-let [listing (io/list-dir fs dir)]
                (let [subdirs (remove #(= % ".adaptive") (:dirs listing))]
                  (lazy-seq
                   (concat
                    (map #(path-join dir %) (:files listing))
                    (mapcat #(walk (path-join dir %)) subdirs))))))]
      (walk dir))))

(defn- compare-path-parts [a b]
  (loop [a (seq a) b (seq b)]
    (cond
      (and (nil? a) (nil? b)) 0
      (nil? a) -1
      (nil? b) 1
      :else (let [c (compare (first a) (first b))]
              (if (zero? c) (recur (next a) (next b)) c)))))

(defn stage-metrics
  "Collect legacy stage files plus durable attempt metrics, with node/stage
  attribution.

  Walks `out-dir` through the system's `:fs` adapter (skipping .adaptive), collects all
  `.metrics.json` files, attributes `node_id` from the parent directory name
  when the stage is \"plan\" or \"exec\". The \"planner\" stage is run-level
  (it precedes every node), so its node attribution is the feature id —
  the bet ledger schema requires a string node_id for every stage. Merges
  adaptive RunStore metrics when `.adaptive/manifest.json` exists.

  Returns a vector of metric maps.

  Mirrors Python `stage_metrics(out_dir)` (feature_run.py:154)."
  ([system out-dir]
   (stage-metrics system out-dir
                  (let [path (adaptive-manifest-path out-dir)]
                    (when (io/exists? (:fs system) path) (read-json system path false)))))
  ([system out-dir manifest]
  (let [legacy-paths (sort-by #(str/split % #"/") compare-path-parts
                              (filter #(.endsWith % ".metrics.json") (walk-dir system out-dir)))
        legacy-metrics (mapv (fn [path]
                               (let [metric (read-json system path false)
                                     parent-dir (some-> path
                                                        (str/replace #"/[^/]+$" "")
                                                        (str/replace #".*/" ""))]
                                 (if (and metric (contains? metric "stage"))
                                   (let [stage (get metric "stage")
                                         node-id (case stage
                                                   ("plan" "exec") parent-dir
                                                   "planner" (or (get metric "feature_id")
                                                                 (str out-dir))
                                                   nil)]
                                     (cond-> metric
                                       (nil? (get metric "node_id")) (assoc "node_id" node-id)))
                                   metric)))
                             legacy-paths)
        adaptive-metrics (for [[id attempt] (sort-by key (get manifest "attempts" {}))
                               :let [m (or (get attempt "metrics") {})]]
                           (cond-> (merge m
                                          {"attempt_id" id
                                           "attempt_state" (get attempt "state")
                                           "revision_id" (get attempt "revision_id")
                                           "node_id" (or (get m "node_id") (get attempt "node_id"))
                                           "stage" (or (get m "stage") (get attempt "stage"))
                                           "model" (or (get m "model") (get attempt "model"))})
                             (get attempt "started_at") (assoc "started_at" (get attempt "started_at"))
                             (get attempt "finished_at") (assoc "finished_at" (get attempt "finished_at"))))
        combined (concat legacy-metrics adaptive-metrics)
        ;; The canonical stage.metrics.json and stage.attempt-N.metrics.json
        ;; are two projections of the same run-stage attempt. Keep the first
        ;; (canonical paths sort before attempt paths) and retain all attempts.
        dedup (reduce (fn [{:keys [seen values] :as acc} metric]
                        (let [id (or (get metric "attempt_id")
                                     (when (some? (get metric "attempt"))
                                       ["legacy" (get metric "node_id") (get metric "stage")
                                        (get metric "attempt")]))]
                          (if (and id (contains? seen id)) acc
                              {:seen (cond-> seen id (conj id))
                               :values (conj values metric)})))
                      {:seen #{} :values []} combined)]
    (vec (:values dedup)))))
