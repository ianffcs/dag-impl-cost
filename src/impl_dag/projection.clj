(ns impl-dag.projection
  "Read-only, bounded OMH projection of a DAG review or active adaptive run."
  (:require [clojure.data.json :as json]
            [clojure.string :as str]
            [impl-dag.document :as document]
            [impl-dag.errors :as errors]
            [impl-dag.feature :as feature]
            [impl-dag.routing-decisions :as routing-decisions]
            [impl-dag.multiverse :as multiverse]
            [impl-dag.node-status :as node-status]
            [impl-dag.report :as report]
            [impl-dag.revisions :as revisions]
            [impl-dag.runtime-control :as runtime-control]
            [observability.io :as io])
  (:import [java.math BigInteger]))

(def schema-version 1)

(defn- read-json [fs path]
  (when-let [raw (io/read-file fs path)]
    (try (json/read-str (str/trim raw) :extra-data-fn json/on-extra-throw)
         (catch Exception exc
           (errors/throw-error (str "invalid JSON in " path ": " (ex-message exc)))))))

(defn- source [system out-dir]
  (let [fs (:fs system)
        manifest (read-json fs (feature/adaptive-manifest-path out-dir))
        active (revisions/active manifest)
        draft (when-not active
                (read-json fs (str (io/canonical-path fs out-dir) "/.adaptive/review-draft.json")))
        dag (cond active (get-in active [0 "dag"])
                  draft (get draft "dag")
                  :else (read-json fs (document/dag-path out-dir)))
        routing (cond active (get-in active [0 "routing"])
                      draft (get draft "routing")
                      :else (read-json fs (feature/routing-path out-dir)))]
    (when-not (and (map? dag) (map? routing))
      (errors/throw-error "projection requires a DAG and routing, an active revision, or a saved review draft"))
    (let [[dag nodes] (document/validate-dag-document dag)
          digest (revisions/digest dag routing)]
      (when (and draft (not= digest (get draft "digest")))
        (errors/throw-error "review draft digest does not match its DAG and routing"))
      {:dag dag :nodes nodes :routing routing :manifest (or manifest {})
       :draft draft :digest digest :revision-id (or (revisions/active-id manifest) digest)
       :captured-selection (cond-> {:dag dag :routing routing :manifest (or manifest {})}
                             active (assoc :authorization (get-in active [0 "authorization"])))})))

(defn- version-number [digest]
  (-> digest
      (subs 0 15)
      (BigInteger. 16)
      .longValue
      (bit-and Long/MAX_VALUE)))

(defn- attempt-summary [[id attempt]]
  {"id" id
   "node_id" (get attempt "node_id")
   "revision_id" (get attempt "revision_id")
   "direction" (get attempt "direction")
   "status" (get attempt "state")
   "model" (get attempt "model")
   "started_at" (get attempt "started_at")
   "finished_at" (get attempt "finished_at")})

(defn- verification-view [manifest]
  (let [verification (get manifest "verification" {})
        attempt (get-in manifest ["attempts" (get verification "attempt_id")])
        verdict (get attempt "verdict")]
    {"state" (get verification "state" "unavailable")
     "revision_id" (get verification "revision_id")
     "attempt_id" (get verification "attempt_id")
     "implemented" (get verdict "implemented")
     "checks" (->> (get verdict "checks" [])
                   (take 64)
                   vec)}))

(defn projection
  "Return one JSON-safe snapshot. Never creates a store or calls a model/worker."
  [system out-dir]
  (let [{:keys [dag routing manifest draft digest revision-id captured-selection]} (source system out-dir)
        base (report/render-report (:fs system) out-dir
                                   (get routing "profile" "cost")
                                   :env (:env system) :clock (:clock system)
                                   :captured-selection captured-selection)
        report-doc (assoc base "dag" dag "routing" routing)
        figures (report/report-figures report-doc)
        view (multiverse/view dag routing {:model-stats (routing-decisions/historical-model-stats (:fs system) (:env system))
                                           :controls (get draft "controls")
                                           :alternatives (get draft "alternatives")
                                           :statuses (multiverse/node-statuses manifest)
                                           :node-measurements (get base "node_measurements")})
        latest (node-status/latest-attempts manifest)
        accepted (get manifest "accepted" {})
        attempts (->> (get manifest "attempts" {})
                      (sort-by key)
                      (mapv attempt-summary))
        nodes (mapv (fn [node]
                      (let [id (get node "id")
                            attempt (get latest id)
                            status (node-status/status-for accepted id attempt "planned")]
                        (assoc node "status" status
                               "actual" (get-in base ["node_measurements" id])
                               "attempts" (->> attempts
                                               (filter #(= id (get % "node_id")))
                                               (take 16)
                                               vec))))
                    (get view "nodes"))
        feature-doc (feature/read-json system (feature/feature-path out-dir) false)
        run-id (or (get manifest "run_id") (get feature-doc "run_id")
                   (get manifest "feature_id") (get feature-doc "id") "unknown")
        summary (merge (get view "summary") (get figures "totals")
                       {"energy_unavailable" (->> nodes
                                                  (filter #(not= "estimated" (get-in % ["tensor" "e" "status"])))
                                                  count)
                        "energy_estimated" (->> nodes
                                                (filter #(= "estimated" (get-in % ["tensor" "e" "status"])))
                                                count)
                        "run_id" run-id "revision_id" revision-id "digest" digest
                        "status" (get feature-doc "status" "planned")})
        summary (dissoc summary "estimated_energy_kwh")]
    {"schema_version" schema-version
     "run_id" run-id
     "runtime_control" (runtime-control/snapshot manifest)
     "graph_version" (version-number digest)
     "revision_id" revision-id
     "digest" digest
     "task" (some-> (get dag "task") (subs 0 (min 240 (count (get dag "task")))))
     "profile" (get routing "profile" "cost")
     "selected_node" (get draft "selected_node")
     "summary" summary
     "layers" (get view "layers")
     "nodes" nodes
     "paths" (get view "paths")
     "controls" (get-in view ["paths" "controls"])
     "alternatives" (->> (get draft "alternatives" [])
                         (take 64)
                         vec)
     "stale_nodes" (->> (get draft "stale_nodes" [])
                        sort
                        vec)
     "attempts" attempts
     "verification" (verification-view manifest)
     "security" {"nodes" (mapv #(select-keys % ["id" "writes" "direction" "status"]) nodes)
                 "isolation" "declared by the configured adaptive executor; not observed by projection"}
     "prior" (get figures "prior")}))

(defn command [system arg-map]
  (println (json/write-str (projection system (get arg-map "--out-dir"))))
  0)
