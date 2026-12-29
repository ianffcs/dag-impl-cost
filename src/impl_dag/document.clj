(ns impl-dag.document
  "OBS-12: pure port of `dag_document.py`.

  A DAG document is validated without reading or writing files:
  `validate-dag-document` checks shape, deps, cycles and write-scope overlap;
  the pure `parse-dag` turns dag.json text into a validated document;
  `load-dag` reads `<out-dir>/dag.json` through the injected filesystem and
  then validates it.  `DagError` is the port's `FeatureRunError` base type.

  Depends only on the injected fs (and the settings env map for the node cap),
  never on a router or an agent."
  (:require [clojure.data.json :as json]
            [clojure.string :as str]
            [impl-dag.contract-versions :as versions]
            [impl-dag.errors :as errors]
            [impl-dag.scheduler :as scheduler]
            [impl-dag.settings :as settings]
            [observability.io :as io]))

(defn dag-error
  "Build a DagError (a FeatureRunError) with `message`."
  [message]
  (errors/feature-run-error message))

(defn- throw-dag-error [message]
  (throw (dag-error message)))

;; ---------------------------------------------------------------------------
;; Scheduler-owned graph primitives
;; ---------------------------------------------------------------------------

(defn node-ancestors
  "The transitive dependency set of `node-id` in `nodes`."
  [nodes node-id]
  (scheduler/ancestors nodes node-id))

(defn scopes-overlap
  "True when two write scopes name the same path or one is a parent of the
  other, using the scheduler's POSIX normalization."
  [left right]
  (scheduler/scopes-overlap left right))

;; ---------------------------------------------------------------------------
;; Validation
;; ---------------------------------------------------------------------------

(defn- deep-copy
  "Round-trip through JSON, mirroring Python's `json.loads(json.dumps(dag))`.
  Throws when the document is not JSON-serialisable."
  [dag]
  (json/read-str (json/write-str dag)))

(defn- python-repr
  "Render a value the way Python's `{value!r}` does for the node-id error.
  Only the string case is observable in the contract; strings use the shared
  `settings/py-repr` so escaping matches Python exactly."
  [value]
  (if (string? value)
    (settings/py-repr value)
    (str value)))

(defn validate-dag-document
  "Validate an in-memory DAG document without reading or writing files.
  Returns [dag nodes] where `nodes` is a map of node-id -> node map (with
  `deps`/`writes` defaulted to empty vectors) and `dag`'s \"nodes\" carry the
  same defaults in their original order.  Throws a DagError on any
  contract violation, with the Python error text preserved."
  ([dag] (validate-dag-document dag nil))
  ([dag max-nodes]
   (let [dag (try
               (deep-copy dag)
               (catch Exception exc
                 (throw-dag-error (str "invalid DAG document: " (ex-message exc)))))
         _ (versions/check! :dag dag)
         raw-nodes (try
                     (when-not (contains? dag "nodes")
                       (throw (ex-info "'nodes'" {})))
                     (let [nodes (get dag "nodes")]
                       (when-not (and (sequential? nodes) (seq nodes))
                         (throw (ex-info "" {})))
                       (vec nodes))
                     (catch clojure.lang.ExceptionInfo exc
                       (throw-dag-error (str "invalid DAG document: " (ex-message exc)))))]
     (when (and max-nodes (> (count raw-nodes) max-nodes))
       (throw-dag-error (str "DAG has " (count raw-nodes) " nodes; IMPL_DAG_MAX_NODES is " max-nodes)))
     (let [nodes
           (reduce
            (fn [acc node]
              (when-not (map? node)
                (throw-dag-error "DAG nodes must be objects"))
              (let [node-id (let [id (get node "id" "")]
                              (if (string? id) id ""))]
                (when-not (re-matches #"[A-Za-z0-9_-]+" node-id)
                  (throw-dag-error (str "invalid node id: " (python-repr (get node "id" "")))))
                (when (contains? acc node-id)
                  (throw-dag-error (str "duplicate node id: " node-id)))
                (let [brief (get node "brief")]
                  (when-not (and (string? brief) (not (str/blank? brief)))
                    (throw-dag-error (str "node " node-id " has no brief"))))
                (when (and (contains? node "direction")
                           (not (contains? #{"forward" "backward"} (get node "direction"))))
                  (throw-dag-error (str "node " node-id " direction must be forward or backward")))
                (when (contains? node "implementation_plan")
                  (let [plan (get node "implementation_plan")]
                    (when-not (and (string? plan) (not (str/blank? plan)))
                      (throw-dag-error (str "node " node-id " has invalid implementation_plan")))))
                (let [deps (get node "deps" [])
                      writes (get node "writes" [])]
                  (when-not (and (sequential? deps) (sequential? writes))
                    (throw-dag-error (str "node " node-id " deps and writes must be lists")))
                  (when (some #(not (string? %)) deps)
                    (throw-dag-error (str "node " node-id " deps must be node ids")))
                  (when (some #(or (not (string? %)) (empty? %)) writes)
                    (throw-dag-error (str "node " node-id " writes must be non-empty paths")))
                  (assoc acc node-id (-> node
                                         (assoc "deps" (vec deps))
                                         (assoc "writes" (vec writes)))))))
            {}
            raw-nodes)
           ;; Python iterates `nodes` in insertion order (dicts preserve it); the
           ;; unknown-deps and cycle loops are order-observable, so keep the raw
           ;; node order rather than the hash map's key order.
           node-order (mapv #(get % "id") raw-nodes)]
       (doseq [node-id node-order]
         (let [node (get nodes node-id)
               unknown (sort (remove #(contains? nodes %) (get node "deps")))]
           (when (seq unknown)
             (throw-dag-error (str "node " node-id " has unknown deps: " (str/join ", " unknown))))))
       (doseq [node-id node-order]
         (when (contains? (node-ancestors nodes node-id) node-id)
           (throw-dag-error (str "cycle detected at node " node-id))))
       (doseq [[left-id left] nodes
               [right-id right] nodes
               :when (neg? (compare left-id right-id))]
         (let [related (or (contains? (node-ancestors nodes right-id) left-id)
                           (contains? (node-ancestors nodes left-id) right-id))]
           (when (and (not related)
                      (some (fn [a] (some (fn [b] (scopes-overlap a b)) (get right "writes")))
                            (get left "writes")))
             (throw-dag-error (str "unrelated nodes " left-id " and " right-id " have overlapping writes")))))
       ;; Python's setdefault mutates the node dicts inside the returned
       ;; document, so callers (the report DATA) see defaulted deps/writes.
       [(assoc dag "nodes" (mapv #(get nodes (get % "id")) raw-nodes)) nodes]))))

;; ---------------------------------------------------------------------------
;; Loading
;; ---------------------------------------------------------------------------

(defn- path-join
  "Join `dir` and `name` with the platform separator, collapsing a trailing
  separator on `dir` (pathlib.Path(out_dir) / \"dag.json\")."
  [dir name]
  (-> dir
      str
      (str/replace #"/+$" "")
      (str java.io.File/separator name)))

(defn dag-path
  "The DAG document path inside a feature run directory."
  [out-dir]
  (path-join out-dir "dag.json"))

;; ---------------------------------------------------------------------------
;; Parsing (pure) and loading (system-first)
;; ---------------------------------------------------------------------------

(defn parse-dag
  "Parse dag.json `text` and validate it as a pure function: no filesystem,
  network, clock, or store access.  `path` is only the label used in the
  `invalid or missing <path>: <cause>` DagError when the text is not JSON.
  `max-nodes` is the optional IMPL_DAG_MAX_NODES ceiling.  Returns
  [dag nodes] exactly as `validate-dag-document` does."
  ([text path]
   (parse-dag text path nil))
  ([text path max-nodes]
   (let [dag (try
               (json/read-str text)
               (catch Exception exc
                 (throw-dag-error (str "invalid or missing " path ": " (ex-message exc)))))]
     (validate-dag-document dag max-nodes))))

(defn load-dag
  "Read `<out-dir>/dag.json` through the injected filesystem and validate it.
  `system` supplies `:fs` (the read) and `:env` (only the IMPL_DAG_MAX_NODES
  node ceiling); the parse itself is the pure `parse-dag`.  Throws a DagError
  with `invalid or missing <path>: <cause>` when the file is absent or
  unreadable, or the validation error otherwise."
  [system out-dir]
  (let [path (dag-path out-dir)
        text (try
               (let [t (io/read-file (:fs system) path)]
                 (when (nil? t)
                   (throw (ex-info "file not found" {})))
                 t)
               (catch Exception exc
                 (throw-dag-error (str "invalid or missing " path ": " (ex-message exc)))))]
    (parse-dag text path (settings/int-setting (:env system) "IMPL_DAG_MAX_NODES"))))
