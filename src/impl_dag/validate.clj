(ns impl-dag.validate
  "The `validate` command handler: load the DAG document, optionally load and
  validate the routing file, then print `valid DAG: <n> nodes` plus
  `; routing valid` when routing was given.

  Owns the pure routing parser (`parse-routing`) and the system-first
  routing loader (`load-routing`), plus the shared `require-models`
  catalog membership check.  Offline (`--standalone`) validation keeps DAG and
  routing structure/version checks, write-scope checks, verifier/executor
  identity separation, approval freshness, and local input freshness, while
  skipping live Small Router catalog membership and model inventory/pricing
  reads.

  Freshness: before the command passes, a planner decision that recorded its
  inputs (`freshness` block) must still match the current decision backend and
  provider policy, plus live model inventory outside standalone mode (inventory
  comparison is also skipped when the router cannot be read).  When a routing
  is supplied, an existing dag-review.json must name the current DAG/routing
  digest — a missing digest, or model, backend, or routing changes, demand a
  fresh approval before `run`."
  (:require [impl-dag.args :as cli-args]
            [clojure.data.json :as json]
            [clojure.string :as str]
            [impl-dag.contract-versions :as versions]
            [impl-dag.document :as document]
            [impl-dag.feature :as feature]
            [impl-dag.judgment :as judgment]
            [impl-dag.revisions :as revisions]
            [impl-dag.routing-decisions :as routing-decisions]
            [impl-dag.write-paths :as write-paths]
            [observability.io :as io]))

(defn require-models
  "Raise a DagError unless every id in `model-ids` is present in the router
  catalog (`(fetch)`).  A fetch failure propagates its message unchanged as a
  DagError.  `fetch` is the injected 0-arg adapter from the system map.
  Ids are de-duplicated before the check, mirroring Python's
  `sorted(set(model_ids) - set(fetch()))`."
  [fetch model-ids]
  (let [available (try
                    (set (fetch))
                    (catch clojure.lang.ExceptionInfo exc
                      (throw (document/dag-error (ex-message exc))))
                    (catch Exception exc
                      (throw (document/dag-error (str exc)))))]
    (when-let [missing (seq (sort (remove available (distinct model-ids))))]
      (throw (document/dag-error
              (str "model ids absent from small-router: " (str/join ", " missing)))))))

(defn parse-routing
  "Parse routing `text` against the DAG `nodes` as a pure function: no file,
  catalog, or network I/O.  `path` is only the label used in the
  `invalid routing file <path>: <cause>` DagError.  Invalid JSON and a
  RoutingShapeError surface wrapped with the path label; a ContractError
  surfaces unchanged.  Returns the Routing."
  [text nodes path]
  (let [raw (try
              (json/read-str text)
              (catch Exception exc
                (throw (document/dag-error (str "invalid routing file " path ": " (ex-message exc))))))
        _ (versions/check! :routing raw)
        r (try
            (judgment/parse-routing raw (keys nodes))
            (catch clojure.lang.ExceptionInfo exc
              (let [kind (:impl-dag.judgment/error (ex-data exc))]
                (if (= kind ::judgment/routing-shape-error)
                  (throw (document/dag-error (str "invalid routing file " path ": " (ex-message exc))))
                  (throw (document/dag-error (ex-message exc)))))))]
    r))

(defn load-routing
  "Read and validate a routing file through the injected system.  `system`
  supplies `:fs` for the read and `:fetch` for the catalog membership check.
  Returns the Routing produced by the pure `parse-routing`.

  Outside standalone mode, model ids are also checked with `require-models`
  against `(:fetch system)`.  With `opts` `{:standalone true}` (or a truthy
  non-map value), live catalog membership is skipped and `(:fetch system)` is
  never called; schema, version, and verifier identity separation checks
  still apply."
  ([system nodes routing-path]
   (load-routing system nodes routing-path nil))
  ([system nodes routing-path opts]
   (let [path (str routing-path)
         text (try
                (let [t (io/read-file (:fs system) path)]
                  (when (nil? t)
                    (throw (ex-info "file not found" {})))
                  t)
                (catch Exception exc
                  (throw (document/dag-error (str "invalid routing file " path ": " (ex-message exc))))))
         r (parse-routing text nodes path)]
     (when-not (if (map? opts) (:standalone opts) opts)
       (require-models (:fetch system) (:models r)))
     r)))

(defn- check-input-freshness!
  "When the planner decision recorded its inputs, they must still hold.  A
  missing or legacy planner decision imposes no freshness requirement.
  Standalone mode never reads the model catalog or live pricing; only local
  decision-backend and provider-policy inputs are compared."
  ([system out-dir] (check-input-freshness! system out-dir false))
  ([system out-dir standalone?]
   (let [recorded (-> (feature/read-json system (feature/planner-decision-path out-dir) false)
                      (get "freshness"))]
     (when (map? recorded)
       (let [current (if standalone?
                       (routing-decisions/current-input-block
                        nil (:env system) (dissoc system :fetch-pricing))
                       (routing-decisions/current-input-block (:fetch system) (:env system) system))]
         (when-let [problem (routing-decisions/stale-input-problem recorded current)]
           (throw (document/dag-error problem))))))))

(defn- check-approval-freshness!
  "An existing dag-review.json must name the digest of the current DAG and
  routing documents; a routing change without a fresh approval fails here
  before it can fail at dispatch time.  A recorded per-node approval map
  participates the same whole-document way: unchanged nodes keep their
  recorded approvals across revisions, and only changed or rephrased nodes
  demand a fresh approval for those nodes alone."
  [system out-dir routing-path]
  (let [review (feature/read-json system (feature/review-path out-dir) false)]
    (when (some? review)
      (let [raw-dag (feature/read-json system (feature/dag-path out-dir) false)
            raw-routing (feature/read-json system routing-path false)
            digest (revisions/digest raw-dag raw-routing)]
        (when-let [problem (routing-decisions/approval-problem review digest raw-dag raw-routing)]
          (throw (document/dag-error problem)))))))

(def ^:private cli-spec
  "Strict options for `command`."
  {"--profile" {:required true :choices judgment/profiles}
   "--out-dir" {:required true}
   "--routing" {}
   "--standalone" {:flag true}})

(def ^:private run-spec
  "Relaxed options for direct `run` calls.  Derived from `cli-spec` by dropping
  `:required` from `--profile` and `--out-dir`: an in-process caller already
  supplies the system and working directory, so `--profile` is unused and a
  missing `--out-dir` falls back to the cwd.  The CLI contract stays strict
  because an operator invocation without them is almost certainly a mistake.
  The two specs are kept so each entry point parses its argv exactly once."
  (reduce #(update %1 %2 dissoc :required) cli-spec ["--profile" "--out-dir"]))

(defn- execute!
  "Run the validate command from already-parsed options.  Shared by `run` and
  `command`; the only difference between the two contracts is which spec
  parsed `args` (see `cli-spec` / `run-spec`).  Missing `--out-dir` defaults
  to the current directory."
  [system parsed]
  (let [out-dir (get parsed "--out-dir" ".")
        routing (get parsed "--routing")
        standalone? (true? (get parsed "--standalone"))
        [_ nodes] (document/load-dag system out-dir)]
    (write-paths/check-writes! (write-paths/worktree system) nodes)
    (check-input-freshness! system out-dir standalone?)
    (when routing
      ;; Routing paths are resolved relative to the cwd, not out-dir.
      (check-approval-freshness! system out-dir routing)
      (load-routing system nodes routing {:standalone standalone?}))
    (println (str "valid DAG: " (count nodes) " nodes"
                  (when routing "; routing valid"))))
  0)

(defn run
  "Run the validate command.  `args` is the argv after the command name.
  Relaxed parsing: `--profile` is optional and a missing `--out-dir`
  defaults to `.` — see `run-spec` for why this differs from `command`."
  [system args]
  (execute! system (cli-args/parse "validate" run-spec args)))

(defn command
  "CLI handler entry point: [system args] -> exit code.  Rejects unknown,
  missing-required, and out-of-choice arguments with exit 2, as argparse does."
  [system args]
  (execute! system (cli-args/parse "validate" cli-spec args)))
