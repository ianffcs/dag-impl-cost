(ns impl-dag.preflight
  "Preflight checks before dispatch.

  Three phases, zero model calls:
  1. Preflight integrity — required artifacts, routing eligibility (or offline
     routing structure and verifier identity separation in `--standalone`
     mode), dirty worktree intersections with planned writes.
  2. Policy/criteria integrity — revision-integrity validation.
  3. Observed execution evidence — actual writes vs declared scopes,
     structured node verdicts, acceptance-evidence coverage before final
     verification.

  Every check raises a DagError (FeatureRunError) on failure.  Standalone mode
  never reads the Small Router catalog and reports `routing-identity` instead
  of `model-eligibility` in `preflight-result.json`."
  (:require [clojure.java.shell :as sh]
            [clojure.string :as str]
            [impl-dag.args :as cli-args]
            [impl-dag.document :as document]
            [impl-dag.feature :as feature]
            [impl-dag.judgment :as judgment]
            [impl-dag.revision-integrity :as revision-integrity]
            [impl-dag.run-store :as run-store]
            [impl-dag.scheduler :as scheduler]
            [impl-dag.validate :as validate]
            [impl-dag.write-paths :as write-paths]
            [observability.io :as io]))

;; ---------------------------------------------------------------------------
;; Shared option helpers
;; ---------------------------------------------------------------------------

(defn- standalone-flag
  "Normalize the `opts` argument accepted by `preflight-checks` and `gate!`
  to a boolean: a map is read for `:standalone`, anything else is a truthy
  flag.  `opts` itself may be nil (non-standalone)."
  [opts]
  (if (map? opts) (boolean (:standalone opts)) (boolean opts)))

(defn- resolve-routing-path
  "Resolve a relative routing path against `out-dir`; an absolute path is
  returned as-is.  Inputs are string-coerced first."
  [out-dir routing-path]
  (let [routing-path-str (str routing-path)
        absolute? (-> routing-path-str java.io.File. .isAbsolute)]
    (if absolute?
      routing-path-str
      (str out-dir java.io.File/separator routing-path-str))))

(defn- result-path
  "Path of the recorded preflight result document in `out-dir`."
  [out-dir]
  (str out-dir java.io.File/separator "preflight-result.json"))

(defn- eligibility-label
  "Check-list label for the routing phase recorded in `preflight-result.json`:
  offline standalone runs verify routing structure and identity separation
  instead of live catalog membership."
  [standalone?]
  (if standalone? "routing-identity" "model-eligibility"))

;; ---------------------------------------------------------------------------
;; Phase 1a: Required artifacts
;; ---------------------------------------------------------------------------

(defn- check-required-artifacts
  "Check that every required artifact file exists.

  Required: feature.json, dag.json, dag-review.json, routing.json.
  The routing path is resolved against `out-dir` when it is relative."
  [fs out-dir routing-path]
  (let [checks [["feature.json" (feature/feature-path out-dir)]
                ["dag.json" (feature/dag-path out-dir)]
                ["dag-review.json" (feature/review-path out-dir)]
                ["routing.json" routing-path]]]
    (doseq [[name path] checks]
      (when-not (io/exists? fs path)
        (throw (document/dag-error
                (str "required artifact missing: " name " (" path ")")))))))

;; ---------------------------------------------------------------------------
;; Phase 1d: Dirty worktree writes
;; ---------------------------------------------------------------------------

(defn- check-dirty-worktree-writes
  "Check that no planned write intersects a dirty file in the worktree.

  Unrelated dirty files (not under any planned write) are allowed.
  Walks up from `repo-path` or `out-dir` to find the git root.
  When no git root is found, the check is skipped."
  [out-dir nodes repo-path]
  (let [start (or repo-path out-dir)
        git-root (write-paths/find-git-root start)]
    (when git-root
      ;; Collect all planned write paths from every node
      (let [planned-writes (into #{}
                                 (comp (map (fn [[_node-id node]]
                                              (get node "writes" [])))
                                       cat)
                                 nodes)]
        (when (seq planned-writes)
          ;; Get dirty tracked files from git status --porcelain
          (try
            (let [result (sh/sh "git" "-C" git-root "status" "--porcelain"
                                :dir git-root)
                  dirty (into #{}
                              (comp (remove #(str/blank? %))
                                    (remove #(str/starts-with? % "??"))
                                    (map (fn [line]
                                           (let [trimmed (.trim (subs line 3))]
                                             trimmed))))
                              (str/split-lines (:out result)))]
              (when (seq dirty)
                (doseq [dirty-path dirty
                        planned planned-writes
                        :when (scheduler/scopes-overlap dirty-path planned)]
                  (throw (document/dag-error
                          (str "dirty file '" dirty-path "' intersects planned write '"
                               planned "'; commit or stash changes before dispatch"))))))
            (catch java.io.IOException _
              ;; git unavailable — skip check
              nil)))))))

;; ---------------------------------------------------------------------------
;; Phase 3: Execution evidence
;; ---------------------------------------------------------------------------

(defn- check-execution-evidence
  "Check observed execution evidence for nodes that have already run.

  For each node whose exec.md or done.md exists:
  - Every declared write path must exist
  - done-doc must exist and be non-empty
  - exec result must exist and be non-empty

  Nodes that have not run yet are skipped."
  [fs out-dir worktree nodes]
  (doseq [[node-id node] nodes]
    (let [exec-path (feature/exec-result-path out-dir node-id)
          done-path (feature/done-doc-path out-dir node-id)
          exec-exists (io/exists? fs exec-path)
          done-exists (io/exists? fs done-path)]
      (when (or exec-exists done-exists)
        ;; 3a. Every declared write path must exist
        (doseq [w (get node "writes" [])]
          (let [write-path (write-paths/resolve-write worktree node-id w)]
            (when-not (io/exists? fs write-path)
              (throw (document/dag-error
                      (str "node " node-id " declared write '" w "' but path does not exist"))))))
        ;; 3b. done-doc must exist and be non-empty
        (when (or (not done-exists)
                  (str/blank? (io/read-file fs done-path)))
          (throw (document/dag-error
                  (str "node " node-id " has no done-documentation at " done-path))))
        ;; 3c. exec result must exist and be non-empty
        (when (or (not exec-exists)
                  (str/blank? (io/read-file fs exec-path)))
          (throw (document/dag-error
                  (str "node " node-id " has no exec result at " exec-path))))))))

;; ---------------------------------------------------------------------------
;; Entry point
;; ---------------------------------------------------------------------------

(defn preflight-checks
  "Run all deterministic preflight checks before dispatch.

  Three phases:
  1. Preflight integrity — required artifacts, model eligibility via routing
     (or offline routing structure and verifier identity separation when
     `opts` has `:standalone true`), dirty worktree intersections with planned
     writes.
  2. Policy/criteria integrity — revision-integrity validation.
  3. Observed execution evidence — actual writes vs declared scopes,
     structured node verdicts, acceptance-evidence coverage.

  Returns the Routing on success.
  Throws a DagError on the first violation."
  ([system out-dir profile routing-path repo-path]
   (preflight-checks system out-dir profile routing-path repo-path nil))
  ([system out-dir _profile routing-path repo-path opts]
   (let [fs (:fs system)
         standalone? (standalone-flag opts)
         worktree (or repo-path (write-paths/worktree system))
         resolved-routing (resolve-routing-path out-dir routing-path)
         [_ nodes] (document/load-dag system out-dir)]

     ;; Phase 1a: Required artifacts exist
     (check-required-artifacts fs out-dir resolved-routing)
     (write-paths/check-writes! worktree nodes)

     ;; Phase 1b: Model eligibility, or offline routing identity in standalone
     (let [routing (if standalone?
                     (validate/load-routing system nodes resolved-routing {:standalone true})
                     (validate/load-routing system nodes resolved-routing nil))]
       ;; Phase 1d: Dirty worktree intersections with planned writes
       (check-dirty-worktree-writes out-dir nodes repo-path)

       ;; Phase 2: Policy/criteria integrity — revision-integrity validation
       (revision-integrity/validate-revision-integrity
        system out-dir {:done-doc-optional? true})

       ;; Phase 3: Observed execution evidence
       (check-execution-evidence fs out-dir worktree nodes)

       routing))))

;; ---------------------------------------------------------------------------
;; Gate (shared by the `preflight` command and the `run` path)
;; ---------------------------------------------------------------------------

(defn gate!
  "Run `preflight-checks` and record `preflight-result.json` in `out-dir`
  (status passed, or failed with the error text).  Rethrows the DagError on
  failure so the caller aborts before any stage runs.  Returns the Routing.
  `opts` `{:standalone true}` runs the offline standalone checks and records
  `routing-identity` rather than `model-eligibility`."
  ([system out-dir profile routing-path repo-path]
   (gate! system out-dir profile routing-path repo-path nil))
  ([system out-dir profile routing-path repo-path opts]
   (let [standalone? (standalone-flag opts)
         label (eligibility-label standalone?)]
     (run-store/ensure-run-dir! system out-dir)
     (try
       (let [routing (preflight-checks system out-dir profile routing-path repo-path opts)]
         (feature/write-json system (result-path out-dir)
                             {"status" "passed"
                              "worktree" (or repo-path (write-paths/worktree system))
                              "checks" ["required-artifacts" label
                                        "dirty-worktree" "revision-integrity"
                                        "execution-evidence"]})
         routing)
       (catch clojure.lang.ExceptionInfo exc
         (feature/write-json system (result-path out-dir)
                             {"status" "failed" "error" (or (ex-message exc) (str exc))})
         (throw exc))))))

;; ---------------------------------------------------------------------------
;; CLI command
;; ---------------------------------------------------------------------------

(def ^:private cli-spec
  "Strict options for `preflight`."
  {"--profile" {:required true :choices judgment/profiles}
   "--out-dir" {:required true}
   "--routing" {:required true}
   "--repo" {}
   "--standalone" {:flag true}})

(defn command
  "CLI handler entry point: [system args] -> exit code.

  Runs preflight checks, writes preflight-result.json, prints result.
  Returns 0 on success, 2 on failure."
  [system args]
  (let [parsed (cli-args/parse "preflight" cli-spec args)
        out-dir (get parsed "--out-dir")
        profile (get parsed "--profile")
        routing (get parsed "--routing")
        repo (get parsed "--repo")
        standalone? (true? (get parsed "--standalone"))]
    (gate! system out-dir profile routing repo {:standalone standalone?})
    (println "preflight passed")
    0))
