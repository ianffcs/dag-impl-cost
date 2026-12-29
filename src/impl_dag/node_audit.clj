(ns impl-dag.node-audit
  "OBS-14: port of salvage impl_dag.py 1074-1210 — write-scope auditing and
  structured verdict gating.

  Every audit function raises a DagError (FeatureRunError) on failure, with
  message text byte-identical to the Python oracle."
  (:require [clojure.string :as str]
            [impl-dag.document :as document]
            [impl-dag.feature :as feature]
            [impl-dag.scheduler :as scheduler]
            [impl-dag.write-paths :as write-paths]
            [observability.io :as io]))

;; ---------------------------------------------------------------------------
;; Write-scope auditing
;; ---------------------------------------------------------------------------

(defn audit-node-writes
  "Check that every declared write path exists after execution.

  For each `w` in `writes`, resolve against `worktree` (unless the path is
  absolute) and verify the path exists.  Raises a DagError naming the
  missing path when any declared write is absent.

  Positive check only: verifies the node created its declared artifacts.
  Negative write-scope enforcement (no writes outside declared scope) is
  done at the wave level for parallel nodes and per-node for serial."
  [system worktree node-id writes]
  (doseq [w writes]
    (let [write-path (write-paths/resolve-write worktree node-id w)]
      (when-not (io/exists? (:fs system) write-path)
        (throw (document/dag-error
                (str "node " node-id " declared write '" w "' but path does not exist")))))))

(defn- depends-on?
  "True when `a` transitively depends on `b` in the `nodes` map."
  [nodes a b]
  (loop [todo (vec (get-in nodes [a "deps"])) seen #{}]
    (cond (empty? todo) false
          (= b (peek todo)) true
          (contains? seen (peek todo)) (recur (pop todo) seen)
          :else (let [n (peek todo)]
                  (recur (into (pop todo) (get-in nodes [n "deps"])) (conj seen n))))))

(defn audit-wave-write-scopes
  "Audit write-scope violations across a wave of parallel nodes.

  Checks that no node in the wave wrote to a path declared by another
  node in the same wave.  When a violation is found:
  - Attribute to one node only when unambiguous (the file exists under
    exactly one node's declared scope).
  - Otherwise stop without guessing."
  [system worktree completed-node-ids nodes]
  (let [wave-writes (into {} (map (fn [node-id]
                                    [node-id (set (get (get nodes node-id) "writes" []))])
                                  completed-node-ids))
        violations (for [[left-id left-writes] wave-writes
                         [right-id right-writes] wave-writes
                         :when (neg? (compare left-id right-id))
                         ;; Dependent nodes never run concurrently, so a shared
                         ;; scope between them is legal (the scheduler only
                         ;; rejects overlap between unrelated nodes).
                         :when (not (or (depends-on? nodes left-id right-id)
                                        (depends-on? nodes right-id left-id)))
                         lw left-writes
                         rw right-writes
                         :when (scheduler/scopes-overlap lw rw)]
                     [left-id right-id lw rw])]
    (when (seq violations)
      (let [attributed (volatile! [])
            ambiguous (volatile! [])]
        (doseq [[left-id right-id lw rw] violations]
          (let [left-path (write-paths/resolve-write worktree left-id lw)
                right-path (write-paths/resolve-write worktree right-id rw)
                left-exists (io/exists? (:fs system) left-path)
                right-exists (io/exists? (:fs system) right-path)]
            (cond
              (and left-exists (not right-exists))
              (vswap! attributed conj [left-id lw])
              (and right-exists (not left-exists))
              (vswap! attributed conj [right-id rw])
              :else
              (vswap! ambiguous conj [left-id right-id lw rw]))))
        (when (seq @ambiguous)
          (let [pairs (str/join "; "
                                (map (fn [[l r lw rw]]
                                       (str l "/" r " overlap on " lw "/" rw))
                                     @ambiguous))]
            (throw (document/dag-error
                    (str "ambiguous write-scope violation in parallel wave: " pairs "; "
                         "cannot attribute to a single node")))))
        (doseq [[node-id path] @attributed]
          (throw (document/dag-error
                  (str "node " node-id " wrote outside its declared scope to '" path "'"))))))))

;; ---------------------------------------------------------------------------
;; Structured verdict gating
;; ---------------------------------------------------------------------------

(defn check-node-verdict
  "Validate a node's structured verdict JSON.

  Requires:
  - verdict.json exists and is valid JSON
  - verdict has a 'checks' list with at least one entry
  - at least one check has passed=True (positive acceptance evidence)
  - verdict has 'changed_files' list
  - verdict has 'remaining_issues' list (may be empty)

  Missing verdicts are contract failures, not transport/model failures."
  [system out-dir node-id]
  (let [verdict-path (feature/node-verdict-path out-dir node-id)]
    (when-not (io/exists? (:fs system) verdict-path)
      (throw (document/dag-error
              (str "node " node-id " has no structured verdict at " verdict-path "; "
                   "missing verdict is a contract failure"))))
    (let [verdict (try
                   (feature/read-json system verdict-path)
                   (catch Exception exc
                     (throw (document/dag-error
                             (str "node " node-id " verdict is invalid JSON: " (ex-message exc))))))
          checks (get verdict "checks" [])]
      (when-not (and (vector? checks) (seq checks))
        (throw (document/dag-error
                (str "node " node-id " verdict has no 'checks' list with entries"))))
      (when-not (some (fn [c] (and (map? c) (true? (get c "passed")))) checks)
        (throw (document/dag-error
                (str "node " node-id " verdict has no positive acceptance evidence "
                     "(no check with passed=True)"))))
      (when-not (vector? (get verdict "changed_files"))
        (throw (document/dag-error
                (str "node " node-id " verdict missing 'changed_files' list"))))
      (when-not (vector? (get verdict "remaining_issues"))
        (throw (document/dag-error
                (str "node " node-id " verdict missing 'remaining_issues' list"))))
      verdict)))

(defn check-all-node-verdicts
  "Gate before final verification: every node must have a structured verdict
  with positive acceptance evidence.

  This catches missing or incomplete node verdicts before the verifier runs,
  so the verifier only sees complete work."
  [system out-dir node-ids]
  (doseq [node-id node-ids]
    (check-node-verdict system out-dir node-id)))