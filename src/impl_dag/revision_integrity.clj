(ns impl-dag.revision-integrity
  "OBS-15: port of salvage impl_dag.py 422-606 — revision-integrity validation.

  Every check function raises a DagError (FeatureRunError) on failure, with
  message text byte-identical to the Python oracle.

  Public entry point: `validate-revision-integrity` runs all checks and
  returns the feature map."
  (:require [clojure.string :as str]
            [impl-dag.document :as document]
            [impl-dag.feature :as feature]
            [observability.io :as io]))

;; ---------------------------------------------------------------------------
;; Path builders (feature_run.py:80-96)
;; ---------------------------------------------------------------------------

(defn- path-join [out-dir name]
  (-> out-dir
      str
      (str/replace #"/+$" "")
      (str java.io.File/separator name)))

(defn parent-output-path
  "Return the path to `<out-dir>/parent-output-directory`."
  [out-dir]
  (path-join out-dir "parent-output-directory"))

(defn revision-limits-path
  "Return the path to `<out-dir>/revision-limits.json`."
  [out-dir]
  (path-join out-dir "revision-limits.json"))

(defn criteria-drift-path
  "Return the path to `<out-dir>/criteria-drift.json`."
  [out-dir]
  (path-join out-dir "criteria-drift.json"))

(defn coverage-acceptance-path
  "Return the path to `<out-dir>/coverage-acceptance.json`."
  [out-dir]
  (path-join out-dir "coverage-acceptance.json"))

(defn tuning-provenance-path
  "Return the path to `<out-dir>/tuning-provenance.json`."
  [out-dir]
  (path-join out-dir "tuning-provenance.json"))

;; ---------------------------------------------------------------------------
;; Feature identity check (impl_dag.py:428-460)
;; ---------------------------------------------------------------------------

(defn- py-repr
  "Render a value the way Python's `{value!r}` does for error messages."
  [value]
  (if (string? value)
    (str "'" value "'")
    (str value)))

(defn check-feature-identity
  "Durable Feature identity: id, done_documentation, parent_output_directory.

  Reads feature.json from `out-dir` through the injected filesystem.  Validates:
  - feature.json exists and is non-empty
  - feature has a durable 'id' matching feat-YYYYMMDD-slug-hexpid
  - feature has a 'done_documentation' path ending with <id>-done.md
  - parent-output-directory (when present) points to a directory with a
    valid feature.json

  Returns the feature map on success.
  Throws a DagError on any violation."
  [system out-dir]
  (let [fs (:fs system)
        feature (feature/read-json system (feature/feature-path out-dir) false)]
    (when (or (nil? feature) (empty? feature))
      (throw (document/dag-error "feature.json is missing or empty")))
    (let [fid (get feature "id")]
      (when-not (and (string? fid) (not= "" fid))
        (throw (document/dag-error "feature.json must have a durable 'id'")))
      (when-not (re-matches #"feat-\d{8}-[a-z0-9-]+-[0-9a-f]+" fid)
        (throw (document/dag-error
                (str "feature id " (py-repr fid)
                     " must match feat-YYYYMMDD-slug-hexpid"))))
      (let [done-doc (get feature "done_documentation")]
        (when-not done-doc
          (throw (document/dag-error "feature.json must have a 'done_documentation' path")))
        (when-not (str/ends-with? done-doc (str fid "-done.md"))
          (throw (document/dag-error
                  (str "done_documentation " (py-repr done-doc)
                       " must end with " fid "-done.md")))))
      (let [parent-file-path (parent-output-path out-dir)]
        (when (io/exists? fs parent-file-path)
          (let [parent-content (io/read-file fs parent-file-path)]
            (when (or (nil? parent-content) (str/blank? (str/trim parent-content)))
              (throw (document/dag-error "parent-output-directory is empty")))
            (let [parent-dir (str/trim parent-content)
                  parent-feature (feature/read-json system
                                    (str (str/replace parent-dir #"/+$" "")
                                         java.io.File/separator "feature.json")
                                    false)]
              (when (or (nil? parent-feature)
                        (nil? (get parent-feature "id")))
                (throw (document/dag-error
                        (str "parent output directory " (py-repr parent-dir)
                             " has no valid feature.json"))))))))
      feature)))

;; ---------------------------------------------------------------------------
;; Revision limits check (impl_dag.py:462-490)
;; ---------------------------------------------------------------------------

(defn check-revision-limits
  "At most two brief-only and two decomposition revisions.

  Reads revision-limits.json from `out-dir` through the injected filesystem.  When the file is
  absent, passes.  Otherwise validates:
  - brief_only_revisions and decomposition_revisions are lists
  - at most 2 brief-only revisions
  - at most 2 decomposition revisions
  - each revision id starts with 'r'
  - when an exception is set, the referenced file must exist"
  [system out-dir _feature]
  (let [fs (:fs system)
        limits (feature/read-json system (revision-limits-path out-dir) false)]
    (when limits
      (let [brief-only (get limits "brief_only_revisions" [])
            decomposition (get limits "decomposition_revisions" [])]
        (when-not (and (vector? brief-only) (vector? decomposition))
          (throw (document/dag-error
                  "revision-limits.json brief_only and decomposition must be lists")))
        (let [exception-file (get limits "exception")]
          (if exception-file
            (let [exception-path (str (str/replace (str out-dir) #"/+$" "")
                                      java.io.File/separator exception-file)]
              (when-not (io/exists? fs exception-path)
                (throw (document/dag-error
                        (str "revision-limit exception file " (py-repr exception-path)
                             " does not exist")))))
            (do
              (when (> (count brief-only) 2)
                (throw (document/dag-error
                        (str "at most 2 brief-only revisions allowed, got " (count brief-only)))))
              (when (> (count decomposition) 2)
                (throw (document/dag-error
                        (str "at most 2 decomposition revisions allowed, got " (count decomposition)))))
              (doseq [rev (concat brief-only decomposition)]
                (when-not (and (string? rev) (str/starts-with? rev "r"))
                  (throw (document/dag-error
                          (str "revision id " (py-repr rev)
                               " must start with 'r'"))))))))))))

;; ---------------------------------------------------------------------------
;; Reference consistency check (impl_dag.py:492-510)
;; ---------------------------------------------------------------------------

(defn check-reference-consistency
  "Every path referenced in feature.json and lineage files must be valid.

  Checks that all referenced paths (feature.json, done_documentation,
  parent-output-directory, and any present revision-integrity files) exist
  on the filesystem.  Directories are allowed; regular files must exist."
  ([system out-dir feature] (check-reference-consistency system out-dir feature {}))
  ([system out-dir feature {:keys [done-doc-optional?]}]
  (let [fs (:fs system)
        feature-path (feature/feature-path out-dir)
        referenced (atom [feature-path])
        done-doc (get feature "done_documentation")]
    ;; Pre-dispatch callers pass :done-doc-optional? because the final
    ;; done-documentation is created by the verifier only after the run.
    (when (and done-doc (not done-doc-optional?))
      (swap! referenced conj done-doc))
    (let [parent-file (parent-output-path out-dir)]
      (when (io/exists? fs parent-file)
        (swap! referenced conj parent-file)))
    (doseq [key ["revision-limits.json" "criteria-drift.json"
                  "coverage-acceptance.json" "tuning-provenance.json"]]
      (let [path (str (str/replace (str out-dir) #"/+$" "")
                      java.io.File/separator key)]
        (when (io/exists? fs path)
          (swap! referenced conj path))))
    (doseq [ref @referenced]
      (when-not (io/exists? fs ref)
        (throw (document/dag-error
                (str "referenced path does not exist: " (py-repr ref)))))))))

;; ---------------------------------------------------------------------------
;; Criteria drift check (impl_dag.py:512-536)
;; ---------------------------------------------------------------------------

(defn check-criteria-drift
  "Criteria drift must be recorded when criteria differ from the plan.

  Reads criteria-drift.json from `out-dir` through the injected filesystem.  When the file is
  absent, passes.  Otherwise validates:
  - criteria is a dict
  - each entry is a dict with planned/actual
  - when planned != actual, drift_detected must be true
  - when drift is detected, a resolution must be present"
  [system out-dir _feature]
  (let [drift (feature/read-json system (criteria-drift-path out-dir) false)]
    (when drift
      (let [criteria (get drift "criteria")]
        (when-not (map? criteria)
          (throw (document/dag-error
                  "criteria-drift.json must have a 'criteria' object")))
        (doseq [[criterion entry] criteria]
          (when-not (map? entry)
            (throw (document/dag-error
                    (str "criteria-drift entry " (py-repr criterion)
                         " must be an object"))))
          (let [planned (get entry "planned")
                actual (get entry "actual")
                drift-detected (get entry "drift_detected" false)]
            (when (and (some? planned) (some? actual) (not= planned actual))
              (when-not drift-detected
                (throw (document/dag-error
                        (str "criteria " (py-repr criterion)
                             " drifted from " (py-repr planned)
                             " to " (py-repr actual)
                             " but drift_detected is false"))))
              (when-not (get entry "resolution")
                (throw (document/dag-error
                        (str "criteria " (py-repr criterion)
                             " drifted without a resolution")))))))))))

;; ---------------------------------------------------------------------------
;; Coverage acceptance check (impl_dag.py:538-558)
;; ---------------------------------------------------------------------------

(defn check-coverage-acceptance
  "Explicit parent/child coverage acceptance decisions.

  Reads coverage-acceptance.json from `out-dir` through `fs`.  When the file
  is absent, passes.  Otherwise validates:
  - has a 'decisions' list
  - each decision has parent_node, child_node, accepted (boolean), rationale"
  [system out-dir _feature]
  (let [acceptance (feature/read-json system (coverage-acceptance-path out-dir) false)]
    (when acceptance
      (let [decisions (get acceptance "decisions")]
        (when-not (vector? decisions)
          (throw (document/dag-error
                  "coverage-acceptance.json must have a 'decisions' list")))
        (doseq [decision decisions]
          (doseq [field ["parent_node" "child_node" "accepted" "rationale"]]
            (when-not (contains? decision field)
              (throw (document/dag-error
                      (str "coverage-acceptance decision missing " (py-repr field))))))
          (when-not (true? (get decision "accepted"))
            (when-not (false? (get decision "accepted"))
              (throw (document/dag-error
                      "coverage-acceptance 'accepted' must be a boolean")))))))))

;; ---------------------------------------------------------------------------
;; Tuning provenance check (impl_dag.py:560-576)
;; ---------------------------------------------------------------------------

(defn check-tuning-provenance
  "User-approved tuning provenance.

  Reads tuning-provenance.json from `out-dir` through the injected filesystem.  When the file is
  absent, passes.  Otherwise validates:
  - has a 'tuning_parameters' object
  - has 'user_approved' (truthy)
  - has 'approved_at' (truthy)"
  [system out-dir _feature]
  (let [tuning (feature/read-json system (tuning-provenance-path out-dir) false)]
    (when tuning
      (let [params (get tuning "tuning_parameters")]
        (when-not (map? params)
          (throw (document/dag-error
                  "tuning-provenance.json must have a 'tuning_parameters' object")))
        (when-not (get tuning "user_approved")
          (throw (document/dag-error
                  "tuning-provenance.json must record user_approved")))
        (when-not (get tuning "approved_at")
          (throw (document/dag-error
                  "tuning-provenance.json must record approved_at")))))))

;; ---------------------------------------------------------------------------
;; Entry point (impl_dag.py:578-586)
;; ---------------------------------------------------------------------------

(defn validate-revision-integrity
  "Run all revision-integrity checks against a feature output directory.

  `opts` {:done-doc-optional? true} is for pre-dispatch checks, where the
  final done-documentation does not exist yet.

  Returns the feature map on success.
  Throws a DagError on the first violation."
  ([system out-dir] (validate-revision-integrity system out-dir {}))
  ([system out-dir opts]
  (let [feature (check-feature-identity system out-dir)]
    (check-revision-limits system out-dir feature)
    (check-reference-consistency system out-dir feature opts)
    (check-criteria-drift system out-dir feature)
    (check-coverage-acceptance system out-dir feature)
    (check-tuning-provenance system out-dir feature)
    feature)))