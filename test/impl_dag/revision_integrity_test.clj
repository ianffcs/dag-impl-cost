(ns impl-dag.revision-integrity-test
  "Tests for impl-dag.revision-integrity — revision-integrity validation.

  Ports the intent of salvage test_impl_dag.py TestFeatureIdentity,
  TestRevisionLimits, TestReferenceConsistency, TestCriteriaDrift,
  TestCoverageAcceptance, TestTuningProvenance, and TestFeatureRunAccessors
  (lines 56-470)."
  (:require [clojure.string :as str]
            [clojure.test :refer [deftest is]]
            [impl-dag.feature :as feature]
            [impl-dag.revision-integrity :as ri]
            [observability.fakes :as fakes]
            [observability.io :as io]))

;; ---------------------------------------------------------------------------
;; Helpers
;; ---------------------------------------------------------------------------

(defn- make-fs
  "Create a fresh fake filesystem for a test."
  []
  (:filesystem (fakes/fake-filesystem)))

(defn- write-file!
  "Write content to a path in the fake filesystem."
  [fs path content]
  (io/write-atomic! fs path content))

(defn- write-json-file!
  "Write JSON content to a path in the fake filesystem."
  [fs path value]
  (feature/write-json {:fs fs} path value))

(defn- valid-feature
  "Write a valid feature.json to `out-dir`.  Returns the feature id."
  [fs out-dir & {:keys [feature-id task] :or {feature-id "feat-20261110-test-slug-abc123"
                                                task "test task"}}]
  (let [done-doc (str out-dir java.io.File/separator feature-id "-done.md")]
    (io/mkdirs! fs out-dir)
    (write-file! fs done-doc "")
    (write-json-file! fs (feature/feature-path out-dir)
                     {"id" feature-id
                      "task" task
                      "done_documentation" done-doc})
    feature-id))

(defn- write-dag
  "Write a minimal dag.json to `out-dir`."
  [fs out-dir]
  (write-json-file! fs (feature/dag-path out-dir)
                   {"task" "test" "nodes" [{"id" "a" "brief" "A" "deps" [] "writes" []}]}))

;; ---------------------------------------------------------------------------
;; Path builder tests (TestFeatureRunAccessors)
;; ---------------------------------------------------------------------------

(deftest parent-output-path-returns-expected-path
  (is (str/ends-with? (ri/parent-output-path "/tmp/out") "parent-output-directory")))

(deftest revision-limits-path-returns-expected-path
  (is (str/ends-with? (ri/revision-limits-path "/tmp/out") "revision-limits.json")))

(deftest criteria-drift-path-returns-expected-path
  (is (str/ends-with? (ri/criteria-drift-path "/tmp/out") "criteria-drift.json")))

(deftest coverage-acceptance-path-returns-expected-path
  (is (str/ends-with? (ri/coverage-acceptance-path "/tmp/out") "coverage-acceptance.json")))

(deftest tuning-provenance-path-returns-expected-path
  (is (str/ends-with? (ri/tuning-provenance-path "/tmp/out") "tuning-provenance.json")))

;; ---------------------------------------------------------------------------
;; Feature identity tests (TestFeatureIdentity)
;; ---------------------------------------------------------------------------

(deftest valid-identity-passes
  (let [fs (make-fs)]
    (valid-feature fs "/out")
    (write-dag fs "/out")
    (ri/validate-revision-integrity {:fs fs} "/out")))

(deftest missing-feature-json-fails
  (let [fs (make-fs)]
    (write-dag fs "/out")
    (is (thrown-with-msg? Exception #"missing or empty"
          (ri/validate-revision-integrity {:fs fs} "/out")))))

(deftest empty-feature-json-fails
  (let [fs (make-fs)]
    (io/mkdirs! fs "/out")
    (write-json-file! fs (feature/feature-path "/out") {})
    (write-dag fs "/out")
    (is (thrown-with-msg? Exception #"missing or empty"
          (ri/validate-revision-integrity {:fs fs} "/out")))))

(deftest feature-without-id-fails
  (let [fs (make-fs)
        fid "feat-20261110-test-slug-abc123"
        doc (str "/out/" fid "-done.md")]
    (io/mkdirs! fs "/out")
    (write-file! fs doc "")
    (write-json-file! fs (feature/feature-path "/out")
                     {"done_documentation" doc})
    (write-dag fs "/out")
    (is (thrown-with-msg? Exception #"durable 'id'"
          (ri/validate-revision-integrity {:fs fs} "/out")))))

(deftest bad-id-format-fails
  (let [fs (make-fs)]
    (valid-feature fs "/out" :feature-id "bad-id-format")
    (write-dag fs "/out")
    (is (thrown-with-msg? Exception #"feat-YYYYMMDD"
          (ri/validate-revision-integrity {:fs fs} "/out")))))

(deftest missing-done-documentation-fails
  (let [fs (make-fs)
        fid "feat-20261110-test-slug-abc123"]
    (io/mkdirs! fs "/out")
    (write-json-file! fs (feature/feature-path "/out") {"id" fid})
    (write-dag fs "/out")
    (is (thrown-with-msg? Exception #"done_documentation"
          (ri/validate-revision-integrity {:fs fs} "/out")))))

(deftest done-documentation-mismatch-fails
  (let [fs (make-fs)
        fid "feat-20261110-test-slug-abc123"
        doc "/out/wrong-id-done.md"]
    (io/mkdirs! fs "/out")
    (write-file! fs doc "")
    (write-json-file! fs (feature/feature-path "/out")
                     {"id" fid "done_documentation" doc})
    (write-dag fs "/out")
    (is (thrown-with-msg? Exception #"done_documentation"
          (ri/validate-revision-integrity {:fs fs} "/out")))))

(deftest parent-output-lineage-passes
  (let [fs (make-fs)]
    (valid-feature fs "/out/parent")
    (write-dag fs "/out/parent")
    (valid-feature fs "/out")
    (write-dag fs "/out")
    (write-file! fs "/out/parent-output-directory" "/out/parent\n")
    (ri/validate-revision-integrity {:fs fs} "/out")))

(deftest bad-parent-output-lineage-fails
  (let [fs (make-fs)]
    (io/mkdirs! fs "/out/parent")
    (valid-feature fs "/out")
    (write-dag fs "/out")
    (write-file! fs "/out/parent-output-directory" "/out/parent\n")
    (is (thrown-with-msg? Exception #"no valid feature.json"
          (ri/validate-revision-integrity {:fs fs} "/out")))))

(deftest empty-parent-output-file-fails
  (let [fs (make-fs)]
    (valid-feature fs "/out")
    (write-dag fs "/out")
    (write-file! fs "/out/parent-output-directory" "\n")
    (is (thrown-with-msg? Exception #"empty"
          (ri/validate-revision-integrity {:fs fs} "/out")))))

;; ---------------------------------------------------------------------------
;; Revision limits tests (TestRevisionLimits)
;; ---------------------------------------------------------------------------

(deftest no-limits-file-passes
  (let [fs (make-fs)]
    (valid-feature fs "/out")
    (write-dag fs "/out")
    (ri/validate-revision-integrity {:fs fs} "/out")))

(deftest valid-limits-passes
  (let [fs (make-fs)]
    (valid-feature fs "/out")
    (write-dag fs "/out")
    (write-json-file! fs (ri/revision-limits-path "/out")
                     {"brief_only_revisions" ["r1" "r2"]
                      "decomposition_revisions" ["r1"]})
    (ri/validate-revision-integrity {:fs fs} "/out")))

(deftest excess-brief-only-revisions-fails
  (let [fs (make-fs)]
    (valid-feature fs "/out")
    (write-dag fs "/out")
    (write-json-file! fs (ri/revision-limits-path "/out")
                     {"brief_only_revisions" ["r1" "r2" "r3"]
                      "decomposition_revisions" []})
    (is (thrown-with-msg? Exception #"2 brief-only"
          (ri/validate-revision-integrity {:fs fs} "/out")))))

(deftest excess-decomposition-revisions-fails
  (let [fs (make-fs)]
    (valid-feature fs "/out")
    (write-dag fs "/out")
    (write-json-file! fs (ri/revision-limits-path "/out")
                     {"brief_only_revisions" []
                      "decomposition_revisions" ["r1" "r2" "r3"]})
    (is (thrown-with-msg? Exception #"2 decomposition"
          (ri/validate-revision-integrity {:fs fs} "/out")))))

(deftest revision-id-format-fails
  (let [fs (make-fs)]
    (valid-feature fs "/out")
    (write-dag fs "/out")
    (write-json-file! fs (ri/revision-limits-path "/out")
                     {"brief_only_revisions" ["x1"]
                      "decomposition_revisions" []})
    (is (thrown-with-msg? Exception #"must start with 'r'"
          (ri/validate-revision-integrity {:fs fs} "/out")))))

(deftest exception-file-exists-passes
  (let [fs (make-fs)]
    (valid-feature fs "/out")
    (write-dag fs "/out")
    (write-file! fs "/out/exception-approval.md" "approved\n")
    (write-json-file! fs (ri/revision-limits-path "/out")
                     {"brief_only_revisions" ["r1" "r2" "r3"]
                      "decomposition_revisions" []
                      "exception" "exception-approval.md"})
    (ri/validate-revision-integrity {:fs fs} "/out")))

(deftest exception-file-missing-fails
  (let [fs (make-fs)]
    (valid-feature fs "/out")
    (write-dag fs "/out")
    (write-json-file! fs (ri/revision-limits-path "/out")
                     {"brief_only_revisions" ["r1" "r2" "r3"]
                      "decomposition_revisions" []
                      "exception" "missing-file.md"})
    (is (thrown-with-msg? Exception #"does not exist"
          (ri/validate-revision-integrity {:fs fs} "/out")))))

(deftest limits-not-lists-fails
  (let [fs (make-fs)]
    (valid-feature fs "/out")
    (write-dag fs "/out")
    (write-json-file! fs (ri/revision-limits-path "/out")
                     {"brief_only_revisions" "r1"
                      "decomposition_revisions" []})
    (is (thrown-with-msg? Exception #"must be lists"
          (ri/validate-revision-integrity {:fs fs} "/out")))))

;; ---------------------------------------------------------------------------
;; Reference consistency tests (TestReferenceConsistency)
;; ---------------------------------------------------------------------------

(deftest valid-references-passes
  (let [fs (make-fs)]
    (valid-feature fs "/out")
    (write-dag fs "/out")
    (ri/validate-revision-integrity {:fs fs} "/out")))

(deftest missing-done-documentation-file-fails
  (let [fs (make-fs)
        fid "feat-20261110-test-slug-abc123"
        doc (str "/out/" fid "-done.md")]
    (io/mkdirs! fs "/out")
    (write-json-file! fs (feature/feature-path "/out")
                     {"id" fid "done_documentation" doc})
    (write-dag fs "/out")
    (is (thrown-with-msg? Exception #"does not exist"
          (ri/validate-revision-integrity {:fs fs} "/out")))))

;; ---------------------------------------------------------------------------
;; Criteria drift tests (TestCriteriaDrift)
;; ---------------------------------------------------------------------------

(deftest no-drift-file-passes
  (let [fs (make-fs)]
    (valid-feature fs "/out")
    (write-dag fs "/out")
    (ri/validate-revision-integrity {:fs fs} "/out")))

(deftest no-drift-passes
  (let [fs (make-fs)]
    (valid-feature fs "/out")
    (write-dag fs "/out")
    (write-json-file! fs (ri/criteria-drift-path "/out")
                     {"criteria" {"response_time"
                                  {"planned" "<200ms" "actual" "<200ms" "drift_detected" false}}})
    (ri/validate-revision-integrity {:fs fs} "/out")))

(deftest drift-with-resolution-passes
  (let [fs (make-fs)]
    (valid-feature fs "/out")
    (write-dag fs "/out")
    (write-json-file! fs (ri/criteria-drift-path "/out")
                     {"criteria" {"response_time"
                                  {"planned" "<200ms" "actual" "<500ms"
                                   "drift_detected" true
                                   "resolution" "Accepted: throughput trumps latency for this feature"}}})
    (ri/validate-revision-integrity {:fs fs} "/out")))

(deftest drift-without-detection-fails
  (let [fs (make-fs)]
    (valid-feature fs "/out")
    (write-dag fs "/out")
    (write-json-file! fs (ri/criteria-drift-path "/out")
                     {"criteria" {"response_time"
                                  {"planned" "<200ms" "actual" "<500ms"
                                   "drift_detected" false}}})
    (is (thrown-with-msg? Exception #"drift_detected is false"
          (ri/validate-revision-integrity {:fs fs} "/out")))))

(deftest drift-without-resolution-fails
  (let [fs (make-fs)]
    (valid-feature fs "/out")
    (write-dag fs "/out")
    (write-json-file! fs (ri/criteria-drift-path "/out")
                     {"criteria" {"response_time"
                                  {"planned" "<200ms" "actual" "<500ms"
                                   "drift_detected" true}}})
    (is (thrown-with-msg? Exception #"without a resolution"
          (ri/validate-revision-integrity {:fs fs} "/out")))))

(deftest criteria-not-a-dict-fails
  (let [fs (make-fs)]
    (valid-feature fs "/out")
    (write-dag fs "/out")
    (write-json-file! fs (ri/criteria-drift-path "/out")
                     {"criteria" "not-a-dict"})
    (is (thrown-with-msg? Exception #"must have a 'criteria' object"
          (ri/validate-revision-integrity {:fs fs} "/out")))))

(deftest entry-not-a-dict-fails
  (let [fs (make-fs)]
    (valid-feature fs "/out")
    (write-dag fs "/out")
    (write-json-file! fs (ri/criteria-drift-path "/out")
                     {"criteria" {"response_time" "string-not-dict"}})
    (is (thrown-with-msg? Exception #"must be an object"
          (ri/validate-revision-integrity {:fs fs} "/out")))))

;; ---------------------------------------------------------------------------
;; Coverage acceptance tests (TestCoverageAcceptance)
;; ---------------------------------------------------------------------------

(deftest no-acceptance-file-passes
  (let [fs (make-fs)]
    (valid-feature fs "/out")
    (write-dag fs "/out")
    (ri/validate-revision-integrity {:fs fs} "/out")))

(deftest valid-acceptance-passes
  (let [fs (make-fs)]
    (valid-feature fs "/out")
    (write-dag fs "/out")
    (write-json-file! fs (ri/coverage-acceptance-path "/out")
                     {"decisions"
                      [{"parent_node" "a" "child_node" "b" "accepted" true
                        "rationale" "b covers the edge case a missed"}]})
    (ri/validate-revision-integrity {:fs fs} "/out")))

(deftest missing-decisions-list-fails
  (let [fs (make-fs)]
    (valid-feature fs "/out")
    (write-dag fs "/out")
    (write-json-file! fs (ri/coverage-acceptance-path "/out") {})
    (is (thrown-with-msg? Exception #"'decisions' list"
          (ri/validate-revision-integrity {:fs fs} "/out")))))

(deftest decision-missing-fields-fails
  (let [fs (make-fs)]
    (valid-feature fs "/out")
    (write-dag fs "/out")
    (write-json-file! fs (ri/coverage-acceptance-path "/out")
                     {"decisions"
                      [{"parent_node" "a" "child_node" "b"}]})
    (is (thrown-with-msg? Exception #"missing"
          (ri/validate-revision-integrity {:fs fs} "/out")))))

(deftest accepted-not-boolean-fails
  (let [fs (make-fs)]
    (valid-feature fs "/out")
    (write-dag fs "/out")
    (write-json-file! fs (ri/coverage-acceptance-path "/out")
                     {"decisions"
                      [{"parent_node" "a" "child_node" "b" "accepted" "yes"
                        "rationale" "ok"}]})
    (is (thrown-with-msg? Exception #"boolean"
          (ri/validate-revision-integrity {:fs fs} "/out")))))

;; ---------------------------------------------------------------------------
;; Tuning provenance tests (TestTuningProvenance)
;; ---------------------------------------------------------------------------

(deftest no-tuning-file-passes
  (let [fs (make-fs)]
    (valid-feature fs "/out")
    (write-dag fs "/out")
    (ri/validate-revision-integrity {:fs fs} "/out")))

(deftest valid-tuning-passes
  (let [fs (make-fs)]
    (valid-feature fs "/out")
    (write-dag fs "/out")
    (write-json-file! fs (ri/tuning-provenance-path "/out")
                     {"tuning_parameters" {"temperature" 0.7 "top_p" 0.9}
                      "user_approved" true
                      "approved_at" "2026-11-10T12:00:00+00:00"})
    (ri/validate-revision-integrity {:fs fs} "/out")))

(deftest missing-tuning-parameters-fails
  (let [fs (make-fs)]
    (valid-feature fs "/out")
    (write-dag fs "/out")
    (write-json-file! fs (ri/tuning-provenance-path "/out")
                     {"user_approved" true
                      "approved_at" "2026-11-10T12:00:00+00:00"})
    (is (thrown-with-msg? Exception #"tuning_parameters"
          (ri/validate-revision-integrity {:fs fs} "/out")))))

(deftest missing-user-approved-fails
  (let [fs (make-fs)]
    (valid-feature fs "/out")
    (write-dag fs "/out")
    (write-json-file! fs (ri/tuning-provenance-path "/out")
                     {"tuning_parameters" {"temperature" 0.7}
                      "approved_at" "2026-11-10T12:00:00+00:00"})
    (is (thrown-with-msg? Exception #"user_approved"
          (ri/validate-revision-integrity {:fs fs} "/out")))))

(deftest missing-approved-at-fails
  (let [fs (make-fs)]
    (valid-feature fs "/out")
    (write-dag fs "/out")
    (write-json-file! fs (ri/tuning-provenance-path "/out")
                     {"tuning_parameters" {"temperature" 0.7}
                      "user_approved" true})
    (is (thrown-with-msg? Exception #"approved_at"
          (ri/validate-revision-integrity {:fs fs} "/out")))))
(deftest pre-dispatch-check-tolerates-missing-done-documentation
  (let [fs (make-fs)
        fid "feat-20261110-test-slug-abc123"
        doc (str "/out/" fid "-done.md")]
    (io/mkdirs! fs "/out")
    (write-json-file! fs (feature/feature-path "/out")
                     {"id" fid "done_documentation" doc})
    (write-dag fs "/out")
    (is (some? (ri/validate-revision-integrity {:fs fs} "/out" {:done-doc-optional? true})))
    (is (thrown-with-msg? Exception #"does not exist"
          (ri/validate-revision-integrity {:fs fs} "/out")))))

;; ---------------------------------------------------------------------------
;; Ordered side-effect characterization (baseline fake's effect log)
;; ---------------------------------------------------------------------------

(deftest validate-revision-integrity-probes-exactly-the-documented-paths-in-order
  (let [{:keys [filesystem] :as fake} (fakes/fake-filesystem)
        fid "feat-20261110-test-slug-abc123"
        done-doc (str "/out/" fid "-done.md")]
    (valid-feature filesystem "/out")
    (write-dag filesystem "/out")
    (let [mark (count (fakes/effect-log fake))]
      (is (= {"id" fid "task" "test task" "done_documentation" done-doc}
             (select-keys (ri/validate-revision-integrity {:fs filesystem} "/out")
                          ["id" "task" "done_documentation"])))
      (is (= [[:exists "/out/feature.json"]
              [:read "/out/feature.json"]
              [:exists "/out/parent-output-directory"]
              [:exists "/out/revision-limits.json"]
              [:exists "/out/parent-output-directory"]
              [:exists "/out/revision-limits.json"]
              [:exists "/out/criteria-drift.json"]
              [:exists "/out/coverage-acceptance.json"]
              [:exists "/out/tuning-provenance.json"]
              [:exists "/out/feature.json"]
              [:exists done-doc]
              [:exists "/out/criteria-drift.json"]
              [:exists "/out/coverage-acceptance.json"]
              [:exists "/out/tuning-provenance.json"]]
             (vec (drop mark (fakes/effect-log fake))))
          "every check probes exactly the documented paths, in order; no unexpected reads"))))

(deftest missing-feature-json-probes-without-reading
  (let [{:keys [filesystem] :as fake} (fakes/fake-filesystem)]
    (write-dag filesystem "/out")
    (let [mark (count (fakes/effect-log fake))]
      (is (thrown-with-msg? Exception #"missing or empty"
            (ri/validate-revision-integrity {:fs filesystem} "/out")))
      (is (= [[:exists "/out/feature.json"]]
             (vec (drop mark (fakes/effect-log fake))))
          "an absent feature.json is probed with exists? and never read"))))
