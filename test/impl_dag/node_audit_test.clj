(ns impl-dag.node-audit-test
  "Tests for impl-dag.node-audit — write-scope auditing and structured verdict
  gating.  Ports the intent of salvage test_impl_dag.py TestWriteScopeAuditing
  and TestNodeVerdict (lines 791-930)."
  (:require [clojure.string :as str]
            [clojure.test :refer [deftest is]]
            [impl-dag.feature :as feature]
            [impl-dag.node-audit :as audit]
            [impl-dag.prompts :as prompts]
            [observability.fakes :as fakes]
            [observability.io :as io]))

;; ---------------------------------------------------------------------------
;; Helpers
;; ---------------------------------------------------------------------------

(defn- make-system
  "Create a fresh fake-filesystem system for a test."
  []
  {:fs (:filesystem (fakes/fake-filesystem))})

(defn- write-file!
  "Write content to a path in the fake filesystem."
  [system path content]
  (io/write-atomic! (:fs system) path content))

(defn- write-json-file!
  "Write JSON content to a path in the fake filesystem."
  [system path value]
  (feature/write-json system path value))

;; ---------------------------------------------------------------------------
;; Write-scope auditing
;; ---------------------------------------------------------------------------

(deftest audit-node-writes-pass
  (let [system (make-system)]
    (write-file! system "/out/x" "")
    (io/mkdirs! (:fs system) "/out/y")
    (audit/audit-node-writes system "/out" "a" ["x" "y"])))

(deftest audit-node-writes-missing
  (let [system (make-system)]
    (write-file! system "/out/x" "")
    (is (thrown-with-msg? Exception #"declared write"
          (audit/audit-node-writes system "/out" "a" ["x" "missing"])))))

(deftest audit-wave-no-violations
  (let [system (make-system)]
    (write-file! system "/out/x" "")
    (write-file! system "/out/y" "")
    (audit/audit-wave-write-scopes system "/out" ["a" "b"]
                                   {"a" {"writes" ["x"]} "b" {"writes" ["y"]}})))

(deftest audit-wave-unambiguous-attribution
  (let [system (make-system)]
    (io/mkdirs! (:fs system) "/out/src")
    (is (thrown-with-msg? Exception #"wrote outside"
          (audit/audit-wave-write-scopes system "/out" ["a" "b"]
                                        {"a" {"writes" ["src"]}
                                         "b" {"writes" ["src/x.py"]}})))))

(deftest audit-wave-ambiguous-stops
  (let [system (make-system)]
    (write-file! system "/out/shared" "")
    (is (thrown-with-msg? Exception #"ambiguous"
          (audit/audit-wave-write-scopes system "/out" ["a" "b"]
                                        {"a" {"writes" ["shared"]}
                                         "b" {"writes" ["shared"]}})))))

(deftest audit-wave-empty-wave
  (let [system (make-system)]
    (audit/audit-wave-write-scopes system "/out" [] {})))

;; ---------------------------------------------------------------------------
;; Structured verdict tests
;; ---------------------------------------------------------------------------

(defn- valid-verdict
  "Write a valid verdict.json for a node.  Accepts overrides for any field."
  [system out-dir node-id & {:as overrides}]
  (let [verdict (merge {"checks" [{"what" "test check" "observed" "pass" "passed" true}]
                        "changed_files" ["file1.py"]
                        "remaining_issues" []}
                       overrides)
        vpath (feature/node-verdict-path out-dir node-id)]
    (io/mkdirs! (:fs system) (feature/node-dir out-dir node-id))
    (write-json-file! system vpath verdict)
    vpath))

(deftest valid-verdict-passes
  (let [system (make-system)]
    (valid-verdict system "/out" "a")
    (audit/check-node-verdict system "/out" "a")))

(deftest missing-verdict-fails
  (let [system (make-system)]
    (is (thrown-with-msg? Exception #"contract failure"
          (audit/check-node-verdict system "/out" "a")))))

(deftest invalid-json-verdict-fails
  (let [system (make-system)]
    (io/mkdirs! (:fs system) "/out/a")
    (write-file! system "/out/a/verdict.json" "not json")
    (is (thrown-with-msg? Exception #"invalid JSON"
          (audit/check-node-verdict system "/out" "a")))))

(deftest no-checks-list-fails
  (let [system (make-system)]
    (valid-verdict system "/out" "a" "checks" "not-a-list")
    (is (thrown-with-msg? Exception #"no 'checks' list"
          (audit/check-node-verdict system "/out" "a")))))

(deftest empty-checks-fails
  (let [system (make-system)]
    (valid-verdict system "/out" "a" "checks" [])
    (is (thrown-with-msg? Exception #"no 'checks' list"
          (audit/check-node-verdict system "/out" "a")))))

(deftest no-positive-evidence-fails
  (let [system (make-system)]
    (valid-verdict system "/out" "a" "checks" [{"what" "test" "observed" "fail" "passed" false}])
    (is (thrown-with-msg? Exception #"no positive acceptance evidence"
          (audit/check-node-verdict system "/out" "a")))))

(deftest missing-changed-files-fails
  (let [system (make-system)]
    (valid-verdict system "/out" "a" "changed_files" "not-a-list")
    (is (thrown-with-msg? Exception #"missing 'changed_files'"
          (audit/check-node-verdict system "/out" "a")))))

(deftest missing-remaining-issues-fails
  (let [system (make-system)]
    (valid-verdict system "/out" "a" "remaining_issues" "not-a-list")
    (is (thrown-with-msg? Exception #"missing 'remaining_issues'"
          (audit/check-node-verdict system "/out" "a")))))

(deftest all-verdicts-pass
  (let [system (make-system)]
    (valid-verdict system "/out" "a")
    (valid-verdict system "/out" "b")
    (audit/check-all-node-verdicts system "/out" ["a" "b"])))

(deftest all-verdicts-one-fails
  (let [system (make-system)]
    (valid-verdict system "/out" "a")
    (is (thrown-with-msg? Exception #"contract failure"
          (audit/check-all-node-verdicts system "/out" ["a" "b"])))))

(deftest verdict-with-empty-remaining-issues
  (let [system (make-system)]
    (valid-verdict system "/out" "a" "remaining_issues" [])
    (audit/check-node-verdict system "/out" "a")))

(deftest verdict-with-multiple-checks-some-passed
  (let [system (make-system)]
    (valid-verdict system "/out" "a" "checks" [{"what" "check1" "observed" "fail" "passed" false}
                                               {"what" "check2" "observed" "pass" "passed" true}])
    (audit/check-node-verdict system "/out" "a")))

;; ---------------------------------------------------------------------------
;; node-common 8-arity tests
;; ---------------------------------------------------------------------------

(deftest node-common-8-arity-with-nil-equals-7-arity
  (let [seven (prompts/node-common "fid" "T" "/f.md" "n1" "brief" ["w"] ["/d"])
        eight (prompts/node-common "fid" "T" "/f.md" "n1" "brief" ["w"] ["/d"] nil)]
    (is (= seven eight))))

(deftest node-common-8-arity-with-path-contains-path
  (let [text (prompts/node-common "fid" "T" "/f.md" "n1" "brief" ["w"] ["/d"] "/out/n1/verdict.json")]
    (is (str/includes? text prompts/VERDICT_PATH_MARKER))
    (is (str/includes? text "/out/n1/verdict.json"))
    (is (str/includes? text "checks"))
    (is (str/includes? text "changed_files"))
    (is (str/includes? text "remaining_issues"))))
(deftest wave-audit-ignores-overlap-between-dependent-nodes
  (let [system (make-system)
        nodes {"a" {"deps" [] "writes" ["src"]}
               "b" {"deps" ["a"] "writes" ["src/x.clj"]}}]
    (io/mkdirs! (:fs system) "/o/src")
    (is (nil? (audit/audit-wave-write-scopes system "/o" ["a" "b"] nodes)))
    (is (thrown-with-msg? Exception #"wrote outside its declared scope"
          (audit/audit-wave-write-scopes system "/o" ["a" "b"]
                                       (assoc-in nodes ["b" "deps"] []))))))
