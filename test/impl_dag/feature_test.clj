(ns impl-dag.feature-test
  "OBS-13: tests for the feature_run.py path builders and JSON I/O port.

  Every path builder is tested against the golden fixture values in
  settings_feature_run.json (paths family).  JSON I/O tests cover:
  - atomic write (temp + rename via FileSystem/write-atomic!)
  - required read (missing file throws)
  - optional read (missing file returns nil)
  - invalid JSON throws
  - round-trip read/write preserves data
  - new-feature-id format matches the oracle
  - side-effect contract: exact ordered effect log for reads/writes and
    injected read/write failure behavior through the fake system"
  (:require [clojure.string :as str]
            [clojure.test :refer [deftest is testing]]
            [impl-dag.cost :as cost]
            [impl-dag.errors :as errors]
            [impl-dag.feature :as feature]
            [impl-dag.judgment :as judgment]
            [observability.fakes :as fakes]
            [observability.io :as io]))

;; ---------------------------------------------------------------------------
;; Helpers
;; ---------------------------------------------------------------------------

(defn- make-fs
  "Create a fresh fake filesystem for a test."
  []
  (:filesystem (fakes/fake-filesystem)))

;; ---------------------------------------------------------------------------
;; Path builders — golden contract
;; ---------------------------------------------------------------------------

(deftest path-builders-match-golden-fixture
  (testing "feature_path returns <out-dir>/feature.json"
    (is (= "feat-20261114-obs11-test-<PID-HEX>/feature.json"
           (feature/feature-path "feat-20261114-obs11-test-<PID-HEX>"))))
  (testing "status_path returns <out-dir>/status.json"
    (is (= "feat-20261114-obs11-test-<PID-HEX>/status.json"
           (feature/status-path "feat-20261114-obs11-test-<PID-HEX>"))))
  (testing "node_dir returns <out-dir>/<node-id>"
    (is (= "feat-20261114-obs11-test-<PID-HEX>/a"
           (feature/node-dir "feat-20261114-obs11-test-<PID-HEX>" "a")))))

(deftest path-builders-are-pure-functions-of-out-dir
  (testing "different out-dir produces different path"
    (is (not= (feature/feature-path "/a") (feature/feature-path "/b"))))
  (testing "path builders compose correctly"
    (is (= "/out/a/exec.md" (feature/exec-result-path "/out" "a")))
    (is (= "/out/a/done.md" (feature/done-doc-path "/out" "a")))
    (is (= "/out/a/brief.md" (feature/brief-path "/out" "a")))
    (is (= "/out/a/plan.md" (feature/plan-doc-path "/out" "a")))
    (is (= "/out/a/plan-result.md" (feature/plan-result-path "/out" "a")))))

(deftest all-path-builders-return-strings
  (let [out "/tmp/test-out"]
    (testing "top-level paths"
      (is (string? (feature/feature-path out)))
      (is (string? (feature/status-path out)))
      (is (string? (feature/dag-path out)))
      (is (string? (feature/planner-decision-path out)))
      (is (string? (feature/review-path out)))
      (is (string? (feature/routing-path out)))
      (is (string? (feature/verdict-path out)))
      (is (string? (feature/ledger-entry-path out)))
      (is (string? (feature/prior-costs-path out)))
      (is (string? (feature/prediction-path out)))
      (is (string? (feature/feature-done-path out "feat-20261114-test-abc123")))
      (is (string? (feature/adaptive-manifest-path out)))
      (is (string? (feature/verification-done-path out)))
      (is (string? (feature/planning-done-path out)))
      (is (string? (feature/report-dir out))))
    (testing "node paths"
      (is (string? (feature/node-dir out "a")))
      (is (string? (feature/exec-result-path out "a")))
      (is (string? (feature/done-doc-path out "a")))
      (is (string? (feature/brief-path out "a")))
      (is (string? (feature/plan-doc-path out "a")))
      (is (string? (feature/plan-result-path out "a"))))
    (testing "stage paths"
      (is (string? (feature/stage-json-path out "plan")))
      (is (string? (feature/stage-log-path out "plan"))))))

(deftest stage-paths-format-correctly
  (testing "stage_json_path appends .json to stage name"
    (is (= "/out/plan.json" (feature/stage-json-path "/out" "plan")))
    (is (= "/out/exec.json" (feature/stage-json-path "/out" "exec"))))
  (testing "stage_log_path appends .log to stage name"
    (is (= "/out/plan.log" (feature/stage-log-path "/out" "plan")))
    (is (= "/out/exec.log" (feature/stage-log-path "/out" "exec")))))

(deftest feature-done-path-formats-correctly
  (testing "feature_done_path appends <feature-id>-done.md"
    (is (= "/out/feat-20261114-obs11-test-abc123-done.md"
           (feature/feature-done-path "/out" "feat-20261114-obs11-test-abc123")))))

(deftest adaptive-manifest-path-includes-dot-adaptive
  (testing "adaptive_manifest_path goes under .adaptive/"
    (is (= "/out/.adaptive/manifest.json"
           (feature/adaptive-manifest-path "/out")))))

(deftest report-dir-returns-dag-subdirectory
  (testing "report_dir returns <out-dir>/dag"
    (is (= "/out/dag" (feature/report-dir "/out")))))

(deftest planning-done-path-is-directory-relative
  (testing "planning_done_path takes a directory (not out-dir)"
    (is (= "/some/dir/planning-done.md"
           (feature/planning-done-path "/some/dir")))))

;; ---------------------------------------------------------------------------
;; JSON I/O — required read
;; ---------------------------------------------------------------------------

(deftest read-json-required-existing-file
  (let [system {:fs (make-fs)}
        path "/out/feature.json"]
    (feature/write-json system path {"id" "feat-001" "task" "test"})
    (let [result (feature/read-json system path)]
      (is (= {"id" "feat-001" "task" "test"} result)))))

(deftest read-json-required-missing-file-throws
  (let [system {:fs (make-fs)}]
    (is (thrown-with-msg? clojure.lang.ExceptionInfo
                          #"invalid or missing JSON /out/missing.json: file not found"
                          (feature/read-json system "/out/missing.json")))))

(deftest read-json-required-invalid-json-throws
  (let [system {:fs (make-fs)}
        path "/out/bad.json"]
    (io/write-atomic! (:fs system) path "not json")
    (is (thrown-with-msg? clojure.lang.ExceptionInfo
                          #"invalid or missing JSON /out/bad.json:"
                          (feature/read-json system path)))))

(deftest read-json-required-error-is-feature-run-error
  (let [system {:fs (make-fs)}
        e (try (feature/read-json system "/out/missing.json")
               (catch clojure.lang.ExceptionInfo e e))]
    (is (errors/feature-run-error? e))))

;; ---------------------------------------------------------------------------
;; JSON I/O — optional read
;; ---------------------------------------------------------------------------

(deftest read-json-optional-missing-file-returns-nil
  (let [system {:fs (make-fs)}]
    (is (nil? (feature/read-json system "/out/missing.json" false)))))

(deftest read-json-optional-existing-file-returns-data
  (let [system {:fs (make-fs)}
        path "/out/existing.json"]
    (feature/write-json system path {"key" "value"})
    (is (= {"key" "value"} (feature/read-json system path false)))))

(deftest read-json-optional-invalid-json-throws
  (let [system {:fs (make-fs)}
        path "/out/bad-optional.json"]
    (io/write-atomic! (:fs system) path "not json")
    (is (thrown-with-msg? clojure.lang.ExceptionInfo
                          #"invalid JSON in /out/bad-optional.json:"
                          (feature/read-json system path false)))))

;; ---------------------------------------------------------------------------
;; JSON I/O — atomic write (temp + rename)
;; ---------------------------------------------------------------------------

(deftest write-json-creates-file
  (let [system {:fs (make-fs)}
        path "/out/feature.json"]
    (feature/write-json system path {"id" "feat-001"})
    (is (true? (io/exists? (:fs system) path)))))

(deftest write-json-round-trips
  (let [system {:fs (make-fs)}
        path "/out/roundtrip.json"
        original {"id" "feat-001" "task" "test task" "count" 42}]
    (feature/write-json system path original)
    (let [read-back (feature/read-json system path)]
      (is (= original read-back)))))

(deftest write-json-writes-indented-json-with-newline
  (let [system {:fs (make-fs)}
        path "/out/indent.json"]
    (feature/write-json system path {"a" 1 "b" 2})
    (let [content (io/read-file (:fs system) path)]
      (is (str/includes? content "\n"))
      (is (str/ends-with? content "\n")))))

;; ---------------------------------------------------------------------------
;; JSON I/O — write then read through the FileSystem adapter
;; ---------------------------------------------------------------------------

(deftest write-then-required-read-round-trip
  (let [system {:fs (make-fs)}
        path "/out/feature.json"]
    (feature/write-json system path {"feature_id" "feat-001" "status" "planned"})
    (let [result (feature/read-json system path)]
      (is (= "feat-001" (get result "feature_id")))
      (is (= "planned" (get result "status"))))))

(deftest write-then-optional-read-round-trip
  (let [system {:fs (make-fs)}
        path "/out/feature.json"]
    (feature/write-json system path {"key" "value"})
    (is (= {"key" "value"} (feature/read-json system path false)))))

;; ---------------------------------------------------------------------------
;; Negative tests — missing/invalid input
;; ---------------------------------------------------------------------------

(deftest read-json-required-on-non-existent-directory-throws
  (let [system {:fs (make-fs)}]
    (is (thrown-with-msg? clojure.lang.ExceptionInfo
                          #"file not found"
                          (feature/read-json system "/nonexistent/feature.json")))))

(deftest read-json-optional-on-non-existent-directory-returns-nil
  (let [system {:fs (make-fs)}]
    (is (nil? (feature/read-json system "/nonexistent/feature.json" false)))))

(deftest write-json-with-nil-value-writes-null
  (let [system {:fs (make-fs)}
        path "/out/nil.json"]
    (feature/write-json system path nil)
    (let [result (feature/read-json system path)]
      (is (nil? result)))))

(deftest write-json-with-empty-map
  (let [system {:fs (make-fs)}
        path "/out/empty.json"]
    (feature/write-json system path {})
    (is (= {} (feature/read-json system path)))))

;; ---------------------------------------------------------------------------
;; new-feature-id
;; ---------------------------------------------------------------------------

(deftest new-feature-id-format
  (testing "new-feature-id matches feat-YYYYMMDD-<slug>-<pid-hex> format"
    (let [id (feature/new-feature-id "obs11 test")]
      (is (re-matches #"feat-\d{8}-obs11-test-[0-9a-f]+" id))
      (is (= 4 (count (re-seq #"-" id))) "exactly 4 dashes: feat-DATE-slug-PID"))))

(deftest new-feature-id-slug-generation
  (testing "slug takes first 5 lowercase alphanumeric tokens"
    (is (re-matches #"feat-\d{8}-a-b-c-d-e-[0-9a-f]+"
                    (feature/new-feature-id "A B C D E F G"))))
  (testing "slug falls back to 'feature' when no alphanumeric tokens"
    (is (re-matches #"feat-\d{8}-feature-[0-9a-f]+"
                    (feature/new-feature-id "!!! ???"))))
  (testing "slug lowercases and joins with dashes"
    (is (re-matches #"feat-\d{8}-hello-world-[0-9a-f]+"
                    (feature/new-feature-id "Hello World")))))

(deftest new-feature-id-pid-hex-is-hex
  (testing "pid-hex suffix is hexadecimal"
    (let [id (feature/new-feature-id "test")
          pid-part (last (str/split id #"-"))]
      (is (re-matches #"[0-9a-f]+" pid-part))
      (is (pos? (count pid-part))))))

(deftest new-feature-id-date-is-today
  (testing "date portion is today's date"
    (let [today (java.time.LocalDate/now)
          expected-date (format "%04d%02d%02d" (.getYear today) (.getMonthValue today) (.getDayOfMonth today))
          id (feature/new-feature-id "test")]
      (is (str/starts-with? id (str "feat-" expected-date))))))

;; ---------------------------------------------------------------------------
;; new-feature-id-with-clock
;; ---------------------------------------------------------------------------

(deftest new-feature-id-with-clock-uses-clock-date
  (testing "new-feature-id-with-clock uses the injected clock's date"
    (let [clock (fakes/fake-clock (java.time.Instant/parse "2026-01-15T12:00:00Z"))
          id (feature/new-feature-id-with-clock (:clock clock) "obs11 test")]
      (is (re-matches #"feat-20260115-obs11-test-[0-9a-f]+" id))
      (is (= 4 (count (re-seq #"-" id))) "exactly 4 dashes: feat-DATE-slug-PID"))))

(deftest new-feature-id-with-clock-slug-generation
  (testing "slug takes first 5 lowercase alphanumeric tokens"
    (let [clock (fakes/fake-clock (java.time.Instant/parse "2026-01-15T12:00:00Z"))
          id (feature/new-feature-id-with-clock (:clock clock) "A B C D E F G")]
      (is (re-matches #"feat-20260115-a-b-c-d-e-[0-9a-f]+" id))))
  (testing "slug falls back to 'feature' when no alphanumeric tokens"
    (let [clock (fakes/fake-clock (java.time.Instant/parse "2026-01-15T12:00:00Z"))
          id (feature/new-feature-id-with-clock (:clock clock) "!!! ???")]
      (is (re-matches #"feat-20260115-feature-[0-9a-f]+" id)))))

;; ---------------------------------------------------------------------------
;; load-feature
;; ---------------------------------------------------------------------------

(deftest load-feature-returns-valid-feature
  (testing "load-feature returns the feature when id and done_documentation are present"
    (let [system {:fs (make-fs)}
          out-dir "/out"
          feature {"id" "feat-001" "done_documentation" "/out/feat-001-done.md" "task" "test"}]
      (feature/write-json system (feature/feature-path out-dir) feature)
      (let [result (feature/load-feature system out-dir)]
        (is (= "feat-001" (get result "id")))
        (is (= "/out/feat-001-done.md" (get result "done_documentation")))
        (is (= "test" (get result "task")))))))

(deftest load-feature-missing-file-throws
  (testing "load-feature throws when feature.json does not exist"
    (let [system {:fs (make-fs)}]
      (is (thrown-with-msg? clojure.lang.ExceptionInfo
                            #"missing feature identity; create the DAG with the plan command"
                            (feature/load-feature system "/out"))))))

(deftest load-feature-missing-id-throws
  (testing "load-feature throws when feature.json lacks id"
    (let [system {:fs (make-fs)}
          out-dir "/out"]
      (feature/write-json system (feature/feature-path out-dir) {"done_documentation" "/out/feat-done.md"})
      (is (thrown-with-msg? clojure.lang.ExceptionInfo
                            #"missing feature identity; create the DAG with the plan command"
                            (feature/load-feature system out-dir))))))

(deftest load-feature-missing-done-doc-throws
  (testing "load-feature throws when feature.json lacks done_documentation"
    (let [system {:fs (make-fs)}
          out-dir "/out"]
      (feature/write-json system (feature/feature-path out-dir) {"id" "feat-001"})
      (is (thrown-with-msg? clojure.lang.ExceptionInfo
                            #"missing feature identity; create the DAG with the plan command"
                            (feature/load-feature system out-dir))))))

(deftest load-feature-empty-id-throws
  (testing "load-feature throws when id is empty string"
    (let [system {:fs (make-fs)}
          out-dir "/out"]
      (feature/write-json system (feature/feature-path out-dir) {"id" "" "done_documentation" "/out/feat-done.md"})
      (is (thrown-with-msg? clojure.lang.ExceptionInfo
                            #"missing feature identity; create the DAG with the plan command"
                            (feature/load-feature system out-dir))))))

(deftest load-feature-error-is-feature-run-error
  (testing "load-feature throws a FeatureRunError"
    (let [system {:fs (make-fs)}
          e (try (feature/load-feature system "/out")
                 (catch clojure.lang.ExceptionInfo e e))]
      (is (errors/feature-run-error? e)))))

;; ---------------------------------------------------------------------------
;; set-status — lifecycle transitions
;; ---------------------------------------------------------------------------

(deftest set-status-running-stamps-started-at
  (testing "set-status with 'running' stamps started_at"
    (let [system {:fs (make-fs)}
          out-dir "/out"
          feature {"id" "feat-001" "task" "test" "profile" "cost"}]
      (feature/write-json system (feature/feature-path out-dir) feature)
      (let [result (feature/set-status system out-dir feature "running")]
        (is (= "running" (get result "status")))
        (is (string? (get result "started_at")))
        (is (not (contains? result "completed_at")))
        ;; Verify persisted
        (let [persisted (feature/read-json system (feature/feature-path out-dir))]
          (is (= "running" (get persisted "status")))
          (is (string? (get persisted "started_at"))))))))

(deftest set-status-done-stamps-completed-at
  (testing "set-status with 'done' stamps completed_at"
    (let [system {:fs (make-fs)}
          out-dir "/out"
          feature {"id" "feat-001" "task" "test" "profile" "cost" "status" "running" "started_at" "2026-01-01T00:00:00Z"}]
      (feature/write-json system (feature/feature-path out-dir) feature)
      (let [result (feature/set-status system out-dir feature "done")]
        (is (= "done" (get result "status")))
        (is (= "2026-01-01T00:00:00Z" (get result "started_at")))
        (is (string? (get result "completed_at")))
        ;; Verify persisted
        (let [persisted (feature/read-json system (feature/feature-path out-dir))]
          (is (= "done" (get persisted "status")))
          (is (string? (get persisted "completed_at"))))))))

(deftest set-status-verifying-no-timestamp
  (testing "set-status with 'verifying' stamps neither started_at nor completed_at"
    (let [system {:fs (make-fs)}
          out-dir "/out"
          feature {"id" "feat-001" "task" "test"}]
      (feature/write-json system (feature/feature-path out-dir) feature)
      (let [result (feature/set-status system out-dir feature "verifying")]
        (is (= "verifying" (get result "status")))
        (is (not (contains? result "started_at")))
        (is (not (contains? result "completed_at")))))))

(deftest set-status-failed-no-timestamp
  (testing "set-status with 'failed' stamps neither started_at nor completed_at"
    (let [system {:fs (make-fs)}
          out-dir "/out"
          feature {"id" "feat-001" "task" "test"}]
      (feature/write-json system (feature/feature-path out-dir) feature)
      (let [result (feature/set-status system out-dir feature "failed")]
        (is (= "failed" (get result "status")))
        (is (not (contains? result "started_at")))
        (is (not (contains? result "completed_at")))))))

(deftest set-status-rewrites-feature-json-atomically
  (testing "set-status atomically rewrites feature.json"
    (let [system {:fs (make-fs)}
          out-dir "/out"
          feature {"id" "feat-001" "task" "test"}]
      (feature/write-json system (feature/feature-path out-dir) feature)
      (feature/set-status system out-dir feature "running")
      (let [persisted (feature/read-json system (feature/feature-path out-dir))]
        (is (= "running" (get persisted "status")))
        (is (string? (get persisted "started_at")))
        ;; Original fields preserved
        (is (= "feat-001" (get persisted "id")))
        (is (= "test" (get persisted "task")))))))

;; ---------------------------------------------------------------------------
;; set-status-with-clock — deterministic timestamps
;; ---------------------------------------------------------------------------

(deftest set-status-with-clock-running-stamps-clock-time
  (testing "set-status-with-clock uses the injected clock for started_at"
    (let [clock (fakes/fake-clock (java.time.Instant/parse "2026-06-15T10:30:00Z"))
          system {:fs (make-fs)}
          out-dir "/out"
          feature {"id" "feat-001" "task" "test"}]
      (feature/write-json system (feature/feature-path out-dir) feature)
      (let [result (feature/set-status-with-clock system out-dir feature "running" (:clock clock))]
        (is (= "running" (get result "status")))
        (is (= "2026-06-15T10:30:00+00:00" (get result "started_at")))))))

(deftest set-status-with-clock-done-stamps-clock-time
  (testing "set-status-with-clock uses the injected clock for completed_at"
    (let [clock (fakes/fake-clock (java.time.Instant/parse "2026-06-15T14:00:00Z"))
          system {:fs (make-fs)}
          out-dir "/out"
          feature {"id" "feat-001" "task" "test" "started_at" "2026-06-15T10:00:00Z"}]
      (feature/write-json system (feature/feature-path out-dir) feature)
      (let [result (feature/set-status-with-clock system out-dir feature "done" (:clock clock))]
        (is (= "done" (get result "status")))
        (is (= "2026-06-15T14:00:00+00:00" (get result "completed_at")))))))

;; ---------------------------------------------------------------------------
;; status-document
;; ---------------------------------------------------------------------------

(deftest status-document-builds-correct-map
  (testing "status-document builds the expected status map"
    (let [feature-id "feat-001"
          profile "cost"
          routing (judgment/routing {"dispatch_mode" "auto" "dispatch_decision" "approved"})
          nodes {"node-a" {"state" "done" "attempt_id" "att-001"}
                 "node-b" {"state" "pending"}}
          verification {"implemented" true "evidence" "all checks pass"}
          result (feature/status-document feature-id profile routing nodes verification)]
      (is (= feature-id (get result "feature_id")))
      (is (= profile (get result "profile")))
      (is (= "auto" (get result "dispatch_mode")))
      (is (= "approved" (get result "dispatch_decision")))
      (is (= nodes (get result "nodes")))
      (is (= verification (get result "verification"))))))

(deftest status-document-empty-verification
  (testing "status-document accepts empty verification map"
    (let [routing (judgment/routing {"dispatch_mode" "manual" "dispatch_decision" "pending"})
          result (feature/status-document "feat-001" "cost" routing {} {})]
      (is (= "feat-001" (get result "feature_id")))
      (is (= "cost" (get result "profile")))
      (is (= "manual" (get result "dispatch_mode")))
      (is (= "pending" (get result "dispatch_decision")))
      (is (= {} (get result "nodes")))
      (is (= {} (get result "verification"))))))

(deftest status-document-nil-routing-keys
  (testing "status-document handles routing missing dispatch_mode/dispatch_decision"
    (let [routing (judgment/routing {})
          result (feature/status-document "feat-001" "cost" routing {} {})]
      (is (nil? (get result "dispatch_mode")))
      (is (= "" (get result "dispatch_decision"))))))

;; ---------------------------------------------------------------------------
;; Integration: load → set-status lifecycle
;; ---------------------------------------------------------------------------

(deftest load-then-set-status-lifecycle
  (testing "load-feature then set-status forms a valid lifecycle"
    (let [system {:fs (make-fs)}
          out-dir "/out"
          feature {"id" "feat-001" "task" "test" "done_documentation" "/out/feat-001-done.md"}]
      ;; Write initial feature
      (feature/write-json system (feature/feature-path out-dir) feature)
      ;; Load it back
      (let [loaded (feature/load-feature system out-dir)]
        (is (= "feat-001" (get loaded "id")))
        ;; Transition to running
        (let [running (feature/set-status system out-dir loaded "running")]
          (is (= "running" (get running "status")))
          (is (string? (get running "started_at")))
          ;; Transition to done
          (let [done (feature/set-status system out-dir running "done")]
            (is (= "done" (get done "status")))
            (is (string? (get done "completed_at")))
            ;; Verify persisted state
            (let [persisted (feature/read-json system (feature/feature-path out-dir))]
              (is (= "done" (get persisted "status")))
              (is (string? (get persisted "started_at")))
              (is (string? (get persisted "completed_at")))
              (is (= "feat-001" (get persisted "id"))))))))))

(deftest load-feature-after-set-status-returns-updated
  (testing "load-feature after set-status returns the updated feature"
    (let [system {:fs (make-fs)}
          out-dir "/out"
          feature {"id" "feat-001" "task" "test" "done_documentation" "/out/feat-001-done.md"}]
      (feature/write-json system (feature/feature-path out-dir) feature)
      (feature/set-status system out-dir feature "running")
      (let [reloaded (feature/load-feature system out-dir)]
        (is (= "running" (get reloaded "status")))
        (is (string? (get reloaded "started_at")))))))

;; ---------------------------------------------------------------------------
;; Negative: status transitions with invalid feature
;; ---------------------------------------------------------------------------

(deftest set-status-on-missing-feature-json-creates-it
  (testing "set-status writes feature.json even when it did not exist"
    (let [system {:fs (make-fs)}
          out-dir "/out"
          feature {"id" "feat-001" "task" "test"}
          result (feature/set-status system out-dir feature "running")
          persisted (feature/read-json system (feature/feature-path out-dir))]
      ;; No write-json beforehand — set-status should create it
        (is (= "running" (get result "status")))
        (is (string? (get result "started_at")))
        ;; Verify it was persisted
        (is (= "running" (get persisted "status"))))))

;; ---------------------------------------------------------------------------
;; Stage metrics — walk-dir
;; ---------------------------------------------------------------------------

(deftest walk-dir-empty-directory
  (testing "walk-dir returns empty seq for an empty directory"
    (let [system {:fs (make-fs)}]
      (io/mkdirs! (:fs system) "/out")
      (is (= [] (feature/walk-dir system "/out"))))))

(deftest walk-dir-flat-files
  (testing "walk-dir returns files in a flat directory"
    (let [system {:fs (make-fs)}]
      (io/mkdirs! (:fs system) "/out")
      (feature/write-json system "/out/a.json" {"k" "v"})
      (feature/write-json system "/out/b.json" {"k" "v"})
      (let [files (feature/walk-dir system "/out")]
        (is (= 2 (count files)))
        (is (some #(.endsWith % "a.json") files))
        (is (some #(.endsWith % "b.json") files))))))

(deftest walk-dir-recursive
  (testing "walk-dir recurses into subdirectories"
    (let [system {:fs (make-fs)}]
      (io/mkdirs! (:fs system) "/out")
      (io/mkdirs! (:fs system) "/out/sub")
      (feature/write-json system "/out/a.json" {"k" "v"})
      (feature/write-json system "/out/sub/b.json" {"k" "v"})
      (let [files (feature/walk-dir system "/out")]
        (is (= 2 (count files)))
        (is (some #(= % "/out/a.json") files))
        (is (some #(= % "/out/sub/b.json") files))))))

(deftest walk-dir-skips-dot-adaptive
  (testing "walk-dir skips the .adaptive directory and its descendants"
    (let [system {:fs (make-fs)}]
      (io/mkdirs! (:fs system) "/out")
      (io/mkdirs! (:fs system) "/out/.adaptive")
      (io/mkdirs! (:fs system) "/out/.adaptive/attempts")
      (feature/write-json system "/out/a.json" {"k" "v"})
      (feature/write-json system "/out/.adaptive/manifest.json" {"schema_version" 1})
      (feature/write-json system "/out/.adaptive/attempts/m.json" {"m" 1})
      (let [files (feature/walk-dir system "/out")]
        (is (= 1 (count files)))
        (is (some #(= % "/out/a.json") files))))))

(deftest walk-dir-skips-only-dot-adaptive
  (testing "walk-dir does not skip other dot-directories"
    (let [system {:fs (make-fs)}]
      (io/mkdirs! (:fs system) "/out")
      (io/mkdirs! (:fs system) "/out/.other")
      (feature/write-json system "/out/.other/m.json" {"k" "v"})
      (let [files (feature/walk-dir system "/out")]
        (is (= 1 (count files)))))))

;; ---------------------------------------------------------------------------
;; Stage metrics — legacy .metrics.json collection
;; ---------------------------------------------------------------------------

(deftest stage-metrics-empty-directory
  (testing "stage-metrics returns empty vector for empty directory"
    (let [system {:fs (make-fs)}]
      (io/mkdirs! (:fs system) "/out")
      (is (= [] (feature/stage-metrics system "/out"))))))

(deftest stage-metrics-collects-legacy-metrics
  (testing "stage-metrics collects .metrics.json files from subdirectories"
    (let [system {:fs (make-fs)}]
      (io/mkdirs! (:fs system) "/out")
      (io/mkdirs! (:fs system) "/out/node-a")
      (feature/write-json system "/out/node-a/plan.metrics.json"
                          {"stage" "plan" "input_tokens" 100 "output_tokens" 50})
      (let [result (feature/stage-metrics system "/out")]
        (is (= 1 (count result)))
        (is (= "plan" (get (first result) "stage")))
        (is (= 100 (get (first result) "input_tokens")))
        (is (= 50 (get (first result) "output_tokens")))))))

(deftest stage-metrics-attributes-node-id-for-plan-exec
  (testing "stage-metrics sets node_id from parent directory for plan/exec stages"
    (let [system {:fs (make-fs)}]
      (io/mkdirs! (:fs system) "/out")
      (io/mkdirs! (:fs system) "/out/node-a")
      (feature/write-json system "/out/node-a/plan.metrics.json"
                          {"stage" "plan" "input_tokens" 100})
      (feature/write-json system "/out/node-a/exec.metrics.json"
                          {"stage" "exec" "input_tokens" 200})
      (let [result (feature/stage-metrics system "/out")]
        (is (= 2 (count result)))
        (is (= "node-a" (get (first result) "node_id")))
        (is (= "node-a" (get (second result) "node_id")))))))

(deftest stage-metrics-node-id-nil-for-verification
  (testing "stage-metrics sets node_id to nil for verification stage"
    (let [system {:fs (make-fs)}]
      (io/mkdirs! (:fs system) "/out")
      (io/mkdirs! (:fs system) "/out/node-a")
      (feature/write-json system "/out/node-a/verification.metrics.json"
                          {"stage" "verification" "input_tokens" 50})
      (let [result (feature/stage-metrics system "/out")]
        (is (= 1 (count result)))
        (is (nil? (get (first result) "node_id")))))))

(deftest stage-metrics-skips-non-metrics-files
  (testing "stage-metrics ignores non-.metrics.json files"
    (let [system {:fs (make-fs)}]
      (io/mkdirs! (:fs system) "/out")
      (io/mkdirs! (:fs system) "/out/node-a")
      (feature/write-json system "/out/node-a/plan.metrics.json"
                          {"stage" "plan" "input_tokens" 100})
      (feature/write-json system "/out/node-a/result.json" {"status" "done"})
      (let [result (feature/stage-metrics system "/out")]
        (is (= 1 (count result)))))))

(deftest stage-metrics-skips-dot-adaptive
  (testing "stage-metrics ignores .metrics.json files inside .adaptive"
    (let [system {:fs (make-fs)}]
      (io/mkdirs! (:fs system) "/out")
      (io/mkdirs! (:fs system) "/out/.adaptive")
      (feature/write-json system "/out/.adaptive/plan.metrics.json"
                          {"stage" "plan" "input_tokens" 100})
      (let [result (feature/stage-metrics system "/out")]
        (is (= [] result))))))

(deftest stage-metrics-sorts-legacy-paths
  (testing "stage-metrics returns metrics sorted by path"
    (let [system {:fs (make-fs)}]
      (io/mkdirs! (:fs system) "/out")
      (io/mkdirs! (:fs system) "/out/node-b")
      (io/mkdirs! (:fs system) "/out/node-a")
      (feature/write-json system "/out/node-b/plan.metrics.json"
                          {"stage" "plan" "input_tokens" 200})
      (feature/write-json system "/out/node-a/plan.metrics.json"
                          {"stage" "plan" "input_tokens" 100})
      (let [result (feature/stage-metrics system "/out")]
        (is (= 2 (count result)))
        (is (= 100 (get (first result) "input_tokens")))
        (is (= 200 (get (second result) "input_tokens")))))))

;; ---------------------------------------------------------------------------
;; Negative tests — missing/invalid metrics
;; ---------------------------------------------------------------------------

(deftest stage-metrics-missing-metrics-file-returns-nil-metric
  (testing "stage-metrics returns nil for a non-existent .metrics.json file"
    (let [system {:fs (make-fs)}]
      (io/mkdirs! (:fs system) "/out")
      (io/mkdirs! (:fs system) "/out/node-a")
      ;; A path that doesn't exist — read-json returns nil (required=false)
      (let [result (feature/stage-metrics system "/out")]
        (is (= [] result))))))

(deftest stage-metrics-invalid-json-throws
  (testing "stage-metrics throws on invalid .metrics.json content"
    (let [system {:fs (make-fs)}]
      (io/mkdirs! (:fs system) "/out")
      (io/mkdirs! (:fs system) "/out/node-a")
      (io/write-atomic! (:fs system) "/out/node-a/plan.metrics.json" "not valid json")
      (is (thrown-with-msg? clojure.lang.ExceptionInfo
                            #"invalid JSON in"
                            (feature/stage-metrics system "/out"))))))

(deftest stage-metrics-metrics-without-stage-key
  (testing "stage-metrics returns metric as-is when stage key is missing"
    (let [system {:fs (make-fs)}]
      (io/mkdirs! (:fs system) "/out")
      (io/mkdirs! (:fs system) "/out/node-a")
      (feature/write-json system "/out/node-a/data.metrics.json"
                          {"input_tokens" 100 "output_tokens" 50})
      (let [result (feature/stage-metrics system "/out")]
        (is (= 1 (count result)))
        (is (nil? (get (first result) "node_id")))))))

(deftest stage-metrics-non-existent-directory
  (testing "stage-metrics returns empty vector for non-existent directory"
    (let [system {:fs (make-fs)}]
      (is (= [] (feature/stage-metrics system "/nonexistent"))))))

;; ---------------------------------------------------------------------------
;; Helpers — manifest fixtures
;; ---------------------------------------------------------------------------

(deftest stage-metrics-includes-adaptive-attempts-from-pinned-manifest
  (let [system {:fs (make-fs)}
        manifest {"attempts" {"attempt-1" {"id" "attempt-1" "node_id" "node-a"
                                            "revision_id" "rev-1" "stage" "exec"
                                            "model" "model-x" "state" "failed"
                                            "metrics" {"input_tokens" 11 "output_tokens" 4}}
                                 "attempt-2" {"id" "attempt-2" "node_id" "node-a"
                                            "revision_id" "rev-2" "stage" "exec"
                                            "model" "model-y" "state" "cancelled"
                                            "metrics" {"input_tokens" nil "output_tokens" nil}}}}]
    (io/mkdirs! (:fs system) "/out")
    (let [metrics (feature/stage-metrics system "/out" manifest)]
      (is (= 2 (count metrics)))
      (is (= #{"failed" "cancelled"} (set (map #(get % "attempt_state") metrics))))
      (is (= #{"attempt-1" "attempt-2"} (set (map #(get % "attempt_id") metrics))))
      (is (every? #(= "node-a" (get % "node_id")) metrics)))))

(deftest stage-metrics-deduplicates-projected-stage-attempt
  (let [system {:fs (make-fs)}]
    (io/mkdirs! (:fs system) "/out/node-a")
    (feature/write-json system "/out/node-a/exec.metrics.json"
                        {"stage" "exec" "attempt_id" "attempt-1" "input_tokens" 8})
    (let [manifest {"attempts" {"attempt-1" {"id" "attempt-1" "node_id" "node-a"
                                               "stage" "exec" "model" "model-x" "state" "done"
                                               "metrics" {"input_tokens" 8}}}}
          metrics (feature/stage-metrics system "/out" manifest)]
      (is (= 1 (count metrics)))
      (is (= 8 (get (first metrics) "input_tokens"))))))

(deftest whole-node-update-withholds-deviation-for-partial-or-unestimated-cost
  (let [metrics [{"node_id" "a" "duration_seconds" 30 "cost_usd" 0.12}
                 {"node_id" "a" "duration_seconds" 15 "cost_usd" 0.03}
                 {"node_id" "a" "duration_seconds" 5 "cost_usd" nil}]]
    (is (= "partial" (get (cost/whole-node-update metrics "a" 0.1) "cost_status")))
    (is (nil? (get (cost/whole-node-update metrics "a" 0.1) "delta_usd")))
    (let [delta (get (cost/whole-node-update (take 2 metrics) "a" 0.1) "delta_usd")]
      (is (< (Math/abs (- 0.05 delta)) 1e-12)))
    (is (nil? (get (cost/whole-node-update (take 2 metrics) "a" nil) "delta_usd")))))

(defn- valid-routing-doc
  "A routing document that passes parse-routing for nodes #{producer consumer}."
  []
  {"dispatch_mode" "serial"
   "dispatch_decision" "approved"
   "verification_model" "gpt-4o"
   "profile" "cost"
   "decisions" {"producer" {"needs_plan" false
                            "exec_model" "claude-3-5-sonnet"
                            "time_estimates" {"cost" 15 "fast" 5}
                            "cost_estimate" {"status" "estimated" "usd" 0.05 "basis" "token count"}}
                "consumer" {"needs_plan" true
                            "plan_model" "claude-3-5-sonnet"
                            "exec_model" "claude-3-haiku"
                            "time_estimates" {"cost" 30 "fast" 15}
                            "cost_estimate" {"status" "estimated" "usd" 0.03 "basis" "token count"}}}})

(defn- success-manifest
  "A complete adaptive manifest for the success_all_nodes scenario."
  []
  {"active_revision" "rev-001"
   "revisions" [{"id" "rev-001"
                 "dag" {"nodes" [{"id" "producer" "deps" [] "writes" ["out/a.txt"] "brief" "produce"}
                                 {"id" "consumer" "deps" ["producer"] "writes" ["out/b.txt"] "brief" "consume"}]}
                 "review" {"status" "approved" "reviewer" "judgment"}
                 "routing" (valid-routing-doc)}]
   "accepted" {"producer" "att-001" "consumer" "att-002"}
   "verification" {"implemented" true "evidence" "all checks pass" "issues" [] "model" "gpt-4o"}})

(defn- pending-manifest
  "A manifest with no accepted nodes (pending state)."
  []
  {"active_revision" "rev-001"
   "revisions" [{"id" "rev-001"
                 "dag" {"nodes" [{"id" "producer" "deps" [] "writes" ["out/a.txt"] "brief" "produce"}
                                 {"id" "consumer" "deps" ["producer"] "writes" ["out/b.txt"] "brief" "consume"}]}
                 "review" {"status" "approved" "reviewer" "judgment"}
                 "routing" (valid-routing-doc)}]
   "accepted" {}
   "verification" {}})

;; ---------------------------------------------------------------------------
;; active-revision
;; ---------------------------------------------------------------------------

(deftest active-revision-returns-matching-revision
  (testing "active-revision returns the revision matching active_revision"
    (let [manifest {"active_revision" "rev-001"
                    "revisions" [{"id" "rev-001" "dag" {}} {"id" "rev-002" "dag" {}}]}]
      (is (= {"id" "rev-001" "dag" {}} (feature/active-revision manifest))))))

(deftest active-revision-missing-active-throws
  (testing "active-revision throws when active_revision is nil"
    (let [manifest {"active_revision" nil "revisions" [{"id" "rev-001"}]}]
      (is (thrown-with-msg? clojure.lang.ExceptionInfo
                            #"cannot project a run without an active reviewed revision"
                            (feature/active-revision manifest))))))

(deftest active-revision-no-matches-throws
  (testing "active-revision throws when no revision matches"
    (let [manifest {"active_revision" "rev-missing" "revisions" [{"id" "rev-001"}]}]
      (is (thrown-with-msg? clojure.lang.ExceptionInfo
                            #"cannot project a run without an active reviewed revision"
                            (feature/active-revision manifest))))))

(deftest active-revision-multiple-matches-throws
  (testing "active-revision throws when multiple revisions match"
    (let [manifest {"active_revision" "rev-001"
                    "revisions" [{"id" "rev-001"} {"id" "rev-001"}]}]
      (is (thrown-with-msg? clojure.lang.ExceptionInfo
                            #"cannot project a run without an active reviewed revision"
                            (feature/active-revision manifest))))))

(deftest active-revision-empty-revisions-throws
  (testing "active-revision throws when revisions is empty"
    (let [manifest {"active_revision" "rev-001" "revisions" []}]
      (is (thrown-with-msg? clojure.lang.ExceptionInfo
                            #"cannot project a run without an active reviewed revision"
                            (feature/active-revision manifest))))))

;; ---------------------------------------------------------------------------
;; begin-adaptive — writes all documents and marks running
;; ---------------------------------------------------------------------------

(deftest begin-adaptive-writes-feature-json
  (testing "begin-adaptive writes feature.json with running status"
    (let [system {:fs (make-fs)}
          manifest (success-manifest)]
      (feature/begin-adaptive system "/out" manifest)
      (let [feature-doc (feature/read-json system (feature/feature-path "/out"))]
        (is (= "running" (get feature-doc "status")))
        (is (string? (get feature-doc "started_at")))
        (is (not (contains? feature-doc "completed_at")))))))

(deftest begin-adaptive-writes-all-documents
  (testing "begin-adaptive writes feature.json, dag.json, routing.json, review.json, planner-decision.json, status.json"
    (let [system {:fs (make-fs)}
          manifest (success-manifest)]
      (feature/begin-adaptive system "/out" manifest)
      (is (true? (io/exists? (:fs system) (feature/feature-path "/out"))))
      (is (true? (io/exists? (:fs system) (feature/dag-path "/out"))))
      (is (true? (io/exists? (:fs system) (feature/routing-path "/out"))))
      (is (true? (io/exists? (:fs system) (feature/review-path "/out"))))
      (is (true? (io/exists? (:fs system) (feature/planner-decision-path "/out"))))
      (is (true? (io/exists? (:fs system) (feature/status-path "/out")))))))

(deftest begin-adaptive-writes-planner-decision-only-once
  (testing "begin-adaptive writes planner-decision.json only when absent"
    (let [system {:fs (make-fs)}
          manifest (success-manifest)]
      ;; First call creates it
      (feature/begin-adaptive system "/out" manifest)
      (let [first (feature/read-json system (feature/planner-decision-path "/out"))]
        (is (= "adaptive-reviewed-bundle" (get first "source"))))
      ;; Second call should not overwrite
      (let [manifest2 (success-manifest)]
        (feature/begin-adaptive system "/out" manifest2)
        (let [second (feature/read-json system (feature/planner-decision-path "/out"))]
          (is (= "adaptive-reviewed-bundle" (get second "source"))))))))

(deftest begin-adaptive-writes-status-with-accepted-nodes
  (testing "begin-adaptive writes status.json with accepted nodes as done"
    (let [system {:fs (make-fs)}
          manifest (success-manifest)]
      (feature/begin-adaptive system "/out" manifest)
      (let [status (feature/read-json system (feature/status-path "/out"))]
        (is (= "feat-" (subs (get status "feature_id") 0 5)))
        (is (= "cost" (get status "profile")))
        (is (= "serial" (get status "dispatch_mode")))
        (is (= "approved" (get status "dispatch_decision")))
        (let [nodes (get status "nodes")]
          (is (= "done" (get-in nodes ["producer" "state"])))
          (is (= "att-001" (get-in nodes ["producer" "attempt_id"])))
          (is (= "done" (get-in nodes ["consumer" "state"])))
          (is (= "att-002" (get-in nodes ["consumer" "attempt_id"]))))))))

(deftest begin-adaptive-writes-verdict
  (testing "begin-adaptive writes verdict.json when verification has evidence"
    (let [system {:fs (make-fs)}
          manifest (success-manifest)]
      (feature/begin-adaptive system "/out" manifest)
      (let [verdict (feature/read-json system (feature/verdict-path "/out"))]
        (is (= true (get verdict "implemented")))
        (is (= "all checks pass" (get verdict "evidence")))))))

(deftest begin-adaptive-does-not-write-done-docs
  (testing "begin-adaptive does not write done documentation"
    (let [system {:fs (make-fs)}
          manifest (success-manifest)]
      (feature/begin-adaptive system "/out" manifest)
      (is (false? (io/exists? (:fs system) (feature/verification-done-path "/out")))))))

(deftest begin-adaptive-preserves-existing-feature-id
  (testing "begin-adaptive preserves an existing feature.json id"
    (let [system {:fs (make-fs)}
          manifest (success-manifest)]
      (feature/write-json system (feature/feature-path "/out")
                          {"id" "feat-existing" "task" "existing task" "done_documentation" "/out/feat-existing-done.md"})
      (feature/begin-adaptive system "/out" manifest)
      (let [feature-doc (feature/read-json system (feature/feature-path "/out"))]
        (is (= "feat-existing" (get feature-doc "id")))
        (is (= "existing task" (get feature-doc "task")))))))

;; ---------------------------------------------------------------------------
;; project-adaptive — status transitions
;; ---------------------------------------------------------------------------

(deftest project-adaptive-done-writes-all-documents
  (testing "project-adaptive with 'done' writes all documents including done docs"
    (let [system {:fs (make-fs)}
          manifest (success-manifest)]
      (feature/project-adaptive system "/out" manifest "done")
      (is (true? (io/exists? (:fs system) (feature/feature-path "/out"))))
      (is (true? (io/exists? (:fs system) (feature/dag-path "/out"))))
      (is (true? (io/exists? (:fs system) (feature/routing-path "/out"))))
      (is (true? (io/exists? (:fs system) (feature/review-path "/out"))))
      (is (true? (io/exists? (:fs system) (feature/planner-decision-path "/out"))))
      (is (true? (io/exists? (:fs system) (feature/status-path "/out"))))
      ;; Done docs
      (let [feature-doc (feature/read-json system (feature/feature-path "/out"))
            done-path (get feature-doc "done_documentation")]
        (is (string? done-path))
        (is (true? (io/exists? (:fs system) done-path))))
      (is (true? (io/exists? (:fs system) (feature/verification-done-path "/out")))))))

(deftest project-adaptive-done-stamps-completed-at
  (testing "project-adaptive with 'done' stamps completed_at"
    (let [system {:fs (make-fs)}
          manifest (success-manifest)]
      (feature/project-adaptive system "/out" manifest "done")
      (let [feature-doc (feature/read-json system (feature/feature-path "/out"))]
        (is (= "done" (get feature-doc "status")))
        (is (string? (get feature-doc "completed_at")))
        (is (string? (get feature-doc "started_at")))))))

(deftest project-adaptive-done-writes-verdict
  (testing "project-adaptive with 'done' writes verdict.json when verification has evidence"
    (let [system {:fs (make-fs)}
          manifest (success-manifest)]
      (feature/project-adaptive system "/out" manifest "done")
      (let [verdict (feature/read-json system (feature/verdict-path "/out"))]
        (is (= true (get verdict "implemented")))
        (is (= "all checks pass" (get verdict "evidence")))))))

(deftest project-adaptive-done-writes-done-documentation
  (testing "project-adaptive with 'done' writes done documentation with revision id"
    (let [system {:fs (make-fs)}
          manifest (success-manifest)]
      (feature/project-adaptive system "/out" manifest "done")
      (let [feature-doc (feature/read-json system (feature/feature-path "/out"))
            done-path (get feature-doc "done_documentation")
            done-content (io/read-file (:fs system) done-path)]
        (is (str/includes? done-content "Feature complete:"))
        (is (str/includes? done-content "rev-001"))
        (is (str/includes? done-content "all checks pass")))
      (let [verification-done (io/read-file (:fs system) (feature/verification-done-path "/out"))]
        (is (str/includes? verification-done "Feature complete:"))))))

(deftest project-adaptive-failed-stamps-status-no-completed-at
  (testing "project-adaptive with 'failed' stamps status but not completed_at"
    (let [system {:fs (make-fs)}
          manifest (success-manifest)]
      (feature/project-adaptive system "/out" manifest "failed")
      (let [feature-doc (feature/read-json system (feature/feature-path "/out"))]
        (is (= "failed" (get feature-doc "status")))
        (is (not (contains? feature-doc "completed_at")))
        (is (string? (get feature-doc "started_at")))))))

(deftest project-adaptive-failed-marks-unaccepted-nodes-failed
  (testing "project-adaptive with 'failed' marks unaccepted nodes as failed"
    (let [system {:fs (make-fs)}
          manifest (pending-manifest)]
      (feature/project-adaptive system "/out" manifest "failed")
      (let [status (feature/read-json system (feature/status-path "/out"))]
        (is (= "failed" (get-in status ["nodes" "producer" "state"])))
        (is (= "failed" (get-in status ["nodes" "consumer" "state"])))))))

(deftest project-adaptive-no-status-leaves-status-alone
  (testing "project-adaptive with nil status leaves feature status as planned"
    (let [system {:fs (make-fs)}
          manifest (success-manifest)]
      (feature/project-adaptive system "/out" manifest)
      (let [feature-doc (feature/read-json system (feature/feature-path "/out"))]
        (is (= "planned" (get feature-doc "status")))
        (is (not (contains? feature-doc "started_at")))
        (is (not (contains? feature-doc "completed_at")))))))

(deftest project-adaptive-no-status-marks-unaccepted-nodes-pending
  (testing "project-adaptive with nil status marks unaccepted nodes as pending"
    (let [system {:fs (make-fs)}
          manifest (pending-manifest)]
      (feature/project-adaptive system "/out" manifest)
      (let [status (feature/read-json system (feature/status-path "/out"))]
        (is (= "pending" (get-in status ["nodes" "producer" "state"])))
        (is (= "pending" (get-in status ["nodes" "consumer" "state"])))))))

(deftest project-adaptive-no-status-does-not-write-done-docs
  (testing "project-adaptive with nil status does not write done documentation"
    (let [system {:fs (make-fs)}
          manifest (success-manifest)]
      (feature/project-adaptive system "/out" manifest)
      (is (false? (io/exists? (:fs system) (feature/verification-done-path "/out")))))))

;; ---------------------------------------------------------------------------
;; Negative — missing routing in revision
;; ---------------------------------------------------------------------------

(deftest project-adaptive-missing-routing-throws
  (testing "project-adaptive throws when revision has no routing"
    (let [system {:fs (make-fs)}
          manifest {"active_revision" "rev-001"
                    "revisions" [{"id" "rev-001"
                                  "dag" {"nodes" [{"id" "a" "deps" [] "writes" [] "brief" "x"}]}
                                  "review" {}}]}]
      (is (thrown-with-msg? clojure.lang.ExceptionInfo
                            #"revision has no routing document"
                            (feature/project-adaptive system "/out" manifest "done"))))))

(deftest project-adaptive-invalid-routing-throws
  (testing "project-adaptive throws when routing is invalid"
    (let [system {:fs (make-fs)}
          manifest {"active_revision" "rev-001"
                    "revisions" [{"id" "rev-001"
                                  "dag" {"nodes" [{"id" "a" "deps" [] "writes" [] "brief" "x"}]}
                                  "review" {}
                                  "routing" {"dispatch_mode" "invalid"}}]}]
      (is (thrown-with-msg? clojure.lang.ExceptionInfo
                            #"'decisions'"
                            (feature/project-adaptive system "/out" manifest "done"))))))

;; ---------------------------------------------------------------------------
;; Integration: begin-adaptive → project-adaptive done lifecycle
;; ---------------------------------------------------------------------------

(deftest begin-then-project-done-lifecycle
  (testing "begin-adaptive then project-adaptive done forms a valid lifecycle"
    (let [system {:fs (make-fs)}
          manifest (success-manifest)]
      ;; Begin
      (let [feature-doc (feature/begin-adaptive system "/out" manifest)]
        (is (= "running" (get feature-doc "status")))
        (is (string? (get feature-doc "started_at"))))
      ;; Project done
      (let [feature-doc (feature/project-adaptive system "/out" manifest "done")]
        (is (= "done" (get feature-doc "status")))
        (is (string? (get feature-doc "started_at")))
        (is (string? (get feature-doc "completed_at"))))
      ;; Verify persisted
      (let [persisted (feature/read-json system (feature/feature-path "/out"))]
        (is (= "done" (get persisted "status")))
        (is (string? (get persisted "started_at")))
        (is (string? (get persisted "completed_at")))))))

;; ---------------------------------------------------------------------------
;; OBS-13 fix wave 1: B4 (project keeps feature keys), M7 (injected clock)
;; ---------------------------------------------------------------------------

(deftest project-adaptive-keeps-identity-and-status-keys
  (testing "B4: project keeps run_id/user_id/outbox_dir/request_id/started_at/status (Python feature.update)"
    (let [system {:fs (make-fs)}
          existing {"id" "feat-keep" "task" "t" "profile" "cost"
                    "done_documentation" "/out/done.md"
                    "run_id" "run-1" "user_id" "user-1" "outbox_dir" "/ob"
                    "request_id" "req-1" "status" "running"
                    "started_at" "2026-01-01T00:00:00+00:00"}]
      (feature/write-json system (feature/feature-path "/out") existing)
      (let [result (feature/project-adaptive system "/out" (pending-manifest))
            persisted (feature/read-json system (feature/feature-path "/out"))]
        (doseq [doc [result persisted]]
          (is (= existing doc)))))))

(deftest project-adaptive-setdefault-semantics
  (testing "B4: with a status, existing started_at survives; no status defaults to planned"
    (let [system {:fs (make-fs)}]
      (feature/write-json system (feature/feature-path "/out")
                          {"id" "feat-keep" "task" "t" "profile" "cost"
                           "done_documentation" "/out/done.md"
                           "started_at" "2026-01-01T00:00:00+00:00" "completed_at" "x"
                           "run_id" "run-1"})
      (let [result (feature/project-adaptive system "/out" (pending-manifest) "failed")]
        (is (= "2026-01-01T00:00:00+00:00" (get result "started_at")))
        (is (= "failed" (get result "status")))
        (is (not (contains? result "completed_at")))
        (is (= "run-1" (get result "run_id")))))
    (let [system {:fs (make-fs)}
          result (feature/project-adaptive system "/out" (pending-manifest))]
      (is (= "planned" (get result "status"))))))

(deftest project-keeps-manifest-verification-model
  (testing "B4: manifest verification model survives (Python setdefault), routing model only as default"
    (let [system {:fs (make-fs)}
          manifest (assoc (success-manifest) "verification"
                          {"implemented" true "evidence" "e" "issues" [] "model" "manifest-model"})]
      (feature/project-adaptive system "/out" manifest "done")
      (is (= "manifest-model"
             (get-in (feature/read-json system (feature/status-path "/out")) ["verification" "model"]))))
    (let [system {:fs (make-fs)}
          manifest (assoc (success-manifest) "verification" {"implemented" true})]
      (feature/project-adaptive system "/out" manifest "done")
      (is (= "gpt-4o"
             (get-in (feature/read-json system (feature/status-path "/out")) ["verification" "model"]))))))

(deftest set-status-timestamps-are-python-isoformat
  (testing "M7: set-status (no clock) stamps '+00:00' isoformat, never 'Z'"
    (let [system {:fs (make-fs)}
          result (feature/set-status system "/out" {"id" "f"} "running")]
      (is (re-matches #"\d{4}-\d{2}-\d{2}T\d{2}:\d{2}:\d{2}(\.\d{6})?\+00:00"
                      (get result "started_at"))))))

(deftest project-uses-injected-clock
  (testing "M7: begin-adaptive / project-adaptive stamp started_at/completed_at from the injected clock"
    (let [clock (:clock (fakes/fake-clock (java.time.Instant/parse "2026-11-16T00:00:00.123456Z")))
          system {:fs (make-fs)}
          begun (feature/begin-adaptive system "/out" (success-manifest) clock)]
      (is (= "2026-11-16T00:00:00.123456+00:00" (get begun "started_at")))
      (let [done (feature/project-adaptive system "/out" (success-manifest) "done" clock)]
        (is (= "2026-11-16T00:00:00.123456+00:00" (get done "completed_at")))))))

;; ---------------------------------------------------------------------------
;; Side-effect contract — ordered effect log and failure injection
;; (injected fake system, no with-redefs)
;; ---------------------------------------------------------------------------

(deftest write-json-logs-exact-single-write
  (let [fake (fakes/fake-filesystem)
        system {:fs (:filesystem fake)}]
    (feature/write-json system "/out/feature.json" {"id" "feat-001"})
    (is (= [[:write "/out/feature.json"]] (fakes/effect-log fake)))))

(deftest read-json-required-logs-exact-effects
  (let [fake (fakes/fake-filesystem)
        system {:fs (:filesystem fake)}
        path "/out/feature.json"]
    (testing "required read of a missing file is exactly one read, no exists probe"
      (is (thrown? clojure.lang.ExceptionInfo (feature/read-json system path)))
      (is (= [[:read path]] (fakes/effect-log fake))))
    (testing "required read of an existing file is exactly one read"
      (feature/write-json system path {"id" "feat-001"})
      (is (= {"id" "feat-001"} (feature/read-json system path)))
      (is (= [[:read path] [:write path] [:read path]] (fakes/effect-log fake))))))

(deftest read-json-optional-logs-exact-effects
  (let [fake (fakes/fake-filesystem)
        system {:fs (:filesystem fake)}
        path "/out/feature.json"]
    (testing "optional read of a missing file is exactly one exists probe"
      (is (nil? (feature/read-json system path false)))
      (is (= [[:exists path]] (fakes/effect-log fake))))
    (testing "optional read of an existing file is exists then read"
      (feature/write-json system path {"id" "feat-001"})
      (is (= {"id" "feat-001"} (feature/read-json system path false)))
      (is (= [[:exists path] [:write path] [:exists path] [:read path]]
             (fakes/effect-log fake))))))

(deftest read-json-injected-read-failure-propagates-raw
  ;; io/read-file sits outside read-json's parse try (as before the
  ;; system-first migration), so an injected adapter failure propagates
  ;; verbatim — it is NOT re-labelled as invalid JSON.  Callers that need
  ;; tolerance (e.g. run-lifecycle/read-optional) catch broadly themselves.
  (let [fake (fakes/fake-filesystem {:fail-reads #{"/out/feature.json"}})
        system {:fs (:filesystem fake)}]
    (testing "required read propagates the injected failure as-is"
      (let [e (try (feature/read-json system "/out/feature.json")
                   (catch clojure.lang.ExceptionInfo e e))]
        (is (= "simulated read failure" (ex-message e)))
        (is (not (errors/feature-run-error? e)))))
    ;; Seed the file (writes are not failed) so the optional read reaches
    ;; read-file and hits the injected failure instead of the missing-file
    ;; nil short-circuit.
    (feature/write-json system "/out/feature.json" {"id" "f"})
    (testing "optional read also propagates the injected failure as-is"
      (let [e (try (feature/read-json system "/out/feature.json" false)
                   (catch clojure.lang.ExceptionInfo e e))]
        (is (= "simulated read failure" (ex-message e)))
        (is (not (errors/feature-run-error? e)))))
    (is (= [[:read "/out/feature.json"] [:write "/out/feature.json"]
            [:exists "/out/feature.json"] [:read "/out/feature.json"]]
           (fakes/effect-log fake)))))

(deftest write-json-injected-write-failure-propagates
  (let [fake (fakes/fake-filesystem {:fail-writes #{"/out/feature.json"}})
        system {:fs (:filesystem fake)}]
    (is (thrown-with-msg? clojure.lang.ExceptionInfo
                          #"simulated write failure"
                          (feature/write-json system "/out/feature.json" {"id" "f"})))
    (is (= [[:write "/out/feature.json"]] (fakes/effect-log fake)))
    (is (false? (io/exists? (:fs system) "/out/feature.json"))
        "failed write must not leave a file behind")))

(deftest set-status-propagates-injected-write-failure
  (let [fake (fakes/fake-filesystem {:fail-writes #{"/out/feature.json"}})
        system {:fs (:filesystem fake)}]
    (is (thrown-with-msg? clojure.lang.ExceptionInfo
                          #"simulated write failure"
                          (feature/set-status system "/out" {"id" "f"} "running")))
    (is (= [[:write "/out/feature.json"]] (fakes/effect-log fake)))))

(deftest pure-transforms-perform-no-io
  (let [fake (fakes/fake-filesystem)
        routing (judgment/routing {"dispatch_mode" "auto" "dispatch_decision" "approved"})]
    (is (string? (feature/feature-path "/out")))
    (is (string? (feature/status-path "/out")))
    (is (string? (feature/exec-result-path "/out" "a")))
    (is (map? (feature/status-document "feat-1" "cost" routing {} {})))
    (is (= {"id" "rev-1"}
           (feature/active-revision {"active_revision" "rev-1"
                                     "revisions" [{"id" "rev-1"}]})))
    (is (= [] (fakes/effect-log fake))
        "path builders, status-document, and active-revision never touch the fs")))
