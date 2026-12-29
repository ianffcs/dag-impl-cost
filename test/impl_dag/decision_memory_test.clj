(ns impl-dag.decision-memory-test
  "Offline tests for the decision-memory store: real JSONL persistence and
  recovery, redaction, size bounds, duplicate/conflict detection, pending
  exclusion from retrieval, and byte-compatible no-op when disabled.

  All tests use an in-memory fake filesystem and fake clock/UUID generators
  so they are deterministic and hermetic."
  (:require [clojure.test :refer [deftest is testing]]
            [clojure.string :as str]
            [clojure.data.json :as json]
            [impl-dag.decision-memory :as dm]
            [observability.fakes :as fakes]
            [observability.io :as obs-io])
  (:import [java.time Instant]))

;; ---------------------------------------------------------------------------
;; Test fixtures
;; ---------------------------------------------------------------------------

(defn- make-fixtures
  "Create a fresh injected environment for each test."
  []
  (let [clock-state (atom (Instant/parse "2026-12-11T10:00:00Z"))
        clock (reify obs-io/Clock
                (now [_] @clock-state))
        uuids (fakes/fake-uuids)
        fs-state (atom {:files {} :dirs #{} :locks #{} :appends #{} :mtimes {} :tick 0})
        fs (reify obs-io/FileSystem
             (mkdirs! [_ path]
               (swap! fs-state update :dirs conj path)
               path)
             (write-atomic! [_ path content]
               (swap! fs-state (fn [s]
                                 (let [tick (inc (:tick s))]
                                   (-> s
                                       (assoc :tick tick)
                                       (assoc-in [:files path] content)
                                       (update :writes conj path)
                                       (assoc-in [:mtimes path] tick)))))
               path)
             (read-file [_ path]
               (get-in @fs-state [:files path]))
             (exists? [_ path]
               (let [s @fs-state]
                 (or (contains? (:files s) path)
                     (contains? (:dirs s) path))))
             (delete! [_ path]
               (let [existed (contains? (:files @fs-state) path)]
                 (swap! fs-state (fn [s]
                                   (-> s
                                       (update :files dissoc path)
                                       (update :mtimes dissoc path))))
                 existed))
             (last-modified [_ path]
               (get-in @fs-state [:mtimes path] 0))
             (append-line! [_ path line]
               (swap! fs-state (fn [s]
                                 (let [tick (inc (:tick s))]
                                   (-> s
                                       (assoc :tick tick)
                                       (update-in [:files path] (fnil str "") (str line "\n"))
                                       (update :appends conj path)
                                       (assoc-in [:mtimes path] tick)))))
               path)
             (acquire-lock! [_ path]
               (let [[old _] (swap-vals! fs-state (fn [s]
                                                     (if (contains? (:locks s) path)
                                                       s
                                                       (update s :locks conj path))))]
                 (when-not (contains? (:locks old) path) {:path path})))
             (release-lock! [_ handle]
               (when handle
                 (swap! fs-state update :locks disj (:path handle)))
               nil)
             (list-dir [_ path]
               (let [s @fs-state
                     prefix (str path "/")]
                 (when (contains? (:dirs s) path)
                   (let [dirs (atom #{})
                         files (atom #{})]
                     (doseq [d (:dirs s)]
                       (when (.startsWith d prefix)
                         (let [rest (.substring d (count prefix))
                               slash (.indexOf rest "/")]
                           (if (neg? slash)
                             (swap! dirs conj rest)
                             (swap! dirs conj (.substring rest 0 slash))))))
                     (doseq [f (keys (:files s))]
                       (when (.startsWith f prefix)
                         (let [rest (.substring f (count prefix))]
                           (when-not (.contains rest "/")
                             (swap! files conj rest)))))
                     {:dirs (vec (sort @dirs))
                      :files (vec (sort @files))})))))
        sample-request {"brief" "Implement login feature"
                        "brief-id" "login-001"
                        "questions" {"q1" {"type" "choice" "criteria" {"yes" "yes"}}
                                     "q2" {"type" "size"}}
                        "ceilings" {"forward_rounds" 2 "backward_rounds" 2}
                        "prompt" "Estimate scope for login feature"
                        "run_id" "run-abc-123"
                        "revision_id" "rev-1"}
        sample-response {"forward_rounds" 2
                         "backward_rounds" 1
                         "forward_nodes" 3
                         "decisions" {"node-1" {"needs_plan" false "exec_model" "model-a"
                                                "time_estimates" {"cost" 15 "fast" 5}
                                                "cost_estimate" {"status" "estimated" "usd" 0.5
                                                                 "basis" "test"}}}}]
    {:clock clock :uuids uuids :fs fs :fs-state fs-state
     :sample-request sample-request :sample-response sample-response}))

;; ---------------------------------------------------------------------------
;; Helpers
;; ---------------------------------------------------------------------------

(defn- open-store
  "Open a test store with the given fixtures under `root`."
  [{:keys [fs]} root]
  (dm/open-store fs root))

(defn- close-store
  "Close a test store."
  [store]
  (dm/close-store store))

(defn- read-jsonl
  "Read all records from a JSONL file path in the fake filesystem."
  [fs path]
  (when-let [content (obs-io/read-file fs path)]
    (->> (str/split-lines content)
         (remove str/blank?)
         (mapv json/read-str))))

;; ---------------------------------------------------------------------------
;; Tests
;; ---------------------------------------------------------------------------

(deftest disabled-when-no-env-var
  (testing "memory-root returns nil when env var is absent"
    (is (nil? (dm/memory-root {})))
    (is (nil? (dm/memory-root {"OTHER_VAR" "value"}))))
  (testing "memory-root returns nil when env var is blank"
    (is (nil? (dm/memory-root {"IMPL_DAG_DECISION_MEMORY_DIR" ""})))
    (is (nil? (dm/memory-root {"IMPL_DAG_DECISION_MEMORY_DIR" "  "}))))
  (testing "enabled? returns false when disabled"
    (is (false? (dm/enabled? {})))
    (is (false? (dm/enabled? {"IMPL_DAG_DECISION_MEMORY_DIR" ""}))))
  (testing "enabled? returns true when configured"
    (is (true? (dm/enabled? {"IMPL_DAG_DECISION_MEMORY_DIR" "/tmp/dm"})))))

(deftest byte-compatible-no-op-when-store-is-nil
  (let [f (dm/wrap-recommend (fn [req] (assoc req "result" "ok")) nil :judgment
                             (reify obs-io/Clock (now [_] (Instant/now)))
                             (fakes/fake-uuids))
        result (f {"brief" "test"})]
    (is (= {"brief" "test" "result" "ok"} result))))

(deftest open-store-creates-directory-and-lock
  (let [{:keys [fs fs-state]} (make-fixtures)
        root "/tmp/dm-test"
        store (open-store {:fs fs} root)]
    (is (some? store))
    (is (= root (:root store)))
    (is (some? (:lock store)))
    (is (some? (:index store)))
    ;; Directory was created
    (is (true? (contains? (:dirs @fs-state) root)))
    ;; Lock file was acquired
    (is (true? (contains? (:locks @fs-state) (str root "/decision-memory.lock"))))
    (close-store store)))

(deftest open-store-rebuilds-index-from-existing-data
  (let [{:keys [fs]} (make-fixtures)
        root "/tmp/dm-rebuild"
        request {"brief" "rebuild test" "questions" {}}
        response {"result" "ok"}]
    ;; Write some data manually
    (obs-io/mkdirs! fs root)
    (let [case-id (dm/derive-case-id request)
          record {"case-id" case-id "request" request "backend" "judgment"
                  "prediction" response "timestamp" "2026-01-01T00:00:00Z"
                  "status" "pending" "question-ids" [] "settlement" nil}]
      (obs-io/write-atomic! fs (str root "/cases.jsonl")
                            (str (json/write-str record) "\n"))
      ;; Open store should rebuild index from the data file
      (let [store (dm/open-store fs root)]
        (is (some? (:index store)))
        (is (contains? @(:index store) case-id))
        (is (= "pending" (get-in @(:index store) [case-id "status"])))
        (close-store store)))))

(deftest record-decision-creates-jsonl-entry
  (let [{:keys [fs clock uuids sample-request sample-response]} (make-fixtures)
        root "/tmp/dm-record"
        store (open-store {:fs fs} root)
        case-id (dm/record-decision! store sample-request :judgment sample-response clock uuids)]
    (is (some? case-id))
    (is (string? case-id))
    ;; Verify JSONL file was created
    (let [records (read-jsonl fs (str root "/cases.jsonl"))]
      (is (= 1 (count records)))
      (is (= case-id (get (first records) "case-id")))
      (is (= "pending" (get (first records) "status")))
      (is (= "judgment" (get (first records) "backend"))))
    ;; Verify index was written
    (let [index (json/read-str (obs-io/read-file fs (str root "/case-index.json")))]
      (is (contains? index case-id))
      (is (= "pending" (get-in index [case-id "status"]))))
    (close-store store)))

(deftest record-decision-extracts-question-ids
  (let [{:keys [fs clock uuids]} (make-fixtures)
        root "/tmp/dm-questions"
        store (open-store {:fs fs} root)
        request {"brief" "test" "questions" {"q-alpha" {} "q-beta" {} "q-gamma" {}}}
        response {"result" "ok"}
        case-id (dm/record-decision! store request :judgment response clock uuids)]
    (is (some? case-id))
    (let [record (dm/get-case store case-id)]
      (is (= ["q-alpha" "q-beta" "q-gamma"] (get record "question-ids"))))
    (close-store store)))

(deftest record-decision-extracts-correlation
  (let [{:keys [fs clock uuids]} (make-fixtures)
        root "/tmp/dm-corr"
        store (open-store {:fs fs} root)
        request {"brief" "test" "run_id" "run-42" "revision_id" "rev-7" "node_id" "node-3"}
        response {"result" "ok"}
        case-id (dm/record-decision! store request :judgment response clock uuids)]
    (let [record (dm/get-case store case-id)]
      (is (= "run-42" (get-in record ["correlation" "run-id"])))
      (is (= "rev-7" (get-in record ["correlation" "revision-id"])))
      (is (= "node-3" (get-in record ["correlation" "node-id"]))))
    (close-store store)))

(deftest record-decision-is-idempotent
  (let [{:keys [fs clock uuids sample-request sample-response]} (make-fixtures)
        root "/tmp/dm-idempotent"
        store (open-store {:fs fs} root)
        case-id-1 (dm/record-decision! store sample-request :judgment sample-response clock uuids)
        case-id-2 (dm/record-decision! store sample-request :judgment sample-response clock uuids)]
    (is (= case-id-1 case-id-2))
    ;; Only one JSONL line
    (let [records (read-jsonl fs (str root "/cases.jsonl"))]
      (is (= 1 (count records))))
    (close-store store)))

(deftest record-decision-rejects-conflicting-duplicate
  (let [{:keys [fs clock uuids sample-request sample-response]} (make-fixtures)
        root "/tmp/dm-conflict"
        store (open-store {:fs fs} root)
        _ (dm/record-decision! store sample-request :judgment sample-response clock uuids)
        ;; Different response for same request should conflict
        different-response {"forward_rounds" 99}]
    (is (thrown-with-msg? clojure.lang.ExceptionInfo #"Duplicate case ID"
          (dm/record-decision! store sample-request :judgment different-response clock uuids)))
    (close-store store)))

(deftest settle-decision-updates-status
  (let [{:keys [fs clock uuids sample-request sample-response]} (make-fixtures)
        root "/tmp/dm-settle"
        store (open-store {:fs fs} root)
        case-id (dm/record-decision! store sample-request :judgment sample-response clock uuids)]
    ;; Settle as verified
    (let [result (dm/settle-decision! store case-id "verified"
                                       {"actual_outcome" "success"
                                        "evidence" "All checks passed"}
                                       clock)]
      (is (some? result))
      (is (= "verified" (get result "status")))
      (is (= "verified" (get-in result ["settlement" "outcome"])))
      (is (= "success" (get-in result ["settlement" "observed" "actual_outcome"]))))
    ;; Verify via get-case
    (let [record (dm/get-case store case-id)]
      (is (= "verified" (get record "status"))))
    (close-store store)))

(deftest settle-decision-preserves-original-prediction
  (let [{:keys [fs clock uuids sample-request sample-response]} (make-fixtures)
        root "/tmp/dm-preserve"
        store (open-store {:fs fs} root)
        case-id (dm/record-decision! store sample-request :judgment sample-response clock uuids)]
    (dm/settle-decision! store case-id "reviewed"
                          {"actual_outcome" "partial"}
                          clock {:gold-label "should_have_been_rejected"})
    (let [record (dm/get-case store case-id)]
      ;; Original prediction is untouched
      (is (= sample-response (get record "prediction")))
      ;; Settlement is separate
      (is (= "reviewed" (get-in record ["settlement" "outcome"])))
      (is (= "should_have_been_rejected" (get-in record ["settlement" "gold_label"])))
      ;; Original request is untouched
      (is (= "login-001" (get-in record ["request" "brief-id"]))))
    (close-store store)))

(deftest settle-decision-is-idempotent
  (let [{:keys [fs clock uuids sample-request sample-response]} (make-fixtures)
        root "/tmp/dm-settle-idempotent"
        store (open-store {:fs fs} root)
        case-id (dm/record-decision! store sample-request :judgment sample-response clock uuids)]
    (dm/settle-decision! store case-id "verified" {"outcome" "ok"} clock)
    ;; Same settlement again should work
    (let [result (dm/settle-decision! store case-id "verified" {"outcome" "ok"} clock)]
      (is (some? result))
      (is (= "verified" (get result "status"))))
    (close-store store)))

(deftest settle-decision-rejects-conflicting-outcome
  (let [{:keys [fs clock uuids sample-request sample-response]} (make-fixtures)
        root "/tmp/dm-settle-conflict"
        store (open-store {:fs fs} root)
        case-id (dm/record-decision! store sample-request :judgment sample-response clock uuids)]
    (dm/settle-decision! store case-id "verified" {"outcome" "ok"} clock)
    ;; Different outcome should throw
    (is (thrown-with-msg? clojure.lang.ExceptionInfo #"already settled"
          (dm/settle-decision! store case-id "reviewed" {"outcome" "different"} clock)))
    (close-store store)))

(deftest settle-decision-rejects-unknown-outcome
  (let [{:keys [fs clock uuids sample-request sample-response]} (make-fixtures)
        root "/tmp/dm-bad-outcome"
        store (open-store {:fs fs} root)
        case-id (dm/record-decision! store sample-request :judgment sample-response clock uuids)]
    (is (thrown-with-msg? clojure.lang.ExceptionInfo #"Settlement outcome must be one of"
          (dm/settle-decision! store case-id "invalid" {} clock)))
    (close-store store)))

(deftest settle-decision-rejects-nonexistent-case
  (let [{:keys [fs clock]} (make-fixtures)
        root "/tmp/dm-nonexistent"
        store (open-store {:fs fs} root)]
    (is (thrown-with-msg? clojure.lang.ExceptionInfo #"not found"
          (dm/settle-decision! store "nonexistent-id" "verified" {} clock)))
    (close-store store)))

(deftest pending-cases-excluded-from-verified-cases
  (let [{:keys [fs clock uuids sample-response]} (make-fixtures)
        root "/tmp/dm-pending-exclude"
        store (open-store {:fs fs} root)
        ;; Record two decisions
        req-1 {"brief" "feature-a" "questions" {}}
        req-2 {"brief" "feature-b" "questions" {}}
        case-1 (dm/record-decision! store req-1 :judgment sample-response clock uuids)
        case-2 (dm/record-decision! store req-2 :judgment sample-response clock uuids)]
    ;; Settle only the first
    (dm/settle-decision! store case-1 "verified" {"outcome" "ok"} clock)
    ;; verified-cases should only return case-1
    (let [verified (dm/verified-cases store)]
      (is (= 1 (count verified)))
      (is (= case-1 (get (first verified) "case-id"))))
    ;; list-cases with status filter
    (let [pending (dm/list-cases store "pending")]
      (is (= [case-2] pending)))
    (let [verified (dm/list-cases store "verified")]
      (is (= [case-1] verified)))
    (close-store store)))

(deftest redact-credentials-in-request-and-response
  (let [{:keys [fs clock uuids]} (make-fixtures)
        root "/tmp/dm-redact"
        store (open-store {:fs fs} root)
        synthetic-key (str "sk-" (apply str (repeat 24 "7")))
        synthetic-token (str "ghp_" (apply str (repeat 36 "A")))
        synthetic-private-key (str "-----BEGIN RSA " "PRIVATE KEY-----\nsynthetic-test-body")
        request {"brief" "test"
                 "api_key" synthetic-key
                 "token" synthetic-token
                 "safe_field" "hello"}
        response {"result" "ok" "secret" synthetic-private-key}
        case-id (dm/record-decision! store request :judgment response clock uuids)]
    (let [record (dm/get-case store case-id)]
      ;; Credential-shaped values should be redacted
      (is (not (str/includes? (pr-str record) synthetic-key)))
      (is (not (str/includes? (pr-str record) synthetic-token)))
      (is (not (str/includes? (pr-str record) synthetic-private-key)))
      ;; Safe values should be preserved
      (is (= "hello" (get-in record ["request" "safe_field"]))))
    (close-store store)))

(deftest redact-credentials-in-nested-maps
  (let [{:keys [fs clock uuids]} (make-fixtures)
        root "/tmp/dm-nested-redact"
        store (open-store {:fs fs} root)
        synthetic-key (str "sk-" (apply str (repeat 24 "8")))
        request {"brief" "test"
                 "state" {"credentials" {"api_key" synthetic-key}
                          "safe" {"name" "test"}}}
        response {"result" "ok"}
        case-id (dm/record-decision! store request :judgment response clock uuids)]
    (let [record (dm/get-case store case-id)]
      (is (not (str/includes? (pr-str record) synthetic-key)))
      (is (= "test" (get-in record ["request" "state" "safe" "name"]))))
    (close-store store)))

(deftest evidence-truncation-at-2000-chars
  (let [{:keys [fs clock uuids sample-request sample-response]} (make-fixtures)
        root "/tmp/dm-evidence-trunc"
        store (open-store {:fs fs} root)
        case-id (dm/record-decision! store sample-request :judgment sample-response clock uuids)
        long-evidence (apply str (repeat 2500 "x"))]
    (let [result (dm/settle-decision! store case-id "verified"
                                       {"evidence" long-evidence
                                        "rationale" "short rationale"}
                                       clock)]
      (is (some? result))
      ;; Evidence should be truncated
      (let [stored-evidence (get-in result ["settlement" "observed" "evidence"])]
        (is (< (count stored-evidence) 2100))
        (is (str/includes? stored-evidence "TRUNCATED")))
      ;; Short fields are not truncated
      (is (= "short rationale" (get-in result ["settlement" "observed" "rationale"]))))
    (close-store store)))

(deftest record-size-cap-at-50kib
  (let [{:keys [fs clock uuids]} (make-fixtures)
        root "/tmp/dm-size-cap"
        store (open-store {:fs fs} root)
        ;; Create a request that's small but a response that's large
        large-response (into {} (for [i (range 500)]
                                  [(str "field-" i) (apply str (repeat 200 "x"))]))
        request {"brief" "small" "questions" {}}
        case-id (dm/record-decision! store request :judgment large-response clock uuids)]
    (let [record (dm/get-case store case-id)]
      ;; The response should be truncated
      (is (true? (get record "response_truncated")))
      ;; The JSONL record should still be readable
      (is (= "pending" (get record "status"))))
    (close-store store)))

(deftest record-and-settle-convenience
  (let [{:keys [fs clock uuids sample-request sample-response]} (make-fixtures)
        root "/tmp/dm-record-settle"
        store (open-store {:fs fs} root)
        case-id (dm/record-and-settle! store sample-request :judgment sample-response
                                        clock uuids "verified"
                                        {"actual" "success"})]
    (is (some? case-id))
    (let [record (dm/get-case store case-id)]
      (is (= "verified" (get record "status")))
      (is (= "success" (get-in record ["settlement" "observed" "actual"]))))
    (close-store store)))

(deftest derive-case-id-is-deterministic
  (let [request {"brief" "test" "questions" {"q1" {}}}
        id-1 (dm/derive-case-id request)
        id-2 (dm/derive-case-id request)]
    (is (= id-1 id-2))
    ;; Different requests produce different IDs
    (let [id-3 (dm/derive-case-id (assoc request "brief" "different"))]
      (is (not= id-1 id-3)))))

(deftest derive-case-id-strips-timestamps
  (let [id-1 (dm/derive-case-id {"brief" "test" "timestamp" "now"})
        id-2 (dm/derive-case-id {"brief" "test" "timestamp" "later"})
        id-3 (dm/derive-case-id {"brief" "test" "occurred_at" "now"})]
    ;; All should be the same (timestamps are stripped)
    (is (= id-1 id-2 id-3))))

(deftest get-case-returns-nil-for-missing
  (let [{:keys [fs]} (make-fixtures)
        root "/tmp/dm-get-missing"
        store (open-store {:fs fs} root)]
    (is (nil? (dm/get-case store "nonexistent-id")))
    (close-store store)))

(deftest store-lock-prevents-concurrent-open
  (let [{:keys [fs]} (make-fixtures)
        root "/tmp/dm-lock-test"
        store-1 (open-store {:fs fs} root)]
    ;; Second open should fail
    (is (thrown-with-msg? clojure.lang.ExceptionInfo #"Cannot acquire decision-memory lock"
          (dm/open-store fs root)))
    (close-store store-1)))

(deftest close-store-releases-lock
  (let [{:keys [fs]} (make-fixtures)
        root "/tmp/dm-close-test"
        store-1 (open-store {:fs fs} root)]
    (close-store store-1)
    ;; Second open should succeed now
    (let [store-2 (dm/open-store fs root)]
      (is (some? store-2))
      (close-store store-2))))

(deftest scalar-legacy-requests-are-preserved
  (let [{:keys [fs clock uuids]} (make-fixtures)
        root "/tmp/dm-legacy"
        store (open-store {:fs fs} root)
        ;; Scalar request (non-map) — the brief says preserve unchanged
        scalar-request "just-a-string"
        response {"result" "ok"}
        case-id (dm/record-decision! store scalar-request :judgment response clock uuids)]
    (is (some? case-id))
    (let [record (dm/get-case store case-id)]
      ;; The request is stored as-is (redacted, which for a string is a no-op)
      (is (some? (get record "request"))))
    (close-store store)))

(deftest wrap-recommend-records-decisions
  (let [{:keys [fs clock uuids sample-request sample-response]} (make-fixtures)
        root "/tmp/dm-wrap"
        store (open-store {:fs fs} root)
        call-count (atom 0)
        recommend-fn (fn [_req] (swap! call-count inc) sample-response)
        wrapped (dm/wrap-recommend recommend-fn store :judgment clock uuids)]
    ;; Call the wrapped function
    (let [result (wrapped sample-request)]
      (is (= sample-response result))
      (is (= 1 @call-count)))
    ;; Decision should be recorded
    (let [records (read-jsonl fs (str root "/cases.jsonl"))]
      (is (= 1 (count records))))
    (close-store store)))

(deftest wrap-recommend-is-no-op-when-store-nil
  (let [call-count (atom 0)
        recommend-fn (fn [_req] (swap! call-count inc) {"result" "ok"})
        wrapped (dm/wrap-recommend recommend-fn nil :judgment
                                   (reify obs-io/Clock (now [_] (Instant/now)))
                                   (fakes/fake-uuids))]
    (is (= {"result" "ok"} (wrapped {"brief" "test"})))
    (is (= 1 @call-count))))

(deftest list-cases-returns-all-when-no-filter
  (let [{:keys [fs clock uuids]} (make-fixtures)
        root "/tmp/dm-list-all"
        store (open-store {:fs fs} root)
        req-1 {"brief" "a" "questions" {}}
        req-2 {"brief" "b" "questions" {}}
        resp {"result" "ok"}
        id-1 (dm/record-decision! store req-1 :judgment resp clock uuids)
        id-2 (dm/record-decision! store req-2 :judgment resp clock uuids)]
    (let [all (dm/list-cases store)]
      (is (= 2 (count all)))
      (is (= #{id-1 id-2} (set all))))
    (close-store store)))

(deftest list-cases-returns-nil-when-store-nil
  (is (nil? (dm/list-cases nil)))
  (is (nil? (dm/list-cases nil "pending"))))

(deftest verified-cases-returns-nil-when-store-nil
  (is (nil? (dm/verified-cases nil))))

(deftest get-case-returns-nil-when-store-nil
  (is (nil? (dm/get-case nil "any-id"))))

(deftest record-decision-returns-nil-when-store-nil
  (let [{:keys [clock uuids]} (make-fixtures)]
    (is (nil? (dm/record-decision! nil {} :judgment {} clock uuids)))))

(deftest settle-decision-returns-nil-when-store-nil
  (let [{:keys [clock]} (make-fixtures)]
    (is (nil? (dm/settle-decision! nil "id" "verified" {} clock)))))

(deftest record-and-settle-returns-nil-when-store-nil
  (let [{:keys [clock uuids]} (make-fixtures)]
    (is (nil? (dm/record-and-settle! nil {} :judgment {} clock uuids "verified" {})))))

(deftest full-persistence-cycle
  (let [{:keys [fs clock uuids sample-request sample-response]} (make-fixtures)
        root "/tmp/dm-full-cycle"
        ;; Phase 1: record
        store-1 (open-store {:fs fs} root)
        case-id (dm/record-decision! store-1 sample-request :judgment sample-response clock uuids)
        _ (close-store store-1)
        ;; Phase 2: reopen and settle
        store-2 (dm/open-store fs root)
        _ (dm/settle-decision! store-2 case-id "verified"
                                {"actual_outcome" "all_green"
                                 "evidence" "Integration tests pass"}
                                clock {:gold-label "gold_standard"})
        _ (close-store store-2)
        ;; Phase 3: reopen and read back
        store-3 (dm/open-store fs root)
        record (dm/get-case store-3 case-id)]
    (is (some? record))
    (is (= case-id (get record "case-id")))
    (is (= "verified" (get record "status")))
    (is (= "all_green" (get-in record ["settlement" "observed" "actual_outcome"])))
    (is (= "gold_standard" (get-in record ["settlement" "gold_label"])))
    ;; Original prediction preserved
    (is (= sample-response (get record "prediction")))
    (close-store store-3)))

(deftest settlement-appends-and-rebuilds-latest-record
  (let [{:keys [fs clock uuids sample-request sample-response]} (make-fixtures)
        root "/tmp/dm-append-only"
        store (open-store {:fs fs} root)
        case-id (dm/record-decision! store sample-request :judgment sample-response clock uuids)
        path (str root "/cases.jsonl")
        pending-content (obs-io/read-file fs path)
        prediction (get (dm/get-case store case-id) "prediction")
        settled (dm/settle-decision! store case-id "verified" {"result" "passed"} clock
                                     {:gold-label "accept"})
        content (obs-io/read-file fs path)
        records (read-jsonl fs path)]
    (is (str/starts-with? content pending-content))
    (is (= 2 (count records)))
    (is (= "pending" (get (first records) "status")))
    (is (= "verified" (get (second records) "status")))
    (is (= prediction (get settled "prediction")))
    (close-store store)
    (let [reopened (dm/open-store fs root)
          recovered (dm/get-case reopened case-id)]
      (is (= "verified" (get recovered "status")))
      (is (= {"result" "passed"} (get-in recovered ["settlement" "observed"])))
      (is (= "accept" (get-in recovered ["settlement" "gold_label"])))
      (is (= prediction (get recovered "prediction")))
      (close-store reopened))))

(deftest conflicting-settlement-evidence-leaves-history-unchanged
  (let [{:keys [fs clock uuids sample-request sample-response]} (make-fixtures)
        root "/tmp/dm-settlement-evidence-conflict"
        store (open-store {:fs fs} root)
        case-id (dm/record-decision! store sample-request :judgment sample-response clock uuids)
        _ (dm/settle-decision! store case-id "verified" {"result" "passed"} clock
                              {:gold-label "accept"})
        path (str root "/cases.jsonl")
        before (obs-io/read-file fs path)]
    (is (thrown-with-msg? clojure.lang.ExceptionInfo #"different evidence"
          (dm/settle-decision! store case-id "verified" {"result" "failed"} clock
                               {:gold-label "accept"})))
    (is (thrown-with-msg? clojure.lang.ExceptionInfo #"different evidence"
          (dm/settle-decision! store case-id "verified" {"result" "passed"} clock
                               {:gold-label "reject"})))
    (is (= before (obs-io/read-file fs path)))
    (is (= 2 (count (read-jsonl fs path))))
    (close-store store)))

(deftest malformed-history-fails-open-and-releases-lock
  (let [{:keys [fs fs-state]} (make-fixtures)
        root "/tmp/dm-malformed"]
    (obs-io/mkdirs! fs root)
    (obs-io/write-atomic! fs (str root "/cases.jsonl") "{not-json\n")
    (is (thrown-with-msg? clojure.lang.ExceptionInfo #"Invalid decision-memory JSONL at line 1"
          (dm/open-store fs root)))
    (is (empty? (:locks @fs-state)))))

(deftest rebuild-index-preserves-physical-line-numbers
  (let [{:keys [fs]} (make-fixtures)
        root "/tmp/dm-blank-line"
        request {"brief" "after blank line"}
        case-id (dm/derive-case-id request)
        record {"case-id" case-id "request" request "backend" "judgment"
                "prediction" {"choice" "accept"} "status" "pending"
                "question-ids" [] "settlement" nil}]
    (obs-io/mkdirs! fs root)
    (obs-io/write-atomic! fs (str root "/cases.jsonl")
                          (str "\n" (json/write-str record) "\n"))
    (let [store (dm/open-store fs root)]
      (is (= request (get (dm/get-case store case-id) "request")))
      (is (= [case-id] (dm/list-cases store)))
      (close-store store))))

(deftest settlement-redacts-and-bounds-nested-evidence
  (let [{:keys [fs clock uuids]} (make-fixtures)
        root "/tmp/dm-settlement-redaction"
        store (open-store {:fs fs} root)
        synthetic-key (str "sk-" (apply str (repeat 24 "9")))
        case-id (dm/record-decision! store {"brief" "settlement evidence"} :judgment
                                     {"choice" "accept"} clock uuids)
        settled (dm/settle-decision! store case-id "reviewed"
                                     {"api_key" synthetic-key
                                      "nested" {"evidence" (apply str (repeat 2400 "e"))}}
                                     clock)
        stored (pr-str settled)]
    (is (not (str/includes? stored synthetic-key)))
    (is (= "**REDACTED**" (get-in settled ["settlement" "observed" "api_key"])))
    (is (str/includes? (get-in settled ["settlement" "observed" "nested" "evidence"])
                       "TRUNCATED"))
    (is (some #{"observed.nested.evidence"} (get settled "evidence_truncated")))
    (close-store store)))

(deftest complete-record-byte-cap-has-explicit-unavailable-metadata
  (let [{:keys [fs clock uuids]} (make-fixtures)
        root "/tmp/dm-complete-record-cap"
        store (open-store {:fs fs} root)
        questions (into {} (for [index (range 10000)]
                             [(str "question-" index) {"type" "choice"}]))
        case-id (dm/record-decision! store {"brief" "many questions" "questions" questions}
                                     :judgment {"choice" "accept"} clock uuids)
        record (dm/get-case store case-id)
        content (obs-io/read-file fs (str root "/cases.jsonl"))
        serialized (first (str/split-lines content))]
    (is (true? (get record "storage_truncated")))
    (is (= "unavailable" (get-in record ["request" "status"])))
    (is (= "unavailable" (get-in record ["prediction" "status"])))
    (is (= "unavailable" (get record "question_ids_status")))
    (is (<= (count (.getBytes serialized "UTF-8")) 51200))
    (close-store store)))

(deftest case-id-canonicalization-is-independent-of-map-order
  (let [left (array-map "brief" "canonical" "questions" (array-map "a" {} "b" {}))
        right (hash-map "questions" (hash-map "b" {} "a" {}) "brief" "canonical")]
    (is (= (dm/derive-case-id left) (dm/derive-case-id right)))))

(deftest append-recovers-a-final-line-without-newline
  (let [{:keys [fs clock uuids]} (make-fixtures)
        root "/tmp/dm-missing-newline"
        first-request {"brief" "first"}
        first-record {"case-id" (dm/derive-case-id first-request)
                      "request" first-request "backend" "judgment"
                      "prediction" {"choice" "accept"} "status" "pending"
                      "question-ids" [] "settlement" nil}]
    (obs-io/mkdirs! fs root)
    (obs-io/write-atomic! fs (str root "/cases.jsonl") (json/write-str first-record))
    (let [store (dm/open-store fs root)
          second-id (dm/record-decision! store {"brief" "second"} :judgment
                                         {"choice" "reject"} clock uuids)]
      (is (some? second-id))
      (is (= 2 (count (read-jsonl fs (str root "/cases.jsonl")))))
      (is (= "second" (get-in (dm/get-case store second-id) ["request" "brief"])))
      (close-store store))))
