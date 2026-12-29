(ns impl-dag.run-store-test
  (:require [clojure.java.io :as jio]
            [clojure.string :as str]
            [clojure.test :refer [deftest is testing]]
            [impl-dag.run-store :as store]
            [impl-dag.scripted-agent :as test-fs]
            [impl-dag.system :as system]
            [observability.fakes :as fakes]
            [observability.io :as obs-io])
  (:import [java.nio.file Files]
           [java.nio.file.attribute FileAttribute]))

(defn- open-store []
  (store/run-store (system/make-system) (test-fs/temp-dir)))

(defn- begin [s node inputs]
  (store/begin-attempt! (:system s) s node
                        (get (store/load-manifest (:system s) s) "active_revision")
                        inputs "executor"))

(defn- complete [s node inputs]
  (let [attempt (begin s node inputs)
        id (get attempt "id")]
    (spit (jio/file (store/attempt-dir s id) "result.txt") node)
    (store/finish-attempt! (:system s) s id "done" {:artifacts {"result" "result.txt"}})))

(deftest durable-attempt-recovery
  (let [s (open-store)
        running (begin s "a" {})
        id (get running "id")
        reopened (store/run-store (:system s) (:out-dir s))]
    (is (= [running] (store/recover! (:system s) reopened)))
    (is (thrown-with-msg? clojure.lang.ExceptionInfo #"unresolved running attempt" (begin reopened "a" {})))
    (is (thrown-with-msg? clojure.lang.ExceptionInfo #"finish state"
                          (store/finish-attempt! (:system s) reopened id "indeterminate")))
    (store/finish-attempt! (:system s) reopened id "interrupted")
    (is (empty? (store/recover! (:system s) s)))
    (is (thrown-with-msg? clojure.lang.ExceptionInfo #"is not running"
                          (store/finish-attempt! (:system s) reopened id "done")))
    (let [attempt (complete reopened "a" {})]
      (is (= {"a" (get attempt "id")}
             (store/accept-attempt! (:system s) reopened (get attempt "id") nil {})))
      (is (= #{"interrupted" "done"} (into #{} (map #(get % "state")) (store/metrics (:system s) s))))
      (is (every? nil? (map #(get % "cost_usd") (store/metrics (:system s) s)))))))

(deftest dependent-provenance-is-bound-to-the-accepted-producer
  (let [s (open-store)
        a (get (complete s "a" {}) "id")
        deps {"dependencies" {"a" a}}]
    (store/accept-attempt! (:system s) s a nil {})
    (let [b (get (complete s "b" deps) "id")
          c-inputs {"dependencies" {"b" b}}]
      (store/accept-attempt! (:system s) s b nil deps)
      (let [c (get (complete s "c" c-inputs) "id")
            replacement (get (complete s "a" {}) "id")]
        (store/accept-attempt! (:system s) s c nil c-inputs)
        (is (= #{a b c} (store/check-integrity (:system s) s)))
        (is (= {"a" replacement} (store/accept-attempt! (:system s) s replacement nil {})))
        (is (= #{replacement} (store/check-integrity (:system s) s)))
        (is (thrown-with-msg? clojure.lang.ExceptionInfo #"no longer the accepted attempt"
                              (store/accept-attempt! (:system s) s b nil deps)))
        (is (= 4 (count (store/metrics (:system s) s))))))))

(deftest recorded-artifacts-are-confined-and-hashed
  (let [s (open-store)
        a (complete s "a" {})
        id (get a "id")
        dir (jio/file (store/attempt-dir s id))
        outside (jio/file (:out-dir s) "outside.txt")]
    (spit outside "unrelated")
    (Files/createSymbolicLink (.toPath (jio/file dir "link.txt")) (.toPath outside)
                             (make-array FileAttribute 0))
    (testing "block symlinks, traversal, and missing files"
      (doseq [[path error] [["link.txt" #"symlink"] ["../bad" #"escapes"]
                            ["missing.txt" #"missing or escapes"]]]
        (is (thrown-with-msg? clojure.lang.ExceptionInfo error
                              (store/validate-artifacts (:system s) s
                                                        (assoc a "artifacts" {"result" path}))))))
    (testing "warm and reopened readers enforce recorded binary SHA-256"
      (store/accept-attempt! (:system s) s id nil {})
      (is (= "ca978112ca1bbdcafac231b39a23dc4da786eff8147c4e72b9807785afee48bb"
             (get-in (store/load-manifest (:system s) s) ["attempts" id "artifact_hashes" "result"])))
      (spit (jio/file dir "result.txt") "changed")
      (is (empty? (store/accepted-attempts (:system s)
                                           (store/run-store (:system s) (:out-dir s)) nil)))
      (is (thrown-with-msg? clojure.lang.ExceptionInfo #"fingerprint mismatch"
                            (store/accept-attempt! (:system s) s id nil {})))
      (is (thrown-with-msg? clojure.lang.ExceptionInfo #"fingerprint mismatch"
                            (store/check-integrity (:system s) s))))))

(deftest read-only-and-aborted-updates-do-not-rewrite-the-manifest
  (let [s (open-store)
        path (jio/file (:manifest-path s))
        original (slurp path)]
    (spit path (str original "\n"))
    (is (= 1 (get (store/update! (:system s) s (constantly nil)) "schema_version")))
    (is (thrown? IllegalStateException
                 (store/update! (:system s) s (fn [_] (throw (IllegalStateException. "abort"))))))
    (is (= (str original "\n") (slurp path)))
    (spit path (str original "{}"))
    (is (thrown-with-msg? clojure.lang.ExceptionInfo #"invalid adaptive run manifest"
                          (store/load-manifest (:system s) s)))))

(deftest adaptive-root-and-manifest-cannot-be-symlinks
  (let [out-dir (test-fs/temp-dir)
        outside (jio/file (test-fs/temp-dir))
        sys (system/make-system)
        attrs (make-array FileAttribute 0)
        link (.toPath (jio/file out-dir ".adaptive"))]
    (Files/createSymbolicLink link (.toPath outside) attrs)
    (is (thrown-with-msg? clojure.lang.ExceptionInfo #"cannot open owned adaptive directory"
                          (store/run-store sys out-dir)))
    (is (empty? (seq (.list outside))))
    (Files/delete link)
    (let [s (store/run-store sys out-dir)
          path (.toPath (jio/file (:manifest-path s)))
          target (jio/file outside "manifest.json")]
      (spit target (slurp (.toFile path)))
      (Files/delete path)
      (Files/createSymbolicLink path (.toPath target) attrs)
      (is (thrown-with-msg? clojure.lang.ExceptionInfo #"adaptive store IO failed"
                            (store/run-store sys out-dir)))
      (is (thrown-with-msg? clojure.lang.ExceptionInfo #"invalid adaptive run manifest"
                            (store/load-manifest sys s))))))

(deftest verification-requires-live-binding-and-unchanged-files
  (let [s (open-store)
        a (get (complete s "a" {}) "id")
        accepted (store/accept-attempt! (:system s) s a nil {})
        verify (get (store/begin-attempt! (:system s) s "feature" nil {} "verifier"
                                          {:stage "verify"})
                    "id")
        verdict (jio/file (store/attempt-dir s verify) "verdict.json")]
    (spit verdict "{}")
    (let [record (store/finish-attempt! (:system s) s verify "done"
                                        {:artifacts {"verdict" "verdict.json"}})
          hashes (store/fingerprint-artifacts (:system s) s record)]
      (store/update! (:system s) s
                     #(-> %
                          (assoc-in ["attempts" verify "artifact_hashes"] hashes)
                          (assoc "verification" {"state" "passed" "attempt_id" verify
                                                 "revision_id" nil "accepted" accepted}))))
    (is (store/verification-fresh? (:system s) s (store/load-manifest (:system s) s) nil accepted))
    (is (not (store/verification-fresh? (:system s) s (store/load-manifest (:system s) s) nil {})))
    (spit verdict "updated")
    (is (re-find #"verification artifact failed integrity check"
                 (store/verification-problem (:system s) s (store/load-manifest (:system s) s)
                                             nil accepted)))
    (store/update! (:system s) s #(assoc % "active_revision" "new"))
    (is (= {} (get (store/load-manifest (:system s) s) "accepted")))
    (is (= {} (get (store/load-manifest (:system s) s) "verification")))))

(deftest output-owner-lock-is-shared
  (let [s (open-store)
        started (promise)
        acquired (promise)
        worker (atom nil)]
    (store/with-owner (:system s) s
      (fn []
        (reset! worker (future
                         (deliver started true)
                         (store/with-run-owner (:system s) (:out-dir s) #(deliver acquired true))))
        (is (= true (deref started 2000 :timeout)))
        (is (= :blocked (deref acquired 75 :blocked)))))
    (is (= true (deref acquired 2000 :timeout)))
    (is (not= :timeout (deref @worker 2000 :timeout)))))

;; ---------------------------------------------------------------------------
;; Candidate 3: the breaking gate's additive "brief_decisions" ledger

(deftest brief-decisions-ledger-appends-under-lock-and-survives-reopen
  (let [s (open-store)]
    (is (empty? (store/brief-decisions (store/load-manifest (:system s) s)))
        "a run predating the gate has an empty ledger")
    (store/record-brief-decision! (:system s) s {"node" "a" "action" "route-cheap"
                                                 "confidence" 0.9 "draft_cost" {"status" "estimated"
                                                                                "total_usd" 0.2}})
    (store/record-brief-decision! (:system s) s {"node" "b" "action" "split-node"
                                                 "revision" "digest-1" "cost_increased" true
                                                 "justification" "covers it"})
    (let [manifest (store/load-manifest (:system s) s)
          reopened (store/run-store (:system s) (:out-dir s))]
      (is (= ["a" "b"] (mapv #(get % "node") (store/brief-decisions manifest))))
      (is (= ["route-cheap" "split-node"]
             (mapv #(get % "action") (store/brief-decisions manifest)))
          "entries keep append order inside the locked update")
      (is (= "digest-1" (get (second (store/brief-decisions manifest)) "revision"))
          "a split activation records its revision digest")
      (is (= (store/brief-decisions manifest)
             (store/brief-decisions (store/load-manifest (:system s) reopened)))
          "the additive ledger is durable across a store reopen"))
    (is (= 1 (get (store/load-manifest (:system s) s) "schema_version"))
        "ledger writes preserve the manifest schema")))


;; ---------------------------------------------------------------------------
;; C05/P05: attempt admission characterization (existing behavior)
;; ---------------------------------------------------------------------------

(defn- activate-revision!
  "Record a revision and make it active so admission rules have a live head."
  [s revision-id]
  (store/update! (:system s) s #(-> %
                                    (update "revisions" conj {"id" revision-id})
                                    (assoc "active_revision" revision-id))))

(deftest ordinary-admission-enforces-revision-unresolved-and-ceiling
  (let [s (open-store)]
    (activate-revision! s "rev-1")
    (testing "stale revision is rejected inside the store transaction"
      (is (thrown-with-msg? clojure.lang.ExceptionInfo #"not the active revision"
                            (store/begin-attempt! (:system s) s "a" "rev-0" {} "executor"))))
    (let [attempt (store/begin-attempt! (:system s) s "a" "rev-1" {} "executor")]
      (testing "an unresolved running attempt for the node blocks re-admission"
        (is (thrown-with-msg? clojure.lang.ExceptionInfo #"unresolved running attempt"
                              (store/begin-attempt! (:system s) s "a" "rev-1" {} "executor"))))
      (store/finish-attempt! (:system s) s (get attempt "id") "interrupted")
      (testing "the total-attempt ceiling rejects further admission"
        (store/begin-attempt! (:system s) s "a" "rev-1" {} "executor" {:max-total-attempts 2})
        (is (thrown-with-msg? clojure.lang.ExceptionInfo #"maximum total attempt dispatches reached"
                              (store/begin-attempt! (:system s) s "b" "rev-1" {} "executor"
                                                    {:max-total-attempts 2})))))))

(deftest directional-admission-enforces-revision-unresolved-and-ceiling
  (let [s (open-store)]
    (activate-revision! s "rev-1")
    (testing "stale revision is rejected inside the store transaction"
      (is (thrown-with-msg? clojure.lang.ExceptionInfo #"not the active revision"
                            (store/reserve-pass-attempt! (:system s) s "forward" "res-0" "a"
                                                         "rev-0" {} "executor" {}))))
    (let [attempt (store/reserve-pass-attempt! (:system s) s "forward" "res-1" "a"
                                               "rev-1" {} "executor" {})]
      (testing "an unresolved running attempt for the node blocks a second reservation"
        (is (thrown-with-msg? clojure.lang.ExceptionInfo #"unresolved running attempt"
                              (store/reserve-pass-attempt! (:system s) s "forward" "res-2" "a"
                                                           "rev-1" {} "executor" {}))))
      (store/finish-attempt! (:system s) s (get attempt "id") "interrupted")
      (testing "the total-attempt ceiling rejects further reservation"
        (store/reserve-pass-attempt! (:system s) s "forward" "res-3" "a" "rev-1" {} "executor"
                                     {:max-total-attempts 2})
        (is (thrown-with-msg? clojure.lang.ExceptionInfo #"maximum total attempt dispatches reached"
                              (store/reserve-pass-attempt! (:system s) s "forward" "res-4" "b"
                                                           "rev-1" {} "executor"
                                                           {:max-total-attempts 2})))))))

(deftest directional-reservation-retry-after-restart-returns-original-attempt
  (let [s (open-store)]
    (activate-revision! s "rev-1")
    (let [attempt (store/reserve-pass-attempt! (:system s) s "forward" "res-1" "a"
                                               "rev-1" {} "executor" {:pass-id "p1"})
          reopened (store/run-store (:system s) (:out-dir s))
          retried (store/reserve-pass-attempt! (:system s) reopened "forward" "res-1" "a"
                                               "rev-1" {} "executor" {:pass-id "p1"})]
      (is (= attempt retried)
          "same reservation returns the original attempt without spending another")
      (is (= 1 (count (get (store/load-manifest (:system s) reopened) "attempts")))))))

(deftest ordinary-admission-rejects-duplicate-attempt-id
  (let [s0 (open-store)
        fixed-uuid "11111111-2222-3333-4444-555555555555"
        s (assoc-in s0 [:system :uuids]
                    (reify obs-io/UuidGenerator
                      (next-uuid [_] (java.util.UUID/fromString fixed-uuid))))]
    (activate-revision! s "rev-1")
    (store/begin-attempt! (:system s) s "a" "rev-1" {} "executor")
    (is (thrown-with-msg? clojure.lang.ExceptionInfo #"already exists in history"
                          (store/begin-attempt! (:system s) s "b" "rev-1" {} "executor")))))

(deftest attempt-session-settles-success-and-failure-once
  (let [s (open-store)]
    (activate-revision! s "rev-1")
    (testing "successful worker result validates and settles done durably"
      (let [attempt (store/begin-attempt! (:system s) s "a" "rev-1" {} "executor")
            id (get attempt "id")
            dir (store/attempt-dir s id)]
        (spit (jio/file dir "result.txt") "ok")
        (let [result (store/execute-attempt!
                      (:system s) s attempt
                      (fn [d]
                        (is (= dir d) "worker receives the attempt's owned directory")
                        {"artifacts" {"result" "result.txt"} "metrics" {"input_tokens" 3}})
                      {:settle (fn [_ result]
                                 {:metrics (get result "metrics")
                                  :artifacts (get result "artifacts")})})
              record (get-in (store/load-manifest (:system s) s) ["attempts" id])]
          (is (= {"result" "result.txt"} (get result "artifacts")))
          (is (= "done" (get record "state")))
          (is (= {"input_tokens" 3} (get record "metrics")))
          (is (= {"result" "result.txt"} (get record "artifacts"))))))
    (testing "worker failure with metrics settles failed with attribution before re-throw"
      (let [attempt (store/begin-attempt! (:system s) s "b" "rev-1" {} "executor")
            id (get attempt "id")
            boom (ex-info "worker exploded" {:metrics {"input_tokens" 9}})]
        (is (thrown-with-msg? clojure.lang.ExceptionInfo #"worker exploded"
                              (store/execute-attempt!
                               (:system s) s attempt (fn [_] (throw boom))
                               {:settle (fn [_ _] {})})))
        (let [record (get-in (store/load-manifest (:system s) s) ["attempts" id])]
          (is (= "failed" (get record "state")))
          (is (= {"input_tokens" 9} (get record "metrics")))
          (is (= "worker exploded" (get record "error"))))))
    (testing "failure kind attribution reaches the attempt record; absent kind adds no keys"
      (let [attempt (store/begin-attempt! (:system s) s "k" "rev-1" {} "executor")
            id (get attempt "id")]
        (is (thrown? clojure.lang.ExceptionInfo
                     (store/execute-attempt!
                      (:system s) s attempt
                      (fn [_] (throw (ex-info "billing" {:error-kind :provider-billing
                                                         :router-code "billing"
                                                         :request-id "req-9"})))
                      {:settle (fn [_ _] {})})))
        (let [record (get-in (store/load-manifest (:system s) s) ["attempts" id])]
          (is (= "failed" (get record "state")))
          (is (= "provider-billing" (get record "error_kind")))
          (is (= "billing" (get record "router_code")))
          (is (= "req-9" (get record "request_id")))))
      (let [attempt (store/begin-attempt! (:system s) s "k2" "rev-1" {} "executor")
            id (get attempt "id")]
        (is (thrown? clojure.lang.ExceptionInfo
                     (store/execute-attempt!
                      (:system s) s attempt
                      (fn [_] (throw (ex-info "string kind" {:error-kind "provider-new"})))
                      {:settle (fn [_ _] {})})))
        (is (= "provider-new" (get-in (store/load-manifest (:system s) s)
                                      ["attempts" id "error_kind"]))))
      (let [attempt (store/begin-attempt! (:system s) s "k2b" "rev-1" {} "executor")
            id (get attempt "id")]
        (is (thrown? clojure.lang.ExceptionInfo
                     (store/execute-attempt!
                      (:system s) s attempt
                      (fn [_] (throw (ex-info "ns kind" {:error-kind :provider/billing})))
                      {:settle (fn [_ _] {})})))
        (is (= "provider/billing" (get-in (store/load-manifest (:system s) s)
                                          ["attempts" id "error_kind"]))
            "the namespace of the kind survives into the manifest"))
      (let [attempt (store/begin-attempt! (:system s) s "k3" "rev-1" {} "executor")
            id (get attempt "id")]
        (is (thrown? clojure.lang.ExceptionInfo
                     (store/execute-attempt!
                      (:system s) s attempt
                      (fn [_] (throw (ex-info "no kind" {})))
                      {:settle (fn [_ _] {})})))
        (let [record (get-in (store/load-manifest (:system s) s) ["attempts" id])]
          (is (not-any? #(contains? record %) ["error_kind" "router_code" "request_id"])))))
    (testing "interrupted workers settle interrupted"
      (let [attempt (store/begin-attempt! (:system s) s "c" "rev-1" {} "executor")
            id (get attempt "id")]
        (is (thrown? InterruptedException
                     (store/execute-attempt!
                      (:system s) s attempt (fn [_] (throw (InterruptedException. "cancelled")))
                      {:settle (fn [_ _] {})})))
        (is (= "interrupted" (get-in (store/load-manifest (:system s) s)
                                     ["attempts" id "state"])))))))

(deftest accepted-reads-separate-pointers-from-checked-results
  (let [s (open-store)
        id (get (complete s "a" {}) "id")]
    (is (= {} (store/accepted-pointers {})) "a manifest without the key")
    (store/accept-attempt! (:system s) s id nil {})
    (is (= {"a" id} (store/accepted-pointers (store/load-manifest (:system s) s))))
    (is (= #{"a"} (set (keys (store/accepted-attempts (:system s) s nil)))))
    (doseq [[field value] {"node_id" "b" "state" "failed" "revision_id" "older"}]
      (testing field
        (let [stale (assoc-in (store/load-manifest (:system s) s) ["attempts" id field] value)]
          (is (= {"a" id} (store/accepted-pointers stale)))
          (is (empty? (store/accepted-attempts (:system s) s nil stale))))))
    (testing "changed artifact"
      (spit (jio/file (store/attempt-dir s id) "result.txt") "changed")
      (is (= {"a" id} (store/accepted-pointers (store/load-manifest (:system s) s))))
      (is (empty? (store/accepted-attempts (:system s) s nil))))))

;; ---------------------------------------------------------------------------
;; Side-effect contracts through the injected fake filesystem (OBS-08):
;; exact effect ordering, unchanged state after refused updates, and lock
;; release after success and failure. No with-redefs, no ambient I/O.
;; ---------------------------------------------------------------------------

(defn- fake-run
  "A system backed by the baseline in-memory fake filesystem plus
  deterministic clock and UUID sources, the opened store, and the fake
  itself (for effect-log/state inspection)."
  ([] (fake-run {}))
  ([opts]
   (let [fake (fakes/fake-filesystem (select-keys opts [:fail-writes :fail-reads
                                                        :fail-locks :fail-releases]))
         system (system/make-system
                 {:fs (:filesystem fake)
                  :env {}
                  :clock (:clock (fakes/fake-clock (java.time.Instant/parse "2026-01-01T00:00:00Z")))
                  :uuids (fakes/fake-uuids)})]
     {:system system
      :fake fake
      :store (store/run-store system "run-a")
      :root "run-a/.adaptive"
      :manifest-path "run-a/.adaptive/manifest.json"})))

(defn- manifest-bytes [fake manifest-path]
  (get-in @(:state fake) [:files manifest-path]))

(deftest open-logs-exact-effect-order-and-touches-nothing-outside-the-run
  (let [{:keys [system fake store manifest-path]} (fake-run)
        log (fakes/effect-log fake)]
    (is (= [[:private-directory "run-a"]
            [:private-directory "run-a/.adaptive"]
            [:owned-directory "run-a/.adaptive"]
            [:owned-directory? "run-a/.adaptive"]
            [:acquire "run-a/.adaptive/manifest.lock"]
            [:read "run-a/.adaptive/manifest.json"]
            [:owned-directory "run-a/.adaptive/attempts"]
            [:read "run-a/feature.json"]
            [:write manifest-path]
            [:release "run-a/.adaptive/manifest.lock"]]
           log))
    (is (every? #(str/starts-with? (str (second %)) "run-a") log)
        "no unexpected ambient I/O outside the run directory")
    (is (= #{} (:locks @(:state fake))) "the manifest lock is released after open")
    (is (= 1 (get (store/load-manifest system store) "schema_version")))))

(deftest load-manifest-reacquires-the-publication-lock-and-releases-it
  (let [{:keys [system fake store manifest-path]} (fake-run)
        before (count (fakes/effect-log fake))]
    (is (= 1 (get (store/load-manifest system store) "schema_version")))
    (is (= [[:owned-directory? (:root store)]
            [:acquire (str (:root store) "/manifest.lock")]
            [:read manifest-path]
            [:release (str (:root store) "/manifest.lock")]]
           (subvec (vec (fakes/effect-log fake)) before)))
    (is (= #{} (:locks @(:state fake))))))

(defn- io-failing-fs
  "Delegate to a baseline fake filesystem, but throw IOException from
  read-file for paths in `fail-reads`, from acquire-lock! for paths in
  `fail-locks`, and from write-atomic! for paths in `fail-writes`. Failing
  calls are appended to the fake's ordered log before the throw, mirroring
  the baseline fake's log-then-fail contract. The baseline fake throws
  ex-info, which the store's IOException translation contract does not
  handle."
  [fake {:keys [fail-reads fail-locks fail-writes]}]
  (let [fail-reads (set fail-reads)
        fail-locks (set fail-locks)
        fail-writes (set fail-writes)
        fake-fs (:filesystem fake)
        log! (fn [entry] (swap! (:state fake) update :log conj entry))]
    (reify
      obs-io/FileSystem
      (mkdirs! [_ path] (obs-io/mkdirs! fake-fs path))
      (write-atomic! [_ path content]
        (if (contains? fail-writes path)
          (do (log! [:write path])
              (throw (java.io.IOException. (str "injected write failure: " path))))
          (obs-io/write-atomic! fake-fs path content)))
      (read-file [_ path]
        (if (contains? fail-reads path)
          (do (log! [:read path])
              (throw (java.io.IOException. (str "injected read failure: " path))))
          (obs-io/read-file fake-fs path)))
      (exists? [_ path] (obs-io/exists? fake-fs path))
      (delete! [_ path] (obs-io/delete! fake-fs path))
      (last-modified [_ path] (obs-io/last-modified fake-fs path))
      (append-line! [_ path line] (obs-io/append-line! fake-fs path line))
      (acquire-lock! [_ path]
        (if (contains? fail-locks path)
          (do (log! [:acquire path])
              (throw (java.io.IOException. (str "injected lock failure: " path))))
          (obs-io/acquire-lock! fake-fs path)))
      (release-lock! [_ handle] (obs-io/release-lock! fake-fs handle))
      (list-dir [_ path] (obs-io/list-dir fake-fs path))
      obs-io/AdaptiveFileSystem
      (canonical-path [_ path] (obs-io/canonical-path fake-fs path))
      (private-directory! [_ path] (obs-io/private-directory! fake-fs path))
      (owned-directory! [_ parent name exclusive?]
        (obs-io/owned-directory! fake-fs parent name exclusive?))
      (owned-directory? [_ path] (obs-io/owned-directory? fake-fs path))
      (read-owned-file [this path] (obs-io/read-file this path))
      (write-synced! [this path content] (obs-io/write-atomic! this path content))
      (artifact-fingerprint [_ root relative hash?]
        (obs-io/artifact-fingerprint fake-fs root relative hash?))
      (list-owned-payloads [_ root] (obs-io/list-owned-payloads fake-fs root))
      (delete-owned-payloads! [_ root relative-paths]
        (obs-io/delete-owned-payloads! fake-fs root relative-paths)))))

(defn- open-fake-run
  "Open a store on the baseline fake filesystem, then return the fake, the
  store, and a function that swaps the system's filesystem for one with
  injected failures over the SAME fake state (so the effect log stays
  authoritative). The store's own captured system stays the original."
  []
  (let [fake (fakes/fake-filesystem {})
        system (system/make-system {:fs (:filesystem fake)
                                    :env {}
                                    :uuids (fakes/fake-uuids)})
        store (store/run-store system "run-a")
        failing-system! (fn [opts] (assoc system :fs (io-failing-fs fake opts)))]
    {:fake fake
     :store store
     :failing-system! failing-system!
     :manifest-path "run-a/.adaptive/manifest.json"}))

(deftest injected-io-failures-keep-the-original-error-contract-and-release-the-lock
  (testing "read failure reports the manifest contract and releases the lock"
    (let [{:keys [fake store failing-system! manifest-path]} (open-fake-run)
          before (count (fakes/effect-log fake))]
      (is (thrown-with-msg? clojure.lang.ExceptionInfo #"invalid adaptive run manifest"
                            (store/load-manifest (failing-system! {:fail-reads [manifest-path]})
                                                 store)))
      (is (= [[:owned-directory? "run-a/.adaptive"]
              [:acquire "run-a/.adaptive/manifest.lock"]
              [:read manifest-path]
              [:release "run-a/.adaptive/manifest.lock"]]
             (subvec (vec (fakes/effect-log fake)) before)))
      (is (= #{} (:locks @(:state fake))))))
  (testing "refused lock acquisition surfaces the store IO contract and holds nothing"
    (let [{:keys [fake store failing-system!]} (open-fake-run)
          before (count (fakes/effect-log fake))]
      (is (thrown-with-msg? clojure.lang.ExceptionInfo #"adaptive store IO failed"
                            (store/load-manifest (failing-system! {:fail-locks ["run-a/.adaptive/manifest.lock"]})
                                                 store)))
      (is (= [[:owned-directory? "run-a/.adaptive"]
              [:acquire "run-a/.adaptive/manifest.lock"]]
             (subvec (vec (fakes/effect-log fake)) before)))
      (is (= #{} (:locks @(:state fake))))))
  (testing "failed manifest write leaves the durable manifest unchanged and releases"
    (let [{:keys [fake store failing-system! manifest-path]} (open-fake-run)
          original (manifest-bytes fake manifest-path)
          before (count (fakes/effect-log fake))]
      (is (thrown-with-msg? clojure.lang.ExceptionInfo #"adaptive store IO failed"
                            (store/update! (failing-system! {:fail-writes [manifest-path]})
                                           store #(assoc % "touched" 1)))
          "a failed write surfaces the store's lock-bracketed IO contract")
      (is (= [[:owned-directory? "run-a/.adaptive"]
              [:acquire "run-a/.adaptive/manifest.lock"]
              [:read manifest-path]
              [:write manifest-path]
              [:release "run-a/.adaptive/manifest.lock"]]
             (subvec (vec (fakes/effect-log fake)) before)))
      (is (= original (manifest-bytes fake manifest-path))
          "a failed write leaves the durable manifest byte-identical")
      (is (= #{} (:locks @(:state fake)))))))

(deftest refused-or-aborted-updates-never-rewrite-the-manifest
  (let [{:keys [system fake store manifest-path]} (fake-run)
        original (manifest-bytes fake manifest-path)
        writes-before (count (filter #(= :write (first %)) (fakes/effect-log fake)))]
    (testing "a nil update result is a read-only transaction"
      (is (= 1 (get (store/update! system store (constantly nil)) "schema_version")))
      (is (= original (manifest-bytes fake manifest-path))))
    (testing "an aborted transaction leaves the manifest unchanged"
      (is (thrown? IllegalStateException
                   (store/update! system store (fn [_] (throw (IllegalStateException. "abort"))))))
      (is (= original (manifest-bytes fake manifest-path))))
    (testing "an unsupported schema is refused before any write"
      (is (thrown-with-msg? clojure.lang.ExceptionInfo
                            #"manifest update must preserve schema_version 1"
                            (store/update! system store #(assoc % "schema_version" 2))))
      (is (= original (manifest-bytes fake manifest-path))))
    (is (= writes-before (count (filter #(= :write (first %)) (fakes/effect-log fake))))
        "no write effect at all across the refused/abort cases")
    (is (= #{} (:locks @(:state fake))) "every refused transaction released its lock")))

(deftest begin-attempt-reserves-the-owned-directory-before-the-commit
  (let [{:keys [system fake store]} (fake-run)
        before (count (fakes/effect-log fake))
        attempt (store/begin-attempt! system store "a" nil {} "executor")
        id (get attempt "id")
        log (subvec (vec (fakes/effect-log fake)) before)]
    (is (= id "00000000-0000-0000-0000-000000000001")
        "the injected UUID source decides the attempt id")
    (is (= "2026-01-01T00:00:00Z" (get attempt "started_at"))
        "the injected clock stamps the attempt")
    (is (= [[:owned-directory? "run-a/.adaptive"]
            [:acquire "run-a/.adaptive/manifest.lock"]
            [:read "run-a/.adaptive/manifest.json"]
            [:owned-directory (str "run-a/.adaptive/attempts/" id)]
            [:write "run-a/.adaptive/manifest.json"]
            [:release "run-a/.adaptive/manifest.lock"]]
           log)
        "owned attempt-directory creation is ordered before the durable commit")
    (is (= #{} (:locks @(:state fake))))))

(deftest with-owner-serializes-through-the-owner-lock
  (let [{:keys [system fake store]} (fake-run)
        before (count (fakes/effect-log fake))]
    (is (= :ran (store/with-owner system store (fn [] :ran))))
    (is (= [[:owned-directory? "run-a/.adaptive"]
            [:acquire "run-a/.adaptive/owner.lock"]
            [:release "run-a/.adaptive/owner.lock"]]
           (subvec (vec (fakes/effect-log fake)) before)))
    (is (= #{} (:locks @(:state fake))))))

(deftest accept-attempt-fingerprints-artifacts-before-the-commit
  (let [{:keys [system fake store]} (fake-run)
        attempt (store/begin-attempt! system store "a" nil {} "executor")
        id (get attempt "id")]
    (swap! (:state fake) assoc-in [:files (str "run-a/.adaptive/attempts/" id "/result.txt")]
           "a")
    (store/finish-attempt! system store id "done" {:artifacts {"result" "result.txt"}})
    (let [before (count (fakes/effect-log fake))
          accepted (store/accept-attempt! system store id nil {})]
      (is (= {"a" id} accepted))
      (let [log (subvec (vec (fakes/effect-log fake)) before)]
        (is (= [[:owned-directory? "run-a/.adaptive"]
                [:acquire "run-a/.adaptive/manifest.lock"]
                [:read "run-a/.adaptive/manifest.json"]
                [:owned-directory? (str "run-a/.adaptive/attempts/" id)]
                [:artifact-fingerprint (str "run-a/.adaptive/attempts/" id)]
                [:write "run-a/.adaptive/manifest.json"]
                [:release "run-a/.adaptive/manifest.lock"]]
               log)
            "fingerprinting happens inside the lock, ahead of the durable commit"))
      (is (= "ca978112ca1bbdcafac231b39a23dc4da786eff8147c4e72b9807785afee48bb"
             (get-in (store/load-manifest system store) ["attempts" id "artifact_hashes" "result"])))
      (is (= #{} (:locks @(:state fake)))))))
