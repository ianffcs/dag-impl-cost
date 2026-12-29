(ns impl-dag.artifact-gc-test
  (:require [clojure.java.io :as jio]
            [clojure.test :refer [deftest is testing]]
            [impl-dag.artifact-gc :as gc]
            [impl-dag.errors :as errors]
            [impl-dag.run-store :as store]
            [impl-dag.scripted-agent :as test-fs]
            [impl-dag.system :as system]
            [observability.fakes :as fakes]
            [observability.io :as io])
  (:import [java.nio.file Files]
           [java.nio.file.attribute FileAttribute]
           [java.time Duration Instant]))

(defn- open-store
  ([] (open-store (Instant/parse "2026-11-18T12:00:00Z")))
  ([instant]
   (let [clock (fakes/fake-clock instant)
         system (system/make-system {:clock (:clock clock)})
         s (store/run-store system (test-fs/temp-dir))]
     {:system system :store s :clock clock})))

(defn- finish
  ([system s node] (finish system s node {} {}))
  ([system s node inputs options]
   (let [attempt (store/begin-attempt! system s node nil inputs "executor" options)
         id (get attempt "id")
         payload (jio/file (store/attempt-dir s id) "result.txt")]
     (spit payload (str "payload for " node))
     (store/finish-attempt! system s id "done"
                            {:artifacts {"result" "result.txt"}
                             :metrics {"cost_usd" 0.4 "duration_seconds" 2}})
     [id payload])))

(deftest collection-preserves-live-evidence-and-durable-history
  (let [{:keys [system store clock]} (open-store)
        s store
        [producer producer-file] (finish system s "producer")
        inputs {"dependencies" {"producer" producer}}
        _ (store/accept-attempt! system s producer nil {})
        [consumer consumer-file] (finish system s "consumer" inputs {})
        accepted (store/accept-attempt! system s consumer nil inputs)
        [verifier verifier-file] (finish system s "verify" {} {:stage "verify"})
        [discarded discarded-file] (finish system s "retry")
        [speculative speculative-file] (finish system s "speculative" {} {:speculative true})
        running (store/begin-attempt! system s "running" nil {} "executor")
        partial (jio/file (store/attempt-dir s (get running "id")) "partial.bin")]
    (spit partial "pending metadata")
    (store/update! system s #(assoc % "verification"
                                    {"attempt_id" verifier "accepted" accepted
                                     "revision_id" nil "state" "passed"}))
    (fakes/advance! clock (Duration/ofHours 2))
    (let [before (slurp (:manifest-path s))
          expected {"dry_run" true "reclaimable_attempts" [discarded]
                    "reclaimed_attempts" [] "deleted_files" []}]
      (is (= expected (gc/collect! system s {:grace-seconds 3600 :dry-run? true})))
      (is (= before (slurp (:manifest-path s))))
      (is (.exists discarded-file)))
    (let [before (get-in (store/load-manifest system s) ["attempts" discarded])
          result (gc/collect! system s {:grace-seconds 3600 :dry-run? false})
          after (get-in (store/load-manifest system s) ["attempts" discarded])]
      (is (= [discarded] (get result "reclaimed_attempts")))
      (is (= [(str discarded-file)] (get result "deleted_files")))
      (is (false? (get result "dry_run")))
      (is (not (.exists discarded-file)))
      (is (= before (dissoc after "reclaimed_at" "reclaimed_files")))
      (is (= "2026-11-18T14:00:00Z" (get after "reclaimed_at")))
      (is (= 1 (get after "reclaimed_files")))
      (is (every? #(.exists ^java.io.File %)
                  [producer-file consumer-file verifier-file speculative-file partial]))
      (is (contains? (store/check-integrity system s) speculative))
      (is (= 6 (count (store/metrics system s)))))))

(deftest fractional-grace-boundary-and-repeat-collection
  (let [{:keys [system store clock]} (open-store)
        s store
        [id payload] (finish system s "retry")]
    (fakes/advance! clock (Duration/ofMillis 499))
    (is (empty? (get (gc/collect! system s {:grace-seconds 0.5 :dry-run? false}) "reclaimed_attempts")))
    (is (.exists payload))
    (fakes/advance! clock (Duration/ofMillis 1))
    (is (= [id] (get (gc/collect! system s {:grace-seconds 0.5 :dry-run? false}) "reclaimed_attempts")))
    (is (not (.exists payload)))
    (let [manifest (slurp (:manifest-path s))]
      (doseq [dry-run? [true false]]
        (is (= {"dry_run" dry-run? "reclaimable_attempts" []
                "reclaimed_attempts" [] "deleted_files" []}
               (gc/collect! system s {:grace-seconds 0 :dry-run? dry-run?}))))
      (is (= manifest (slurp (:manifest-path s)))))))

(deftest transitive-provenance-pins-unaccepted-producer
  (let [{:keys [system store]} (open-store)
        s store
        [producer producer-file] (finish system s "old-producer")
        [candidate candidate-file] (finish system s "candidate"
                                            {"dependencies" {"old-producer" producer}}
                                            {:speculative true})]
    (is (= #{producer candidate} (store/check-integrity system s)))
    (is (empty? (get (gc/collect! system s {:grace-seconds 0 :dry-run? false}) "reclaimed_attempts")))
    (is (every? #(.exists ^java.io.File %) [producer-file candidate-file]))))

(deftest corrupt-references-fail-before-any-deletion
  (doseq [corrupt [(fn [m id] (assoc-in m ["attempts" id "inputs" "dependencies"] {"bad" "../escape"}))
                   (fn [m _] (assoc m "accepted" {"missing" "../escape"}))
                   (fn [m _] (assoc m "verification" {"attempt_id" "missing"}))
                   (fn [m id] (assoc-in m ["attempts" id "finished_at"] "invalid"))]]
    (let [{:keys [system store]} (open-store)
          s store
          [_ good-file] (finish system s "good")
          [bad bad-file] (finish system s "bad")]
      (store/update! system s #(corrupt % bad))
      (is (thrown? clojure.lang.ExceptionInfo
                   (gc/collect! system s {:grace-seconds 0 :dry-run? false})))
      (is (.exists good-file))
      (is (.exists bad-file)))))

(deftest unsafe-owned-tree-fails-before-any-deletion
  (let [{:keys [system store]} (open-store)
        s store
        [_ good-file] (finish system s "good")
        [bad bad-file] (finish system s "bad")
        external (jio/file (:out-dir s) "outside.txt")
        nested (jio/file (store/attempt-dir s bad) "nested")]
    (spit external "keep outside")
    (.mkdir nested)
    (Files/createSymbolicLink (.toPath (jio/file nested "link")) (.toPath external)
                              (make-array FileAttribute 0))
    (is (thrown? clojure.lang.ExceptionInfo
                 (gc/collect! system s {:grace-seconds 0 :dry-run? false})))
    (is (= "keep outside" (slurp external)))
    (is (.exists good-file))
    (is (.exists bad-file))))

(deftest referenced-tombstone-fails-closed
  (let [{:keys [system store]} (open-store)
        s store
        [id payload] (finish system s "retry")]
    (gc/collect! system s {:grace-seconds 0 :dry-run? false})
    (store/update! system s #(assoc-in % ["accepted" "retry"] id))
    (is (thrown? clojure.lang.ExceptionInfo
                 (gc/collect! system s {:grace-seconds 0 :dry-run? false})))
    (is (not (.exists payload)))))

(deftest collection-serializes-with-acceptance-before-selecting-candidates
  (let [{:keys [system store]} (open-store)
        s store
        [id payload] (finish system s "race")
        writer-entered (promise)
        release-writer (promise)
        collector-started (promise)
        collector (atom nil)
        writer (future
                 (store/update! system s
                                (fn [manifest]
                                  (deliver writer-entered true)
                                  (when (= :timeout (deref release-writer 5000 :timeout))
                                    (throw (ex-info "writer wait timed out" {})))
                                  (-> manifest
                                      (assoc-in ["attempts" id "artifact_hashes"]
                                                (store/fingerprint-artifacts system s (get-in manifest ["attempts" id])))
                                      (assoc-in ["accepted" "race"] id)))))]
    (try
      (is (= true (deref writer-entered 2000 :timeout)))
      (reset! collector
              (future
                (deliver collector-started true)
                (gc/collect! system s {:grace-seconds 0 :dry-run? false})))
      (is (= true (deref collector-started 2000 :timeout)))
      (is (= :blocked (deref @collector 75 :blocked)))
      (finally (deliver release-writer true)))
    (is (not= :timeout (deref writer 2000 :timeout)))
    (is (= [] (get (deref @collector 2000 {}) "reclaimed_attempts")))
    (is (.exists payload))
    (is (= id (get-in (store/load-manifest system s) ["accepted" "race"])))))

(deftest invalid-grace-fails-with-domain-error
  (let [{:keys [system store]} (open-store)
        s store]
    (doseq [grace [-1 Double/NaN Double/POSITIVE_INFINITY "1" nil]]
      (let [exc (try (gc/collect! system s {:grace-seconds grace :dry-run? false})
                     nil
                     (catch clojure.lang.ExceptionInfo e e))]
        (is (errors/feature-run-error? exc) (pr-str grace))))))

;; ---------------------------------------------------------------------------
;; Baseline-fake effect checks: exact ordering, no writes on dry-run or
;; refusal, owner-lock release, and zero model-catalog calls.
;; ---------------------------------------------------------------------------

(defn- fake-fs-system
  "A system over the in-memory fake filesystem with a fixed clock and
  sequential uuids.  Returns {:system .. :state .. :clock fake-clock-map
  :fetches atom}."
  []
  (let [{:keys [filesystem state]} (fakes/fake-filesystem)
        clock (fakes/fake-clock (Instant/parse "2026-11-18T12:00:00Z"))
        fetches (atom 0)
        system {:fs filesystem
                :clock (:clock clock)
                :uuids (fakes/fake-uuids)
                :fetch (fn [] (swap! fetches inc) [])}]
    {:system system :state state :clock clock :fetches fetches}))

(defn- fake-fs-finish!
  "Begin and finish one done attempt entirely through the fake filesystem."
  [system s node]
  (let [attempt (store/begin-attempt! system s node nil {} "executor")
        id (get attempt "id")
        payload (str (store/attempt-dir s id) "/result.txt")]
    (io/write-atomic! (:fs system) payload (str "payload for " node))
    (store/finish-attempt! system s id "done"
                           {:artifacts {"result" "result.txt"}
                            :metrics {"cost_usd" 0.4 "duration_seconds" 2}})
    [id payload]))

(defn- ops-since [state from]
  (vec (subvec (vec (:log @state)) from)))

(defn- owner-lock-ops
  "The acquire/release entries for the store's owner lock within `ops`."
  [s ops]
  (filterv (fn [[op path]] (and (#{:acquire :release} op)
                               (= (str (:root s) "/owner.lock") path)))
           ops))

(deftest dry-run-takes-the-owner-lock-and-writes-nothing
  (let [{:keys [system state clock fetches]} (fake-fs-system)
        s (store/run-store system "/run")
        [id _payload] (fake-fs-finish! system s "retry")]
    (fakes/advance! clock (Duration/ofHours 2))
    (let [before (io/read-file (:fs system) (:manifest-path s))
          from (count (:log @state))
          result (gc/collect! system s {:grace-seconds 3600 :dry-run? true})
          ops (ops-since state from)
          lock-ops (owner-lock-ops s ops)]
      (is (= {"dry_run" true "reclaimable_attempts" [id]
              "reclaimed_attempts" [] "deleted_files" []}
             result))
      (testing "no mutation of any kind: no manifest write, no payload delete"
        (is (empty? (filterv (fn [[op]] (#{:write :delete-owned-payloads! :owned-directory} op)) ops))
            (pr-str ops))
        (is (= before (io/read-file (:fs system) (:manifest-path s)))))
      (testing "the owner lock is acquired once and released as the last effect"
        (is (= 1 (count (filter #(= :acquire (first %)) lock-ops))))
        (is (= 1 (count (filter #(= :release (first %)) lock-ops))))
        (is (= [:release (str (:root s) "/owner.lock")] (peek ops))))
      (is (zero? @fetches) "garbage collection never consults the model catalog"))))

(deftest applied-collection-deletes-before-releasing-the-owner-lock
  (let [{:keys [system state clock]} (fake-fs-system)
        s (store/run-store system "/run")
        [id payload] (fake-fs-finish! system s "retry")]
    (fakes/advance! clock (Duration/ofHours 2))
    (let [from (count (:log @state))
          result (gc/collect! system s {:grace-seconds 3600 :dry-run? false})
          ops (ops-since state from)
          attempt-dir (store/attempt-dir s id)
          delete-idx (first (keep-indexed (fn [i [op path]]
                                            (when (and (= :delete-owned-payloads! op)
                                                       (= attempt-dir path))
                                              i))
                                          ops))
          owner-release-idx (first (keep-indexed (fn [i op]
                                                   (when (= [:release (str (:root s) "/owner.lock")] op)
                                                     i))
                                                 ops))]
      (is (= [payload] (get result "deleted_files")))
      (is (some? delete-idx) (pr-str ops))
      (is (some? owner-release-idx) (pr-str ops))
      (is (< delete-idx owner-release-idx)
          "payload deletion is bracketed by the owner lock; release is last")
      (is (= "2026-11-18T14:00:00Z"
             (get-in (store/load-manifest system s) ["attempts" id "reclaimed_at"]))))))

(deftest refusal-deletes-nothing-and-still-releases-the-owner-lock
  (let [{:keys [system state]} (fake-fs-system)
        s (store/run-store system "/run")
        [id payload] (fake-fs-finish! system s "retry")]
    (store/update! system s #(assoc-in % ["attempts" id "finished_at"] "invalid"))
    (let [from (count (:log @state))
          exc (try (gc/collect! system s {:grace-seconds 0 :dry-run? false})
                   nil
                   (catch clojure.lang.ExceptionInfo e e))
          ops (ops-since state from)
          lock-ops (owner-lock-ops s ops)]
      (is (some? exc))
      (is (empty? (filterv (fn [[op]] (= :delete-owned-payloads! op)) ops))
          "integrity refusal happens before any deletion")
      (is (= "payload for retry" (io/read-file (:fs system) payload))
          "refusing collection never touches the payload bytes")
      (testing "the owner lock taken for the transaction is released"
        (is (= 1 (count (filter #(= :acquire (first %)) lock-ops))))
        (is (= 1 (count (filter #(= :release (first %)) lock-ops))))
        (is (= [:release (str (:root s) "/owner.lock")] (peek ops)))))))

(deftest invalid-grace-refuses-before-any-effect
  (let [{:keys [system state]} (fake-fs-system)
        s (store/run-store system "/run")
        _ (fake-fs-finish! system s "retry")
        from (count (:log @state))]
    (is (thrown? clojure.lang.ExceptionInfo
                 (gc/collect! system s {:grace-seconds -1 :dry-run? false})))
    (is (empty? (ops-since state from))
        "argument validation happens before the owner lock is even taken")))
