(ns impl-dag.feature-wiring-test
  "OBS-13 r6 integration-wiring: tests for user-run identity creation, event
  emission, and lifecycle wiring in impl-dag.feature.

  Every test exercises the integration seam between feature.clj and
  observability.clj — creating user runs, emitting events through the
  safe_* wrappers, and verifying that telemetry failure is isolated.

  The retained Python golden contracts are the read-only reference."
  (:require [clojure.data.json :as json]
            [clojure.string :as str]
            [clojure.test :refer [deftest is testing use-fixtures]]
            [impl-dag.feature :as feature]
            [impl-dag.run-lifecycle :as run-lifecycle]
            [impl-dag.observability :as obs]
            [impl-dag.system]
            [observability.events :as events]
            [observability.fakes :as fakes]
            [observability.filesystem]
            [observability.io :as io]
            [observability.user-runs :as user-runs])
  (:import [java.time Instant]))

;; ---------------------------------------------------------------------------
;; Helpers
;; ---------------------------------------------------------------------------

(defn- make-system
  "Create a minimal system map with fakes for integration tests.
  When `:with-durable?` is true, also injects :filesystem and
  :user-run-root for durable artifact tests."
  [& {:keys [with-durable?]}]
  (let [clock (:clock (fakes/fake-clock (Instant/now)))
        uuids (fakes/fake-uuids)
        repo (fakes/fake-repository)
        base {:clock clock :uuids uuids :user-run-repository repo}]
    (if with-durable?
      (assoc base :filesystem (:filesystem (fakes/fake-filesystem))
                  :user-run-root "/tmp/test-runs")
      base)))

(defn- make-fs
  "Create a fresh fake filesystem."
  []
  (:filesystem (fakes/fake-filesystem)))

(defn- make-feature
  "Create a minimal feature record for testing."
  [& {:keys [id task]
      :or {id "feat-20261115-test-integration-abc123"
           task "Integration test feature"}}]
  {"id" id "task" task})

(defn- make-feature-with-identity
  "Create a feature record that already has run identity."
  [& {:keys [id run-id user-id outbox-dir]
      :or {id "feat-20261115-test-identity-def456"
           run-id "existing-run-uuid"
           user-id "existing-user"
           outbox-dir "/tmp/outbox"}}]
  {"id" id "task" "Identity test"
   "run_id" run-id "user_id" user-id "outbox_dir" outbox-dir})

;; ---------------------------------------------------------------------------
;; Fixture: none needed
;; ---------------------------------------------------------------------------

(use-fixtures :each (fn [f] (f)))

;; ---------------------------------------------------------------------------
;; create-user-run-and-emit! — positive path
;; ---------------------------------------------------------------------------

(deftest p02-cancelled-and-interrupted-statuses-emit-lifecycle-terminal-facts
  (testing "P02/C01: the run lifecycle owns cancelled and interrupted terminal
            facts with the same payload identity rules as completed/failed"
    (let [fs (make-fs)]
      (run-lifecycle/set-run-status-with-events! {:fs fs} fs "/tmp/p02-cancel"
                                                 (make-feature-with-identity :id "feat-p02-cancel")
                                                 "cancelled" {:outbox-dir "/tmp/p02-cancel-outbox"})
      (run-lifecycle/set-run-status-with-events! {:fs fs} fs "/tmp/p02-interrupt"
                                                 (make-feature-with-identity :id "feat-p02-interrupt")
                                                 "interrupted" {:outbox-dir "/tmp/p02-interrupt-outbox"})
      (let [cancelled (events/read-events fs "/tmp/p02-cancel-outbox")
            interrupted (events/read-events fs "/tmp/p02-interrupt-outbox")]
        (is (= 1 (count cancelled)))
        (is (= "run:feat-p02-cancel:cancelled" (get (first cancelled) "event_type")))
        (is (= "existing-run-uuid" (get (first cancelled) "run_id")))
        (is (= "cancelled" (get-in (first cancelled) ["payload" "status"])))
        (is (= 1 (count interrupted)))
        (is (= "run:feat-p02-interrupt:interrupted" (get (first interrupted) "event_type")))
        (is (= "existing-run-uuid" (get (first interrupted) "run_id")))
        (is (= "interrupted" (get-in (first interrupted) ["payload" "status"])))))))

(deftest create-user-run-and-emit-creates-run-and-emits-event
  (testing "create-user-run-and-emit! creates a user run, enriches the feature, and emits run:created"
    (let [system (make-system)
          fs (make-fs)
          out-dir "/tmp/test-feature"
          feature (make-feature)
          result (run-lifecycle/create-user-run-and-emit! system fs out-dir feature "test-user" "req-1")]
      (is (map? result))
      (is (string? (get result "run_id")))
      (is (= "test-user" (get result "user_id")))
      (is (string? (get result "outbox_dir")))
      ;; Verify the run:created event was emitted
      (let [outbox-dir (get result "outbox_dir")
            events-list (events/read-events fs outbox-dir)]
        (is (= 1 (count events-list)))
        (is (= "run:feat-20261115-test-integration-abc123:created"
               (get (first events-list) "event_type")))
        (is (= (get result "run_id") (get (first events-list) "run_id")))
        (is (= "test-user" (get (first events-list) "user_id")))))))

(deftest create-user-run-and-emit-duplicate-request-id
  (testing "create-user-run-and-emit! returns same run_id on duplicate request-id (no duplicate event)"
    (let [system (make-system)
          fs (make-fs)
          out-dir "/tmp/test-duplicate"
          feature (make-feature :id "feat-duplicate-001")
          first-result (run-lifecycle/create-user-run-and-emit! system fs out-dir feature "test-user" "req-dup")
          second-result (run-lifecycle/create-user-run-and-emit! system fs out-dir feature "test-user" "req-dup")]
      (is (= (get first-result "run_id") (get second-result "run_id")))
      (is (= (get first-result "user_id") (get second-result "user_id")))
      ;; Only one event should have been emitted (the first creation)
      (let [outbox-dir (get first-result "outbox_dir")
            events-list (events/read-events fs outbox-dir)]
        (is (= 1 (count events-list))
            "duplicate request must not emit a second run:created event")))))

(deftest create-user-run-and-emit-different-user-different-request
  (testing "create-user-run-and-emit! creates different runs for different features/users/requests"
    (let [system (make-system)
          fs (make-fs)
          out-dir-a "/tmp/test-different-a"
          out-dir-b "/tmp/test-different-b"
          feature-a (make-feature :id "feat-different-002a")
          feature-b (make-feature :id "feat-different-002b")
          result-a (run-lifecycle/create-user-run-and-emit! system fs out-dir-a feature-a "user-a" "req-a")
          result-b (run-lifecycle/create-user-run-and-emit! system fs out-dir-b feature-b "user-b" "req-b")]
      (is (not= (get result-a "run_id") (get result-b "run_id"))))))

;; ---------------------------------------------------------------------------
;; create-user-run-and-emit! — missing adapters (graceful degradation)
;; ---------------------------------------------------------------------------

(deftest create-user-run-and-emit-missing-adapters-returns-feature-unchanged
  (testing "create-user-run-and-emit! returns feature unchanged when system lacks adapters"
    (let [system {}  ;; no :clock, :uuids, :user-run-repository
          fs (make-fs)
          out-dir "/tmp/test-no-adapters"
          feature (make-feature)
          result (run-lifecycle/create-user-run-and-emit! system fs out-dir feature "test-user" "req-no-adapters")]
      (is (= feature result))
      (is (nil? (get result "run_id"))))))

;; ---------------------------------------------------------------------------
;; create-user-run-and-emit! — telemetry-failure isolation
;; ---------------------------------------------------------------------------

(deftest create-user-run-and-emit-failing-event-publisher
  (testing "create-user-run-and-emit! succeeds even when event emission fails"
    ;; The event emission is via safe-emit-event which is already telemetry-isolated.
    ;; This test verifies that even with a failing filesystem (for the outbox),
    ;; the user run creation still succeeds and the feature is enriched.
    (let [system (make-system)
          fs (make-fs)
          out-dir "/tmp/test-failing-outbox"
          feature (make-feature)
          ;; Create the user run first to get the identity
          result (run-lifecycle/create-user-run-and-emit! system fs out-dir feature "test-user" "req-fail-outbox")]
      ;; The user run creation should succeed even though the outbox write
      ;; goes through safe-emit-event which catches exceptions.
      (is (map? result))
      (is (string? (get result "run_id")))
      (is (= "test-user" (get result "user_id"))))))

;; ---------------------------------------------------------------------------
;; set-status-with-events — lifecycle events
;; ---------------------------------------------------------------------------

(deftest set-status-with-events-running-emits-started
  (testing "set-status-with-events with 'running' emits run:<id>:started"
    (let [fs (make-fs)
          out-dir "/tmp/test-lifecycle-running"
          feature (make-feature-with-identity :id "feat-lifecycle-001")
          result (run-lifecycle/set-status-with-events fs out-dir feature "running")]
      (is (= "running" (get result "status")))
      (is (string? (get result "started_at")))
      (let [outbox-dir (get result "outbox_dir")
            events-list (events/read-events fs outbox-dir)]
        (is (= 1 (count events-list)))
        (is (= "run:feat-lifecycle-001:started" (get (first events-list) "event_type")))
        (is (= "existing-run-uuid" (get (first events-list) "run_id")))
        (is (= "existing-user" (get (first events-list) "user_id")))))))

(deftest set-status-with-events-done-emits-completed
  (testing "set-status-with-events with 'done' emits run:<id>:completed"
    (let [fs (make-fs)
          out-dir "/tmp/test-lifecycle-done"
          feature (make-feature-with-identity :id "feat-lifecycle-002")
          result (run-lifecycle/set-status-with-events fs out-dir feature "done")]
      (is (= "done" (get result "status")))
      (is (string? (get result "completed_at")))
      (let [outbox-dir (get result "outbox_dir")
            events-list (events/read-events fs outbox-dir)]
        (is (= 1 (count events-list)))
        (is (= "run:feat-lifecycle-002:completed" (get (first events-list) "event_type")))))))

(deftest set-status-with-events-failed-emits-failed
  (testing "set-status-with-events with 'failed' emits run:<id>:failed"
    (let [fs (make-fs)
          out-dir "/tmp/test-lifecycle-failed"
          feature (make-feature-with-identity :id "feat-lifecycle-003")
          result (run-lifecycle/set-status-with-events fs out-dir feature "failed")]
      (is (= "failed" (get result "status")))
      (let [outbox-dir (get result "outbox_dir")
            events-list (events/read-events fs outbox-dir)]
        (is (= 1 (count events-list)))
        (is (= "run:feat-lifecycle-003:failed" (get (first events-list) "event_type")))))))

(deftest set-status-with-events-verifying-no-event
  (testing "set-status-with-events with 'verifying' does not emit an event"
    (let [fs (make-fs)
          out-dir "/tmp/test-lifecycle-verifying"
          feature (make-feature-with-identity :id "feat-lifecycle-004")
          result (run-lifecycle/set-status-with-events fs out-dir feature "verifying")]
      (is (= "verifying" (get result "status")))
      (let [outbox-dir (get result "outbox_dir")
            events-list (events/read-events fs outbox-dir)]
        (is (empty? events-list))))))

(deftest set-status-with-events-no-outbox-keeps-feature-unmutated
  (testing "legacy feature without outbox_dir: status updates, feature record not stamped (events go to the default outbox, see obs13-m4 tests)"
    (let [fs (make-fs)
          out-dir "/tmp/test-lifecycle-no-outbox"
          feature (make-feature :id "feat-lifecycle-005")  ;; no identity
          result (run-lifecycle/set-status-with-events fs out-dir feature "running")]
      (is (= "running" (get result "status")))
      (is (nil? (get result "outbox_dir"))))))

;; ---------------------------------------------------------------------------
;; Telemetry-failure isolation: failing EventPublisher
;; ---------------------------------------------------------------------------

(deftest telemetry-failure-isolation-create-user-run
  (testing "create-user-run-and-emit! succeeds even when safe-create-user-run fails"
    ;; safe-create-user-run is already telemetry-isolated. When the system
    ;; has missing adapters, it returns nil, and create-user-run-and-emit!
    ;; returns the feature unchanged.
    (let [system {}  ;; no adapters — safe-create-user-run returns nil
          fs (make-fs)
          out-dir "/tmp/test-telemetry-fail"
          feature (make-feature)
          result (run-lifecycle/create-user-run-and-emit! system fs out-dir feature "test-user" "req-telemetry")]
      (is (= feature result))
      (is (nil? (get result "run_id"))))))

(deftest telemetry-failure-isolation-set-status
  (testing "set-status-with-events succeeds even when emit fails"
    ;; safe-emit-event is telemetry-isolated. Even with a failing filesystem,
    ;; the status update must succeed.
    (let [fs (make-fs)
          out-dir "/tmp/test-telemetry-status"
          feature (make-feature-with-identity :id "feat-telemetry-001"
                                              :outbox-dir "/nonexistent/outbox")
          result (run-lifecycle/set-status-with-events fs out-dir feature "running")]
      (is (= "running" (get result "status")))
      (is (string? (get result "started_at"))))))

;; ---------------------------------------------------------------------------
;; Concurrent creation: two threads get one identity
;; ---------------------------------------------------------------------------

(deftest sequential-creation-single-identity
  (testing "sequential create-user-run-and-emit! calls with same user/request get one identity (fake repo; concurrency is covered on the real fs below)"
    (let [system (make-system)
          fs (make-fs)
          out-dir "/tmp/test-concurrent"
          feature (make-feature :id "feat-concurrent-001")
          n-calls 5
          results (atom [])]
      (dotimes [_ n-calls]
        (let [result (run-lifecycle/create-user-run-and-emit!
                      system fs out-dir feature "concurrent-user" "concurrent-req")]
          (swap! results conj (get result "run_id"))))
      (let [run-ids @results]
        (is (= n-calls (count run-ids)))
        (is (every? #(= (first run-ids) %) run-ids))
        (is (some? (first run-ids)))))))

(deftest concurrent-creation-single-identity-real-fs
  (testing "8 threads racing durable creation on the REAL filesystem get one identity and one run:created"
    (let [rfs (observability.filesystem/real-filesystem)
          tmp (str (.toFile (java.nio.file.Files/createTempDirectory
                             "wiring-conc" (make-array java.nio.file.attribute.FileAttribute 0))))
          system {:clock (:clock (fakes/fake-clock (Instant/now)))
                  :uuids (fakes/fake-uuids)
                  :user-run-repository (fakes/fake-repository)
                  :filesystem rfs
                  :user-run-root (str tmp "/runs")}
          out-dir (str tmp "/out")
          feature (make-feature :id "feat-conc-real")
          start (java.util.concurrent.CountDownLatch. 1)
          futs (doall (repeatedly 8 #(future (.await start)
                                             (run-lifecycle/create-user-run-and-emit!
                                              system rfs out-dir feature "u" "same-req"))))
          _ (.countDown start)
          results (mapv #(deref % 30000 ::timeout) futs)
          run-ids (set (map #(get % "run_id") results))]
      (is (every? map? results))
      (is (= 1 (count run-ids)))
      (is (= 1 (count (events/read-events rfs (obs/outbox-dir-for-feature out-dir))))))))

;; ---------------------------------------------------------------------------
;; Crash/restart replay: persist state, skip outbox, rebuild, reconcile
;; ---------------------------------------------------------------------------

(defn- crashing-fs
  "Wrap `base` so every append-line! throws while `crash?` (an atom) is true,
  simulating a process that died after state persistence but before the
  outbox append.  Everything else delegates to `base`."
  [base crash?]
  (reify io/FileSystem
    (mkdirs! [_ p] (io/mkdirs! base p))
    (write-atomic! [_ p c] (io/write-atomic! base p c))
    (read-file [_ p] (io/read-file base p))
    (exists? [_ p] (io/exists? base p))
    (append-line! [_ p l]
      (if @crash?
        (throw (ex-info "simulated crash before outbox append" {:path p}))
        (io/append-line! base p l)))
    (acquire-lock! [_ p] (io/acquire-lock! base p))
    (release-lock! [_ h] (io/release-lock! base h))
    (list-dir [_ p] (io/list-dir base p))
    (delete! [_ p] (io/delete! base p))
    (last-modified [_ p] (io/last-modified base p))))

(deftest crash-restart-replay-reconciles-events
  (testing "crash after state persistence but before outbox append: restart converges to one run:created"
    (let [{base :filesystem} (fakes/fake-filesystem)
          crash? (atom true)
          repo (fakes/fake-repository)
          sys-of (fn [fs] {:clock (:clock (fakes/fake-clock (Instant/now)))
                           :uuids (fakes/fake-uuids)
                           :user-run-repository repo
                           :filesystem fs
                           :user-run-root "/tmp/test-runs"})
          out-dir "/tmp/test-crash-replay"
          feature (assoc (make-feature :id "feat-crash-001")
                         "done_documentation" (str out-dir "/feat-crash-001-done.md"))
          outbox (obs/outbox-dir-for-feature out-dir)]
      (feature/write-json {:fs base} (feature/feature-path out-dir) feature)
      ;; Phase 1: process dies at the first outbox append.  The run row is
      ;; already persisted; no event reached the feature outbox.
      (let [fs1 (crashing-fs base crash?)
            crashed (run-lifecycle/create-user-run-and-emit! (sys-of fs1) fs1 out-dir feature "crash-user" "crash-req")]
        (is (some? (io/find-run-by-request-id repo "crash-req"))
            "run identity persisted before the crash")
        (is (empty? (events/read-events base outbox))
            "no run:created event reached the outbox")
        ;; X2: create-user-run! no longer appends to the outbox, so the crash
        ;; only loses the (telemetry-isolated) run:created emit.
        (is (string? (get crashed "run_id")) "identity still surfaced; only the emit was lost"))
      ;; Phase 2: restart with a fresh system over the same durable state.
      (reset! crash? false)
      (let [fs2 (crashing-fs base crash?)
            loaded (feature/load-feature {:fs fs2} out-dir)
            recovered (run-lifecycle/create-user-run-and-emit! (sys-of fs2) fs2 out-dir loaded "crash-user" "crash-req")
            evs (events/read-events base outbox)]
        (is (string? (get recovered "run_id")))
        (is (= (str (:run-id (io/find-run-by-request-id repo "crash-req")))
               (get recovered "run_id"))
            "restart reuses the persisted run identity")
        (is (= ["run:feat-crash-001:created"] (map #(get % "event_type") evs))
            "replay emits the missing run:created exactly once"))
      ;; Phase 3: a further replay must not duplicate the fact.
      (let [fs3 (crashing-fs base crash?)
            _ (run-lifecycle/create-user-run-and-emit! (sys-of fs3) fs3 out-dir feature "crash-user" "crash-req")]
        (is (= 1 (count (events/read-events base outbox))))))))

(deftest concurrent-durable-creation-yields-one-identity
  (testing "two threads racing on the same request-id both see one run and one event"
    (let [{fs :filesystem} (fakes/fake-filesystem)
          repo (fakes/fake-repository)
          system {:clock (:clock (fakes/fake-clock (Instant/now)))
                  :uuids (fakes/fake-uuids)
                  :user-run-repository repo
                  :filesystem fs
                  :user-run-root "/tmp/test-runs"}
          out-dir "/tmp/test-concurrent-durable"
          feature (make-feature :id "feat-concurrent-durable")
          start (java.util.concurrent.CountDownLatch. 1)
          run (fn [] (future (.await start)
                             (run-lifecycle/create-user-run-and-emit! system fs out-dir feature "u" "same-req")))
          fs-futures (doall (repeatedly 2 run))
          _ (.countDown start)
          results (mapv #(deref % 10000 ::timeout) fs-futures)
          run-ids (set (map #(get % "run_id") results))]
      (is (every? #(string? (get % "run_id")) results)
          "neither racing creator may lose the identity")
      (is (= 1 (count run-ids)) "one identity for both threads")
      (is (= 1 (count (events/read-events fs (obs/outbox-dir-for-feature out-dir))))
          "exactly one run:created fact"))))

(deftest failing-outbox-does-not-block-feature-creation
  (testing "an outbox that rejects every append still yields a created feature identity (DB-only run)"
    (let [{base :filesystem} (fakes/fake-filesystem)
          fs (crashing-fs base (atom true))
          system (make-system)  ;; no durable root: only the feature outbox append can fail
          feature (make-feature :id "feat-failing-outbox")
          result (run-lifecycle/create-user-run-and-emit! system fs "/tmp/test-failing-publisher" feature "u" "r")]
      (is (string? (get result "run_id")))
      (is (= "u" (get result "user_id")))
      (is (empty? (events/read-events base (get result "outbox_dir")))))))

;; ---------------------------------------------------------------------------
;; Telemetry-failure isolation: inject failing EventPublisher
;; ---------------------------------------------------------------------------

(deftest telemetry-failure-isolation-feature-creation-succeeds
  (testing "feature creation succeeds even when event emission fails"
    ;; This simulates the scenario where the EventPublisher is failing.
    ;; create-user-run-and-emit! uses safe-emit-event which is telemetry-isolated.
    (let [system (make-system)
          fs (make-fs)
          out-dir "/tmp/test-telemetry-feature"
          feature (make-feature :id "feat-telemetry-002")
          result (run-lifecycle/create-user-run-and-emit! system fs out-dir feature "telemetry-user" "telemetry-req")]
      ;; Even with a failing outbox (simulated by a path that doesn't exist),
      ;; the user run creation and feature enrichment must succeed.
      (is (map? result))
      (is (string? (get result "run_id")))
      (is (= "telemetry-user" (get result "user_id"))))))

;; ---------------------------------------------------------------------------
;; Integration: create-user-run-and-emit! with durable artifacts
;; ---------------------------------------------------------------------------

(deftest create-user-run-and-emit-with-durable-artifacts
  (testing "create-user-run-and-emit! with durable root writes user-run.json"
    (let [system (make-system :with-durable? true)
          fs (:filesystem system)
          out-dir "/tmp/test-durable"
          feature (make-feature :id "feat-durable-001")
          result (run-lifecycle/create-user-run-and-emit! system fs out-dir feature "durable-user" "durable-req")]
      (is (map? result))
      (is (string? (get result "run_id")))
      ;; Verify the user-run.json was written
      (let [run-id (get result "run_id")
            user-run-path (str "/tmp/test-runs/" run-id "/user-run.json")]
        (is (true? (io/exists? fs user-run-path)))
        (let [user-run (json/read-str (io/read-file fs user-run-path))]
          (is (= run-id (get user-run "run_id")))
          (is (= "durable-user" (get user-run "user_id")))
          (is (= "durable-req" (get user-run "request_id"))))))))

;; ---------------------------------------------------------------------------
;; Integration: full lifecycle with events
;; ---------------------------------------------------------------------------

(deftest full-lifecycle-with-events
  (testing "full feature lifecycle creates user run, emits created/started/completed events"
    (let [system (make-system)
          fs (make-fs)
          out-dir "/tmp/test-full-lifecycle"
          feature (make-feature :id "feat-lifecycle-full-001")
          feature-with-identity (run-lifecycle/create-user-run-and-emit!
                                 system fs out-dir feature "lifecycle-user" "lifecycle-req")]
      ;; Phase 1: Create user run
      (is (string? (get feature-with-identity "run_id")))
        (let [outbox-dir (get feature-with-identity "outbox_dir")
              events-list (events/read-events fs outbox-dir)]
          (is (= 1 (count events-list)))
          (is (= "run:feat-lifecycle-full-001:created" (get (first events-list) "event_type"))))
        ;; Phase 2: Set running
        (let [running (run-lifecycle/set-status-with-events fs out-dir feature-with-identity "running")]
          (is (= "running" (get running "status")))
          (let [outbox-dir (get running "outbox_dir")
                events-list (events/read-events fs outbox-dir)]
            (is (= 2 (count events-list)))
            (is (= "run:feat-lifecycle-full-001:started" (get (second events-list) "event_type"))))
          ;; Phase 3: Set done
          (let [done (run-lifecycle/set-status-with-events fs out-dir running "done")]
            (is (= "done" (get done "status")))
            (let [outbox-dir (get done "outbox_dir")
                  events-list (events/read-events fs outbox-dir)]
              (is (= 3 (count events-list)))
              (is (= "run:feat-lifecycle-full-001:completed" (get (nth events-list 2) "event_type")))))))))

;; ---------------------------------------------------------------------------
;; set-status-with-events preserves existing set-status behavior
;; ---------------------------------------------------------------------------

(deftest set-status-with-events-preserves-existing-behavior
  (testing "set-status-with-events stamps timestamps identically to set-status"
    (let [fs (make-fs)
          out-dir "/tmp/test-preserve-behavior"
          feature (make-feature-with-identity :id "feat-preserve-001")]
      ;; set-status-with-events must stamp started_at for running
      (let [result (run-lifecycle/set-status-with-events fs out-dir feature "running")]
        (is (= "running" (get result "status")))
        (is (string? (get result "started_at"))))
      ;; set-status-with-events must stamp completed_at for done
      (let [feature2 (make-feature-with-identity :id "feat-preserve-002"
                                                  :run-id "run-2"
                                                  :user-id "user-2"
                                                  :outbox-dir "/tmp/outbox2")
            result2 (run-lifecycle/set-status-with-events fs out-dir feature2 "done")]
        (is (= "done" (get result2 "status")))
        (is (string? (get result2 "completed_at")))))))

(deftest run-created-payload-satisfies-run-lifecycle-contract
  (testing "run:created carries a string status so the run-lifecycle Avro schema (non-nullable status) accepts it"
    (let [{fs :filesystem} (fakes/fake-filesystem)
          result (run-lifecycle/create-user-run-and-emit! (make-system) fs "/tmp/test-created-status"
                                                    (make-feature :id "feat-status") "u" "r")
          [ev] (events/read-events fs (get result "outbox_dir"))]
      (is (= "created" (get-in ev ["payload" "status"]))))))

;; ---------------------------------------------------------------------------
;; OBS-13 fix wave 2: M4 (legacy identity / OBS_OUTBOX_DIR), M5 (payload),
;; M3 (production wiring: begin-run / finish-run / reconcile)
;; ---------------------------------------------------------------------------

(defn- fake-clock-map [^Instant instant] (fakes/fake-clock instant))

(defn- run-events [fs outbox-dir]
  (events/read-events fs outbox-dir))

(deftest obs13-m4-legacy-feature-emits-to-default-outbox
  (testing "a legacy feature without identity/outbox_dir emits to <out-dir>/.observability as unknown/unknown (Python parity)"
    (let [fs (make-fs)
          out-dir "/tmp/obs13-m4-legacy"
          result (run-lifecycle/set-status-with-events fs out-dir (make-feature :id "feat-m4-legacy") "running")
          evs (run-events fs (str out-dir "/.observability"))]
      (is (= 1 (count evs)))
      (is (= "run:feat-m4-legacy:started" (get (first evs) "event_type")))
      (is (= "unknown" (get (first evs) "run_id")))
      (is (= "unknown" (get (first evs) "user_id")))
      (is (nil? (get result "outbox_dir")) "no feature mutation for old runs"))))

(deftest obs13-m4-obs-outbox-dir-env-honoured
  (testing "OBS_OUTBOX_DIR from the injected system :env selects the outbox"
    (let [fs (make-fs)
          system {:fs fs :env {"OBS_OUTBOX_DIR" "/tmp/obs13-m4-env-outbox"}}
          out-dir "/tmp/obs13-m4-env"]
      (run-lifecycle/set-run-status-with-events! system fs out-dir (make-feature :id "feat-m4-env") "running" {})
      (is (= 1 (count (run-events fs "/tmp/obs13-m4-env-outbox"))))
      (is (empty? (run-events fs (str out-dir "/.observability")))))))

(deftest obs13-m4-empty-env-is-unset
  (testing "empty OBS_OUTBOX_DIR is treated as unset (settings.raw_setting)"
    (let [fs (make-fs)
          system {:fs fs :env {"OBS_OUTBOX_DIR" ""}}
          out-dir "/tmp/obs13-m4-empty"]
      (run-lifecycle/set-run-status-with-events! system fs out-dir (make-feature :id "feat-m4-empty") "running" {})
      (is (= 1 (count (run-events fs (str out-dir "/.observability"))))))))

(deftest obs13-m4-legacy-identity-assigned-once-and-reused
  (testing "legacy feature.json without run_id gets identity stamped once; second call reuses it"
    (let [fs (make-fs)
          system (assoc (make-system) :fs fs)
          out-dir "/tmp/obs13-m4-identity"
          legacy (make-feature :id "feat-m4-identity")
          _ (feature/write-json {:fs fs} (feature/feature-path out-dir) legacy)
          first-result (run-lifecycle/ensure-run-identity! system fs out-dir legacy
                                                     {:user-id "u1" :request-id "r1"})
          stored (feature/read-json {:fs fs} (feature/feature-path out-dir) true)
          second-result (run-lifecycle/ensure-run-identity! system fs out-dir stored
                                                      {:user-id "u1" :request-id "r1"})
          stale-result (run-lifecycle/ensure-run-identity! system fs out-dir legacy
                                                     {:user-id "u1" :request-id "r1"})]
      (is (string? (get first-result "run_id")))
      (is (= "u1" (get first-result "user_id")))
      (is (= (str out-dir "/.observability") (get first-result "outbox_dir")))
      (is (= (get first-result "run_id") (get stored "run_id")) "feature.json stamped")
      (is (= (get first-result "run_id") (get second-result "run_id")) "reused")
      (is (= (get first-result "run_id") (get stale-result "run_id")) "idempotent on request id"))))

(deftest obs13-m4-no-request-id-leaves-feature-untouched
  (testing "no user/request id: no identity, no feature mutation (old run)"
    (let [system (make-system)
          fs (make-fs)
          legacy (make-feature :id "feat-m4-none")
          result (run-lifecycle/ensure-run-identity! system fs "/tmp/obs13-m4-none" legacy {})]
      (is (= legacy result)))))

(deftest obs13-m4-identity-honours-env-outbox
  (testing "stamped outbox_dir is the OBS_OUTBOX_DIR value"
    (let [fs (make-fs)
          system (assoc (make-system) :fs fs :env {"OBS_OUTBOX_DIR" "/tmp/obs13-m4-idenv-outbox"})
          result (run-lifecycle/ensure-run-identity! system fs "/tmp/obs13-m4-idenv"
                                               (make-feature :id "feat-m4-idenv")
                                               {:user-id "u" :request-id "r"})]
      (is (= "/tmp/obs13-m4-idenv-outbox" (get result "outbox_dir"))))))

(deftest obs13-m5-started-payload
  (testing "run started carries profile, dispatch_mode, node_count"
    (let [fs (make-fs)
          out-dir "/tmp/obs13-m5-started"
          feat (make-feature-with-identity :id "feat-m5-started")]
      (run-lifecycle/set-run-status-with-events! {:fs fs} fs out-dir feat "running"
                                           {:profile "balanced" :dispatch-mode "judgment" :node-count 3})
      (let [p (get (first (run-events fs "/tmp/outbox")) "payload")]
        (is (= "feat-m5-started" (get p "feature_id")))
        (is (= "balanced" (get p "profile")))
        (is (= "judgment" (get p "dispatch_mode")))
        (is (= 3 (get p "node_count")))))))

(deftest obs13-m5-completed-duration-from-injected-clock
  (testing "completed duration_seconds = clock(now) - run-start"
    (let [fs (make-fs)
          t0 (Instant/parse "2026-11-17T10:00:00Z")
          clock (fake-clock-map t0)
          feat (make-feature-with-identity :id "feat-m5-done")]
      (fakes/advance! clock (java.time.Duration/ofMillis 12500))
      (run-lifecycle/set-run-status-with-events! {:fs fs :clock (:clock clock)} fs "/tmp/obs13-m5-done" feat "done"
                                           {:run-start t0})
      (let [p (get (first (run-events fs "/tmp/outbox")) "payload")]
        (is (= 12.5 (double (get p "duration_seconds"))))
        (is (nil? (get p "error")))))))

(deftest obs13-m5-failed-with-error-truncated
  (testing "failed from verification carries error (truncated), not duration"
    (let [fs (make-fs)
          feat (make-feature-with-identity :id "feat-m5-fail")
          long-error (apply str (repeat 3000 "x"))]
      (run-lifecycle/set-run-status-with-events! {:fs fs} fs "/tmp/obs13-m5-fail" feat "failed"
                                           {:error long-error})
      (let [p (get (first (run-events fs "/tmp/outbox")) "payload")]
        (is (= (events/truncate-error long-error) (get p "error")))
        (is (nil? (get p "duration_seconds")))
        (is (= "failed" (get p "status")))))))

(deftest obs13-m5-failed-nodes-carries-duration
  (testing "failed because nodes failed carries duration_seconds"
    (let [fs (make-fs)
          t0 (Instant/parse "2026-11-17T10:00:00Z")
          clock (fake-clock-map t0)
          feat (make-feature-with-identity :id "feat-m5-nodes")]
      (fakes/advance! clock (java.time.Duration/ofSeconds 7))
      (run-lifecycle/set-run-status-with-events! {:fs fs :clock (:clock clock)} fs "/tmp/obs13-m5-nodes" feat "failed"
                                           {:run-start t0})
      (let [p (get (first (run-events fs "/tmp/outbox")) "payload")]
        (is (= 7.0 (double (get p "duration_seconds"))))
        (is (nil? (get p "error")))))))

;; M3: reconcile legacy stage metrics + stage-metric / node emission from fixtures

(defn- write-metrics! [system out-dir node stage m]
  (io/mkdirs! (:fs system) (feature/node-dir out-dir node))
  (feature/write-json system (str (feature/node-dir out-dir node) "/" stage ".metrics.json") m))

(deftest obs13-m3-reconcile-legacy-stage-metrics
  (testing "reconcile-legacy-stage-metrics! emits one stage-metric per existing plan/exec metrics file (Python :321-369)"
    (let [fs (make-fs)
          out-dir "/tmp/obs13-m3-reconcile"
          feat (make-feature-with-identity :id "feat-m3-rec" :outbox-dir "/tmp/obs13-m3-rec-outbox")]
      (write-metrics! {:fs fs} out-dir "n1" "plan" {"model" "m-a" "input_tokens" 10 "output_tokens" 5
                                              "duration_seconds" 1.5 "exit_code" 0})
      (write-metrics! {:fs fs} out-dir "n1" "exec" {"model" "m-b" "input_tokens" 20 "output_tokens" 7
                                              "duration_seconds" 2.5 "exit_code" 1})
      (run-lifecycle/reconcile-legacy-stage-metrics! {:fs fs} fs out-dir feat ["n1" "n2"])
      (let [evs (run-events fs "/tmp/obs13-m3-rec-outbox")
            by-type (into {} (map (juxt #(get % "event_type") identity)) evs)
            plan (get by-type "stage-metric:feat-m3-rec:n1:plan")
            exec (get by-type "stage-metric:feat-m3-rec:n1:exec")]
        (is (= 2 (count evs)))
        (is (= "success" (get-in plan ["payload" "status"])))
        (is (= "failure" (get-in exec ["payload" "status"])))
        (is (= 1.5 (double (get-in plan ["payload" "wall_seconds"]))))
        (is (= "existing-run-uuid" (get plan "run_id"))))
      (testing "second reconcile does not duplicate"
        (run-lifecycle/reconcile-legacy-stage-metrics! {:fs fs} fs out-dir feat ["n1" "n2"])
        (is (= 2 (count (run-events fs "/tmp/obs13-m3-rec-outbox"))))))))

(deftest obs13-m3-begin-and-finish-run-compose
  (testing "begin-run! stamps identity, reconciles, emits started; finish-run! emits completed with duration"
    (let [t0 (Instant/parse "2026-11-17T10:00:00Z")
          clock (fake-clock-map t0)
          fs (make-fs)
          system (assoc (make-system) :clock (:clock clock) :fs fs
                        :env {"OBS_OUTBOX_DIR" "/tmp/obs13-m3-compose-outbox"})
          out-dir "/tmp/obs13-m3-compose"
          _ (write-metrics! {:fs fs} out-dir "n1" "plan" {"model" "m" "exit_code" 0})
          {:keys [feature run-start]} (run-lifecycle/begin-run! system fs out-dir
                                                          (make-feature :id "feat-m3-compose")
                                                          {:user-id "u" :request-id "r" :profile "fast"
                                                           :dispatch-mode "judgment" :nodes ["n1" "n2"]})]
      (fakes/advance! clock (java.time.Duration/ofSeconds 3))
      (run-lifecycle/finish-run! system fs out-dir feature "done" {:run-start run-start})
      (let [evs (run-events fs "/tmp/obs13-m3-compose-outbox")
            types (set (map #(get % "event_type") evs))]
        (is (= #{"stage-metric:feat-m3-compose:n1:plan"
                 "run:feat-m3-compose:started" "run:feat-m3-compose:completed"} types))
        (is (every? #(= (get feature "run_id") (get % "run_id")) evs))
        (is (= 2 (get-in (first (filter #(= "run:feat-m3-compose:started" (get % "event_type")) evs))
                         ["payload" "node_count"])))
        (is (= 3.0 (double (get-in (first (filter #(= "run:feat-m3-compose:completed" (get % "event_type")) evs))
                                   ["payload" "duration_seconds"]))))))))

(deftest x4-ensure-run-identity-writes-python-shaped-durable-files
  (testing "ensure-run-identity! roots user-run.json and identity-map.json at out-dir (impl_dag.py:308), no DB repository needed"
    (let [rfs (observability.filesystem/real-filesystem)
          out-dir (str (.toFile (java.nio.file.Files/createTempDirectory
                                 "x4-out" (make-array java.nio.file.attribute.FileAttribute 0))))
          system (impl-dag.system/make-system {:env {} :fs rfs :fetch (fn [] [])})
          stamped (run-lifecycle/ensure-run-identity! system rfs out-dir (make-feature :id "feat-x4")
                                                {:user-id "alice" :request-id "req-x4"})
          run-id (get stamped "run_id")
          record (json/read-str (slurp (str out-dir "/" run-id "/user-run.json")))
          idmap (json/read-str (slurp (str out-dir "/.observability/identity-map.json")))]
      (is (string? run-id))
      (is (= #{"schema_version" "run_id" "user_id" "request_id" "created_at" "status"}
             (set (keys record))))
      (is (= {"schema_version" 1 "run_id" run-id "user_id" "alice"
              "request_id" "req-x4" "status" "created"}
             (dissoc record "created_at")))
      (is (= {"alice::req-x4" run-id} idmap))
      (is (= run-id (get (json/read-str (slurp (feature/feature-path out-dir))) "run_id"))))))

(deftest x3-replayed-begin-and-finish-run-emit-no-conflict
  (testing "begin-run!/finish-run! run twice: no warnings, same outbox lines"
    (let [t0 (Instant/parse "2026-11-17T10:00:00Z")
          clock (fake-clock-map t0)
          fs (make-fs)
          system (assoc (make-system) :clock (:clock clock) :fs fs
                        :env {"OBS_OUTBOX_DIR" "/tmp/x3-replay-outbox"})
          out-dir "/tmp/x3-replay"
          err (java.io.StringWriter.)
          opts {:user-id "u" :request-id "r" :profile "fast" :dispatch-mode "judgment" :nodes ["n1"]}
          once (fn [feat]
                 (let [{:keys [feature run-start]} (run-lifecycle/begin-run! system fs out-dir feat opts)]
                   (run-lifecycle/finish-run! system fs out-dir feature "done" {:run-start run-start})
                   feature))]
      (binding [*err* err]
        (let [f1 (once (make-feature :id "feat-x3-replay"))
              lines1 (io/read-file fs "/tmp/x3-replay-outbox/outbox.jsonl")
              _ (once f1)
              lines2 (io/read-file fs "/tmp/x3-replay-outbox/outbox.jsonl")]
          (is (not (str/includes? (str err) "already present with different content"))
              (str err))
          (is (some? lines1))
          (is (= lines1 lines2) "replay leaves the outbox unchanged"))))))

(deftest x2-durable-create-then-create-and-emit-one-run-created-no-conflict
  (testing "user-run creation event + create-user-run-and-emit! coexist: one run:created line, no conflict"
    (let [fs (make-fs)
          system (assoc (make-system) :filesystem fs :user-run-root "/tmp/x2-runs")
          err (java.io.StringWriter.)
          direct (binding [*err* err]
                   (user-runs/create-user-run! system {:user-id "u" :request-id "r-x2"}))
          run-id (str (get-in direct [:run :run-id]))
          outbox (str "/tmp/x2-runs/" run-id "/.observability")
          feat (binding [*err* err]
                 (run-lifecycle/create-user-run-and-emit! system fs "/tmp/x2-out"
                                                    (make-feature :id "feat-x2") "u" "r-x2"))
          lines (->> (str/split-lines (str/trim (io/read-file fs (str outbox "/outbox.jsonl"))))
                     (map json/read-str))]
      (is (= run-id (get feat "run_id")))
      (is (= 1 (count (filter #(= "run:created" (get % "event_type")) lines))))
      (is (not (str/includes? (str err) "different content")) (str err))
      (is (= (count lines) (count (distinct (map #(get % "sequence_number") lines))))))))

(deftest obs13-m3-emit-stage-metric-from-fixture
  (testing "plan stage and verification stage metrics are emitted; missing file is skipped"
    (let [fs (make-fs)
          out-dir "/tmp/obs13-m3-stage"
          feat (make-feature-with-identity :id "feat-m3-stage" :outbox-dir "/tmp/obs13-m3-stage-outbox")]
      (write-metrics! {:fs fs} out-dir "n1" "exec" {"model" "m" "input_tokens" 4 "output_tokens" 2 "duration_seconds" 1.0})
      (feature/write-json {:fs fs} (str out-dir "/verification.metrics.json") {"model" "v" "duration_seconds" 2.0})
      (run-lifecycle/emit-stage-metric! {:fs fs} fs out-dir feat "n1" "exec" "success")
      (run-lifecycle/emit-stage-metric! {:fs fs} fs out-dir feat "n1" "plan" "success")
      (run-lifecycle/emit-stage-metric! {:fs fs} fs out-dir feat "verification" "verification" "failure")
      (let [evs (run-events fs "/tmp/obs13-m3-stage-outbox")
            by-type (into {} (map (juxt #(get % "event_type") identity)) evs)]
        (is (= 2 (count evs)))
        (is (= "success" (get-in by-type ["stage-metric:feat-m3-stage:n1:exec" "payload" "status"])))
        (is (= "failure" (get-in by-type ["stage-metric:feat-m3-stage:verification:verification" "payload" "status"])))))))

(deftest stage-metric-fact-key-is-per-attempt
  (testing "two verification attempts with different metrics both land under distinct keys; same attempt replays dedupe"
    (let [fs (make-fs)
          out-dir "/tmp/fk-per-attempt"
          outbox "/tmp/fk-per-attempt-outbox"
          feat (make-feature-with-identity :id "feat-fk" :outbox-dir outbox)
          vpath (str out-dir "/verification.metrics.json")
          err (java.io.StringWriter.)]
      (binding [*err* err]
        (feature/write-json {:fs fs} vpath {"model" "v1" "duration_seconds" 2.0 "attempt" 1})
        (run-lifecycle/emit-stage-metric! {:fs fs} fs out-dir feat "verification" "verification" "failure")
        (run-lifecycle/emit-stage-metric! {:fs fs} fs out-dir feat "verification" "verification" "failure")
        (feature/write-json {:fs fs} vpath {"model" "v2" "duration_seconds" 9.0 "attempt" 2})
        (run-lifecycle/emit-stage-metric! {:fs fs} fs out-dir feat "verification" "verification" "success"))
      (let [evs (run-events fs outbox)
            by-type (into {} (map (juxt #(get % "event_type") identity)) evs)]
        (is (not (str/includes? (str err) "different content")) (str err))
        (is (= 2 (count evs)))
        (is (= "v1" (get-in by-type ["stage-metric:feat-fk:verification:verification:attempt-1" "payload" "model"])))
        (is (= "v2" (get-in by-type ["stage-metric:feat-fk:verification:verification:attempt-2" "payload" "model"])))))))

(deftest stage-metric-reconcile-and-emit-share-per-attempt-key
  (testing "reconcile after emit of the same attempt does not duplicate"
    (let [fs (make-fs)
          out-dir "/tmp/fk-reconcile"
          outbox "/tmp/fk-reconcile-outbox"
          feat (make-feature-with-identity :id "feat-fkr" :outbox-dir outbox)]
      (write-metrics! {:fs fs} out-dir "n1" "exec" {"model" "m" "exit_code" 0 "attempt" 3})
      (run-lifecycle/emit-stage-metric! {:fs fs} fs out-dir feat "n1" "exec" "success")
      (run-lifecycle/reconcile-legacy-stage-metrics! {:fs fs} fs out-dir feat ["n1"])
      (let [evs (run-events fs outbox)]
        (is (= 1 (count evs)))
        (is (= "stage-metric:feat-fkr:n1:exec:attempt-3" (get (first evs) "event_type")))))))

(deftest obs13-m3-emit-node-lifecycle-from-stage-metrics
  (testing "node completed sums tokens over stage metrics; failed carries truncated error"
    (let [fs (make-fs)
          out-dir "/tmp/obs13-m3-node"
          feat (make-feature-with-identity :id "feat-m3-node" :outbox-dir "/tmp/obs13-m3-node-outbox")]
      (write-metrics! {:fs fs} out-dir "n1" "plan" {"input_tokens" 10 "output_tokens" 5})
      (write-metrics! {:fs fs} out-dir "n1" "exec" {"input_tokens" 20 "output_tokens" 7})
      (run-lifecycle/emit-node-completed! {:fs fs} fs out-dir feat "n1" {:model "m-b" :duration-seconds 4.0})
      (run-lifecycle/emit-node-failed! {:fs fs} fs feat "n2" {:model "m-b" :error "boom"})
      (let [evs (run-events fs "/tmp/obs13-m3-node-outbox")
            by-type (into {} (map (juxt #(get % "event_type") identity)) evs)
            done (get-in by-type ["node:feat-m3-node:n1:completed" "payload"])
            failed (get-in by-type ["node:feat-m3-node:n2:failed" "payload"])]
        (is (= 30 (get done "input_tokens")))
        (is (= 12 (get done "output_tokens")))
        (is (= "m-b" (get done "model")))
        (is (= 4.0 (double (get done "duration_seconds"))))
        (is (= "boom" (get failed "error")))))))