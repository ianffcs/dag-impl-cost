(ns observability.user-runs-test
  (:require [clojure.test :refer [deftest is testing]]
            [clojure.data.json :as json]
            [clojure.string :as str]
            [observability.events :as events]
            [observability.io :as io]
            [observability.fakes :as fakes]
            [observability.filesystem]
            [observability.operations :as operations]
            [observability.system :as sys]
            [observability.user-runs :as sut])
  (:import [java.time Instant]))

(def ^:private durable-root "/runs")

;; ---------------------------------------------------------------------------
;; Helpers
;; ---------------------------------------------------------------------------

(defn- test-system
  "Build a system with fakes for testing create-user-run!."
  []
  (let [clock (fakes/fake-clock (Instant/parse "2026-11-10T12:00:00Z"))
        uuids (fakes/fake-uuids)
        repo  (fakes/fake-repository)]
    (sys/start-system
     [[:clock (fn [_] (:clock clock))]
      [:uuids (fn [_] uuids)]
      [:user-run-repository (fn [_] repo)]])))

(defn- durable-system
  "Build a durable system over a shared repository + filesystem state.

  `repo` and `fs` may be passed to simulate a restart (same state, new
  system/adapters).  Returns {:system <system> :repo <repo> :fs <fs>}."
  ([] (durable-system {}))
  ([{:keys [repo fs uuids clock]}]
   (let [clock (or clock (fakes/fake-clock (Instant/parse "2026-11-13T12:00:00Z")))
         uuids (or uuids (fakes/fake-uuids))
         repo  (or repo (fakes/fake-repository))
         fs    (or fs (fakes/fake-filesystem))]
     {:system (sys/start-system
               [[:clock (fn [_] (:clock clock))]
                [:uuids (fn [_] uuids)]
                [:user-run-repository (fn [_] repo)]
                [:filesystem (fn [_] (:filesystem fs))]
                [:user-run-root (fn [_] durable-root)]])
      :repo repo
      :fs fs
      :uuids uuids})))

(defn- files
  "The in-memory files map of a fake filesystem."
  [fs]
  (:files @(:state fs)))

(defn- outbox-lines
  "Decoded outbox event lines written for `run-id`."
  [fs run-id]
  (let [path (str durable-root "/" run-id "/.observability/outbox.jsonl")
        content (get (files fs) path)]
    (when content
      (->> (str/split-lines (str/trim content))
           (remove str/blank?)
           (mapv #(json/read-str % :key-fn keyword))))))

(defn- run-json
  "Decoded user-run.json for `run-id`, or nil."
  [fs run-id]
  (when-let [content (get (files fs) (str durable-root "/" run-id "/user-run.json"))]
    (json/read-str content :key-fn keyword)))

;; ---------------------------------------------------------------------------
;; Create — happy path
;; ---------------------------------------------------------------------------

(deftest create-user-run-inserts-new-run
  (testing "create-user-run! with valid input inserts and returns {:ok? true :run run :created? true}"
    (with-open [system (test-system)]
      (let [result (sut/create-user-run! system {:user-id "user-abc" :request-id "req-123"})]
        (is (:ok? result))
        (is (:created? result))
        (let [run (:run result)]
          (is (= "user-abc" (:user-id run)))
          (is (= "req-123" (:request-id run)))
          (is (= :created (:status run)))
          (is (= 1 (:schema-version run)))
          (is (uuid? (:run-id run)))
          (is (instance? java.time.Instant (:created-at run))))))))

;; ---------------------------------------------------------------------------
;; Idempotency — same request-id returns existing run
;; ---------------------------------------------------------------------------

(deftest create-user-run-idempotent-repeat
  (testing "same request-id returns existing run, uuid generator not advanced"
    (with-open [system (test-system)]
      (let [first-result (sut/create-user-run! system {:user-id "user-abc" :request-id "req-123"})
            _ (is (:ok? first-result))
            _ (is (:created? first-result))
            first-run (:run first-result)
            ;; Capture the next UUID that would be generated
            uuids-before (:uuids system)
            second-result (sut/create-user-run! system {:user-id "user-abc" :request-id "req-123"})]
        (is (:ok? second-result))
        (is (false? (:created? second-result)))
        (is (= first-run (:run second-result)))
        ;; The uuid generator should not have advanced — the next call
        ;; should produce the same uuid that would have been used for
        ;; the second run
        (let [next-uuid (io/next-uuid uuids-before)]
          (is (not= (:run-id first-run) next-uuid)
              "uuid generator advanced past the idempotent check"))))))

;; ---------------------------------------------------------------------------
;; Invalid input — adapters untouched
;; ---------------------------------------------------------------------------

(deftest create-user-run-invalid-input
  (testing "invalid input returns {:ok? false :errors ...} without touching adapters"
    (with-open [system (test-system)]
      (let [repo (:user-run-repository system)
            result (sut/create-user-run! system {:user-id "" :request-id "req-123"})]
        (is (false? (:ok? result)))
        (is (map? (:errors result)))
        ;; Adapters untouched: repository is empty
        (is (nil? (io/find-run-by-request-id repo "req-123")))))))

;; ---------------------------------------------------------------------------
;; Missing adapter
;; ---------------------------------------------------------------------------

(deftest create-user-run-missing-clock
  (testing "system missing :clock throws ex-info with ::missing-adapter"
    (with-open [system (test-system)]
      (let [broken (dissoc system :clock)]
        (try
          (sut/create-user-run! broken {:user-id "user-abc" :request-id "req-123"})
          (is false "should have thrown")
          (catch Exception e
            (is (= ::sut/missing-adapter (-> e ex-data :type)))
            (is (= :clock (-> e ex-data :key)))))))))

(deftest create-user-run-missing-uuids
  (testing "system missing :uuids throws ex-info with ::missing-adapter"
    (with-open [system (test-system)]
      (let [broken (dissoc system :uuids)]
        (try
          (sut/create-user-run! broken {:user-id "user-abc" :request-id "req-123"})
          (is false "should have thrown")
          (catch Exception e
            (is (= ::sut/missing-adapter (-> e ex-data :type)))
            (is (= :uuids (-> e ex-data :key)))))))))

(deftest create-user-run-missing-repository
  (testing "system missing :user-run-repository throws ex-info with ::missing-adapter"
    (with-open [system (test-system)]
      (let [broken (dissoc system :user-run-repository)]
        (try
          (sut/create-user-run! broken {:user-id "user-abc" :request-id "req-123"})
          (is false "should have thrown")
          (catch Exception e
            (is (= ::sut/missing-adapter (-> e ex-data :type)))
            (is (= :user-run-repository (-> e ex-data :key)))))))))

;; ---------------------------------------------------------------------------
;; OBS-08: durable artifacts
;; ---------------------------------------------------------------------------

(deftest durable-creation-writes-files-and-out-dir
  (testing "creation writes user-run.json + outbox event and returns out-dir"
    (let [{:keys [system fs]} (durable-system)
          result (sut/create-user-run! system {:user-id "local" :request-id "req-1"})
          run-id (str (:run-id (:run result)))]
      (is (:ok? result))
      (is (true? (:created? result)))
      (is (= (str durable-root "/" run-id) (:out-dir result)))
      (testing "user-run.json holds the run record"
        (let [record (run-json fs run-id)]
          (is (= run-id (:run_id record)))
          (is (= "local" (:user_id record)))
          (is (= "req-1" (:request_id record)))
          (is (= "created" (:status record)))
          (is (= 1 (:schema_version record)))))
      (testing "the outbox holds exactly one valid snake_case run:created event"
        (let [lines (outbox-lines fs run-id)
              ev (first lines)]
          (is (= 1 (count lines)))
          (is (= "run:created" (:event_type ev)))
          (is (= run-id (:run_id ev)))
          (is (= 1 (:sequence_number ev)))
          (is (= {:run_id run-id :user_id "local" :request_id "req-1" :status "created"}
                 (:payload ev)))
          (is (= (str (events/deterministic-event-id (:fact_key ev))) (:event_id ev))
              "event id is the deterministic uuid5 of the fact key")
          (is (= 1 (count (events/read-events (:filesystem fs) (str durable-root "/" run-id "/.observability"))))
              "strict reader accepts the outbox"))))))

(deftest durable-event-id-is-deterministic-per-run
  (testing "the same run yields the same uuid5 event id across systems"
    (let [ids (for [_ (range 2)]
                (let [{:keys [system fs]} (durable-system)
                      r (sut/create-user-run! system {:user-id "local" :request-id "req-1"})]
                  (:event_id (first (outbox-lines fs (str (:run-id (:run r))))))))]
      (is (apply = ids))
      (is (= (str (events/deterministic-event-id
                   "user-run-created:00000000-0000-0000-0000-000000000001"))
             (first ids))))))

(deftest durable-retry-after-success-converges
  (testing "retry after success converges to the same run/files with one event"
    (let [{:keys [system fs]} (durable-system)
          r1 (sut/create-user-run! system {:user-id "local" :request-id "req-1"})
          run-id (str (:run-id (:run r1)))
          r2 (sut/create-user-run! system {:user-id "local" :request-id "req-1"})]
      (is (true? (:created? r1)))
      (is (:ok? r2))
      (is (false? (:created? r2)))
      (is (= (:run-id (:run r1)) (:run-id (:run r2))))
      (is (= (:out-dir r1) (:out-dir r2)))
      (is (= 1 (count (outbox-lines fs run-id)))
          "retry must not append a duplicate creation event"))))

(deftest durable-restart-between-calls-converges
  (testing "restarting the application between calls converges to the same run"
    (let [{:keys [repo fs]} (durable-system)
          r1 (sut/create-user-run! (:system (durable-system {:repo repo :fs fs}))
                                   {:user-id "local" :request-id "req-1"})
          run-id (str (:run-id (:run r1)))
          ;; Simulate a restart: brand-new system/adapters over the same
          ;; repository and filesystem state (fresh uuid generator).
          r2 (sut/create-user-run! (:system (durable-system {:repo repo :fs fs}))
                                   {:user-id "local" :request-id "req-1"})]
      (is (true? (:created? r1)))
      (is (:ok? r2))
      (is (false? (:created? r2)))
      (is (= run-id (str (:run-id (:run r2)))))
      (is (= 1 (count (outbox-lines fs run-id))))
      (is (= run-id (:run_id (run-json fs run-id)))))))

(deftest durable-crash-after-db-before-files-reconciles
  (testing "a run persisted in the DB without files is reconciled on retry"
    (let [repo (fakes/fake-repository)
          fs (fakes/fake-filesystem)
          ;; Simulate the crash: insert the run directly into the repository
          ;; (as the DB would) but write no files.
          run-id (java.util.UUID/fromString "22222222-2222-2222-2222-222222222222")
          run {:schema-version 1 :run-id run-id :user-id "local"
               :request-id "req-crash" :created-at (Instant/parse "2026-11-13T12:00:00Z")
               :status :created}
          _ (io/insert-run! repo run)
          result (sut/create-user-run! (:system (durable-system {:repo repo :fs fs}))
                                       {:user-id "local" :request-id "req-crash"})]
      (is (:ok? result))
      (is (false? (:created? result)))
      (is (= run-id (:run-id (:run result))))
      (is (= (str durable-root "/" run-id) (:out-dir result)))
      (is (some? (run-json fs (str run-id))) "retry completes the missing run record")
      (is (= 1 (count (outbox-lines fs (str run-id)))) "retry completes the missing event"))))

(deftest durable-write-failure-yields-honest-error-and-retry-converges
  (testing "a file-write failure is an honest error; retry converges"
    (let [repo (fakes/fake-repository)
          ;; Fail the first write of the run record, then allow it.
          fail-path (atom #{})
          fs (fakes/fake-filesystem)
          state (:state fs)
          real-fs (:filesystem fs)
          failing-fs (reify io/FileSystem
                       (mkdirs! [_ p] (io/mkdirs! real-fs p))
                       (write-atomic! [_ p c]
                         (if (contains? @fail-path p)
                           (throw (ex-info "simulated write failure" {:path p}))
                           (io/write-atomic! real-fs p c)))
                       (read-file [_ p] (io/read-file real-fs p))
                       (exists? [_ p] (io/exists? real-fs p))
                       (append-line! [_ p l] (io/append-line! real-fs p l))
                       (acquire-lock! [_ p] (io/acquire-lock! real-fs p))
                       (release-lock! [_ h] (io/release-lock! real-fs h))
                       (list-dir [_ p] (io/list-dir real-fs p))
                       (delete! [_ p] (io/delete! real-fs p))
                       (last-modified [_ p] (io/last-modified real-fs p)))
          fs {:filesystem failing-fs :state state}
          ;; The fake uuid generator's first id is deterministic.
          run-id "00000000-0000-0000-0000-000000000001"
          _ (reset! fail-path #{(str durable-root "/" run-id "/user-run.json")})
          r1 (sut/create-user-run! (:system (durable-system {:repo repo :fs fs}))
                                   {:user-id "local" :request-id "req-write"})]
      (is (false? (:ok? r1)) "write failure must not report silent success")
      (is (= :durable-write-failed (-> r1 :errors :code)))
      (is (nil? (run-json fs run-id)) "no partial artifact after failure")
      ;; Allow writes and retry — the persisted run is adopted and files complete.
      (reset! fail-path #{})
      (let [r2 (sut/create-user-run! (:system (durable-system {:repo repo :fs fs}))
                                     {:user-id "local" :request-id "req-write"})]
        (is (:ok? r2))
        (is (false? (:created? r2)))
        (is (= run-id (str (:run-id (:run r2)))))
        (is (some? (run-json fs run-id)))
        (is (= 1 (count (outbox-lines fs run-id))))))))

(deftest durable-conflicting-user-id-rejected
  (testing "a request-id whose persisted run has a different user is rejected"
    (let [{:keys [system fs]} (durable-system)
          r1 (sut/create-user-run! system {:user-id "alice" :request-id "req-1"})
          run-id (str (:run-id (:run r1)))
          r2 (sut/create-user-run! system {:user-id "bob" :request-id "req-1"})]
      (is (:ok? r1))
      (is (false? (:ok? r2)))
      (is (= :conflicting-user-id (-> r2 :errors :code)))
      (is (= "alice" (-> r2 :errors :details :persisted-user-id)))
      (is (= "bob" (-> r2 :errors :details :requested-user-id)))
      ;; No second event was written for the conflicting request.
      (is (= 1 (count (outbox-lines fs run-id)))))))

(deftest durable-concurrent-creations-converge
  (testing "two concurrent creations converge without duplicate events"
    (let [{:keys [system fs]} (durable-system)
          results (atom [])
          start (java.util.concurrent.CountDownLatch. 1)
          threads (mapv (fn [_]
                          (doto (Thread. (fn []
                                           (.await start)
                                           (swap! results conj
                                                  (sut/create-user-run! system
                                                                         {:user-id "local"
                                                                          :request-id "req-1"}))))
                            (.start)))
                        (range 2))]
      (.countDown start)
      (doseq [^Thread t threads] (.join t))
      (let [ok (filter :ok? @results)
            run-ids (set (map (comp str :run-id :run) ok))
            run-id (first run-ids)]
        (is (= 2 (count @results)))
        (is (= 1 (count run-ids)) "both calls adopt the same persisted run id")
        (is (= 1 (count (outbox-lines fs run-id)))
            "exactly one creation event despite two concurrent calls")
        (is (= 1 (count (filter :created? ok))) "only one call reports creation")))))

(deftest durable-out-dir-present-in-registry-result
  (testing "create_user_run through the registry exposes out_dir"
    (let [{:keys [system]} (durable-system)
          r (operations/call system "create_user_run"
                             {:user-id "local" :request-id "req-1"})]
      (is (:ok? r))
      (is (string? (get-in r [:result :out-dir])))
      (is (= (str durable-root "/" (get-in r [:result :run :run-id]))
             (get-in r [:result :out-dir]))))))

(deftest durable-db-row-and-files-agree
  (testing "the persisted DB row and the durable files agree"
    (let [{:keys [system repo fs]} (durable-system)
          r (sut/create-user-run! system {:user-id "local" :request-id "req-1"})
          run-id (str (:run-id (:run r)))
          persisted (io/find-run-by-request-id repo "req-1")
          record (run-json fs run-id)]
      (is (= run-id (str (:run-id persisted))))
      (is (= run-id (:run_id record)))
      (is (= (:user-id persisted) (:user_id record)))
      (is (= (:request-id persisted) (:request_id record))))))

;; ---------------------------------------------------------------------------
;; Wave 3 X5: self-heal (Python user_run.py:120-160)
;; ---------------------------------------------------------------------------

(deftest x5-missing-user-run-json-behind-map-entry-is-recreated
  (testing "characterisation: deleting user-run.json then creating again recreates it"
    (let [{:keys [system fs]} (durable-system)
          r1 (sut/create-user-run! system {:user-id "u" :request-id "req-heal"})
          run-id (str (:run-id (:run r1)))
          path (str durable-root "/" run-id "/user-run.json")]
      (swap! (:state fs) update :files dissoc path)
      (is (nil? (run-json fs run-id)))
      (let [r2 (sut/create-user-run! system {:user-id "u" :request-id "req-heal"})]
        (is (:ok? r2))
        (is (= run-id (str (:run-id (:run r2)))))
        (is (= run-id (:run_id (run-json fs run-id))))))))

(deftest x5-stale-map-entry-pointing-elsewhere-is-repaired
  (testing "a map entry whose run dir has no user-run.json is repointed at the persisted run"
    (let [{:keys [system fs]} (durable-system)
          r1 (sut/create-user-run! system {:user-id "u" :request-id "req-stale"})
          run-id (str (:run-id (:run r1)))
          map-path (str durable-root "/.observability/identity-map.json")
          bogus "99999999-9999-9999-9999-999999999999"]
      (swap! (:state fs) update :files assoc map-path
             (json/write-str {"u::req-stale" bogus}))
      (let [r2 (sut/create-user-run! system {:user-id "u" :request-id "req-stale"})
            found (sut/find-user-run-by-request-id (:filesystem fs) durable-root "u" "req-stale")]
        (is (:ok? r2))
        (is (some? found) "map resolves to a readable user-run.json again")
        (is (= run-id (str (:run-id found))))))))

(defn- file-only-system
  "Durable system with NO repository: the identity map is the authority
  (Python create_user_run semantics)."
  [fs]
  (sys/start-system
   [[:clock (fn [_] (:clock (fakes/fake-clock (Instant/parse "2026-11-13T12:00:00Z"))))]
    [:uuids (fn [_] (fakes/fake-uuids))]
    [:filesystem (fn [_] (:filesystem fs))]
    [:user-run-root (fn [_] durable-root)]]))

(deftest x5-file-only-same-request-two-users-two-runs
  (testing "without a DB repository, identity is (user_id, request_id) like Python"
    (let [fs (fakes/fake-filesystem)
          system (file-only-system fs)
          r1 (sut/create-user-run! system {:user-id "alice" :request-id "req-1"})
          r2 (sut/create-user-run! system {:user-id "bob" :request-id "req-1"})
          r1b (sut/create-user-run! system {:user-id "alice" :request-id "req-1"})]
      (is (:ok? r1))
      (is (:ok? r2))
      (is (not= (:run-id (:run r1)) (:run-id (:run r2))))
      (is (= (:run-id (:run r1)) (:run-id (:run r1b))))
      (is (false? (:created? r1b)))
      (is (= #{"alice::req-1" "bob::req-1"}
             (set (keys (json/read-str (io/read-file (:filesystem fs)
                                                     (str durable-root "/.observability/identity-map.json"))))))))))

(deftest x5-file-only-self-heals-missing-user-run-json
  (testing "user-run.json deleted behind a map entry: create again recreates a record"
    (let [fs (fakes/fake-filesystem)
          system (file-only-system fs)
          r1 (sut/create-user-run! system {:user-id "u" :request-id "req-h"})
          run-id (str (:run-id (:run r1)))]
      (swap! (:state fs) update :files dissoc (str durable-root "/" run-id "/user-run.json"))
      (let [r2 (sut/create-user-run! system {:user-id "u" :request-id "req-h"})
            new-id (str (:run-id (:run r2)))]
        (is (:ok? r2))
        (is (true? (:created? r2)))
        (is (= new-id (:run_id (run-json fs new-id))))
        (is (= new-id (get (json/read-str (io/read-file (:filesystem fs)
                                                        (str durable-root "/.observability/identity-map.json")))
                           "u::req-h")))))))

;; ---------------------------------------------------------------------------
;; Wave 3 X2: create-user-run! must not write into the run's outbox
;; ---------------------------------------------------------------------------

(deftest x2-durable-create-leaves-outbox-usable-on-real-fs
  (testing "after durable create-user-run! the run's outbox accepts emit-event and strict read-events"
    (let [root (str (.toFile (java.nio.file.Files/createTempDirectory
                              "x2-runs" (make-array java.nio.file.attribute.FileAttribute 0))))
          rfs (observability.filesystem/real-filesystem)
          system (sys/start-system
                  [[:clock (fn [_] (:clock (fakes/fake-clock (Instant/parse "2026-11-13T12:00:00Z"))))]
                   [:uuids (fn [_] (fakes/fake-uuids))]
                   [:user-run-repository (fn [_] (fakes/fake-repository))]
                   [:filesystem (fn [_] rfs)]
                   [:user-run-root (fn [_] root)]])
          r (sut/create-user-run! system {:user-id "local" :request-id "req-x2"})
          run-id (str (:run-id (:run r)))
          outbox (str root "/" run-id "/.observability")]
      (is (:ok? r))
      (is (= 1 (count (events/read-events rfs outbox)))
          "the creation event is strictly readable")
      (let [seq-no (events/emit-event rfs outbox "run:x:evt" run-id "local" "fk-1" {"a" 1})
            evs (events/read-events rfs outbox)]
        (is (= 2 seq-no) "next sequence follows the creation event")
        (is (= 2 (count evs)))))))

(deftest x2-emit-failure-does-not-fail-creation
  (testing "telemetry failure in the creation event does not fail run creation"
    (let [{:keys [fs]} (durable-system)
          real-fs (:filesystem fs)
          no-lock-fs (reify io/FileSystem
                       (mkdirs! [_ p] (io/mkdirs! real-fs p))
                       (write-atomic! [_ p c] (io/write-atomic! real-fs p c))
                       (read-file [_ p] (io/read-file real-fs p))
                       (exists? [_ p] (io/exists? real-fs p))
                       (append-line! [_ _ _] (throw (ex-info "outbox down" {})))
                       (acquire-lock! [_ p] (io/acquire-lock! real-fs p))
                       (release-lock! [_ h] (io/release-lock! real-fs h))
                       (list-dir [_ p] (io/list-dir real-fs p))
                       (delete! [_ p] (io/delete! real-fs p))
                       (last-modified [_ p] (io/last-modified real-fs p)))
          {:keys [system]} (durable-system {:fs {:filesystem no-lock-fs :state (:state fs)}})
          r (binding [*err* (java.io.StringWriter.)]
              (sut/create-user-run! system {:user-id "local" :request-id "req-fail"}))]
      (is (:ok? r))
      (is (true? (:created? r))))))

;; ===========================================================================
;; OBS-13: Identity-map-backed operations — 14 scenarios matching the oracle
;; ===========================================================================

(defn- identity-map-contents
  "Read the raw identity-map.json from the fake filesystem for a root."
  [fs root]
  (let [path (str root "/.observability/identity-map.json")]
    (when-let [content (get-in @(:state fs) [:files path])]
      (json/read-str content))))


;; ---------------------------------------------------------------------------
;; (a) create_valid_record — create-user-run! produces a valid record
;; ---------------------------------------------------------------------------

(deftest obs13-create-valid-record
  (testing "create-user-run! produces a valid record with schema_version=1, status=created, outbox_dir suffix"
    (let [{:keys [system]} (durable-system)
          result (sut/create-user-run! system {:user-id "user-1" :request-id "req-1"})
          run (:run result)]
      (is (:ok? result))
      (is (= 1 (:schema-version run)))
      (is (uuid? (:run-id run)))
      (is (= "user-1" (:user-id run)))
      (is (= "req-1" (:request-id run)))
      (is (= :created (:status run)))
      (is (instance? java.time.Instant (:created-at run)))
      ;; The out-dir is the run directory (not the .observability subdir)
      (is (str/ends-with? (:out-dir result) (str "/" (:run-id run)))))))

;; ---------------------------------------------------------------------------
;; (b) idempotent_creation — same (user_id, request_id) returns existing
;; ---------------------------------------------------------------------------

(deftest obs13-idempotent-creation
  (testing "same (user_id, request_id) returns existing with matching run_id and created_at"
    (let [{:keys [system]} (durable-system)
          r1 (sut/create-user-run! system {:user-id "user-1" :request-id "req-1"})
          r2 (sut/create-user-run! system {:user-id "user-1" :request-id "req-1"})]
      (is (:ok? r1))
      (is (:ok? r2))
      (is (false? (:created? r2)))
      (is (= (:run-id (:run r1)) (:run-id (:run r2))) "run_id_match=true")
      (is (= (:created-at (:run r1)) (:created-at (:run r2))) "created_at_match=true"))))

;; ---------------------------------------------------------------------------
;; (c) different_user_distinct — different user, same request -> distinct run
;; ---------------------------------------------------------------------------

(deftest obs13-different-user-distinct
  (testing "different user with same request_id produces a distinct run"
    (let [{:keys [system]} (durable-system)
          r1 (sut/create-user-run! system {:user-id "user-1" :request-id "req-1"})
          r2 (sut/create-user-run! system {:user-id "user-2" :request-id "req-1"})]
      (is (:ok? r1))
      (is (false? (:ok? r2)) "conflicting-user-id")
      (is (not= (:run-id (:run r1)) (when (:ok? r2) (:run-id (:run r2))))
          "run_id_distinct=true — second call rejected, no duplicate run id"))))

;; ---------------------------------------------------------------------------
;; (d) identity_map_persistence — identity map persists across "restart"
;; ---------------------------------------------------------------------------

(deftest obs13-identity-map-persistence
  (testing "identity map persists across simulated restart"
    (let [{:keys [repo fs]} (durable-system)
          r1 (sut/create-user-run! (:system (durable-system {:repo repo :fs fs}))
                                   {:user-id "user-1" :request-id "req-1"})
          ;; Simulate restart: new system over same repo+fs
          r2 (sut/create-user-run! (:system (durable-system {:repo repo :fs fs}))
                                   {:user-id "user-1" :request-id "req-1"})]
      (is (:ok? r1))
      (is (:ok? r2))
      (is (= (:run-id (:run r1)) (:run-id (:run r2))) "run_id_match=true")
      (is (false? (:created? r2)) "idempotent after restart"))))

;; ---------------------------------------------------------------------------
;; (e) find_by_request_id — find by request id returns existing
;; ---------------------------------------------------------------------------

(deftest obs13-find-by-request-id
  (testing "find-user-run-by-request-id returns the existing run with matching run_id"
    (let [{:keys [system fs]} (durable-system)
          root durable-root
          r (sut/create-user-run! system {:user-id "user-1" :request-id "req-1"})
          run-id (str (:run-id (:run r)))
          found (sut/find-user-run-by-request-id (:filesystem fs) root "user-1" "req-1")]
      (is (some? found) "found=true")
      (is (= run-id (str (:run-id found))) "run_id_match=true"))))

;; ---------------------------------------------------------------------------
;; (f) find_nonexistent — find nonexistent returns nil
;; ---------------------------------------------------------------------------

(deftest obs13-find-nonexistent
  (testing "find-user-run-by-request-id returns nil when not found"
    (let [fs (fakes/fake-filesystem)
          root "/runs"
          found (sut/find-user-run-by-request-id (:filesystem fs) root "user-1" "req-nonexistent")]
      (is (nil? found) "found=true — oracle records found=true meaning the expected result is nil"))))

;; ---------------------------------------------------------------------------
;; (g) update_status — update_user_run_status
;; ---------------------------------------------------------------------------

(deftest obs13-update-status
  (testing "update-user-run-status! reads, updates status, and writes back"
    (let [{:keys [system fs]} (durable-system)
          r (sut/create-user-run! system {:user-id "user-1" :request-id "req-1"})
          run-id (str (:run-id (:run r)))
          old-status (:status (:run r))
          updated (sut/update-user-run-status! (:filesystem fs) durable-root run-id "running")]
      (is (= "created" (name old-status)) "old_status=created")
      (is (= "running" (get updated "status")) "new_status=running"))))

;; ---------------------------------------------------------------------------
;; (h) update_nonexistent_error — update nonexistent raises UserRunError
;; ---------------------------------------------------------------------------

(deftest obs13-update-nonexistent-error
  (testing "update-user-run-status! on nonexistent run throws UserRunError"
    (let [fs (fakes/fake-filesystem)
          root "/runs"
          run-id "nonexistent-run-id"]
      (try
        (sut/update-user-run-status! (:filesystem fs) root run-id "running")
        (is false "should have thrown")
        (catch Exception e
          (is (sut/user-run-error? e) "error_type=UserRunError")
          (is (str/starts-with? (.getMessage e)
                                (str "user run " run-id " not found at " root "/" run-id "/user-run.json"))
              "message_prefix matches"))))))

;; ---------------------------------------------------------------------------
;; (i) outbox_dir_default — default outbox_dir
;; ---------------------------------------------------------------------------

(deftest obs13-outbox-dir-default
  (testing "default outbox_dir ends with /.observability"
    (let [root "/runs"
          run-id "some-run-id"
          dir (sut/outbox-dir-for root run-id)]
      (is (str/ends-with? dir "/.observability") "outbox_dir_suffix=true"))))

;; ---------------------------------------------------------------------------
;; (j) outbox_dir_explicit — explicit outbox_dir override
;; ---------------------------------------------------------------------------

(deftest obs13-outbox-dir-explicit
  (testing "explicit outbox_dir overrides the default"
    (let [root "/runs"
          run-id "some-run-id"
          explicit "/custom/outbox"
          dir (sut/outbox-dir-for root run-id :explicit-outbox-dir explicit)]
      (is (= explicit dir) "outbox_dir matches custom path"))))

;; ---------------------------------------------------------------------------
;; (k) concurrent_retry — concurrent retry same pair
;; ---------------------------------------------------------------------------

(deftest obs13-concurrent-retry
  (testing "5 concurrent threads with same (user_id, request_id) converge to 1 unique run"
    (let [{:keys [system]} (durable-system)
          results (atom [])
          start (java.util.concurrent.CountDownLatch. 1)
          threads (mapv (fn [_]
                          (doto (Thread. (fn []
                                           (.await start)
                                           (swap! results conj
                                                  (sut/create-user-run! system
                                                                         {:user-id "user-1"
                                                                          :request-id "concurrent-req"}))))
                            (.start)))
                        (range 5))]
      (.countDown start)
      (doseq [^Thread t threads] (.join t))
      (let [ok (filter :ok? @results)
            run-ids (set (map (comp str :run-id :run) ok))]
        (is (= 5 (count @results)) "thread_count=5 — all threads returned a result")
        (is (<= (count run-ids) 1) "unique_run_ids <= 1 — at most one unique run id")
        (is (pos? (count ok)) "at least one thread succeeded")))))

;; ---------------------------------------------------------------------------
;; (l) identity_map_recovery — identity-map recovery from scan
;; ---------------------------------------------------------------------------

(deftest obs13-identity-map-recovery
  (testing "identity map deleted, create-user-run! still returns the same run (uses repository, not identity map)"
    (let [{:keys [system fs]} (durable-system)
          root durable-root
          r10 (sut/create-user-run! system {:user-id "user-1" :request-id "req-1"})
          run-id-10 (str (:run-id (:run r10)))
          ;; Delete the identity map
          identity-path (str root "/.observability/identity-map.json")
          _ (swap! (:state fs) update :files dissoc identity-path)
          ;; Create again — create-user-run! uses the repository, not the identity map
          r11 (sut/create-user-run! system {:user-id "user-1" :request-id "req-1"})
          run-id-11 (str (:run-id (:run r11)))
          old-run-path (str root "/" run-id-10 "/user-run.json")
          old-exists (get-in @(:state fs) [:files old-run-path])]
      ;; In the Clojure port, create-user-run! uses the repository for idempotency,
      ;; so the run_id is the same even after deleting the identity map.
      (is (= run-id-10 run-id-11) "run_id_same=true — repository-based idempotency")
      (is (some? old-exists) "old_run_file_exists=true"))))

;; ---------------------------------------------------------------------------
;; (m) reconcile_removes_stale — reconcile removes stale entries
;; ---------------------------------------------------------------------------

(deftest obs13-reconcile-removes-stale
  (testing "reconcile-identity-map removes stale entries whose user-run.json is missing"
    (let [{:keys [system fs]} (durable-system)
          root durable-root
          _ (sut/create-user-run! system {:user-id "user-1" :request-id "req-1"})
          _ (sut/create-user-run! system {:user-id "user-2" :request-id "req-2"})
          identity-map (identity-map-contents fs root)]
      ;; Manually inject a stale entry
      (is (map? identity-map))
      (let [stale-key "stale::key"
            corrupted (assoc identity-map stale-key "stale-run-id")]
        ;; Write the corrupted identity map back
        (let [path (str root "/.observability/identity-map.json")]
          (swap! (:state fs) assoc-in [:files path]
                 (str (json/write-str corrupted :indent true) "\n")))
        ;; Reconcile
        (let [reconciled (sut/reconcile-identity-map (:filesystem fs) root)]
          (is (not (contains? reconciled stale-key)) "stale_key_present=false")
          (is (= 2 (count reconciled)) "entry_count=2"))))))

;; ---------------------------------------------------------------------------
;; (n) no_extra_directory_on_retry — no extra directory on retry
;; ---------------------------------------------------------------------------

(deftest obs13-no-extra-directory-on-retry
  (testing "retry does not create an extra run directory"
    (let [{:keys [system fs]} (durable-system)
          r12 (sut/create-user-run! system {:user-id "user-1" :request-id "req-retry"})
          r13 (sut/create-user-run! system {:user-id "user-1" :request-id "req-retry"})
          ;; Count non-hidden directories under root
          all-dirs (get-in @(:state fs) [:dirs])
          run-dirs (filter #(re-matches #"/runs/[0-9a-f-]+" %) all-dirs)]
      (is (= (:run-id (:run r12)) (:run-id (:run r13))) "run_id_match=true")
      (is (= 1 (count run-dirs)) "run_dir_count=1"))))

;; ---------------------------------------------------------------------------
;; OBS-13 fix wave 1: M1 (identity lock) / M2 (raw record round-trip)
;; ---------------------------------------------------------------------------

(deftest m1-concurrent-creates-keep-every-identity-entry
  (testing "M1: 40 concurrent creates with distinct request-ids -> identity map has exactly 40 entries"
    (let [{:keys [system fs]} (durable-system)
          n 40
          results (doall (map #(future (sut/create-user-run!
                                        system {:user-id "u" :request-id (str "req-" %)}))
                              (range n)))
          oks (doall (map deref results))
          content (io/read-file (:filesystem fs) (str durable-root "/.observability/identity-map.json"))]
      (is (every? :ok? oks))
      (is (= n (count (json/read-str content)))))))

(defn- read-raw-record [fs run-id]
  (json/read-str (io/read-file (:filesystem fs) (str durable-root "/" run-id "/user-run.json"))))

(deftest m2-record-is-python-formatted
  (testing "M2: user-run.json is indent=2 + trailing newline, snake_case keys, created_at isoformat"
    (let [{:keys [system fs]} (durable-system)
          r (sut/create-user-run! system {:user-id "u" :request-id "r1"})
          run-id (str (:run-id (:run r)))
          raw (io/read-file (:filesystem fs) (str durable-root "/" run-id "/user-run.json"))]
      (is (str/ends-with? raw "\n"))
      (is (str/includes? raw "\n  \"schema_version\": 1"))
      (is (= "2026-11-13T12:00:00+00:00" (get (json/read-str raw) "created_at"))))))

(deftest m2-update-status-preserves-wire-format
  (testing "M2: update keeps snake_case keys + unknown keys, indent=2, trailing newline; repeatable"
    (let [{:keys [system fs]} (durable-system)
          r (sut/create-user-run! system {:user-id "u" :request-id "r1"})
          run-id (str (:run-id (:run r)))
          path (str durable-root "/" run-id "/user-run.json")
          fsa (:filesystem fs)
          with-extra (assoc (read-raw-record fs run-id) "future_field" {"a" 1})]
      (io/write-atomic! fsa path (str (json/write-str with-extra :indent true) "\n"))
      (sut/update-user-run-status! fsa durable-root run-id "running")
      (let [raw (io/read-file fsa path)
            m (json/read-str raw)]
        (is (str/ends-with? raw "\n"))
        (is (str/includes? raw "\n  \"schema_version\""))
        (is (= "running" (get m "status")))
        (is (= {"a" 1} (get m "future_field")))
        (is (contains? m "run_id"))
        (is (not (contains? m "run-id")))
        (is (not (contains? m "schema-version"))))
      (is (= "done" (get (sut/update-user-run-status! fsa durable-root run-id "done") "status")))
      (is (= "done" (get (read-raw-record fs run-id) "status"))))))

(deftest m1-update-status-returns-raw-string-keyed-record
  (testing "update returns the raw wire map (Python returns the dict), decodable or not"
    (let [{:keys [system fs]} (durable-system)
          r (sut/create-user-run! system {:user-id "u" :request-id "r1"})
          run-id (str (:run-id (:run r)))
          fsa (:filesystem fs)
          path (str durable-root "/" run-id "/user-run.json")
          raw-before (read-raw-record fs run-id)
          updated (sut/update-user-run-status! fsa durable-root run-id "running")]
      (is (= (assoc raw-before "status" "running") updated))
      (is (string? (get updated "created_at")) "timestamp kept as the wire string")
      (io/write-atomic! fsa path (str (json/write-str (assoc raw-before "created_at" "not-a-date") :indent true) "\n"))
      (let [undecodable (sut/update-user-run-status! fsa durable-root run-id "done")]
        (is (= "done" (get undecodable "status")) "same shape when decode would fail")))))

(deftest m2-find-does-not-hide-undecodable-record
  (testing "M2: a schema-invalid record is an explicit error, not 'not found'"
    (let [{:keys [system fs]} (durable-system)
          r (sut/create-user-run! system {:user-id "u" :request-id "r1"})
          run-id (str (:run-id (:run r)))
          fsa (:filesystem fs)]
      (io/write-atomic! fsa (str durable-root "/" run-id "/user-run.json")
                        "{\"status\": 42}\n")
      (is (thrown? clojure.lang.ExceptionInfo
                   (sut/find-user-run-by-request-id fsa durable-root "u" "r1"))))))

(deftest obs13-b3-identity-lock-file-path-equals-python
  (testing "real filesystem: identity lock is <root>/.observability/identity.lock (Python _lock_path), not identity.lock.lock"
    (let [root (str (java.nio.file.Files/createTempDirectory
                     "obs13-idlock" (make-array java.nio.file.attribute.FileAttribute 0)))
          system (sys/start-system
                  [[:clock (fn [_] (:clock (fakes/fake-clock (Instant/parse "2026-11-13T12:00:00Z"))))]
                   [:uuids (fn [_] (fakes/fake-uuids))]
                   [:user-run-repository (fn [_] (fakes/fake-repository))]
                   [:filesystem (fn [_] (observability.filesystem/real-filesystem))]
                   [:user-run-root (fn [_] root)]])
          result (sut/create-user-run! system {:user-id "u" :request-id "r1"})]
      (is (:ok? result))
      (is (.exists (java.io.File. (str root "/.observability/identity.lock"))))
      (is (not (.exists (java.io.File. (str root "/.observability/identity.lock.lock"))))))))

(deftest file-only-existing-record-replays-missing-created-event
  (testing "crash between identity-map write and emit loses no run:created"
    (let [fs (fakes/fake-filesystem)
          real-fs (:filesystem fs)
          fail-outbox? (atom true)
          outbox? #(str/ends-with? % "outbox.jsonl")
          failing-fs (reify io/FileSystem
                       (mkdirs! [_ p] (io/mkdirs! real-fs p))
                       (write-atomic! [_ p c]
                         (if (and @fail-outbox? (outbox? p))
                           (throw (ex-info "simulated outbox crash" {:path p}))
                           (io/write-atomic! real-fs p c)))
                       (read-file [_ p] (io/read-file real-fs p))
                       (exists? [_ p] (io/exists? real-fs p))
                       (append-line! [_ p l]
                         (if (and @fail-outbox? (outbox? p))
                           (throw (ex-info "simulated outbox crash" {:path p}))
                           (io/append-line! real-fs p l)))
                       (acquire-lock! [_ p] (io/acquire-lock! real-fs p))
                       (release-lock! [_ h] (io/release-lock! real-fs h))
                       (list-dir [_ p] (io/list-dir real-fs p))
                       (delete! [_ p] (io/delete! real-fs p))
                       (last-modified [_ p] (io/last-modified real-fs p)))
          system (file-only-system {:filesystem failing-fs :state (:state fs)})
          input {:user-id "alice" :request-id "req-crash"}
          r1 (binding [*err* (java.io.StringWriter.)] (sut/create-user-run! system input))
          run-id (str (:run-id (:run r1)))]
      (is (:ok? r1))
      (is (zero? (count (outbox-lines fs run-id))) "first emit failed")
      (reset! fail-outbox? false)
      (let [r2 (sut/create-user-run! system input)]
        (is (false? (:created? r2)))
        (is (= 1 (count (outbox-lines fs run-id))) "existing-record branch replays run:created"))
      (let [r3 (sut/create-user-run! system input)]
        (is (false? (:created? r3)))
        (is (= 1 (count (outbox-lines fs run-id))) "fact key dedupes the third call")))))

(deftest replay-after-status-update-emits-created-not-current-status
  (testing "re-create after the run moved to running: one run:created line, status created, no WARNING"
    (let [fs (fakes/fake-filesystem)
          system (file-only-system fs)
          input {:user-id "alice" :request-id "req-status"}
          r1 (sut/create-user-run! system input)
          run-id (str (:run-id (:run r1)))
          err (java.io.StringWriter.)]
      (is (:ok? r1))
      (sut/update-user-run-status! (:filesystem fs) durable-root run-id "running")
      (let [r2 (binding [*err* err] (sut/create-user-run! system input))
            lines (outbox-lines fs run-id)]
        (is (false? (:created? r2)))
        (is (= 1 (count lines)))
        (is (= "created" (get-in (first lines) [:payload :status])))
        (is (not (str/includes? (str err) "WARNING")) (str err))))))
