(ns observability.operations-integration-test
  "OBS-07: Integration tests for the operation registry against real Postgres
  (localhost:15432 via OBS_JDBC_URL).  Requires `mise run infra-up`.
  Run with: clojure -M:dev:integration -m cognitect.test-runner -d test-integration"
  (:require [clojure.test :refer [deftest is testing use-fixtures]]
            [next.jdbc :as jdbc]
            [observability.db :as db]
            [observability.io :as io]
            [observability.operations :as ops]
            [observability.queries :as queries])
  (:import [java.time Instant]
           [com.zaxxer.hikari HikariDataSource]))

;; ---------------------------------------------------------------------------
;; Postgres connection
;; ---------------------------------------------------------------------------

(def jdbc-url
  (or (System/getenv "OBS_JDBC_URL")
      "jdbc:postgresql://localhost:15432/dag_impl_cost_obs"))

(def jdbc-user
  (or (System/getenv "OBS_JDBC_USER")
      "dag_impl_cost_obs"))

(def jdbc-password
  (or (System/getenv "OBS_JDBC_PASSWORD")
      "dag_impl_cost_obs_dev"))

(defn postgres-unreachable-fixture
  "Fail immediately with a clear message if Postgres is not reachable."
  [f]
  (let [ds (db/make-pool jdbc-url jdbc-user jdbc-password)]
    (try
      (with-open [conn (.getConnection ^HikariDataSource ds)]
        (when-not (.isValid conn 5)
          (throw (RuntimeException. "connection not valid"))))
      (db/run-migrations! ds)
      (.close ^HikariDataSource ds)
      (f)
      (catch Exception e
        (try (.close ^HikariDataSource ds) (catch Exception _))
        (throw (ex-info "Postgres not reachable at localhost:15432; run mise run infra-up"
                        {:jdbc-url jdbc-url
                         :cause (.getMessage e)}))))))

(use-fixtures :once postgres-unreachable-fixture)

;; ---------------------------------------------------------------------------
;; System under test: real datasource + canonical repository
;; ---------------------------------------------------------------------------

(def ^:dynamic *system* nil)
(def ^:dynamic *ds* nil)

(defn- cleanup!
  "Delete test rows created by this suite."
  []
  (jdbc/execute-one! *ds* ["DELETE FROM attempt_facts WHERE run_id LIKE 'obs07-run-%'"])
  (jdbc/execute-one! *ds* ["DELETE FROM observability_events WHERE run_id LIKE 'obs07-run-%'"])
  (jdbc/execute-one! *ds* ["DELETE FROM user_runs WHERE request_id LIKE 'obs07-%'"])
  (jdbc/execute-one! *ds* ["DELETE FROM run_rollups WHERE run_id LIKE 'obs07-run-%'"])
  (jdbc/execute-one! *ds* ["DELETE FROM node_rollups WHERE run_id LIKE 'obs07-run-%'"])
  (jdbc/execute-one! *ds* ["DELETE FROM user_rollups WHERE user_id LIKE 'obs07-user-%'"]))

(defn system-fixture [f]
  (let [ds (db/make-pool jdbc-url jdbc-user jdbc-password)]
    (try
      (binding [*ds* ds
                *system* {:clock (reify observability.io/Clock
                                   (now [_] (java.time.Instant/now)))
                          :uuids (reify observability.io/UuidGenerator
                                   (next-uuid [_] (java.util.UUID/randomUUID)))
                          :datasource ds
                          :user-run-repository (queries/jdbc-user-run-repository ds)
                          :config {:outbox/path "/tmp/obs-07-test-outbox"}}]
        (try (f) (finally (cleanup!))))
      (finally
        (.close ^HikariDataSource ds)))))

(use-fixtures :each system-fixture)

(defn- insert-rollup-row!
  "Insert a run_rollups row directly (rollups are written by the consumer)."
  [run-id gross]
  (jdbc/execute-one! *ds*
    ["INSERT INTO run_rollups
      (run_id, gross_spend_usd, accepted_spend_usd, estimated_spend_usd,
       actual_spend_usd, execution_seconds, wall_seconds)
      VALUES (?, ?, 0, 0, 0, 0, 0)
      ON CONFLICT (run_id) DO UPDATE SET gross_spend_usd = EXCLUDED.gross_spend_usd"
     run-id gross]))

(defn- insert-node-rollup-row!
  [run-id node-id gross]
  (jdbc/execute-one! *ds*
    ["INSERT INTO node_rollups
      (run_id, node_id, gross_spend_usd, accepted_spend_usd, estimated_spend_usd,
       actual_spend_usd, execution_seconds, wall_seconds)
      VALUES (?, ?, ?, 0, 0, 0, 0, 0)
      ON CONFLICT (run_id, node_id) DO UPDATE SET gross_spend_usd = EXCLUDED.gross_spend_usd"
     run-id node-id gross]))

(defn- insert-user-rollup-row!
  [user-id period-start gross]
  (jdbc/execute-one! *ds*
    ["INSERT INTO user_rollups
      (user_id, period_start, period_end, gross_spend_usd, accepted_spend_usd,
       estimated_spend_usd, actual_spend_usd, execution_seconds, wall_seconds)
      VALUES (?, ?::timestamptz, ?::timestamptz + interval '1 hour', ?, 0, 0, 0, 0, 0)
      ON CONFLICT (user_id, period_start) DO UPDATE SET gross_spend_usd = EXCLUDED.gross_spend_usd"
     user-id (str period-start) (str period-start) gross]))

(defn- insert-attempt-row!
  "Insert an attempt_facts row (requires a parent observability_events row)."
  [event-id run-id n]
  (jdbc/execute-one! *ds*
    ["INSERT INTO observability_events
      (event_id, kafka_topic, kafka_partition, kafka_offset, fact_key,
       event_type, run_id, user_id, occurred_at, sequence_number, schema_version)
      VALUES (?, 'attempts', 0, ?, ?, 'attempt/started', ?, 'obs07-user', NOW(), ?, 1)
      ON CONFLICT (event_id) DO NOTHING"
     event-id n (str "fact-" n) run-id n])
  (jdbc/execute-one! *ds*
    ["INSERT INTO attempt_facts
      (event_id, run_id, attempt_type, revision, node_id, status, occurred_at)
      VALUES (?, ?, 'attempt/started', 'r1', ?, 'started', NOW())
      ON CONFLICT (event_id) DO NOTHING"
     event-id run-id (str "node-" n)]))

;; ---------------------------------------------------------------------------
;; Tests
;; ---------------------------------------------------------------------------

(deftest create-and-get-user-run-round-trip
  (testing "create_user_run persists and get_user_run retrieves the same run"
    (let [req-id (str "obs07-" (System/nanoTime))
          c (ops/call *system* "create_user_run" {:user-id "obs07-user" :request-id req-id})]
      (is (:ok? c))
      (is (:created? (:result c)))
      (let [run-id (:run-id (:run (:result c)))
            g (ops/call *system* "get_user_run" {:run-id run-id})]
        (is (:ok? g))
        (is (= "obs07-user" (:user-id (:result g))))
        (is (= req-id (:request-id (:result g))))
        (is (= :created (:status (:result g))))
        (let [created (:run (:result c))
              found (select-keys (:result g) (keys created))
              canonical-time (fn [t]
                               (.truncatedTo
                                (if (instance? java.sql.Timestamp t) (.toInstant t) t)
                                java.time.temporal.ChronoUnit/MICROS))]
          (is (= (update created :created-at canonical-time)
                 (update found :created-at canonical-time))
              "all canonical fields survive the Postgres round trip"))))))

(deftest idempotent-duplicate-request-id-across-restart
  (testing "duplicate request-id returns the existing run, not an error"
    (let [req-id (str "obs07-" (System/nanoTime))
          c1 (ops/call *system* "create_user_run" {:user-id "obs07-user" :request-id req-id})
          ;; simulate a restart: a fresh system over the same datasource
          sys2 (assoc *system* :user-run-repository
                      (queries/jdbc-user-run-repository *ds*))
          c2 (ops/call sys2 "create_user_run" {:user-id "obs07-user" :request-id req-id})]
      (is (:ok? c1))
      (is (:ok? c2))
      (is (false? (:created? (:result c2))))
      (is (= (:run-id (:run (:result c1)))
             (:run-id (:run (:result c2))))))))

(deftest concurrent-idempotent-creation-returns-the-persisted-winner
  (let [repository (:user-run-repository *system*)
        barrier (java.util.concurrent.CountDownLatch. 2)
        request-id (str "obs07-race-" (System/nanoTime))
        gated (reify io/UserRunRepository
                (insert-run! [_ run] (io/insert-run! repository run))
                (find-run [_ id] (io/find-run repository id))
                (settle-run-event! [_ event] (io/settle-run-event! repository event))
                (find-run-by-request-id [_ id]
                  (let [found (io/find-run-by-request-id repository id)]
                    (when (nil? found)
                      (.countDown barrier)
                      (when-not (.await barrier 5 java.util.concurrent.TimeUnit/SECONDS)
                        (throw (ex-info "creation race barrier timed out" {}))))
                    found)))
        system (assoc *system* :user-run-repository gated)
        create #(ops/call system "create_user_run" {:user-id "obs07-user" :request-id request-id})
        pending [(future (create)) (future (create))]]
    (try
      (let [results (mapv #(deref % 10000 ::timeout) pending)]
        (is (every? :ok? results))
        (is (= [false true] (sort (map #(get-in % [:result :created?]) results))))
        (is (apply = (map #(get-in % [:result :run]) results)))
        (is (= (get-in (first results) [:result :run])
               (io/find-run-by-request-id repository request-id))))
      (finally (doseq [task pending] (future-cancel task))))))

(deftest unrelated-identity-collisions-do-not-create-ghost-runs
  (let [id (java.util.UUID/randomUUID)
        system (assoc *system* :uuids (reify io/UuidGenerator (next-uuid [_] id)))
        first-request (str "obs07-collision-a-" (System/nanoTime))
        second-request (str "obs07-collision-b-" (System/nanoTime))]
    (is (:ok? (ops/call system "create_user_run" {:user-id "obs07-user" :request-id first-request})))
    (let [result (ops/call system "create_user_run" {:user-id "obs07-user" :request-id second-request})]
      (is (false? (:ok? result)))
      (is (= :internal (get-in result [:error :code])))
      (is (nil? (io/find-run-by-request-id (:user-run-repository system) second-request))))))

(deftest jsonb-attempt-attributes-are-domain-data-not-driver-objects
  (let [event-id (java.util.UUID/randomUUID)
        run-id (str "obs07-run-jsonb-" (System/nanoTime))]
    (insert-attempt-row! event-id run-id (System/nanoTime))
    (jdbc/execute-one! *ds* ["UPDATE attempt_facts SET attributes = ?::jsonb WHERE event_id = ?"
                           "{\"nested\":{\"accepted\":true},\"labels\":[\"a\",\"b\"]}" event-id])
    (let [result (ops/call *system* "list_attempts" {:run-id run-id})]
      (is (:ok? result))
      (is (= {"nested" {"accepted" true} "labels" ["a" "b"]}
             (get-in result [:result :items 0 :attributes]))))))

(deftest get-run-rollup-after-insert
  (testing "get_run_rollup returns the inserted rollup row"
    (let [run-id (str "obs07-run-" (System/nanoTime))]
      (insert-rollup-row! run-id 42.5)
      (let [r (ops/call *system* "get_run_rollup" {:run-id run-id})]
        (is (:ok? r))
        (is (= 42.5 (:gross-spend-usd (:result r))))))))

(deftest list-node-rollups-with-pagination
  (testing "multiple node rollups paginate in node_id order"
    (let [run-id (str "obs07-run-" (System/nanoTime))]
      (doseq [i ["n1" "n2" "n3"]]
        (insert-node-rollup-row! run-id i (double (.length i))))
      (let [p1 (ops/call *system* "list_node_rollups" {:run-id run-id :limit 2})]
        (is (:ok? p1))
        (is (= ["n1" "n2"] (mapv :node-id (:items (:result p1)))))
        (is (contains? (:result p1) :next-cursor))
        (let [p2 (ops/call *system* "list_node_rollups"
                           {:run-id run-id :limit 2
                            :cursor (:next-cursor (:result p1))})]
          (is (:ok? p2))
          (is (= ["n3"] (mapv :node-id (:items (:result p2)))))
          (is (not (contains? (:result p2) :next-cursor))))))))

(deftest get-user-rollup-by-period-start
  (testing "get_user_rollup finds the row by user-id and period-start"
    (let [user-id (str "obs07-user-" (System/nanoTime))
          ps (Instant/parse "2026-11-12T10:00:00Z")]
      (insert-user-rollup-row! user-id ps 7.0)
      (let [r (ops/call *system* "get_user_rollup" {:user-id user-id :period-start ps})]
        (is (:ok? r))
        (is (= 7.0 (:gross-spend-usd (:result r))))))))

(deftest list-attempts-with-pagination
  (testing "attempt facts paginate in numeric id order"
    (let [run-id (str "obs07-run-" (System/nanoTime))
          base-offset (unchecked-multiply 1000 (System/nanoTime))]
      (dotimes [i 3]
        (insert-attempt-row! (java.util.UUID/randomUUID) run-id (+ base-offset i)))
      (let [p1 (ops/call *system* "list_attempts" {:run-id run-id :limit 2})]
        (is (:ok? p1))
        (is (= 2 (count (:items (:result p1)))))
        (is (contains? (:result p1) :next-cursor))
        (let [p2 (ops/call *system* "list_attempts"
                           {:run-id run-id :limit 2
                            :cursor (:next-cursor (:result p1))})]
          (is (:ok? p2))
          (is (= 1 (count (:items (:result p2)))))
          (is (not (contains? (:result p2) :next-cursor))))))))

(deftest get-observability-health-returns-expected-shape
  (testing "health op returns the aggregated map with expected keys"
    (let [r (ops/call *system* "get_observability_health" {})]
      (is (:ok? r))
      (let [result (:result r)]
        (is (contains? result :publisher))
        (is (contains? result :streams))
        (is (contains? result :fact-consumer))
        (is (contains? result :rollup-consumer))
        (is (contains? result :database))
        (is (= :ok (:status (:database result))))))))
