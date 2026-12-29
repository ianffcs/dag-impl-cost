(ns observability.db-migration-test
  "OBS-06: Integration tests for ragtime migrations against real Postgres.

  These tests require `mise run infra-up` (postgres 17 at localhost:15432).
  Run with: clojure -M:dev:integration -m cognitect.test-runner"
  (:require [clojure.test :refer [deftest is testing use-fixtures]]
            [observability.db :as sut])
  (:import [com.zaxxer.hikari HikariDataSource]))

;; ---------------------------------------------------------------------------
;; Constants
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

;; ---------------------------------------------------------------------------
;; Postgres-unreachable precheck (use-fixtures :once)
;; ---------------------------------------------------------------------------

(defn postgres-unreachable-fixture
  "Fail immediately with a clear message if Postgres is not reachable.
  Runs once before all tests."
  [f]
  (let [ds (sut/make-pool jdbc-url jdbc-user jdbc-password)]
    (try
      (with-open [conn (.getConnection ^HikariDataSource ds)]
        (when-not (.isValid conn 5)
          (throw (RuntimeException. "connection not valid"))))
      (.close ^HikariDataSource ds)
      (f)
      (catch Exception e
        (.close ^HikariDataSource ds)
        (throw (ex-info "Postgres not reachable at localhost:15432; run mise run infra-up"
                        {:jdbc-url jdbc-url
                         :cause (.getMessage e)}))))))

(use-fixtures :once postgres-unreachable-fixture)

;; ---------------------------------------------------------------------------
;; Helpers
;; ---------------------------------------------------------------------------

(defn- table-exists?
  "Check if a table exists in the public schema."
  [^HikariDataSource ds table-name]
  (with-open [conn (.getConnection ds)
              stmt (.createStatement conn)
              rs (.executeQuery stmt
                                (str "SELECT EXISTS ("
                                     "SELECT FROM information_schema.tables "
                                     "WHERE table_schema = 'public' "
                                     "AND table_name = '" table-name "')"))]
    (when (.next rs)
      (.getBoolean rs 1))))

(defn- drop-all-tables!
  "Drop all observability tables in reverse dependency order."
  [^HikariDataSource ds]
  (with-open [conn (.getConnection ds)
              stmt (.createStatement conn)]
    (doseq [table ["attempt_facts" "observability_events" "user_runs"
                   "node_rollups" "run_rollups" "user_rollups"
                   "consumer_offsets" "ragtime_migrations"]]
      (try
        (.execute stmt (str "DROP TABLE IF EXISTS " table " CASCADE"))
        (catch Exception _)))))

;; ---------------------------------------------------------------------------
;; Tests
;; ---------------------------------------------------------------------------

(deftest migrations-run-idempotently
  (testing "running migrations twice is idempotent — all 7 tables exist"
    (let [ds (sut/make-pool jdbc-url jdbc-user jdbc-password)]
      (try
        ;; Clean slate
        (drop-all-tables! ds)
        ;; First run
        (sut/run-migrations! ds)
        (is (table-exists? ds "user_runs"))
        (is (table-exists? ds "observability_events"))
        (is (table-exists? ds "attempt_facts"))
        (is (table-exists? ds "node_rollups"))
        (is (table-exists? ds "run_rollups"))
        (is (table-exists? ds "user_rollups"))
        (is (table-exists? ds "consumer_offsets"))
        ;; Second run — idempotent
        (sut/run-migrations! ds)
        (is (table-exists? ds "user_runs"))
        (is (table-exists? ds "observability_events"))
        (is (table-exists? ds "attempt_facts"))
        (is (table-exists? ds "node_rollups"))
        (is (table-exists? ds "run_rollups"))
        (is (table-exists? ds "user_rollups"))
        (is (table-exists? ds "consumer_offsets"))
        (finally
          (.close ^HikariDataSource ds))))))

(deftest migrations-create-expected-columns
  (testing "migrations create tables with expected columns"
    (let [ds (sut/make-pool jdbc-url jdbc-user jdbc-password)]
      (try
        (drop-all-tables! ds)
        (sut/run-migrations! ds)
        ;; Check user_runs columns
        (with-open [conn (.getConnection ds)
                    stmt (.createStatement conn)
                    rs (.executeQuery stmt
                                      (str "SELECT column_name, data_type "
                                           "FROM information_schema.columns "
                                           "WHERE table_schema = 'public' "
                                           "AND table_name = 'user_runs' "
                                           "ORDER BY ordinal_position"))]
          (let [cols (into {} (fnil identity {})
                           (take 100 (repeatedly
                                      (fn []
                                        (when (.next rs)
                                          [(.getString rs "column_name")
                                           (.getString rs "data_type")])))))]
            (is (contains? cols "id"))
            (is (contains? cols "event_id"))
            (is (contains? cols "run_id"))
            (is (contains? cols "user_id"))
            (is (contains? cols "request_id"))
            (is (contains? cols "status"))
            (is (contains? cols "occurred_at"))
            (is (contains? cols "schema_version"))))
        (finally
          (.close ^HikariDataSource ds))))))

(deftest pool-closes-cleanly
  (testing "pool closes without error after migrations"
    (let [ds (sut/make-pool jdbc-url jdbc-user jdbc-password)]
      (sut/run-migrations! ds)
      (.close ^HikariDataSource ds)
      (is true "pool closed without throwing"))))
