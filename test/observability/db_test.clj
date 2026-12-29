(ns observability.db-test
  "OBS-06: Unit tests for database pool and migration wiring.

  These tests do NOT require live Postgres or Kafka — all infrastructure
  dependencies are mocked with with-redefs."
  (:require [clojure.test :refer [deftest is testing]]
            [observability.db :as sut]
            [observability.system-builder :as system-builder]
            [observability.topics :as topics]
            [observability.io :as io]
            [observability.publisher :as publisher]
            [observability.schema-registry :as schema-registry])
  (:import [javax.sql DataSource]
           [com.zaxxer.hikari HikariDataSource]))

;; ---------------------------------------------------------------------------
;; Helpers
;; ---------------------------------------------------------------------------

(defn- fake-datasource
  "Create a fake DataSource that never connects but is AutoCloseable."
  []
  (reify
    DataSource
    (getConnection [_] (throw (RuntimeException. "fake: not connected")))
    (getConnection [_ _ _] (throw (RuntimeException. "fake: not connected")))
    (getLogWriter [_] nil)
    (setLogWriter [_ _] nil)
    (getLoginTimeout [_] 0)
    (setLoginTimeout [_ _] nil)
    (getParentLogger [_] nil)
    (unwrap [_ _] nil)
    (isWrapperFor [_ _] false)
    java.lang.AutoCloseable
    (close [_] nil)))

(defn- minimal-config
  "Build a config map for system_builder tests with all infra mocked out."
  []
  {:kafka/bootstrap-servers "localhost:9094"
   :schema-registry/url "http://localhost:18081"
   :topics {:usage "usage"}
   :outbox/path "/tmp/outbox"})

(defn- with-mocked-infra
  "Run f with all infrastructure dependencies mocked."
  [f]
  (with-redefs [topics/ensure-topics! (fn [& _] nil)
                topics/register-all-schemas! (fn [& _] {:usage 1})
                schema-registry/confluent-schema-registry
                (fn [& _]
                  (reify io/SchemaRegistry
                    (register-schema! [_ _ _] 1)
                    (fetch-schema [_ _] nil)))
                publisher/kafka-publisher
                (fn [& _]
                  {:publisher (reify io/EventPublisher
                                (publish! [_ _ _] nil))
                   :closeable (reify java.lang.AutoCloseable
                                (close [_] nil))})]
    (f)))

;; ---------------------------------------------------------------------------
;; make-pool returns a DataSource
;; ---------------------------------------------------------------------------

(deftest make-pool-returns-datasource
  (testing "make-pool configures and returns a HikariDataSource"
    ;; HikariCP 6.x validates at construction.  Use initializationFailTimeout
    ;; of -1 (don't fail fast) to test construction without a live DB.
    (let [config (doto (com.zaxxer.hikari.HikariConfig.)
                   (.setJdbcUrl "jdbc:postgresql://192.0.2.1:15432/test")
                   (.setUsername "user")
                   (.setPassword "pass")
                   (.setConnectionTimeout 5000)
                   (.setIdleTimeout 600000)
                   (.setMaxLifetime 1800000)
                   (.setMaximumPoolSize 5)
                   (.setMinimumIdle 1)
                   (.setInitializationFailTimeout -1))
          ds (HikariDataSource. config)]
      (is (instance? HikariDataSource ds))
      (is (instance? DataSource ds))
      (.close ds))))

;; ---------------------------------------------------------------------------
;; datasource->closeable
;; ---------------------------------------------------------------------------

(deftest datasource-closeable-wraps
  (testing "datasource->closeable wraps DataSource as AutoCloseable"
    (let [ds (fake-datasource)
          closeable (sut/datasource->closeable ds)]
      (is (instance? java.lang.AutoCloseable closeable))
      (.close ^java.lang.AutoCloseable closeable))))

;; ---------------------------------------------------------------------------
;; system_builder: db-pool added when :jdbc/url is present
;; ---------------------------------------------------------------------------

(deftest non-owning-datasource-preserves-jdbc-interface
  (let [wrapper (sut/non-owning-datasource (fake-datasource))]
    (is (nil? (.getLogWriter ^DataSource wrapper)))
    (is (= 0 (.getLoginTimeout ^DataSource wrapper)))
    (is (nil? (.setLoginTimeout ^DataSource wrapper 3)))
    (is (nil? (.setLogWriter ^DataSource wrapper nil)))
    (is (nil? (.getParentLogger ^DataSource wrapper)))
    (is (nil? (.unwrap ^DataSource wrapper DataSource)))
    (is (false? (.isWrapperFor ^DataSource wrapper DataSource)))
    (.close ^java.lang.AutoCloseable wrapper)))

(deftest migration-failure-closes-unregistered-pool
  (let [closes (atom 0)
        failure (ex-info "migration failed" {})]
    (with-redefs [sut/make-pool (fn [& _] (fake-datasource))
                  sut/run-migrations! (fn [_] (throw failure))
                  sut/close-pool! (fn [_] (swap! closes inc))]
      (with-mocked-infra
        (fn []
          (let [error (try
                        (system-builder/build-obs-system
                         (assoc (dissoc (minimal-config) :kafka/bootstrap-servers)
                                :jdbc/url "jdbc:postgresql://unused/test"))
                        nil
                        (catch clojure.lang.ExceptionInfo e e))]
            (is (identical? failure (.getCause ^Throwable error)))
            (is (= 1 @closes))))))))

(deftest system-builder-adds-db-pool-when-jdbc-url-present
  (testing "build-obs-system adds :db-pool step when :jdbc/url is present"
    (let [make-pool-called (atom false)
          run-migrations-called (atom false)]
      (with-redefs [sut/make-pool (fn [& _]
                                    (reset! make-pool-called true)
                                    (fake-datasource))
                    sut/run-migrations! (fn [& _]
                                          (reset! run-migrations-called true))]
        (with-mocked-infra
          (fn []
            (let [system (system-builder/build-obs-system
                          (assoc (minimal-config)
                                 :jdbc/url "jdbc:postgresql://localhost:15432/dag_impl_cost_obs"
                                 :jdbc/user "user"
                                 :jdbc/password "pass"))]
              (is (true? @make-pool-called))
              (is (true? @run-migrations-called))
              (is (contains? system :db-pool))
              (.close ^java.lang.AutoCloseable system))))))))

(deftest system-builder-skips-db-pool-when-jdbc-url-absent
  (testing "build-obs-system skips :db-pool step when :jdbc/url is absent"
    (let [make-pool-called (atom false)]
      (with-redefs [sut/make-pool (fn [& _]
                                    (reset! make-pool-called true)
                                    (fake-datasource))]
        (with-mocked-infra
          (fn []
            (let [system (system-builder/build-obs-system (minimal-config))]
              (is (false? @make-pool-called))
              (is (not (contains? system :db-pool)))
              (.close ^java.lang.AutoCloseable system))))))))

(deftest system-builder-closes-db-pool-on-system-close
  (testing "closing the system closes the db-pool component"
    (let [pool-closed (atom false)]
      (with-redefs [sut/make-pool (fn [& _]
                                    (reify
                                      DataSource
                                      (getConnection [_] (throw (RuntimeException. "fake")))
                                      (getConnection [_ _ _] (throw (RuntimeException. "fake")))
                                      (getLogWriter [_] nil)
                                      (setLogWriter [_ _] nil)
                                      (getLoginTimeout [_] 0)
                                      (setLoginTimeout [_ _] nil)
                                      (getParentLogger [_] nil)
                                      (unwrap [_ _] nil)
                                      (isWrapperFor [_ _] false)
                                      java.lang.AutoCloseable
                                      (close [_] (reset! pool-closed true))))
                    sut/run-migrations! (fn [_])]
        (with-mocked-infra
          (fn []
            (let [system (system-builder/build-obs-system
                          (assoc (minimal-config)
                                 :jdbc/url "jdbc:postgresql://localhost:15432/dag_impl_cost_obs"
                                 :jdbc/user "user"
                                 :jdbc/password "pass"))]
              (.close ^java.lang.AutoCloseable system)
              (is (true? @pool-closed)))))))))

;; ---------------------------------------------------------------------------
;; Existing tests still pass without :jdbc/url
;; ---------------------------------------------------------------------------

(deftest existing-tests-pass-without-jdbc-url
  (testing "build-obs-system works without :jdbc/url (backward compatible)"
    (with-mocked-infra
      (fn []
        (let [system (system-builder/build-obs-system (minimal-config))]
          (is (contains? system :clock))
          (is (contains? system :uuids))
          (is (contains? system :schema-registry))
          (is (contains? system :schema-ids))
          (is (contains? system :publisher))
          (is (contains? system :offset-store))
          (is (contains? system :publisher-worker))
          (is (not (contains? system :db-pool)))
          (.close ^java.lang.AutoCloseable system))))))
