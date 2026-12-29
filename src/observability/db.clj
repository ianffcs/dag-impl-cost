(ns observability.db
  "OBS-06: Database connection pool and ragtime migration runner.

  Uses HikariCP for connection pooling and ragtime for SQL migrations.
  Migration files are loaded from classpath via ragtime.jdbc/load-resources."
  (:require [ragtime.core :as ragtime]
            [ragtime.jdbc :as ragtime-jdbc])
  (:import [com.zaxxer.hikari HikariConfig HikariDataSource]
           [javax.sql DataSource])
  (:import [java.lang AutoCloseable]))

;; ---------------------------------------------------------------------------
;; Connection pool
;; ---------------------------------------------------------------------------

(defn make-pool
  "Create a HikariCP DataSource from JDBC connection parameters.

  Returns a HikariDataSource (which implements javax.sql.DataSource and
  java.lang.AutoCloseable)."
  [jdbc-url user password]
  (let [config (doto (HikariConfig.)
                 (.setJdbcUrl jdbc-url)
                 (.setUsername user)
                 (.setPassword password)
                 (.setConnectionTimeout 5000)
                 (.setIdleTimeout 600000)
                 (.setMaxLifetime 1800000)
                 (.setMaximumPoolSize 5)
                 (.setMinimumIdle 1))]
    (HikariDataSource. config)))

(defn close-pool!
  "Close a DataSource.  Returns nil."
  [^AutoCloseable datasource]
  (when datasource
    (.close datasource))
  nil)

;; ---------------------------------------------------------------------------
;; Migration runner
;; ---------------------------------------------------------------------------

(defn run-migrations!
  "Run all pending ragtime SQL migrations against the given DataSource.

  Migration files are loaded from the classpath prefix \"migrations\"
  (i.e. resources/migrations/).  On failure throws ex-info with
  {:type ::migration-failed :cause <exception>}."
  [^DataSource datasource]
  (try
    (let [datastore (ragtime-jdbc/sql-database {:datasource datasource})
          migrations (ragtime-jdbc/load-resources "migrations")
          index (ragtime/into-index migrations)]
      (ragtime/migrate-all datastore index migrations))
    (catch Exception e
      (throw (ex-info "Migration failed"
                      {:type ::migration-failed
                       :cause (.getMessage e)}
                      e)))))

;; ---------------------------------------------------------------------------
;; Lifecycle helpers
;; ---------------------------------------------------------------------------

(defn datasource->closeable
  "Wrap a DataSource as an AutoCloseable for the system lifecycle.

  Calls close-pool! when closed."
  [datasource]
  (reify java.lang.AutoCloseable
    (close [_]
      (close-pool! datasource))))

(defn non-owning-datasource
  "Wrap a DataSource as a delegating DataSource whose close() is a no-op.

  Use when the pool is owned by another lifecycle component (e.g. :db-pool)
  and :datasource must be usable by consumers without double-closing the
  underlying pool."
  [^DataSource delegate]
  (reify javax.sql.DataSource
    (getConnection [_]
      (.getConnection delegate))
    (getConnection [_ username password]
      (.getConnection delegate username password))
    (getLogWriter [_] (.getLogWriter delegate))
    (setLogWriter [_ writer] (.setLogWriter delegate writer))
    (getLoginTimeout [_] (.getLoginTimeout delegate))
    (setLoginTimeout [_ seconds] (.setLoginTimeout delegate seconds))
    (getParentLogger [_] (.getParentLogger delegate))
    (unwrap [_ interface] (.unwrap delegate interface))
    (isWrapperFor [_ interface] (.isWrapperFor delegate interface))
    java.lang.AutoCloseable
    (close [_])))
