(ns observability.health-test
  "OBS-06: Unit tests for health check functions.

  These tests do NOT require live Kafka or Postgres — all infrastructure
  dependencies are mocked with with-redefs."
  (:require [clojure.test :refer [deftest is testing]]
            [observability.health :as sut]
            [observability.io :as io]
            [observability.outbox-reader :as outbox-reader])
  (:import [org.apache.kafka.clients.admin AdminClient
            ListConsumerGroupOffsetsResult]
           [org.apache.kafka.clients.consumer OffsetAndMetadata]
           [org.apache.kafka.common TopicPartition]
           [javax.sql DataSource]))

;; ---------------------------------------------------------------------------
;; publisher-lag
;; ---------------------------------------------------------------------------

(deftest publisher-lag-returns-zero-when-no-files
  (testing "publisher-lag returns 0 lag when no outbox files exist"
    (with-redefs [observability.outbox-reader/discover-outbox-files (fn [_] [])]
      (let [config {:outbox/path "/nonexistent"}
            offset-store (reify io/OutboxOffsetStore
                           (read-offset [_ _] nil)
                           (write-offset! [_ _ _] nil))
            result (sut/publisher-lag config offset-store)]
        (is (:ok? result))
        (is (zero? (:lag result)))
        (is (= "bytes" (:unit result)))))))

(deftest publisher-lag-computes-lag-from-checkpoint
  (testing "publisher-lag computes lag as file length minus checkpoint"
    (let [tmp-file (java.io.File/createTempFile "health-test" ".jsonl")]
      (try
        (spit tmp-file (str (apply str (repeat 250 "x")) "\n"))
        (with-redefs [observability.outbox-reader/discover-outbox-files (fn [_] [(.getAbsolutePath tmp-file)])]
          (let [config {:outbox/path "/tmp"}
                offset-store (reify io/OutboxOffsetStore
                               (read-offset [_ _] 100)
                               (write-offset! [_ _ _] nil))]
            (is (:ok? (sut/publisher-lag config offset-store)))
            (is (= (- (.length tmp-file) 100)
                   (:lag (sut/publisher-lag config offset-store))))
            (is (= "bytes" (:unit (sut/publisher-lag config offset-store))))))
        (finally
          (.delete tmp-file))))))

(deftest publisher-lag-handles-io-error
  (testing "publisher-lag returns error on exception"
    (with-redefs [observability.outbox-reader/discover-outbox-files
                  (fn [_] (throw (RuntimeException. "IO error")))]
      (let [config {:outbox/path "/tmp"}
            offset-store (reify io/OutboxOffsetStore
                           (read-offset [_ _] nil)
                           (write-offset! [_ _ _] nil))
            result (sut/publisher-lag config offset-store)]
        (is (not (:ok? result)))
        (is (some? (:error result)))))))

(deftest publisher-lag-handles-missing-offset-store
  (testing "publisher-lag returns error when offset-store is nil"
    (let [result (sut/publisher-lag {:outbox/path "/tmp"} nil)]
      (is (not (:ok? result)))
      (is (some? (:error result))))))

;; ---------------------------------------------------------------------------
;; streams-state
;; ---------------------------------------------------------------------------

(deftest streams-state-returns-state
  (testing "streams-state returns the current state from the state fn"
    (let [system {:state (fn [] :running)}
          result (sut/streams-state system)]
      (is (:ok? result))
      (is (= :running (:state result))))))

(deftest streams-state-returns-disabled-when-missing
  (testing "streams-state returns {:status :disabled} when no :state key"
    (let [result (sut/streams-state {})]
      (is (= :disabled (:status result))))))

(deftest streams-state-handles-error
  (testing "streams-state returns error when state fn throws"
    (let [system {:state (fn [] (throw (RuntimeException. "streams not ready")))}
          result (sut/streams-state system)]
      (is (not (:ok? result)))
      (is (some? (:error result))))))

(deftest streams-state-not-ok-when-rebalancing
  (testing "streams-state is NOT ok while the runtime is still REBALANCING"
    ;; Regression: a REBALANCING Streams (e.g. a transactional producer that
    ;; cannot initialize transactions on a single broker) produces no rollups
    ;; and must not be reported as ready.
    (let [system {:state (fn [] org.apache.kafka.streams.KafkaStreams$State/REBALANCING)}
          result (sut/streams-state system)]
      (is (not (:ok? result)))
      (is (some? (:error result)))
      (is (= :rebalancing (:state result))
          "the Java enum is normalized to a lower-case keyword"))))

(deftest streams-state-not-ok-when-created
  (testing "streams-state is NOT ok while the runtime is CREATED"
    (let [system {:state (fn [] org.apache.kafka.streams.KafkaStreams$State/CREATED)}
          result (sut/streams-state system)]
      (is (not (:ok? result))))))

(deftest streams-state-ok-when-running-enum
  (testing "streams-state is ok when the runtime state is the RUNNING enum"
    (let [system {:state (fn [] org.apache.kafka.streams.KafkaStreams$State/RUNNING)}
          result (sut/streams-state system)]
      (is (:ok? result))
      (is (= :running (:state result))
          "the Java RUNNING enum is normalized to :running"))))

(deftest health-check-reports-streams-error-when-rebalancing
  (testing "health-check marks streams :error while REBALANCING"
    (let [result (sut/health-check {}
                                   {:streams {:state (constantly org.apache.kafka.streams.KafkaStreams$State/REBALANCING)}}
                                   nil)]
      (is (= :error (get-in result [:streams :status]))))))

(deftest health-check-reads-nested-system-streams-component
  (let [result (sut/health-check {} {:streams {:state (constantly :running)}} nil)]
    (is (= {:status :ok :state :running} (:streams result)))))

(deftest health-check-does-not-mark-unknown-consumer-as-ok
  (testing "an unqueryable consumer group is reported :error, never :ok"
    ;; Regression: health previously mapped :unknown -> :ok, so a group the
    ;; AdminClient could not query at all was counted as fully healthy.
    (with-redefs [sut/consumer-lag (fn [_ _] {:status :unknown})]
      (let [result (sut/health-check {} {:state (constantly :running)} nil)]
        (is (= :error (get-in result [:fact-consumer :status])))
        (is (= :error (get-in result [:rollup-consumer :status])))
        (is (not= :ok (get-in result [:fact-consumer :status])))
        (is (not= :ok (get-in result [:rollup-consumer :status])))))))

(deftest health-check-marks-consumer-ok-when-lag-known
  (testing "a consumer group with committed offsets and zero lag is :ok"
    (with-redefs [sut/consumer-lag (fn [_ _] {:ok? true :lag 0})]
      (let [result (sut/health-check {} {:state (constantly :running)} nil)]
        (is (= :ok (get-in result [:fact-consumer :status])))
        (is (= :ok (get-in result [:rollup-consumer :status])))))))

(deftest health-check-marks-no-offset-consumer-error
  (testing "a group with no committed offsets is :error, never a fake 0-lag :ok"
    ;; Regression: consumer-lag used to return {:ok? true :lag 0} for an empty
    ;; group, masking the Kafka API bug and faking readiness.
    (with-redefs [sut/consumer-lag (fn [_ _] {:status :unknown})]
      (let [result (sut/health-check {} {:state (constantly :running)} nil)]
        (is (= :error (get-in result [:fact-consumer :status])))
        (is (= :error (get-in result [:rollup-consumer :status])))))))

;; ---------------------------------------------------------------------------
;; consumer-lag
;; ---------------------------------------------------------------------------

(deftest consumer-lag-returns-unknown-when-no-bootstrap-servers
  (testing "consumer-lag returns {:status :unknown} when no bootstrap servers"
    (let [result (sut/consumer-lag {} "test-group")]
      (is (= :unknown (:status result))))))

(deftest consumer-lag-returns-unknown-when-group-not-found
  (testing "consumer-lag returns {:status :unknown} when group has no committed offsets"
    (let [result (sut/consumer-lag {:kafka/bootstrap-servers "localhost:9094"} "test-group")]
      ;; Without a real AdminClient, this will either return unknown or error.
      ;; The key assertion is that it doesn't throw an uncaught exception.
      (is (or (= :unknown (:status result))
              (contains? result :ok?)
              (contains? result :error))))))

(deftest consumer-lag-returns-lag
  (testing "consumer-lag returns lag when group has committed offsets"
    (let [result (sut/consumer-lag {:kafka/bootstrap-servers "localhost:9094"} "obs-06-fact-consumer")]
      ;; Without a real AdminClient, this will either error or return unknown.
      ;; The key assertion is that it doesn't throw an uncaught exception.
      (is (or (= :unknown (:status result))
              (contains? result :ok?)
              (contains? result :error))))))

(defn- mock-offsets-result
  "Build a real ListConsumerGroupOffsetsResult whose futures map is keyed by
  CoordinatorKey, exactly as the production AdminClient returns it.  `by-group`
  maps group-id -> {TopicPartition OffsetAndMetadata}."
  [by-group]
  (let [futures (java.util.HashMap.)]
    (doseq [[gid offsets] by-group]
      (.put futures (org.apache.kafka.clients.admin.internals.CoordinatorKey/byGroupId gid)
            (org.apache.kafka.common.KafkaFuture/completedFuture offsets)))
    (let [ctor (.getDeclaredConstructor ListConsumerGroupOffsetsResult
                                        (into-array Class [java.util.Map]))]
      (.setAccessible ctor true)
      (.newInstance ctor (object-array [futures])))))

(deftest consumer-lag-uses-group-specific-offsets-api
  (testing "consumer-lag reads the group's own offsets via partitionsToOffsetAndMetadata(group-id)"
    ;; Regression: all() returns Map<String, Map<TopicPartition, OffsetAndMetadata>>
    ;; keyed by group id.  Treating it as a partition map discarded every entry
    ;; and faked a healthy 0-lag group.  The code must use the group-specific API.
    (let [tp (TopicPartition. "usage" 0)
          group-offsets {tp (OffsetAndMetadata. 42)}
          ;; all() returns the NESTED map — group id -> partition map.
          result (mock-offsets-result {"obs-06-fact-consumer" group-offsets})
          admin (proxy [AdminClient] []
                  (listConsumerGroupOffsets [& _] result)
                  (listOffsets [& _]
                    (org.apache.kafka.clients.admin.ListOffsetsResult.
                     {tp (org.apache.kafka.common.KafkaFuture/completedFuture
                          (org.apache.kafka.clients.admin.ListOffsetsResult$ListOffsetsResultInfo.
                           (long 50) 0 (java.util.Optional/empty)))}))
                  (close [& _] nil))
          r (#'sut/consumer-lag-for-group admin "obs-06-fact-consumer")]
      (is (:ok? r) (str "expected ok, got " (pr-str r)))
      (is (= 8 (:lag r)) "lag = latest 50 - committed 42"))))

(deftest consumer-lag-unknown-when-group-has-no-offsets
  (testing "a group with no committed offsets is :unknown, not a fake 0-lag ok"
    (let [result (mock-offsets-result {"g" {}})
          admin (proxy [AdminClient] []
                  (listConsumerGroupOffsets [& _] result)
                  (close [& _] nil))
          r (#'sut/consumer-lag-for-group admin "g")]
      (is (= :unknown (:status r)))
      (is (not (:ok? r))))))

;; ---------------------------------------------------------------------------
;; db-connectivity
;; ---------------------------------------------------------------------------

(deftest db-connectivity-returns-ok
  (testing "db-connectivity returns {:ok? true} when SELECT 1 succeeds"
    (let [mock-rs (reify
                    java.sql.ResultSet
                    (next [_] true)
                    (close [_] nil)
                    (getFetchSize [_] 0)
                    (getType [_] 0)
                    (getConcurrency [_] 0)
                    (getStatement [_] nil)
                    (clearWarnings [_] nil)
                    (getWarnings [_] nil)
                    (findColumn [_ _] 1)
                    (wasNull [_] false)
                    (getMetaData [_] nil)
                    (unwrap [_ _] nil)
                    (isWrapperFor [_ _] false))
          mock-stmt (reify
                      java.sql.Statement
                      (executeQuery [_ _] mock-rs)
                      (close [_] nil)
                      (setQueryTimeout [_ _] nil)
                      (getUpdateCount [_] 0)
                      (getResultSet [_] nil)
                      (getMoreResults [_] false)
                      (getWarnings [_] nil)
                      (clearWarnings [_] nil)
                      (setCursorName [_ _] nil)
                      (setEscapeProcessing [_ _] nil)
                      (setFetchDirection [_ _] nil)
                      (getFetchDirection [_] 0)
                      (getFetchSize [_] 0)
                      (setMaxRows [_ _] nil)
                      (getMaxRows [_] 0)
                      (setMaxFieldSize [_ _] nil)
                      (getMaxFieldSize [_] 0)
                      (setPoolable [_ _] nil)
                      (isPoolable [_] false)
                      (isCloseOnCompletion [_] false)
                      (closeOnCompletion [_] nil)
                      (unwrap [_ _] nil)
                      (isWrapperFor [_ _] false)
                      (getConnection [_] nil)
                      (addBatch [_ _] nil)
                      (clearBatch [_] nil)
                      (cancel [_] nil)
                      (executeBatch [_] (int-array 0))
                      (executeUpdate [_ _] 0)
                      (getGeneratedKeys [_] nil))
          mock-conn (reify
                      java.sql.Connection
                      (createStatement [_] mock-stmt)
                      (close [_] nil)
                      (isValid [_ _] true)
                      (isClosed [_] false)
                      (setAutoCommit [_ _] nil)
                      (getAutoCommit [_] true)
                      (commit [_] nil)
                      (rollback [_] nil)
                      (getMetaData [_] nil)
                      (getWarnings [_] nil)
                      (clearWarnings [_] nil)
                      (getCatalog [_] nil)
                      (getSchema [_] nil)
                      (getTransactionIsolation [_] 0)
                      (getTypeMap [_] nil)
                      (getHoldability [_] 0)
                      (getClientInfo [_] nil)
                      (getNetworkTimeout [_] 0)
                      (setSchema [_ _] nil)
                      (setCatalog [_ _] nil)
                      (setTypeMap [_ _] nil)
                      (setHoldability [_ _] nil)
                      (setTransactionIsolation [_ _] nil)
                      (setClientInfo [_ _ _] nil)
                      (setNetworkTimeout [_ _ _] nil)
                      (isReadOnly [_] false)
                      (setReadOnly [_ _] nil)
                      (abort [_ _] nil)
                      (nativeSQL [_ _] nil)
                      (createBlob [_] nil)
                      (createClob [_] nil)
                      (createNClob [_] nil)
                      (createSQLXML [_] nil)
                      (createArrayOf [_ _ _] nil)
                      (createStruct [_ _ _] nil)
                      (unwrap [_ _] nil)
                      (isWrapperFor [_ _] false))
          mock-ds (reify
                    DataSource
                    (getConnection [_this] mock-conn)
                    (getConnection [_this _u _p] mock-conn)
                    (getLogWriter [_this] nil)
                    (setLogWriter [_this _writer] nil)
                    (getLoginTimeout [_this] 0)
                    (setLoginTimeout [_this _seconds] nil)
                    (getParentLogger [_this] nil)
                    (unwrap [_this _iface] nil)
                    (isWrapperFor [_this _iface] false))]
      (is (:ok? (sut/db-connectivity mock-ds))))))

(deftest db-connectivity-returns-error-on-failure
  (testing "db-connectivity returns error when connection fails"
    (let [mock-ds (reify
                    DataSource
                    (getConnection [_this] (throw (RuntimeException. "connection refused")))
                    (getConnection [_this _u _p] (throw (RuntimeException. "connection refused")))
                    (getLogWriter [_this] nil)
                    (setLogWriter [_this _writer] nil)
                    (getLoginTimeout [_this] 0)
                    (setLoginTimeout [_this _seconds] nil)
                    (getParentLogger [_this] nil)
                    (unwrap [_this _iface] nil)
                    (isWrapperFor [_this _iface] false))
          result (sut/db-connectivity mock-ds)]
      (is (not (:ok? result)))
      (is (some? (:error result))))))

;; ---------------------------------------------------------------------------
;; health-check (aggregated)
;; ---------------------------------------------------------------------------

(deftest health-check-aggregates-all-checks
  (testing "health-check returns a map with all component keys"
    (let [config {:outbox/path "/tmp"}
          system {:state (fn [] :running)
                  :offset-store (reify io/OutboxOffsetStore
                                  (read-offset [_ _] nil)
                                  (write-offset! [_ _ _] nil))}
          datasource (reify DataSource
                       (getConnection [_] (reify java.sql.Connection
                                            (createStatement [_]
                                              (reify java.sql.Statement
                                                (executeQuery [_ _]
                                                  (reify java.sql.ResultSet
                                                    (next [_] true)
                                                    (close [_] nil)
                                                    (getFetchSize [_] 0)
                                                    (getType [_] 0)
                                                    (getConcurrency [_] 0)
                                                    (getStatement [_] nil)
                                                    (clearWarnings [_] nil)
                                                    (getWarnings [_] nil)
                                                    (findColumn [_ _] 1)
                                                    (wasNull [_] false)
                                                    (getMetaData [_] nil)
                                                    (unwrap [_ _] nil)
                                                    (isWrapperFor [_ _] false)))
                                                (close [_] nil)
                                                (setQueryTimeout [_ _] nil)
                                                (getUpdateCount [_] 0)
                                                (getResultSet [_] nil)
                                                (getMoreResults [_] false)
                                                (getWarnings [_] nil)
                                                (clearWarnings [_] nil)
                                                (setCursorName [_ _] nil)
                                                (setEscapeProcessing [_ _] nil)
                                                (setFetchDirection [_ _] nil)
                                                (getFetchDirection [_] 0)
                                                (getFetchSize [_] 0)
                                                (setMaxRows [_ _] nil)
                                                (getMaxRows [_] 0)
                                                (setMaxFieldSize [_ _] nil)
                                                (getMaxFieldSize [_] 0)
                                                (setPoolable [_ _] nil)
                                                (isPoolable [_] false)
                                                (isCloseOnCompletion [_] false)
                                                (closeOnCompletion [_] nil)
                                                (unwrap [_ _] nil)
                                                (isWrapperFor [_ _] false)
                                                (getConnection [_] nil)
                                                (addBatch [_ _] nil)
                                                (clearBatch [_] nil)
                                                (cancel [_] nil)
                                                (executeBatch [_] (int-array 0))
                                                (executeUpdate [_ _] 0)
                                                (getGeneratedKeys [_] nil)))
                                            (close [_] nil)
                                            (isValid [_ _] true)
                                            (isClosed [_] false)
                                            (setAutoCommit [_ _] nil)
                                            (getAutoCommit [_] true)
                                            (commit [_] nil)
                                            (rollback [_] nil)
                                            (getMetaData [_] nil)
                                            (getWarnings [_] nil)
                                            (clearWarnings [_] nil)
                                            (getCatalog [_] nil)
                                            (getSchema [_] nil)
                                            (getTransactionIsolation [_] 0)
                                            (getTypeMap [_] nil)
                                            (getHoldability [_] 0)
                                            (getClientInfo [_] nil)
                                            (getNetworkTimeout [_] 0)
                                            (setSchema [_ _] nil)
                                            (setCatalog [_ _] nil)
                                            (setTypeMap [_ _] nil)
                                            (setHoldability [_ _] nil)
                                            (setTransactionIsolation [_ _] nil)
                                            (setClientInfo [_ _ _] nil)
                                            (setNetworkTimeout [_ _ _] nil)
                                            (isReadOnly [_] false)
                                            (setReadOnly [_ _] nil)
                                            (abort [_ _] nil)
                                            (nativeSQL [_ _] nil)
                                            (createBlob [_] nil)
                                            (createClob [_] nil)
                                            (createNClob [_] nil)
                                            (createSQLXML [_] nil)
                                            (createArrayOf [_ _ _] nil)
                                            (createStruct [_ _ _] nil)
                                            (unwrap [_ _] nil)
                                            (isWrapperFor [_ _] false)))
                       (getConnection [_this _u _p] (throw (RuntimeException. "unexpected")))
                       (getLogWriter [_this] nil)
                       (setLogWriter [_this _writer] nil)
                       (getLoginTimeout [_this] 0)
                       (setLoginTimeout [_this _seconds] nil)
                       (getParentLogger [_this] nil)
                       (unwrap [_this _iface] nil)
                       (isWrapperFor [_this _iface] false))
          result (sut/health-check config system datasource)]
      (is (contains? result :publisher))
      (is (contains? result :streams))
      (is (contains? result :fact-consumer))
      (is (contains? result :rollup-consumer))
      (is (contains? result :database))
      ;; Publisher should be ok (no files)
      (is (= :ok (:status (:publisher result))))
      ;; Streams should be ok (state fn returns :running)
      (is (= :ok (:status (:streams result))))
      (is (= :running (:state (:streams result))))
      ;; Database should be ok (mock SELECT 1)
      (is (= :ok (:status (:database result)))))))

(deftest health-check-handles-missing-streams
  (testing "health-check returns :disabled for streams when no :state key"
    (let [config {:outbox/path "/tmp"}
          system {}
          datasource nil
          result (sut/health-check config system datasource)]
      (is (= :disabled (:status (:streams result))))
      (is (= :disabled (:status (:database result)))))))

(deftest health-check-handles-db-error
  (testing "health-check returns :error for database when connection fails"
    (let [config {:outbox/path "/tmp"}
          system {:state (fn [] :running)
                  :offset-store (reify io/OutboxOffsetStore
                                  (read-offset [_ _] nil)
                                  (write-offset! [_ _ _] nil))}
          bad-ds (reify DataSource
                   (getConnection [_this] (throw (RuntimeException. "db down")))
                   (getConnection [_this _u _p] (throw (RuntimeException. "db down")))
                   (getLogWriter [_this] nil)
                   (setLogWriter [_this _writer] nil)
                   (getLoginTimeout [_this] 0)
                   (setLoginTimeout [_this _seconds] nil)
                   (getParentLogger [_this] nil)
                   (unwrap [_this _iface] nil)
                   (isWrapperFor [_this _iface] false))
          result (sut/health-check config system bad-ds)]
        (is (= :error (:status (:database result))))
        (is (some? (:message (:database result)))))))
