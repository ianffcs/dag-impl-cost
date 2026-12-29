(ns observability.system-wiring-test
  (:require [clojure.test :refer [deftest is]]
            [observability.db :as db]
            [observability.io :as io]
            [observability.mcp :as mcp]
            [observability.nrepl-ops :as nrepl-ops]
            [observability.publisher :as publisher]
            [observability.queries :as queries]
            [observability.schema-registry :as schema-registry]
            [observability.system-builder :as builder]
            [observability.topics :as topics]
            [observability.transport-test-support :as support])
  (:import [javax.sql DataSource]))

(defn- with-infra [f]
  (let [base (support/system)
        closes (atom 0)
        events (atom [])
        http-start mcp/start-mcp-server
        nrepl-start nrepl-ops/start-nrepl-server
        record-close (fn [component event]
                       (assoc component :close
                              (fn [] (swap! events conj event) ((:close component)))))
        datasource (reify DataSource
                     (getConnection [_] (throw (IllegalStateException. "no connection expected")))
                     (getConnection [_ _ _] (throw (IllegalStateException. "no connection expected")))
                     (getLogWriter [_] nil) (setLogWriter [_ _] nil)
                     (getLoginTimeout [_] 0) (setLoginTimeout [_ _] nil)
                     (getParentLogger [_] nil) (unwrap [_ _] nil) (isWrapperFor [_ _] false)
                     java.lang.AutoCloseable (close [_] (swap! events conj :pool) (swap! closes inc)))
        config {:schema-registry/url "http://unused" :topics {:usage "usage"}
                :outbox/path "/tmp/obs07-wiring-outbox" :jdbc/url "jdbc:postgresql://unused/test"}]
    (with-redefs [mcp/start-mcp-server (fn [system config]
                                       (record-close (http-start system config) :http))
                  nrepl-ops/start-nrepl-server (fn [system config]
                                               (record-close (nrepl-start system config) :nrepl))
                  schema-registry/confluent-schema-registry (fn [_] nil)
                  topics/register-all-schemas! (fn [_] {})
                  publisher/kafka-publisher
                  (fn [_] {:publisher (reify io/EventPublisher (publish! [_ _ _] nil))
                           :closeable (reify java.lang.AutoCloseable (close [_] nil))})
                  db/make-pool (fn [& _] datasource)
                  db/run-migrations! (fn [_] nil)
                  queries/jdbc-user-run-repository (fn [_] (:user-run-repository base))
                  queries/jdbc-get-user-run
                  (fn [_ id] ((get (:query-functions base) :get-user-run) id))]
      (f config closes events))))

(deftest transports-share-the-built-system-and-close-before-the-pool
  (with-infra
    (fn [config closes events]
      (let [system (builder/build-obs-system (assoc config :mcp {:port 0} :nrepl {:port 0}))
            http-port (get-in system [:mcp-server :port])
            nrepl-port (get-in system [:nrepl-server :port])]
        (try
          (is (= (:config system) (assoc config :mcp {:port 0} :nrepl {:port 0})))
          (is (= 200 (:status (support/request http-port support/initialize))))
          (let [created (get-in (support/request http-port
                                  (support/call-tool "create_user_run" {:user-id "u" :request-id "r"}))
                               [:body "result" "structuredContent"])
                id (get-in created ["result" "run" "run-id"])
                found (support/nrepl-call nrepl-port
                                         {:op "observability/op-call" :name "get_user_run"
                                          :arguments (str "{\"run-id\":\"" id "\"}")})]
            (is (true? (get created "ok?")))
            (is (= "u" (get-in found ["result" "user-id"])))
            (is (= (get-in created ["result" "run"]) (get found "result"))))
          (finally (.close ^java.lang.AutoCloseable system)))
        (.close ^java.lang.AutoCloseable system)
        (is (= 1 @closes))
        (is (= [:nrepl :http :pool] @events))
        (is (thrown? java.net.ConnectException (support/request http-port support/list-tools)))
        (is (thrown? java.net.ConnectException
                     (support/nrepl-call nrepl-port {:op "observability/op-list"})))))))

(deftest failed-second-transport-rolls-back-the-first-and-the-pool
  (let [started (atom nil) real-start mcp/start-mcp-server]
    (with-redefs [mcp/start-mcp-server (fn [system config]
                                       (let [server (real-start system config)]
                                         (reset! started server) server))]
      (with-infra
        (fn [config closes events]
          (is (thrown? clojure.lang.ExceptionInfo
                       (builder/build-obs-system
                        (assoc config :mcp {:port 0} :nrepl {:host "0.0.0.0"}))))
          (is (some? @started))
          (is (= 1 @closes))
          (is (= [:http :pool] @events))
          (is (thrown? java.net.ConnectException
                       (support/request (:port @started) support/list-tools))))))))

(deftest transports-are-optional
  (with-infra
    (fn [config closes events]
      (let [system (builder/build-obs-system config)]
        (try (is (not (contains? system :mcp-server)))
             (is (not (contains? system :nrepl-server)))
             (finally (.close ^java.lang.AutoCloseable system)))
        (is (= 1 @closes))
        (is (= [:pool] @events))))))
