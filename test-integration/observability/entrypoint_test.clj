(ns observability.entrypoint-test
  "OBS-08: integration test for the operational entrypoint.

  Starts the single observability application JVM (every component active:
  publisher, Kafka Streams, fact consumer, rollup consumer, database, MCP,
  restricted nREPL) against real Kafka, Schema Registry and Postgres, and
  verifies the readiness gate reports every component healthy through the
  existing MCP get_observability_health operation.

  Requires `mise run infra-up` (cp-kafka 7.9.0 at localhost:9094,
  cp-schema-registry 7.9.0 at http://localhost:18081,
  postgres 17 at localhost:15432).

  Run with: clojure -M:dev:integration -m cognitect.test-runner -d test-integration"
  (:require [clojure.test :refer [deftest is testing]]
            [observability.core :as core]
            [observability.db :as db]
            [observability.transport-test-support :as transport])
  (:import [java.util UUID]
           [org.apache.kafka.clients.admin AdminClient AdminClientConfig]))

(def bootstrap-servers "localhost:9094")
(def schema-registry-url "http://localhost:18081")
(def jdbc-url
  (or (System/getenv "OBS_JDBC_URL")
      "jdbc:postgresql://localhost:15432/dag_impl_cost_obs"))
(def jdbc-user (or (System/getenv "OBS_JDBC_USER") "dag_impl_cost_obs"))
(def jdbc-password (or (System/getenv "OBS_JDBC_PASSWORD") "dag_impl_cost_obs_dev"))

(defn- infra-reachable!
  "Throw with a clear message when the local stack is not reachable."
  []
  (let [admin (AdminClient/create
               (doto (java.util.Properties.)
                 (.put AdminClientConfig/BOOTSTRAP_SERVERS_CONFIG bootstrap-servers)))]
    (try
      (-> admin (.describeCluster) (.nodes) (.get 10 java.util.concurrent.TimeUnit/SECONDS))
      (finally (.close admin))))
  (let [ds (db/make-pool jdbc-url jdbc-user jdbc-password)]
    (try
      (with-open [conn (.getConnection ds)]
        (when-not (.isValid conn 5)
          (throw (RuntimeException. "connection not valid"))))
      (finally (.close ^java.lang.AutoCloseable ds)))))

(defn- unique-config
  "A config with unique consumer groups and Streams state dir so the test
  does not disturb shared topics/groups."
  []
  (let [suffix (subs (str (UUID/randomUUID)) 0 8)
        tmp (System/getProperty "java.io.tmpdir")]
    (assoc (core/config-from-env {})
           :kafka/bootstrap-servers bootstrap-servers
           :schema-registry/url schema-registry-url
           :jdbc/url jdbc-url
           :jdbc/user jdbc-user
           :jdbc/password jdbc-password
           :outbox/path (str tmp "/obs08-entrypoint-outbox-" suffix)
           :user-run/root (str tmp "/obs08-entrypoint-runs-" suffix)
           :streams/application-id (str "obs08-entrypoint-" suffix)
           :streams/state-dir (str tmp "/obs08-entrypoint-streams-" suffix)
           :consumer/fact-group (str "obs08-entrypoint-fact-" suffix)
           :consumer/rollup-group (str "obs08-entrypoint-rollup-" suffix)
           :mcp {:port 0}
           :nrepl {:port 0})))

(deftest entrypoint-starts-one-jvm-with-every-component-healthy
  (testing "the operational entrypoint starts every component and reports ready"
    (infra-reachable!)
    (let [config (unique-config)
          system (core/start-application config)]
      (try
        (let [ready (core/wait-for-ready system config 120000)]
          (is (:ready? ready) (str "unhealthy components: " (pr-str (:unhealthy ready))))
          (is (= :ok (get-in ready [:health :publisher :status])))
          (is (= :ok (get-in ready [:health :streams :status])))
          (is (= :ok (get-in ready [:health :fact-consumer :status])))
          (is (= :ok (get-in ready [:health :rollup-consumer :status])))
          (is (= :ok (get-in ready [:health :database :status]))))
        ;; The readiness gate is the REAL MCP get_observability_health
        ;; operation: every component healthy, reached over HTTP.
        (let [mcp-port (get-in system [:mcp-server :port])
              health (get-in (transport/request mcp-port
                                                (transport/call-tool "get_observability_health" {}))
                             [:body "result" "structuredContent"])]
          (is (true? (get health "ok?")))
          (is (= "ok" (get-in health ["result" "streams" "status"])))
          (is (= "ok" (get-in health ["result" "database" "status"])))
          (is (= "ok" (get-in health ["result" "fact-consumer" "status"])))
          (is (= "ok" (get-in health ["result" "rollup-consumer" "status"])))
          (is (= "ok" (get-in health ["result" "publisher" "status"]))))
        ;; The readiness gate ALSO includes the REAL restricted nREPL
        ;; op-list call — never a component-presence assertion.
        (let [nrepl-port (get-in system [:nrepl-server :port])
              op-list (transport/nrepl-call nrepl-port {:op "observability/op-list"})]
          (is (true? (get op-list "ok?")))
          (is (seq (get-in op-list ["result" "tools"]))
              "the restricted nREPL op-list must expose the operations"))
        (finally (.close ^java.lang.AutoCloseable system))))))

(deftest entrypoint-config-from-env-has-working-defaults
  (testing "config-from-env produces a complete config with no environment"
    (let [config (core/config-from-env {})]
      (is (= "localhost:9094" (:kafka/bootstrap-servers config)))
      (is (= "http://localhost:18081" (:schema-registry/url config)))
      (is (string? (:jdbc/url config)))
      (is (string? (:outbox/path config)))
      (is (string? (:user-run/root config)))
      (is (string? (:streams/application-id config)))
      (is (= "obs-06-fact-consumer" (:consumer/fact-group config)))
      (is (= "obs-06-rollup-consumer" (:consumer/rollup-group config)))
      (is (= 0 (get-in config [:mcp :port])))
      (is (= 0 (get-in config [:nrepl :port]))))))

(deftest entrypoint-repeated-same-state-start-stop
  (testing "the same app id / state dir / group ids can be started, stopped and restarted"
    ;; Regression: a Streams close that returned before the state-dir lock was
    ;; released made a same-state restart fail with "Unable to initialize state,
    ;; multiple instances same state directory".  One app JVM at a time must be
    ;; able to re-open the SAME state dir and report ready again.
    (infra-reachable!)
    (let [config (unique-config)]
      (dotimes [i 2]
        (let [system (core/start-application config)]
          (try
            (let [ready (core/wait-for-ready system config 120000)]
              (is (:ready? ready)
                  (str "iteration " i " unhealthy components: " (pr-str (:unhealthy ready))))
              (is (= :ok (get-in ready [:health :streams :status]))
                  (str "iteration " i " streams must be RUNNING")))
            (finally (.close ^java.lang.AutoCloseable system))))))))
