(ns observability.nrepl-ops-test
  (:require [clojure.data.json :as json]
            [clojure.test :refer [deftest is]]
            [nrepl.core :as client]
            [nrepl.transport :as transport]
            [observability.nrepl-ops :as sut]
            [observability.transport-test-support :as support]
            [observability.wire :as wire]))

(defn- with-server [system config f]
  (let [component (sut/start-nrepl-server system config)]
    (try (f component) (finally (sut/stop-nrepl-server component)))))

(defn- call-op [port operation arguments & [extra]]
  (support/nrepl-call port
                     (merge {:op "observability/op-call" :name operation
                             :arguments (json/write-str arguments)} extra)))

(deftest nrepl-mcp-and-direct-results-are-equivalent
  (let [system (support/system)]
    (with-server system {}
      (fn [{:keys [port]}]
        (let [created (call-op port "create_user_run" {:user-id "u" :request-id "r"})
              id (get-in created ["result" "run" "run-id"])
              args {"run-id" id}
              direct (wire/call system "get_user_run" args)
              found (call-op port "get_user_run" args)]
          (is (= true (get created "ok?")))
          (is (= direct found))
          (is (= "u" (get-in found ["result" "user-id"])))
          (support/with-http system {}
            (fn [{http-port :port}]
              (let [http (get-in (support/request http-port (support/call-tool "get_user_run" args))
                                 [:body "result" "structuredContent"])]
                (is (= found http))
                (is (= (wire/call system "get_user_run" {"run-id" "invalid"})
                       (call-op port "get_user_run" {"run-id" "invalid"})))
                (let [duplicate (call-op port "create_user_run" {:user-id "u" :request-id "r"})
                      http-duplicate (get-in (support/request http-port
                                               (support/call-tool "create_user_run"
                                                                  {:user-id "u" :request-id "r"}))
                                             [:body "result" "structuredContent"])]
                  (is (= duplicate http-duplicate))
                  (is (false? (get-in duplicate ["result" "created?"])))
                  (is (= (get-in created ["result" "run"])
                         (get-in duplicate ["result" "run"]))))))))))))

(deftest listings-and-validation-share-the-registry
  (with-server (support/system) {}
    (fn [{:keys [port]}]
      (let [listing (support/nrepl-call port {:op "observability/op-list"})]
        (is (true? (get listing "ok?")))
        (is (= (wire/value (wire/tool-page {})) (get listing "result"))))
      (is (= "validation" (get-in (call-op port "create_user_run" {}) ["error" "code"])))
      (is (= "unknown-operation" (get-in (call-op port "eval" {}) ["error" "code"])))
      (is (= "validation" (get-in (support/nrepl-call port
                                      {:op "observability/op-call" :name "get_user_run" :arguments "{"})
                                  ["error" "code"]))))))

(deftest evaluation-and-default-middleware-ops-are-not-available
  (with-server (support/system) {}
    (fn [{:keys [port]}]
      (doseq [op ["eval" "load-file" "clone" "describe"]]
        (let [result (support/nrepl-call port {:op op :code "(System/exit 42)"})]
          (is (= "unknown-op" (get-in result ["error" "code"]))))))))

(deftest authentication-is-required-on-every-connection-and-operation
  (let [effects (atom 0)
        system (assoc (support/system) :query-functions
                      {:get-user-run (fn [_] (swap! effects inc) nil)})]
    (with-server system {:auth/token "test-credential"}
      (fn [{:keys [port]}]
        (doseq [token [nil "wrong"]]
          (is (= "unauthorized"
                 (get-in (support/nrepl-call port {:op "observability/op-list" :auth-token token})
                         ["error" "code"])))
          (is (= "unauthorized"
                 (get-in (call-op port "get_user_run"
                                 {:run-id "11111111-1111-1111-1111-111111111111"}
                                 {:auth-token token}) ["error" "code"]))))
        (is (zero? @effects))
        (is (true? (get (support/nrepl-call port {:op "observability/op-list"
                                                  :auth-token "test-credential"}) "ok?")))
        (is (true? (get (call-op port "get_user_run"
                                {:run-id "11111111-1111-1111-1111-111111111111"}
                                {:auth-token "test-credential"}) "ok?")))
        (is (= 1 @effects))))))

(deftest quotas-persist-across-connections
  (let [system (support/system)]
    (with-server system {:rate-limit {:max-requests 1 :window-ms 1000}}
      (fn [{:keys [port]}]
        (is (true? (get (support/nrepl-call port {:op "observability/op-list"}) "ok?")))
        (is (= "rate-limit" (get-in (support/nrepl-call port {:op "observability/op-list"})
                                   ["error" "code"])))
        (reset! (::support/now system) 1000)
        (is (true? (get (support/nrepl-call port {:op "observability/op-list"}) "ok?")))))))

(deftest bindings-and-shutdown-are-enforced
  (doseq [config [{:host "0.0.0.0"} {:auth/token ""} {:auth/token false}]]
    (is (thrown? IllegalArgumentException (sut/start-nrepl-server (support/system) config))))
  (let [server (sut/start-nrepl-server (support/system) {}) port (:port server)]
    (with-open [connection (client/connect :host "127.0.0.1" :port port)]
      (doall (client/message (client/client connection 1000) {:op "observability/op-list"}))
      (sut/stop-nrepl-server server)
      (sut/stop-nrepl-server server)
      (is (try (nil? (transport/recv connection 1000))
               (catch java.io.IOException _ true))))
    (is (thrown? java.net.ConnectException
                 (support/nrepl-call port {:op "observability/op-list"})))))

(deftest the-top-level-token-guards-every-operation
  (with-server (assoc (support/system) :config {:auth/token "test-credential"}) {}
    (fn [{:keys [port]}]
      (let [call #(support/nrepl-call port {:op "observability/op-list" :auth-token %})]
        (is (= "unauthorized" (get-in (call nil) ["error" "code"])))
        (is (true? (get (call "test-credential") "ok?")))))))
