(ns observability.mcp-test
  (:require [clojure.test :refer [deftest is]]
            [observability.mcp :as sut]
            [observability.operations :as ops]
            [observability.transport-test-support :as support]
            [observability.wire :as wire]))

(deftest server-starts-and-stops
  (let [server (sut/start-mcp-server (support/system) {}) port (:port server)]
    (try
      (is (pos? port))
      (is (= 200 (:status (support/request port support/initialize))))
      (is (= sut/protocol-version
             (get-in (support/request port support/initialize) [:body "result" "protocolVersion"])))
      (finally (sut/stop-mcp-server server)))
    (sut/stop-mcp-server server)
    (is (thrown? java.net.ConnectException (support/request port support/list-tools)))))

(deftest initialization-does-not-share-client-state
  (support/with-http (support/system) {}
    (fn [{:keys [port]}]
      (dotimes [_ 2]
        (is (= 200 (:status (support/request port "POST" support/initialize
                                            {"MCP-Protocol-Version" nil} true)))))
      (is (= 400 (:status (support/request port "POST" support/list-tools
                                          {"MCP-Protocol-Version" nil}))))
      (is (= 400 (:status (support/request port "POST" support/initialize
                                          {"MCP-Protocol-Version" "invalid"}))))
      (is (= -32602 (get-in (support/request port
                                 (assoc-in support/initialize [:params :protocolVersion] "invalid"))
                            [:body "error" "code"]))))))

(deftest tools-are-generated-from-the-closed-registry
  (support/with-http (support/system) {}
    (fn [{:keys [port]}]
      (let [tools (get-in (support/request port support/list-tools) [:body "result" "tools"])]
        (is (= ops/operation-names (mapv #(get % "name") tools)))
        (is (= 7 (count tools)))
        (is (not-any? #(re-find #"eval" (get % "name")) tools))
        (doseq [tool tools]
          (is (= "object" (get-in tool ["inputSchema" "type"])))
          (is (= "object" (get-in tool ["outputSchema" "type"])))
          (is (true? (get-in tool ["annotations" "idempotentHint"]))))
        (is (false? (get-in (first tools) ["annotations" "readOnlyHint"])))))))

(deftest tool-pagination-is-bounded-and-rejects-invalid-cursors
  (support/with-http (support/system) {}
    (fn [{:keys [port]}]
      (let [pages (loop [cursor nil results []]
                    (let [page (get-in (support/request port
                                         (assoc support/list-tools :params
                                                (cond-> {:pageSize 2} cursor (assoc :cursor cursor))))
                                       [:body "result"])
                          results (into results (get page "tools"))]
                      (if-let [next (get page "nextCursor")]
                        (recur next results) results)))]
        (is (= ops/operation-names (mapv #(get % "name") pages))))
      (doseq [params [{:cursor "unknown"} {:cursor 1} {:pageSize 0} {:pageSize "2"}]]
        (is (= -32602 (get-in (support/request port (assoc support/list-tools :params params))
                              [:body "error" "code"])))))))

(deftest create-get-and-not-found-have-object-structured-results
  (let [system (support/system)]
    (support/with-http system {}
      (fn [{:keys [port]}]
        (let [args {:user-id "u" :request-id "request"}
              created (get-in (support/request port (support/call-tool "create_user_run" args))
                              [:body "result"])
              run-id (get-in created ["structuredContent" "result" "run" "run-id"])
              found (get-in (support/request port (support/call-tool "get_user_run" {:run-id run-id}))
                            [:body "result" "structuredContent"])]
          (is (false? (get created "isError")))
          (is (= (wire/call system "get_user_run" {"run-id" run-id}) found))
          (is (= "u" (get-in found ["result" "user-id"])))
          (is (= (get-in created ["structuredContent" "result" "run"])
                 (get found "result"))))
        (let [missing (get-in (support/request port (support/call-tool "get_user_run"
                                         {:run-id "11111111-1111-1111-1111-111111111111"}))
                              [:body "result" "structuredContent"])]
          (is (= {"ok?" true "result" nil} missing)))))))

(deftest operation-validation-and-unknown-tool-errors-are-distinct
  (support/with-http (support/system) {}
    (fn [{:keys [port]}]
      (doseq [args [{:run-id "invalid"} {}]]
        (let [response (get-in (support/request port (support/call-tool "get_user_run" args))
                              [:body "result"])]
          (is (true? (get response "isError")))
          (is (= "validation" (get-in response ["structuredContent" "error" "code"])))))
      (is (= -32602 (get-in (support/request port (support/call-tool "eval" {}))
                            [:body "error" "code"])))
      (is (= -32601 (get-in (support/request port (assoc support/list-tools :method "eval"))
                            [:body "error" "code"]))))))

(deftest rejected-requests-never-touch-adapters
  (let [effects (atom 0)
        system (assoc (support/system) :query-functions
                      {:get-user-run (fn [_] (swap! effects inc) nil)})
        request (support/call-tool "get_user_run" {:run-id "11111111-1111-1111-1111-111111111111"})]
    (support/with-http system {:auth/token "test-credential" :allowed-origins #{"https://allowed.test"}}
      (fn [{:keys [port]}]
        (doseq [[headers status]
                [[{} 401]
                 [{"Authorization" "Bearer wrong"} 401]
                 [{"Authorization" "Bearer test-credential" "Origin" "null"} 403]
                 [{"Authorization" "Bearer test-credential" "Origin" "https://rejected.test"} 403]
                 [{"Authorization" "Bearer test-credential" "MCP-Protocol-Version" "invalid"} 400]
                 [{"Authorization" "Bearer test-credential" "MCP-Protocol-Version" nil} 400]]]
          (is (= status (:status (support/request port "POST" request headers)))))
        (is (zero? @effects))
        (is (= 401 (:status (support/request port support/initialize))))
        (is (= 200 (:status (support/request port "POST" request
                            {"Authorization" "Bearer test-credential" "Origin" "https://allowed.test"}))))
        (is (= 1 @effects))))))

(deftest strict-http-and-json-rpc-validation
  (support/with-http (support/system) {}
    (fn [{:keys [port]}]
      (is (= 405 (:status (support/request port "GET" nil {}))))
      (doseq [headers [{"Content-Type" nil} {"Content-Type" "text/plain"}]]
        (is (= 415 (:status (support/request port "POST" support/list-tools headers)))))
      (doseq [accept [nil "*/*" "application/json" "text/event-stream"
                      "application/json;q=0, text/event-stream"]]
        (is (= 406 (:status (support/request port "POST" support/list-tools {"Accept" accept})))))
      (is (= 200 (:status (support/request port "POST" support/list-tools
                                          {"Content-Type" "application/json; charset=UTF-8"}))))
      (doseq [request ["{" [] {} {:id 1 :method "tools/list"}
                       (assoc support/list-tools :jsonrpc "1.0")
                       (assoc support/list-tools :params [])
                       (assoc support/list-tools :id nil)
                       (assoc support/list-tools :id false)]]
        (is (= 400 (:status (support/request port request)))))
      (is (= 413 (:status (support/request port (apply str (repeat (inc (* 1024 1024)) "x")))))))))

(deftest notifications-have-no-body-or-operation-effects
  (let [system (support/system)]
    (support/with-http system {}
      (fn [{:keys [port]}]
        (doseq [request [{:jsonrpc "2.0" :method "notifications/initialized"}
                         (dissoc (support/call-tool "create_user_run" {:user-id "u" :request-id "r"}) :id)]]
          (let [response (support/request port request)]
            (is (= 202 (:status response))) (is (= "" (:text response)))))
        (is (true? (get-in (support/request port (support/call-tool "create_user_run"
                                                          {:user-id "u" :request-id "r"}))
                          [:body "result" "structuredContent" "result" "created?"])))))))

(deftest quotas-survive-new-connections-and-reset-on-clock-advance
  (let [system (support/system)]
    (support/with-http system {:rate-limit {:max-requests 1 :window-ms 1000}}
      (fn [{:keys [port]}]
        (is (= 200 (:status (support/request port "POST" support/list-tools {} true))))
        (is (= 429 (:status (support/request port "POST" support/list-tools {} true))))
        (reset! (::support/now system) 1000)
        (is (= 200 (:status (support/request port support/list-tools))))))))

(deftest non-loopback-and-invalid-auth-configurations-fail-closed
  (doseq [config [{:host "0.0.0.0"} {:host "0.0.0.0" :auth/token ""}
                  {:auth/token 42} {:auth/token "   "}]]
    (is (thrown? IllegalArgumentException (sut/start-mcp-server (support/system) config))))
  (support/with-http (support/system) {:host "0.0.0.0" :auth/token "test-credential"}
    (fn [{:keys [port]}]
      (is (= 401 (:status (support/request port support/list-tools))))
      (is (= 200 (:status (support/request port "POST" support/list-tools
                                          {"Authorization" "Bearer test-credential"})))))))

(deftest the-top-level-token-guards-every-call
  (support/with-http (assoc (support/system) :config {:auth/token "test-credential"}) {}
    (fn [{:keys [port]}]
      (is (= 401 (:status (support/request port support/initialize))))
      (is (= 200 (:status (support/request port "POST" support/initialize
                                           {"Authorization" "Bearer test-credential"})))))))
