(ns observability.mcp
  "Stateless MCP 2025-06-18 Streamable HTTP at /mcp; JSON responses, no SSE."
  (:require [clojure.string :as str]
            [observability.operations :as ops]
            [observability.transport-security :as security]
            [observability.wire :as wire])
  (:import [com.sun.net.httpserver HttpServer HttpExchange HttpHandler]
           [java.io ByteArrayOutputStream]
           [java.net InetSocketAddress]
           [java.util.concurrent ThreadPoolExecutor TimeUnit ArrayBlockingQueue
            ThreadPoolExecutor$CallerRunsPolicy]))

(def protocol-version "2025-06-18")
(def ^:private max-body-bytes (* 1024 1024))

(defn- rpc-error [id code message]
  {:jsonrpc "2.0" :id id :error {:code code :message message}})

(defn- reply! [^HttpExchange exchange status body]
  (let [bytes (when (some? body) (.getBytes ^String (wire/encode body) "UTF-8"))]
    (try
      (if (nil? body)
        (.sendResponseHeaders exchange status -1)
        (do
          (.set (.getResponseHeaders exchange) "Content-Type" "application/json")
          (.sendResponseHeaders exchange status (alength bytes))
          (with-open [out (.getResponseBody exchange)] (.write out bytes))))
      (finally (.close exchange)))))

(defn- header [^HttpExchange exchange k]
  (.getFirst (.getRequestHeaders exchange) k))

(defn- mime [s]
  (some-> s (str/split #";" 2) first str/trim str/lower-case))

(defn- accepts-mcp? [s]
  (let [types (into #{} (keep (fn [part]
                               (let [[media & options] (str/split part #";")]
                                 (when-not (some #(re-matches #"(?i)\s*q=0(?:\.0*)?\s*" %) options)
                                   (str/lower-case (str/trim media))))))
                    (str/split (or s "") #","))]
    (every? types ["application/json" "text/event-stream"])))

(defn- read-request [^HttpExchange exchange]
  (let [out (ByteArrayOutputStream.) buffer (byte-array 8192)]
    (with-open [in (.getRequestBody exchange)]
      (loop [total 0]
        (let [n (.read in buffer)]
          (when (pos? n)
            (when (> (+ total n) max-body-bytes)
              (throw (ex-info "request too large" {:status 413 :rpc-code -32600})))
            (.write out buffer 0 n)
            (recur (+ total n))))))
    (try (wire/decode (.toString out "UTF-8"))
         (catch Exception _
           (throw (ex-info "invalid JSON" {:status 400 :rpc-code -32700}))))))

(defn- valid-envelope? [request]
  (and (map? request)
       (= "2.0" (get request "jsonrpc"))
       (string? (get request "method"))
       (or (not (contains? request "params")) (map? (get request "params")))
       (or (not (contains? request "id"))
           (string? (get request "id")) (integer? (get request "id")))))

(defn- keyword-params [params]
  ;; Only protocol fields are interned, never arbitrary client object keys.
  (reduce (fn [out key]
            (if (contains? params (name key))
              (assoc out key (get params (name key))) out))
          {} [:protocolVersion :capabilities :clientInfo :cursor :pageSize :name :arguments]))

(defn- invoke-request [system context request]
  (let [id (get request "id") method (get request "method")
        params (keyword-params (get request "params" {}))
        response (fn [body] {:jsonrpc "2.0" :id id :result body})]
    (case method
      "initialize"
      (if (and (= protocol-version (:protocolVersion params))
               (map? (:clientInfo params))
               (string? (get (:clientInfo params) "name"))
               (string? (get (:clientInfo params) "version"))
               (map? (:capabilities params)))
        (response {:protocolVersion protocol-version
                   :capabilities {:tools {}}
                   :serverInfo {:name "observability-mcp" :version "1"}})
        (rpc-error id -32602 "unsupported protocol version or invalid initialization"))
      "tools/list"
      (try (response (wire/tool-page params))
           (catch clojure.lang.ExceptionInfo _ (rpc-error id -32602 "invalid pagination")))
      "tools/call"
      (if-not (and (string? (:name params)) (ops/known-operation? (:name params)))
        (rpc-error id -32602 "unknown tool")
        (let [result (wire/call system (:name params) (get params :arguments {}) context)]
          (response {:content [{:type "text" :text (wire/encode result)}]
                     :structuredContent result :isError (not (get result "ok?"))})))
      (rpc-error id -32601 "method not found"))))

(defn- process! [exchange system context]
  (let [request (read-request exchange)
        version (header exchange "MCP-Protocol-Version")]
    (cond
      (not (valid-envelope? request))
      (reply! exchange 400 (rpc-error nil -32600 "invalid JSON-RPC request"))

      (and (not= "initialize" (get request "method")) (nil? version))
      (reply! exchange 400 (rpc-error (get request "id") -32600 "missing MCP-Protocol-Version"))

      ;; Notifications never execute operation handlers, including tools/call.
      (not (contains? request "id")) (reply! exchange 202 nil)

      :else (reply! exchange 200 (invoke-request system context request)))))

(defn- handler [system config]
  (let [token (security/auth-token system config)
        authenticate (security/authenticator system config)
        allowed-origins (set (:allowed-origins config))
        limit! (security/rate-limiter system config)]
    (reify HttpHandler
      (handle [_ exchange]
        (try
          (let [origin (header exchange "Origin")
                authorization (header exchange "Authorization")
                supplied (when (and authorization (str/starts-with? authorization "Bearer "))
                           (subs authorization 7))
                context (authenticate supplied)
                version (header exchange "MCP-Protocol-Version")]
            (cond
              (not= "/mcp" (.getPath (.getRequestURI ^HttpExchange exchange)))
              (reply! exchange 404 nil)
              (and origin (not (contains? allowed-origins origin)))
              (reply! exchange 403 (rpc-error nil -32000 "origin rejected"))
              (nil? context)
              (do (.set (.getResponseHeaders ^HttpExchange exchange) "WWW-Authenticate" "Bearer")
                  (reply! exchange 401 (rpc-error nil -32000 "authentication required")))
              (not= "POST" (.getRequestMethod ^HttpExchange exchange))
              (do (.set (.getResponseHeaders ^HttpExchange exchange) "Allow" "POST")
                  (reply! exchange 405 nil))
              (not= "application/json" (mime (header exchange "Content-Type")))
              (reply! exchange 415 (rpc-error nil -32600 "application/json required"))
              (not (accepts-mcp? (header exchange "Accept")))
              (reply! exchange 406 (rpc-error nil -32600 "MCP response types required"))
              (and version (not= version protocol-version))
              (reply! exchange 400 (rpc-error nil -32600 "unsupported MCP-Protocol-Version"))
              :else
              (let [client (cond
                             (:user-id context) [:user (:user-id context)]
                             token :authenticated
                             :else (.getHostAddress (.getAddress (.getRemoteAddress ^HttpExchange exchange))))
                    limit (limit! client)]
                (if (:allowed? limit)
                  (process! exchange system context)
                  (do (.set (.getResponseHeaders ^HttpExchange exchange) "Retry-After"
                            (str (max 1 (long (Math/ceil (/ (:retry-after-ms limit) 1000.0))))))
                      (reply! exchange 429 (rpc-error nil -32000 "rate limit exceeded")))))))
          (catch clojure.lang.ExceptionInfo e
            (let [{:keys [status rpc-code]} (ex-data e)]
              (reply! exchange (or status 500)
                      (rpc-error nil (or rpc-code -32603)
                                 (if status (.getMessage e) "internal error")))))
          (catch Exception _
            (try (reply! exchange 500 (rpc-error nil -32603 "internal error"))
                 (catch Exception _ (.close ^HttpExchange exchange)))))))))

(defn start-mcp-server [system config]
  (let [config (or config {})
        _ (security/auth-token system config)
        address (security/bind-address system config)
        request-handler (handler system config)
        executor (ThreadPoolExecutor. 8 8 0 TimeUnit/MILLISECONDS
                                      (ArrayBlockingQueue. 64)
                                      (ThreadPoolExecutor$CallerRunsPolicy.))
        server (HttpServer/create)
        closed? (atom false)
        close! (fn []
                 (when (compare-and-set! closed? false true)
                   (.stop server 0)
                   (.shutdownNow executor)
                   (when-not (.awaitTermination executor 5 TimeUnit/SECONDS)
                     (throw (ex-info "HTTP executor did not stop" {})))))]
    (try
      (.bind server (InetSocketAddress. address (int (or (:port config) 0))) 64)
      (.setExecutor server executor)
      (.createContext server "/mcp" request-handler)
      (.start server)
      {:server server :port (.getPort (.getAddress server)) :close close!
       :closeable (reify java.lang.AutoCloseable (close [_] (close!)))}
      (catch Exception e
        (try (close!) (catch Exception cleanup (.addSuppressed e cleanup)))
        (throw e)))))

(defn stop-mcp-server [component] ((:close component)))
