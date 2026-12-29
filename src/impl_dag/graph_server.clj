(ns impl-dag.graph-server
  "Loopback HTTP transport for the adaptive DAG graph UI."
  (:require [clojure.data.json :as json]
            [clojure.string :as str]
            [observability.transport-security :as security])
  (:import [com.sun.net.httpserver HttpExchange HttpHandler HttpServer]
           [java.io ByteArrayOutputStream Closeable InputStream]
           [java.net InetSocketAddress URLDecoder]
           [java.nio.charset StandardCharsets]
           [java.security SecureRandom]
           [java.util Base64]
           [java.util.concurrent Executor ExecutorService Executors ScheduledExecutorService
            TimeUnit]))

(def ^:private default-limits
  {:max-body-bytes (* 64 1024)
   :max-threads 16
   :max-reads-per-minute 600
   :max-passes-per-minute 10
   :read-timeout-ms 5000
   :write-timeout-ms 30000})

(defrecord ServerHandle [port address server executor timer session-secret closed?]
  Closeable
  (close [_]
    (when (compare-and-set! closed? false true)
      (.stop ^HttpServer server 0)
      (.shutdownNow ^ExecutorService executor)
      (.awaitTermination ^ExecutorService executor 1 TimeUnit/SECONDS)
      (.shutdownNow ^ExecutorService timer)))
  clojure.lang.IDeref
  (deref [_] {:port port :address address :server server}))

(defn- new-session-secret []
  (let [bytes (byte-array 32)]
    (.nextBytes (SecureRandom.) bytes)
    (.encodeToString (.withoutPadding (Base64/getUrlEncoder)) bytes)))

(defn- invoke-value [x & args]
  (if (ifn? x) (apply x args) x))

(defn- send! [^HttpExchange exchange status content-type body]
  (let [bytes (.getBytes (str body) StandardCharsets/UTF_8)]
    (.set (.getResponseHeaders exchange) "Content-Type" content-type)
    (.set (.getResponseHeaders exchange) "X-Content-Type-Options" "nosniff")
    (.sendResponseHeaders exchange (int status) (long (alength bytes)))
    (with-open [out (.getResponseBody exchange)] (.write out bytes))))

(defn- json! [exchange status value]
  (send! exchange status "application/json; charset=utf-8" (json/write-str value)))

(defn- error! [exchange status message]
  (json! exchange status {"error" message}))

(defn- read-bounded [^InputStream in limit]
  (let [buffer (byte-array 4096)
        out (ByteArrayOutputStream.)]
    (loop [total 0]
      (let [n (.read in buffer)]
        (if (neg? n)
          (.toString out "UTF-8")
          (let [next-total (+ total n)]
            (when (> next-total limit)
              (throw (ex-info "request body too large" {:status 413})))
            (.write out buffer 0 n)
            (recur next-total)))))))

(defn- decode-path-segment [segment]
  (when (or (str/blank? segment) (re-find #"%(?![0-9A-Fa-f]{2})" segment))
    (throw (ex-info "invalid node id path" {:status 400})))
  (let [decoded (URLDecoder/decode (str/replace segment "+" "%2B") "UTF-8")]
    (when (or (str/blank? decoded)
              (str/includes? decoded "/")
              (str/includes? decoded "\\")
              (some #{"." ".."} (str/split decoded #"/")))
      (throw (ex-info "invalid node id path" {:status 400})))
    decoded))

(defn- loopback-authorities [^HttpExchange exchange]
  (let [port (.getPort (.getLocalAddress exchange))]
    (into #{} (map #(str % ":" port)) ["127.0.0.1" "localhost" "[::1]"])))

(defn- loopback-host? [^HttpExchange exchange]
  (let [hosts (.get (.getRequestHeaders exchange) "Host")]
    (and (= 1 (count hosts))
         (contains? (loopback-authorities exchange) (str/lower-case (first hosts))))))

(defn- loopback-origin? [^HttpExchange exchange]
  (let [origin (.getFirst (.getRequestHeaders exchange) "Origin")]
    (and origin
         (contains? (into #{} (map #(str "http://" %)) (loopback-authorities exchange))
                    (str/lower-case origin)))))

(defn- content-type-json? [^HttpExchange exchange]
  (let [value (some-> (.getRequestHeaders exchange) (.getFirst "Content-Type"))]
    (and value (= "application/json" (-> value (str/split #";" 2) first str/trim str/lower-case)))))

(defn- session-authorized? [session-secret ^HttpExchange exchange]
  (security/authorized? session-secret
                        (.getFirst (.getRequestHeaders exchange) "X-Graph-Session")))

(defn- thread-deadlines
  "Return a function that gives the calling thread a deadline `ms` from now in
  place of its previous one, or none when `ms` is nil. A missed deadline
  interrupts the thread, which closes the connection it is blocked on."
  [^ScheduledExecutorService timer]
  (let [current (atom {})]
    (fn [ms]
      (let [worker (Thread/currentThread)
            token (Object.)]
        (locking current
          (Thread/interrupted)
          (swap! current assoc worker token))
        (when ms
          (.schedule timer
                     ^Runnable (fn []
                                 (locking current
                                   (when (identical? token (get @current worker))
                                     (.interrupt worker))))
                     (long ms) TimeUnit/MILLISECONDS))))))

(defn- deadline-executor
  "Run each request on `pool` with a deadline for reading it."
  [^ExecutorService pool set-deadline! read-timeout-ms]
  (reify Executor
    (execute [_ request]
      (.execute pool (fn []
                       (set-deadline! read-timeout-ms)
                       (try (.run ^Runnable request)
                            (finally (set-deadline! nil))))))))

(defn- session-rate-limit
  "Count passes apart from reads. Only callers with the session secret are
  counted, so nobody else can use up the operator's quota."
  [{:keys [clock-ms-fn max-reads-per-minute max-passes-per-minute]}]
  (let [limiter #(security/rate-limiter {} {:clock-ms-fn clock-ms-fn
                                            :rate-limit {:max-requests %}})
        limit-reads! (limiter max-reads-per-minute)
        limit-passes! (limiter max-passes-per-minute)]
    (fn [method]
      (:allowed? ((if (= method "POST") limit-passes! limit-reads!) :session)))))

(defn- handle-request
  [callbacks {:keys [session-secret allow-request? set-deadline! max-body-bytes write-timeout-ms]}
   ^HttpExchange exchange]
  (let [method (.getRequestMethod exchange)
        path (.getRawPath (.getRequestURI exchange))
        read-body #(read-bounded (.getRequestBody exchange) max-body-bytes)
        run-callback (fn [k & args]
                       (read-body)
                       (set-deadline! nil)
                       (try (apply invoke-value (get callbacks k) args)
                            (finally (set-deadline! write-timeout-ms))))]
    (cond
      (not (loopback-host? exchange))
      (error! exchange 403 "loopback Host with the server port required")

      (and (= method "GET") (= path "/"))
      (send! exchange 200 "text/html; charset=utf-8" (run-callback :html))

      (not (session-authorized? session-secret exchange))
      (error! exchange 401 "graph session secret required")

      (not (allow-request? method))
      (error! exchange 429 "too many requests")

      (and (= method "GET") (= path "/api/report"))
      (json! exchange 200 (run-callback :report))

      (and (= method "GET") (= path "/api/state"))
      (json! exchange 200 (run-callback :state))

      (and (= method "GET") (str/starts-with? path "/api/nodes/"))
      (let [suffix (subs path (count "/api/nodes/"))]
        (when (or (empty? suffix) (str/includes? suffix "/"))
          (throw (ex-info "invalid node id path" {:status 400})))
        (let [node-id (decode-path-segment suffix)
              result (run-callback :node node-id)]
          (if (nil? result) (error! exchange 404 "node not found") (json! exchange 200 result))))

      (and (= method "POST") (= path "/api/passes"))
      (cond
        (not (loopback-origin? exchange)) (error! exchange 403 "same-origin request required")
        (not (content-type-json? exchange)) (error! exchange 415 "application/json required")
        :else
        (let [body (read-body)
              payload (try (json/read-str body)
                           (catch Exception _ (throw (ex-info "malformed JSON request" {:status 400}))))]
          (when-not (and (map? payload)
                         (string? (get payload "direction"))
                         (string? (get payload "revision_id"))
                         (map? (get payload "settings")))
            (throw (ex-info "request must contain direction, revision_id, and settings" {:status 400})))
          (json! exchange 200 (run-callback :pass payload))))

      :else (error! exchange 404 "not found"))))

(defn serve!
  "Start the service. Callbacks are `:html` (string or zero-arg fn), `:report`
  and `:state` (zero-arg fns), `:node` (decoded ID -> JSON value), and `:pass` (parsed
  {direction, revision_id, settings} -> JSON value). Options include `:port`
  (default 0), `:backlog`, `:max-body-bytes`, `:max-threads`,
  `:max-reads-per-minute`, `:max-passes-per-minute`, `:read-timeout-ms` for
  receiving a request, and `:write-timeout-ms` for sending its response.
  Returns a Closeable map with `:port`, `:address`, `:server`, and
  `:session-secret`.

  Every route except `GET /` requires the secret in the X-Graph-Session header,
  so `:html` must not contain run data."
  [{:keys [port backlog] :or {port 0 backlog 64} :as callbacks}]
  (doseq [k [:html :report :state :node :pass]]
    (when-not (contains? callbacks k)
      (throw (ex-info (str "missing graph server callback: " (name k)) {:callback k}))))
  (when-not (and (integer? port) (<= 0 port 65535))
    (throw (ex-info "port must be an integer from 0 to 65535" {:port port})))
  (let [{:keys [max-threads read-timeout-ms] :as limits}
        (merge default-limits (select-keys callbacks (keys default-limits)))
        _ (doseq [[k v] limits]
            (when-not (and (integer? v) (pos? v))
              (throw (ex-info (str (name k) " must be a positive integer") {k v}))))
        server (HttpServer/create (InetSocketAddress. "127.0.0.1" (int port)) (int backlog))
        executor (Executors/newFixedThreadPool (int max-threads))
        timer (Executors/newSingleThreadScheduledExecutor)
        set-deadline! (thread-deadlines timer)
        session-secret (new-session-secret)
        options (assoc limits
                       :session-secret session-secret
                       :set-deadline! set-deadline!
                       :allow-request? (session-rate-limit
                                        (assoc limits :clock-ms-fn (:clock-ms-fn callbacks))))]
    (.setExecutor server (deadline-executor executor set-deadline! read-timeout-ms))
    (.createContext server "/"
                    (reify HttpHandler
                      (handle [_ exchange]
                        (try
                          (handle-request callbacks options exchange)
                          (catch clojure.lang.ExceptionInfo e
                            (let [{:keys [status stale overlap] :as data} (ex-data e)]
                              (cond
                                status (error! exchange (int status) (ex-message e))
                                (or stale overlap) (error! exchange 409 (ex-message e))
                                (:graph/error data) (error! exchange 400 (ex-message e))
                                :else (error! exchange 500 "internal server error"))))
                          (catch Exception _
                            (error! exchange 500 "internal server error"))
                          (finally (.close exchange))))))
    (.start server)
    (let [address (.getAddress server)]
      (->ServerHandle (.getPort address) address server executor timer session-secret (atom false)))))
