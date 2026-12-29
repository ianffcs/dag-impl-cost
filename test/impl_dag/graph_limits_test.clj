(ns impl-dag.graph-limits-test
  (:require [clojure.string :as str]
            [clojure.test :refer [deftest is testing]]
            [impl-dag.graph-server :as server])
  (:import [java.net Socket SocketException URI]
           [java.net.http HttpClient HttpRequest HttpRequest$BodyPublishers HttpResponse$BodyHandlers]
           [java.time Duration]))

(def ^:private pass-body "{\"direction\":\"forward\",\"revision_id\":\"r1\",\"settings\":{}}")

(defn- with-server [opts f]
  (with-open [handle (server/serve! (merge {:html "<html></html>"
                                            :report (constantly {}) :state (constantly {})
                                            :node (constantly {}) :pass (constantly {})}
                                           opts))]
    (f handle)))

(defn- status
  ([handle method path] (status handle method path (:session-secret handle)))
  ([{:keys [port]} method path secret]
   (let [base (str "http://127.0.0.1:" port)
         request (-> (HttpRequest/newBuilder (URI/create (str base path)))
                     (.timeout (Duration/ofSeconds 5))
                     (.header "Origin" base)
                     (.header "Content-Type" "application/json")
                     (.header "X-Graph-Session" secret)
                     (.method method (if (= "POST" method)
                                       (HttpRequest$BodyPublishers/ofString pass-body)
                                       (HttpRequest$BodyPublishers/noBody)))
                     (.build))]
     (.statusCode (.send (HttpClient/newHttpClient) request (HttpResponse$BodyHandlers/discarding))))))

(defn- open-stalled
  "Open a connection that sends the given lines and then nothing more."
  ^Socket [{:keys [port]} & lines]
  (let [socket (doto (Socket. "127.0.0.1" (int port)) (.setSoTimeout 5000))]
    (doto (.getOutputStream socket)
      (.write (.getBytes (str/join "\r\n" lines) "UTF-8"))
      (.flush))
    socket))

(defn- stalled-pass [{:keys [port session-secret] :as handle}]
  (open-stalled handle "POST /api/passes HTTP/1.1" (str "Host: 127.0.0.1:" port)
                (str "Origin: http://127.0.0.1:" port) (str "X-Graph-Session: " session-secret)
                "Content-Type: application/json" (str "Content-Length: " (count pass-body)) ""
                (subs pass-body 0 10)))

(defn- closed-by-server? [^Socket socket]
  (try (slurp (.getInputStream socket)) true
       (catch SocketException _ true)
       (catch java.net.SocketTimeoutException _ false)))

(deftest a-stalled-body-does-not-block-another-client
  (with-server {:max-threads 2 :read-timeout-ms 60000}
    (fn [handle]
      (with-open [_ (stalled-pass handle)]
        (is (= 200 (status handle "GET" "/api/state")))))))

(deftest the-read-deadline-frees-every-stalled-thread
  (let [passes (atom 0)]
    (with-server {:max-threads 1 :read-timeout-ms 200 :pass (fn [_] (swap! passes inc) {})}
      (fn [{:keys [port session-secret] :as handle}]
        (let [host (str "Host: 127.0.0.1:" port)]
          (doseq [[stall open] {"half a body" #(stalled-pass handle)
                                "half the headers" #(open-stalled handle "GET / HTTP/1.1" "Host: 127")
                                "a refused request without its body"
                                #(open-stalled handle "POST /api/passes HTTP/1.1" host
                                               "Content-Length: 10" "" "")
                                "a read without its body"
                                #(open-stalled handle "GET /api/state HTTP/1.1" host
                                               (str "X-Graph-Session: " session-secret)
                                               "Content-Length: 10" "" "")}]
            (testing stall
              (with-open [socket ^Socket (open)]
                (is (= 200 (status handle "GET" "/api/state")))
                (is (closed-by-server? socket))))))
        (is (zero? @passes))
        (is (= 200 (status handle "POST" "/api/passes")))))))

(deftest a-client-that-does-not-read-its-response-loses-its-thread
  (let [large (apply str (repeat 20000000 "x"))]
    (with-server {:max-threads 1 :write-timeout-ms 200 :report (constantly large)}
      (fn [{:keys [port session-secret] :as handle}]
        (with-open [_ (open-stalled handle "GET /api/report HTTP/1.1" (str "Host: 127.0.0.1:" port)
                                    (str "X-Graph-Session: " session-secret) "" "")]
          (is (= 200 (status handle "GET" "/api/state"))))))))

(deftest the-read-deadline-does-not-interrupt-a-slow-callback
  (let [slow (fn [& _] (Thread/sleep 400) {})]
    (with-server {:read-timeout-ms 100 :state slow :pass slow}
      (fn [handle]
        (is (= 200 (status handle "GET" "/api/state")))
        (is (= 200 (status handle "POST" "/api/passes")))))))

(deftest requests-over-the-rate-get-429-until-the-next-window
  (let [now (atom 0)
        passes (atom 0)]
    (with-server {:clock-ms-fn #(deref now) :max-reads-per-minute 3 :max-passes-per-minute 1
                  :pass (fn [_] (swap! passes inc) {})}
      (fn [handle]
        (dotimes [_ 5]
          (is (= 401 (status handle "GET" "/api/state" "wrong")))
          (is (= 401 (status handle "POST" "/api/passes" "wrong"))))
        (is (= [200 429] (repeatedly 2 #(status handle "POST" "/api/passes"))))
        (is (= [200 200 200 429] (repeatedly 4 #(status handle "GET" "/api/state"))))
        (is (= 1 @passes))
        (reset! now 60000)
        (is (= 200 (status handle "POST" "/api/passes")))
        (is (= 200 (status handle "GET" "/api/state")))))))

(deftest default-limits-allow-a-minute-of-polling-from-several-tabs
  (with-server {:clock-ms-fn (constantly 0)}
    (fn [handle]
      (is (= {200 150} (frequencies (repeatedly 150 #(status handle "GET" "/api/state"))))))))

(deftest limits-must-be-positive-integers
  (doseq [option [:max-body-bytes :max-threads :max-reads-per-minute :max-passes-per-minute
                  :read-timeout-ms :write-timeout-ms]
          value [0 -1 1.5 "1"]]
    (is (thrown-with-msg? clojure.lang.ExceptionInfo #"must be a positive integer"
                          (with-server {option value} (constantly nil))))))

(deftest closing-the-server-leaves-no-thread-running
  (let [threads #(set (filter (fn [^Thread t] (.isAlive t)) (keys (Thread/getAllStackTraces))))
        started (atom nil)
        client (atom nil)
        before (threads)]
    (with-server {}
      (fn [handle]
        (reset! client (stalled-pass handle))
        (Thread/sleep 200)
        (reset! started (remove before (threads)))))
    (is (<= 2 (count @started)))
    (is (every? (fn [^Thread t] (.join t 2000) (not (.isAlive t))) @started))
    (.close ^Socket @client)))
