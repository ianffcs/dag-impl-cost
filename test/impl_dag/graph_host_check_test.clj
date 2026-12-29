(ns impl-dag.graph-host-check-test
  (:require [clojure.string :as str]
            [clojure.test :refer [deftest is testing]]
            [impl-dag.graph-server :as server])
  (:import [java.net Socket]))

(def ^:private pass-body "{\"direction\":\"forward\",\"revision_id\":\"r1\",\"settings\":{}}")

(def ^:private routes
  [["GET" "/"] ["GET" "/api/report"] ["GET" "/api/state"] ["GET" "/api/nodes/a"]
   ["POST" "/api/passes"]])

(defn- status
  "Send one request over a plain socket, because HttpClient restricts Host."
  [port [method path version] headers]
  (with-open [socket (doto (Socket. "127.0.0.1" (int port)) (.setSoTimeout 5000))]
    (let [body (if (= "POST" method) pass-body "")
          lines (concat [(str method " " path " " (or version "HTTP/1.1"))]
                        (for [[k v] headers] (str k ": " v))
                        ["Connection: close" "Content-Type: application/json"
                         (str "Content-Length: " (count body)) "" body])]
      (doto (.getOutputStream socket)
        (.write (.getBytes (str/join "\r\n" lines) "UTF-8"))
        (.flush))
      (some->> (slurp (.getInputStream socket)) (re-find #"^HTTP/1\.1 (\d+)") second parse-long))))

(defn- with-server [f]
  (let [calls (atom [])
        callback (fn [k value] (fn [& _] (swap! calls conj k) value))]
    (with-open [handle (server/serve! {:html (callback :html "<html></html>")
                                       :report (callback :report {})
                                       :state (callback :state {})
                                       :node (callback :node {})
                                       :pass (callback :pass {})})]
      (f (:port handle) calls ["X-Graph-Session" (:session-secret handle)]))))

(deftest refuses-hosts-that-are-not-loopback-with-the-bound-port
  (with-server
    (fn [port calls secret]
      (doseq [route routes
              host [(str "evil.test:" port) "evil.test"
                    "localhost" "127.0.0.1" "[::1]"
                    "localhost:" (str "localhost:" (inc port)) (str "127.0.0.1:0" port)
                    (str "localhost.evil.test:" port) (str "evil@localhost:" port)
                    (str "::1:" port) (str "127.0.0.2:" port) ""]]
        (testing (str route " " (pr-str host))
          (is (= 403 (status port route [secret ["Host" host] ["Origin" (str "http://" host)]])))))
      (is (= [] @calls)))))

(deftest refuses-missing-and-repeated-hosts
  (with-server
    (fn [port calls secret]
      (let [origin ["Origin" (str "http://127.0.0.1:" port)]
            host ["Host" (str "127.0.0.1:" port)]]
        (doseq [route routes]
          (is (= 403 (status port (conj route "HTTP/1.0") [secret origin])))
          ;; Recent JDKs answer 400 to these before any handler runs.
          (is (#{400 403} (status port route [secret origin])))
          (is (#{400 403} (status port route [secret origin host ["Host" (str "evil.test:" port)]])))))
      (is (= [] @calls)))))

(deftest accepts-each-loopback-name-with-the-bound-port
  (with-server
    (fn [port calls secret]
      (doseq [route routes
              name ["127.0.0.1" "localhost" "LOCALHOST" "[::1]"]
              :let [host (str name ":" port)]]
        (testing (str route " " host)
          (is (= 200 (status port route [secret ["Host" host] ["Origin" (str "http://" host)]])))))
      (is (= {:html 4 :report 4 :state 4 :node 4 :pass 4} (frequencies @calls))))))

(deftest pass-origin-must-be-a-loopback-origin-with-the-bound-port
  (with-server
    (fn [port calls secret]
      (let [host ["Host" (str "localhost:" port)]]
        (doseq [origin [(str "http://evil.test:" port) "http://localhost" "null"
                        (str "https://localhost:" port) (str "http://localhost:" (inc port))]]
          (is (= 403 (status port ["POST" "/api/passes"] [secret host ["Origin" origin]]))))
        (is (= 403 (status port ["POST" "/api/passes"] [secret host]))))
      (is (= [] @calls)))))
