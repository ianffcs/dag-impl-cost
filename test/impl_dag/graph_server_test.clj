(ns impl-dag.graph-server-test
  (:require [clojure.data.json :as json]
            [clojure.test :refer [deftest is]]
            [impl-dag.graph-server :as server])
  (:import [java.net URI]
           [java.net.http HttpClient HttpRequest HttpRequest$BodyPublishers HttpResponse$BodyHandlers]
           [java.nio.charset StandardCharsets]))

(def ^:private ^:dynamic *session-secret* nil)

(defn- request
  ([base method path] (request base method path nil {}))
  ([base method path body headers]
   (let [builder (-> (HttpRequest/newBuilder (URI/create (str base path)))
                     (.method method (if (nil? body)
                                       (HttpRequest$BodyPublishers/noBody)
                                       (HttpRequest$BodyPublishers/ofString body))))]
     (doseq [[k v] (assoc headers "X-Graph-Session" *session-secret*)] (.header builder k v))
     (.send (HttpClient/newHttpClient) (.build builder)
            (HttpResponse$BodyHandlers/ofString StandardCharsets/UTF_8)))))

(defn- with-server [opts f]
  (let [handle (server/serve! (merge {:port 0
                                      :html (fn [] "<html>graph</html>")
                                      :report (fn [] {})
                                      :state (fn [] {"revision" "r1"})
                                      :node (fn [id] {"id" id})
                                      :pass (fn [payload] {"accepted" payload})}
                                     opts))]
    (try (binding [*session-secret* (:session-secret handle)]
           (f (str "http://127.0.0.1:" (:port handle))))
         (finally (.close ^java.io.Closeable handle)))))

(deftest serves-html-state-and-encoded-node-id
  (with-server {}
    (fn [base]
      (let [html (request base "GET" "/")
            state (request base "GET" "/api/state")
            node (request base "GET" "/api/nodes/a%2Db")
            unsafe (request base "GET" "/api/nodes/a%2Fb")]
        (is (= 200 (.statusCode html)))
        (is (= "<html>graph</html>" (.body html)))
        (is (= 200 (.statusCode state)))
        (is (= {"revision" "r1"} (json/read-str (.body state))))
        (is (= {"id" "a-b"} (json/read-str (.body node))))
        (is (= 400 (.statusCode unsafe)))))))

(deftest post-passes-requires-same-origin-and-json
  (let [seen (atom nil)]
    (with-server {:pass (fn [payload] (reset! seen payload) {"ok" true})}
      (fn [base]
        (let [origin (str base)
              body "{\"direction\":\"forward\",\"revision_id\":\"r2\",\"settings\":{}}"
              headers {"Origin" origin "Content-Type" "application/json; charset=utf-8"}
              accepted (request base "POST" "/api/passes" body headers)
              wrong-origin (request base "POST" "/api/passes" body (assoc headers "Origin" "http://evil.test"))
              wrong-type (request base "POST" "/api/passes" body (assoc headers "Content-Type" "text/plain"))]
          (is (= 200 (.statusCode accepted)))
          (is (= {"direction" "forward" "revision_id" "r2" "settings" {}} @seen))
          (is (= 403 (.statusCode wrong-origin)))
          (is (= 415 (.statusCode wrong-type))))))))

(deftest bounds-json-body-and-rejects-malformed-json
  (with-server {:max-body-bytes 32}
    (fn [base]
      (let [headers {"Origin" base "Content-Type" "application/json"}
            oversized (request base "POST" "/api/passes" (apply str (repeat 40 "x")) headers)
            malformed (request base "POST" "/api/passes" "{" headers)]
        (is (= 413 (.statusCode oversized)))
        (is (= 400 (.statusCode malformed)))))))

(deftest unknown-and-unsafe-paths-are-client-errors
  (with-server {}
    (fn [base]
      (is (= 404 (.statusCode (request base "GET" "/nope"))))
      (is (= 400 (.statusCode (request base "GET" "/api/nodes/%2e%2e%2fsecret")))))))
