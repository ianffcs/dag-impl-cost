(ns impl-dag.graph-session-test
  (:require [clojure.data.json :as json]
            [clojure.java.io :as io]
            [clojure.string :as str]
            [clojure.test :refer [deftest is testing]]
            [impl-dag.adaptive-cli :as adaptive-cli]
            [impl-dag.adaptive-fixtures :as fx]
            [impl-dag.graph-server :as server]
            [impl-dag.run-store :as store])
  (:import [java.net URI]
           [java.net.http HttpClient HttpRequest HttpRequest$BodyPublishers HttpResponse$BodyHandlers]))

(def ^:private pass-body "{\"direction\":\"forward\",\"revision_id\":\"r1\",\"settings\":{}}")

(def ^:private protected-routes
  [["GET" "/api/report"] ["GET" "/api/state"] ["GET" "/api/nodes/a"] ["POST" "/api/passes"]])

(defn- request [base [method path] headers]
  (let [builder (.method (HttpRequest/newBuilder (URI/create (str base path))) method
                         (if (= "POST" method)
                           (HttpRequest$BodyPublishers/ofString pass-body)
                           (HttpRequest$BodyPublishers/noBody)))]
    (doseq [[k v] (merge {"Origin" base "Content-Type" "application/json"} headers)]
      (.header builder k v))
    (.send (HttpClient/newHttpClient) (.build builder) (HttpResponse$BodyHandlers/ofString))))

(defn- with-server [f]
  (let [calls (atom [])
        callback (fn [k] (fn [& _] (swap! calls conj k) {"from" (name k)}))]
    (with-open [handle (server/serve! {:html "<html></html>"
                                       :report (callback :report) :state (callback :state)
                                       :node (callback :node) :pass (callback :pass)})]
      (f handle (str "http://127.0.0.1:" (:port handle)) calls))))

(deftest protected-routes-need-the-session-secret
  (with-server
    (fn [{:keys [session-secret]} base calls]
      (doseq [route (conj protected-routes ["GET" "/nope"] ["POST" "/"])
              supplied [nil "" "wrong" (str session-secret "x") (subs session-secret 1)]]
        (testing (str route)
          (let [response (request base route (when supplied {"X-Graph-Session" supplied}))]
            (is (= 401 (.statusCode response)))
            (is (not (str/includes? (.body response) session-secret))))))
      (is (= [] @calls))
      (doseq [route protected-routes]
        (is (= 200 (.statusCode (request base route {"X-Graph-Session" session-secret})))))
      (is (= [:report :state :node :pass] @calls)))))

(deftest each-server-has-its-own-secret-of-at-least-128-bits
  (with-server
    (fn [{first-secret :session-secret} _ _]
      (with-server
        (fn [{second-secret :session-secret} _ _]
          (is (not= first-secret second-secret))
          (is (<= 16 (alength (.decode (java.util.Base64/getUrlDecoder) ^String first-secret)))))))))

(defn- wait-for [f]
  (loop [tries 500]
    (or (f) (when (pos? tries) (Thread/sleep 20) (recur (dec tries))))))

(deftest graph-command-prints-the-only-copy-of-the-secret
  (fx/with-temp-dir
    (fn [dir]
      (let [system (fx/make-system)
            bundle (fx/reviewed (fx/dag-of (fx/node "a" [])) (fx/routing-for "a"))
            run (store/run-store system dir)
            _ (store/update! system run
                             #(assoc % "active_revision" (get bundle "id") "revisions" [bundle]))
            out (java.io.StringWriter.)
            err (java.io.StringWriter.)
            serving (binding [*out* out *err* err]
                      (future (adaptive-cli/dispatch system "graph"
                                                     ["--out-dir" dir
                                                      "--executor-argv" "[\"true\"]"
                                                      "--verifier-argv" "[\"true\"]"])))]
        (try
          (let [printed (wait-for #(try (json/read-str (str out)) (catch Exception _ nil)))
                [_ base secret] (re-matches #"(http://127\.0\.0\.1:\d+)#session=([\w-]+)" (get printed "url"))
                page (.body (request base ["GET" "/"] {}))
                report (request base ["GET" "/api/report"] {"X-Graph-Session" secret})
                saved (slurp (get printed "graph"))]
            (testing "the served page has no run data"
              (is (str/includes? page "loadReport(\"__DAG_REPORT__\")"))
              (is (not (str/includes? page "brief a")))
              (is (not (str/includes? page (get bundle "id")))))
            (testing "the report needs the printed secret"
              (is (= 401 (.statusCode (request base ["GET" "/api/report"] {}))))
              (is (= "brief a" (get-in (json/read-str (.body report)) ["dag" "nodes" 0 "brief"]))))
            (testing "the saved page still embeds its report"
              (is (str/includes? saved "brief a"))
              (is (not (str/includes? saved "__DAG_REPORT__"))))
            (testing "the secret is printed once and saved nowhere"
              (is (= 2 (count (str/split (str out) (re-pattern secret) -1))))
              (is (not (str/includes? (str err page saved (.body report)) secret)))
              (is (not-any? #(str/includes? (slurp %) secret)
                            (filter #(.isFile ^java.io.File %) (file-seq (io/file dir)))))))
          (finally (future-cancel serving)))))))
