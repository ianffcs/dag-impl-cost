(ns observability.transport-test-support
  (:require [clojure.data.json :as json]
            [nrepl.core :as nrepl]
            [observability.fakes :as fakes]
            [observability.mcp :as mcp])
  (:import [java.net URI]
           [java.net.http HttpClient HttpRequest HttpRequest$BodyPublishers
            HttpResponse$BodyHandlers]
           [java.time Duration Instant]))

(defonce ^HttpClient client
  (-> (HttpClient/newBuilder) (.connectTimeout (Duration/ofSeconds 2)) .build))

(defn system
  ([] (system {}))
  ([seed]
   (let [store (atom seed) clock (fakes/fake-clock (Instant/parse "2026-11-12T12:00:00Z"))
         now (atom 0)]
     {:clock (:clock clock) :uuids (fakes/fake-uuids)
      :user-run-repository (fakes/fake-repository store)
      :query-functions (:functions (fakes/fake-query-functions store))
      :clock-ms-fn #(deref now) ::now now})))

(def initialize
  {:jsonrpc "2.0" :id 1 :method "initialize"
   :params {:protocolVersion mcp/protocol-version :capabilities {}
            :clientInfo {:name "test" :version "1"}}})
(def list-tools {:jsonrpc "2.0" :id 2 :method "tools/list"})
(defn call-tool [name args]
  {:jsonrpc "2.0" :id 3 :method "tools/call" :params {:name name :arguments args}})

(defn request
  ([port body] (request port "POST" body {}))
  ([port method body headers] (request port method body headers false))
  ([port method body headers fresh?]
   (let [builder (-> (HttpRequest/newBuilder (URI/create (str "http://127.0.0.1:" port "/mcp")))
                     (.timeout (Duration/ofSeconds 4)))
         headers (merge {"Content-Type" "application/json"
                         "Accept" "application/json, text/event-stream"
                         "MCP-Protocol-Version" mcp/protocol-version} headers)]
     (doseq [[k v] headers :when (some? v)] (.header builder k v))
     (.method builder method
              (if (nil? body) (HttpRequest$BodyPublishers/noBody)
                  (HttpRequest$BodyPublishers/ofString
                   (if (string? body) body (json/write-str body)))))
     (let [response (.send (if fresh? (HttpClient/newHttpClient) client)
                           (.build builder) (HttpResponse$BodyHandlers/ofString))
           text (.body response)]
       {:status (.statusCode response) :text text
        :body (when (seq text) (json/read-str text))}))))

(defn with-http [system config f]
  (let [component (mcp/start-mcp-server system config)]
    (try (f component) (finally (mcp/stop-mcp-server component)))))

(defn nrepl-call [port message]
  (with-open [connection (nrepl/connect :host "127.0.0.1" :port port)]
    (let [message (into {} (remove (comp nil? val)) message)
          responses (doall (nrepl/message (nrepl/client connection 1500) message))]
      (json/read-str (:result (first responses))))))
