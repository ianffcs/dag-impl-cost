(ns observability.schema-registry
  "OBS-04: Confluent Schema Registry client via java.net.http.HttpClient.

  Implements the SchemaRegistry protocol from observability.io.
  Uses JDK 21 built-in HttpClient — no extra dependencies."
  (:require [clojure.data.json :as json]
            [observability.io :as io])
  (:import [java.net URI]
           [java.net.http HttpClient HttpRequest$BodyPublishers HttpRequest HttpResponse$BodyHandlers]))

;; ---------------------------------------------------------------------------
;; Helpers
;; ---------------------------------------------------------------------------

(defn- registry-uri
  "Build a Schema Registry URI from base URL and path."
  [base-url path]
  (URI/create (str base-url path)))

(defn- parse-schema-id
  "Extract schema id from a register-schema response body.
  The response is JSON: {\"id\": <int>}."
  [body]
  (let [parsed (json/read-str body :key-fn keyword)]
    (:id parsed)))

(defn- parse-schema-string
  "Extract schema string from a fetch-schema response body.
  The response is JSON: {\"schema\": \"<escaped-json-string>\"}."
  [body]
  (let [parsed (json/read-str body :key-fn keyword)]
    (:schema parsed)))

(defn- set-backward-compatibility!
  "Set BACKWARD compatibility for a subject on the Schema Registry."
  [client schema-registry-url subject]
  (let [body (json/write-str {:compatibility "BACKWARD"})
        uri (URI/create (str schema-registry-url "/config/" subject))
        request (-> (HttpRequest/newBuilder)
                    (.uri uri)
                    (.header "Content-Type" "application/vnd.schemaregistry.v1+json")
                    (.PUT (HttpRequest$BodyPublishers/ofString body))
                    (.build))
        response (.send client request (HttpResponse$BodyHandlers/ofString))]
    (when (not= 200 (.statusCode response))
      (throw (ex-info (str "Failed to set compatibility for subject " subject
                           ": " (.statusCode response))
                      {:type :compatibility-error
                       :subject subject
                       :status (.statusCode response)
                       :body (.body response)})))))

;; ---------------------------------------------------------------------------
;; Confluent Schema Registry client
;; ---------------------------------------------------------------------------

(defn confluent-schema-registry
  "Create a Confluent Schema Registry client.

  `schema-registry-url` — base URL of the Schema Registry (e.g. \"http://localhost:18081\").

  Returns a reify implementing SchemaRegistry protocol.
  Uses java.net.http.HttpClient (JDK 21 built-in).

  register-schema! POSTs to /subjects/<subject>/versions with the Avro schema.
  On first registration (subject doesn't exist), sets BACKWARD compatibility.
  Returns the integer schema id from the response.

  fetch-schema GETs /subjects/<subject>/versions/latest.
  Returns the Avro schema string, or nil on 404."
  [schema-registry-url]
  (let [client (.build (HttpClient/newBuilder))
        registered-subjects (atom #{})]
    (reify
      io/SchemaRegistry
      (register-schema! [_ subject schema]
        (let [body (json/write-str {:schemaType "AVRO" :schema schema})
              uri (registry-uri schema-registry-url (str "/subjects/" subject "/versions"))
              request (-> (HttpRequest/newBuilder)
                          (.uri uri)
                          (.header "Content-Type" "application/vnd.schemaregistry.v1+json")
                          (.POST (HttpRequest$BodyPublishers/ofString body))
                          (.build))
              response (.send client request (HttpResponse$BodyHandlers/ofString))]
          (case (.statusCode response)
            200
            (let [schema-id (parse-schema-id (.body response))]
              ;; Set BACKWARD compatibility on first registration for this subject
              (when (not (@registered-subjects subject))
                (swap! registered-subjects conj subject)
                (set-backward-compatibility! client schema-registry-url subject))
              schema-id)
            409 (throw (ex-info (str "Schema incompatible for subject " subject
                                     ": " (.body response))
                                {:type :schema-incompatible
                                 :subject subject
                                 :status 409}))
            422 (throw (ex-info (str "Invalid schema for subject " subject
                                     ": " (.body response))
                                {:type :invalid-schema
                                 :subject subject
                                 :status 422}))
            (throw (ex-info (str "Schema Registry returned " (.statusCode response)
                                 " for subject " subject)
                            {:type :schema-registry-error
                             :subject subject
                             :status (.statusCode response)
                             :body (.body response)})))))

      (fetch-schema [_ subject]
        (let [uri (registry-uri schema-registry-url (str "/subjects/" subject "/versions/latest"))
              request (-> (HttpRequest/newBuilder)
                          (.uri uri)
                          (.header "Accept" "application/vnd.schemaregistry.v1+json")
                          (.GET)
                          (.build))
              response (.send client request (HttpResponse$BodyHandlers/ofString))]
          (case (.statusCode response)
            200 (parse-schema-string (.body response))
            404 nil
            (throw (ex-info (str "Schema Registry returned " (.statusCode response)
                                 " for subject " subject)
                            {:type :schema-registry-error
                             :subject subject
                             :status (.statusCode response)
                             :body (.body response)}))))))))
