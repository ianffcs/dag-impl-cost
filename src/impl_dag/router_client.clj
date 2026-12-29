(ns impl-dag.router-client
  "Small Router transport. Catalog reads keep their independent body budget."
  (:require [clojure.string :as str]
            [impl-dag.settings :as settings])
  (:import [java.net URI]
           [java.net.http HttpClient HttpRequest HttpRequest$Builder
            HttpRequest$BodyPublishers HttpResponse$BodyHandlers]
           [java.time Duration]))

(defn base-url [env]
  (str/replace (settings/router-url env) #"/+$" ""))

(defn token [env] (get env "SMALL_ROUTER_API_KEY"))

(defn chat-url [url]
  (-> (or url (base-url {}))
      (str/replace #"/+$" "")
      (str "/v1/chat/completions")))

(defn headers [key]
  (if (and (string? key) (not (str/blank? key)))
    {"Authorization" (str "Bearer " key)} {}))

(defn- send! [{:keys [url headers body timeout-ms]} handler]
  (let [duration (Duration/ofMillis (max 1 (long timeout-ms)))
        client (-> (HttpClient/newBuilder) (.connectTimeout duration) .build)
        builder (reduce (fn [^HttpRequest$Builder b [k v]] (.header b k v))
                        (.timeout (HttpRequest/newBuilder (URI/create url)) duration)
                        headers)
        request (if body
                  (-> builder (.header "Content-Type" "application/json")
                      (.POST (HttpRequest$BodyPublishers/ofString body)))
                  (.GET builder))]
    (.send client (.build request) handler)))

(defn post! [request]
  (let [response (send! request (HttpResponse$BodyHandlers/ofString))]
    {:status (.statusCode response) :body (.body response)}))

(defn get! [url key]
  (let [response (send! {:url url :headers (headers key) :timeout-ms 5000}
                        (HttpResponse$BodyHandlers/ofInputStream))]
    (with-open [body (.body response)]
      (when (not= 200 (.statusCode response))
        (throw (ex-info (str "HTTP " (.statusCode response)) {})))
      (let [bytes (.get (java.util.concurrent.CompletableFuture/supplyAsync
                         (reify java.util.function.Supplier
                           (get [_] (.readNBytes ^java.io.InputStream body 1048577))))
                        5 java.util.concurrent.TimeUnit/SECONDS)]
        (when (> (alength bytes) 1048576)
          (throw (ex-info "router response exceeds 1 MiB" {})))
        (String. bytes java.nio.charset.StandardCharsets/UTF_8)))))
