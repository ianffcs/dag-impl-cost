(ns observability.nrepl-ops
  "A purpose-built nREPL surface: operation listing/calling, never evaluation."
  (:require [nrepl.server :as server]
            [nrepl.transport :as transport]
            [observability.operations :as ops]
            [observability.transport-security :as security]
            [observability.wire :as wire]))

(def ^:private max-arguments-bytes (* 1024 1024))

(defn- error-result [code message]
  {"ok?" false "error" {"code" code "message" message}})

(defn- arguments [message]
  (let [raw (get message :arguments "{}")]
    (cond
      (string? raw)
      (if (> (alength (.getBytes ^String raw "UTF-8")) max-arguments-bytes)
        (throw (ex-info "arguments too large" {}))
        (wire/decode raw))
      (map? raw)
      (if (> (alength (.getBytes ^String (wire/encode raw) "UTF-8")) max-arguments-bytes)
        (throw (ex-info "arguments too large" {})) raw)
      :else (throw (ex-info "arguments must be JSON or a map" {})))))

(defn start-nrepl-server [system config]
  (let [config (or config {})
        token (security/auth-token system config)
        authenticate (security/authenticator system config)
        address (security/bind-address system config)
        limit! (security/rate-limiter system config)
        handler
        (fn [{:keys [op id transport] :as message}]
          (let [context (authenticate (:auth-token message))
                result
                (cond
                  (nil? context)
                  (error-result "unauthorized" "authentication required")
                  (not (:allowed? (limit! (cond
                                              (:user-id context) [:user (:user-id context)]
                                              token :authenticated
                                              :else :local))))
                  (error-result "rate-limit" "rate limit exceeded")
                  (= op "observability/op-list")
                  (try
                    {"ok?" true "result"
                     (wire/value (wire/tool-page
                                  (cond-> {}
                                    (:cursor message) (assoc :cursor (:cursor message))
                                    (:page-size message) (assoc :pageSize (:page-size message)))))}
                    (catch Exception _ (error-result "validation" "invalid pagination")))
                  (= op "observability/op-call")
                  (if-not (and (string? (:name message)) (ops/known-operation? (:name message)))
                    (error-result "unknown-operation" "unknown operation")
                    (try (wire/call system (:name message) (arguments message) context)
                         (catch Exception _ (error-result "validation" "invalid arguments"))))
                  :else (error-result "unknown-op" "unsupported nREPL op"))]
            (transport/send transport
                            (cond-> {:status #{"done"} :result (wire/encode result)}
                              id (assoc :id id)))))
        started (server/start-server :bind (.getHostAddress address)
                                     :port (or (:port config) 0)
                                     :handler handler)
        closed? (atom false)
        close! (fn [] (when (compare-and-set! closed? false true)
                       (server/stop-server started)))]
    {:server started :port (:port started) :close close!
     :closeable (reify java.lang.AutoCloseable (close [_] (close!)))}))

(defn stop-nrepl-server [component] ((:close component)))
