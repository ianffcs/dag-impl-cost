(ns observability.transport-security
  "Shared transport authentication, bind validation and bounded rate limits."
  (:require [clojure.string :as str]
            [observability.io :as io])
  (:import [java.net InetAddress]
           [java.security MessageDigest]))

(defn- valid-token [token]
  (when (and (some? token)
             (not (and (string? token) (not (str/blank? token))
                       (not (re-find #"\s" token)))))
    (throw (IllegalArgumentException. "auth/token must be a non-empty token string")))
  token)

(defn auth-token
  "The validated shared token from the transport `config`, else from the
  system's :config; nil when neither names one."
  [system config]
  (let [{system-config :config} system]
    (valid-token (:auth/token (if (contains? config :auth/token) config system-config)))))

(defn authorized? [expected supplied]
  (or (nil? expected)
      (and (string? supplied)
           (MessageDigest/isEqual (.getBytes ^String expected "UTF-8")
                                  (.getBytes ^String supplied "UTF-8")))))

(defn owner?
  "True when `user-id` names a user. Runs recorded without one are stored with
  a null, blank or \"unknown\" owner, so none of those can be an identity."
  [user-id]
  (and (string? user-id)
       (not (contains? #{"" "unknown"} (str/lower-case (str/trim user-id))))))

(defn auth-tokens
  "The validated map of token to user id from the transport `config`, else from
  the system's :config; nil in single-user mode. Errors never quote a token."
  [system config]
  (let [{system-config :config} system]
    (when-let [source (some #(when (contains? % :auth/tokens) %) [config system-config])]
      (let [tokens (:auth/tokens source)]
        (when-not (and (map? tokens) (seq tokens))
          (throw (IllegalArgumentException. "auth/tokens must be a non-empty map of token to user id")))
        (when (or (:auth/token config) (:auth/token system-config))
          (throw (IllegalArgumentException. "configure either auth/token or auth/tokens, not both")))
        (doseq [[token user-id] tokens]
          (when (nil? token)
            (throw (IllegalArgumentException. "auth/tokens must not contain a null token")))
          (valid-token token)
          (when-not (owner? user-id)
            (throw (IllegalArgumentException.
                    "auth/tokens user ids must be non-blank strings other than \"unknown\""))))
        tokens))))

(defn authenticator
  "Return (fn [supplied-token]) giving the caller's context, or nil to reject.
  With a token map the context is {:user-id <the token's user>}. Otherwise the
  service is in single-user mode, {:single-user? true}: one optional shared
  token grants every operation on every user's data."
  [system config]
  (if-let [tokens (auth-tokens system config)]
    (fn [supplied]
      (reduce-kv (fn [context token user-id]
                   (if (authorized? token supplied) {:user-id user-id} context))
                 nil tokens))
    (let [token (auth-token system config)]
      (fn [supplied]
        (when (authorized? token supplied) {:single-user? true})))))

(defn bind-address [system config]
  (let [resolve-address (or (:resolve-address system)
                            #(InetAddress/getByName %))
        address (resolve-address (or (:host config) "127.0.0.1"))]
    (when (and (not (.isLoopbackAddress ^InetAddress address))
               (nil? (auth-token system config))
               (nil? (auth-tokens system config)))
      (throw (IllegalArgumentException. "non-loopback bind requires authentication")))
    address))

(defn clock-ms [system config]
  (or (:clock-ms-fn config)
      (:clock-ms-fn system)
      (when-let [clock (:clock system)]
        #(.toEpochMilli ^java.time.Instant (io/now clock)))
      #(System/currentTimeMillis)))

(defn rate-limiter
  "A server-wide fixed window with bounded client tracking.
  Existing quotas survive new connections; an exhausted client capacity
  rejects new clients rather than evicting active quotas."
  [system config]
  (let [{:keys [max-requests window-ms max-clients]
         :or {max-requests 100 window-ms 60000 max-clients 1024}}
        (:rate-limit config)
        now-fn (clock-ms system config)
        state (atom {:window nil :clients {}})]
    (doseq [n [max-requests window-ms max-clients]]
      (when-not (and (integer? n) (pos? n))
        (throw (IllegalArgumentException. "rate limits must be positive integers"))))
    (when-not (fn? now-fn)
      (throw (IllegalArgumentException. "clock-ms-fn must be a function")))
    (fn [client]
      (locking state
        (let [now (long (now-fn))
              window (quot now window-ms)
              clients (if (= window (:window @state)) (:clients @state) {})
              used (get clients client 0)
              full? (and (not (contains? clients client))
                         (>= (count clients) max-clients))
              next-count (min (inc used) (inc max-requests))]
          (reset! state {:window window
                         :clients (if full? clients (assoc clients client next-count))})
          {:allowed? (and (not full?) (<= next-count max-requests))
           :retry-after-ms (- (* (inc window) window-ms) now)})))))
