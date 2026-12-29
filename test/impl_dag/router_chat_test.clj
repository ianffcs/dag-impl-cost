(ns impl-dag.router-chat-test
  "The shared Small Router chat.  HTTP and sleep are injected: no real waits,
  and no call leaves the machine."
  (:require [clojure.data.json :as json]
            [clojure.string :as str]
            [clojure.test :refer [deftest is testing]]
            [impl-dag.router-chat :as chat]))

(defn- reply [content]
  {:status 200 :body (json/write-str {"model" "m" "choices" [{"message" {"content" content}}]})})

(defn- ask
  "Ask once; `responses` are returned in order, the last one forever, and a
  Throwable is thrown."
  [cfg & responses]
  (let [calls (atom []) sleeps (atom [])
        http (fn [request]
               (swap! calls conj request)
               (let [r (nth responses (dec (count @calls)) (last responses))]
                 (if (instance? Throwable r) (throw r) r)))
        result (try (chat/ask-json! (merge {:http http :sleep-fn #(swap! sleeps conj %)} cfg)
                                    "m" "sys" "user")
                    (catch Exception e {:error e :message (ex-message e)}))]
    (assoc result :calls (count @calls) :sleeps @sleeps)))

(deftest default-waits-are-five-then-ten-seconds
  (let [{:keys [message calls sleeps]} (ask {} {:status 502 :body ""})]
    (is (= ["split router HTTP 502" 3 [5000 10000]] [message calls sleeps]))))

(deftest timeouts-and-transport-failures-are-not-retried
  (doseq [[thrown text] [[(java.net.http.HttpTimeoutException. "t") "split router request timed out after 180s"]
                         [(java.net.ConnectException. "refused") "split router request failed: refused"]]]
    (let [{:keys [error message calls sleeps]} (ask {} thrown)]
      (is (= [text 1 []] [message calls sleeps]))
      (is (false? (:retryable (ex-data error)))))))

(deftest a-key-in-a-transport-error-never-reaches-the-caller
  (let [key "plain\nkey-value"]
    (doseq [[label result]
            {"injected transport" (ask {:api-key key} (ex-info (str "bad " key) {:header key} (Exception. key)))
             ;; The JDK rejects this header, quoting it, before it connects.
             "JDK client" (ask {:api-key key :http nil :url "http://127.0.0.1:1"})}
            :let [{:keys [error message]} result]]
      (testing label
        (is (str/includes? message "[REDACTED]"))
        (is (not (str/includes? (str message (pr-str (ex-data error))) "key-value")))
        (is (nil? (ex-cause error)))))))

(deftest an-interrupt-stops-the-chat-and-keeps-the-flag
  (doseq [[label cfg response] [["in the call" {} (InterruptedException.)]
                                ["in the wait" {:sleep-fn (fn [_] (throw (InterruptedException.)))}
                                 {:status 429 :body ""}]]]
    (testing label
      (let [{:keys [message calls]} (ask cfg response)]
        (is (true? (Thread/interrupted)) "reading the flag also clears it")
        (is (= ["split router request was interrupted" 1] [message calls]))))))

(deftest replies-that-are-not-a-json-object-fail-closed
  (doseq [[response text] [[{:status 200 :body "[]"} "response is not a JSON object"]
                           [{:status 200 :body "x"} "returned malformed JSON"]
                           [{:status 200 :body "{}"} "content is not a string"]
                           [(reply "[1]") "content is not a JSON object"]
                           [(reply "prose") "content is not JSON"]]]
    (let [{:keys [error message calls]} (ask {} response)]
      (is (= [(str "split router " text) 1] [message calls]))
      (is (false? (:retryable (ex-data error))))))
  (is (= {"a" 1} (get (ask {} (reply "Here:\n```json\n{\"a\":1}\n```")) "json"))))
