(ns impl-dag.router-chat
  "One JSON chat completion through the Small Router: bounded retries, one
  timeout per call, credential redaction, strict JSON.  Transport only: replies
  are untrusted text for the caller to validate, never a decision-backend
  answer, and this namespace is not a decision backend (decision A16)."
  (:require [clojure.data.json :as json]
            [clojure.string :as str]
            [impl-dag.errors :as errors]
            [impl-dag.redaction :as redaction]
            [impl-dag.router-client :as router]))

(defn redact
  "Text without credentials: the configured key verbatim, then known shapes."
  [api-key text]
  (let [text (str text)]
    (redaction/redact-shapes
     "[REDACTED]"
     (if (and (string? api-key) (not (str/blank? api-key)))
       (str/replace text api-key "[REDACTED]")
       text))))

(defn- post! [cfg label body]
  (let [{:keys [url api-key http sleep-fn on-response]
         :or {on-response identity}} cfg
        http (or http router/post!)
        sleep! (or sleep-fn #(Thread/sleep (long %)))
        backoff (long (or (:retry-backoff-ms cfg) 5000))
        tries (long (or (:max-http-tries cfg) 3))
        timeout-ms (long (or (:request-timeout-ms cfg) 180000))
        request {:url (router/chat-url url) :headers (router/headers api-key)
                 :body body :timeout-ms timeout-ms}]
    (try
      (loop [n 1]
        (let [response (http request)]
          (on-response response)
          (if (and (contains? #{429 502 503} (:status response)) (< n tries))
            (do (sleep! (* backoff n)) (recur (inc n)))
            response)))
      (catch java.net.http.HttpTimeoutException _
        (errors/fail-closed (str label " request timed out after " (quot timeout-ms 1000) "s")))
      (catch InterruptedException _
        (.interrupt (Thread/currentThread))
        (errors/fail-closed (str label " request was interrupted")))
      (catch Exception e
        (errors/fail-closed (redact api-key (str label " request failed: " (ex-message e))))))))

(defn complete!
  "POST the JSON text `body`; returns {:content :model :usage} from the reply."
  [cfg label body]
  (let [response (post! cfg label body)
        status (:status response)]
    (when-not (and (integer? status) (<= 200 status 299))
      (errors/fail-closed (str label " HTTP " (or status "unknown"))))
    (let [reply (try (json/read-str (str (:body response)))
                     (catch Exception _ (errors/fail-closed (str label " returned malformed JSON"))))]
      (when-not (map? reply)
        (errors/fail-closed (str label " response is not a JSON object")))
      (let [{:strs [model usage]} reply]
        {:content (get-in reply ["choices" 0 "message" "content"])
         :model (when (and (string? model) (not (str/blank? model))) model)
         :usage (when (map? usage) usage)}))))

(defn- strip-fence [content]
  (let [text (str/trim content)]
    (cond (str/starts-with? text "```")
          (str/trim (str/replace (str/replace text #"^\s*```[A-Za-z]*\s*" "") #"```\s*$" ""))
          (str/starts-with? text "{") text
          :else (if-let [m (re-find #"(?s)```[A-Za-z]*\s*(.*?)```" text)] (str/trim (second m)) text))))

(defn content-object
  "The JSON object in reply `content`, with a Markdown fence removed."
  [label content]
  (when-not (string? content)
    (errors/fail-closed (str label " content is not a string")))
  (let [value (try (json/read-str (strip-fence content))
                   (catch Exception _ (errors/fail-closed (str label " content is not JSON"))))]
    (when-not (map? value)
      (errors/fail-closed (str label " content is not a JSON object")))
    value))

(defn ask-json!
  "Ask `model` one system + user question; returns {\"json\" \"model\" \"usage\"}."
  [cfg model system-prompt user-content]
  (let [label "split router"
        reply (complete! cfg label
                         (json/write-str
                          {"model" model
                           "max_tokens" (long (or (:max-tokens cfg) 4096))
                           "temperature" (or (:temperature cfg) 0)
                           "messages" [{"role" "system" "content" system-prompt}
                                       {"role" "user" "content" user-content}]}))
        usage (:usage reply)]
    {"json" (content-object label (:content reply))
     "model" (or (:model reply) model)
     "usage" (when usage
               {"input_tokens" (or (get usage "input_tokens") (get usage "prompt_tokens"))
                "output_tokens" (or (get usage "output_tokens") (get usage "completion_tokens"))})}))
