(ns impl-dag.router-verifier-test
  "Host-side Small Router verifier: OpenAI-compatible /v1/chat/completions
  adapter with a fake HTTP seam (no real network).  Covers the verdict
  contract, model/usage recording, fail-closed lanes, and option validation."
  (:require [clojure.data.json :as json]
            [clojure.java.io :as io]
            [clojure.string :as str]
            [clojure.test :refer [deftest is]]
            [impl-dag.router-verifier :as rv]))

(defn- temp-dir []
  (str (java.nio.file.Files/createTempDirectory "rv-test" (make-array java.nio.file.attribute.FileAttribute 0))))

(defn- fake-http
  "HTTP seam capturing its request; `respond` is a fn of the request map."
  [captured respond]
  (fn [request]
    (reset! captured request)
    (respond request)))

(defn- ok-body
  "A router-shaped 200 body: actual model, one choice, usage."
  [{:keys [content model usage]
    :or {model "vm-resolved" usage {"prompt_tokens" 11 "completion_tokens" 7}}}]
  (json/write-str {"model" model
                   "choices" [{"message" {"role" "assistant" "content" content}}]
                   "usage" usage}))

(defn- verdict-content [verdict]
  (json/write-str verdict))

(defn- bundle [model]
  {"id" "rev-1"
   "digest" "abc123"
   "dag" {"task" "T" "nodes" [{"id" "n1" "brief" "do it" "writes" ["x.clj"] "deps" []}]}
   "routing" {"verification_model" model
              "decisions" {"n1" {"needs_plan" false "exec_model" "em"}}}})

(defn- accepted []
  [{"node_id" "n1" "state" "done" "attempt_id" "a-1" "artifacts" {"result" "output/result.md"}}])

(defn- run-adapter
  ([adapter] (run-adapter adapter (bundle "vm-x") (accepted) (temp-dir)))
  ([adapter bundle accepted dir]
   (.mkdirs (io/file dir))
   (adapter {"id" "__verification__" "kind" "verification" "bundle" bundle} accepted dir)))

(defn- error-of [f]
  (try (f) nil (catch clojure.lang.ExceptionInfo e e)))

(deftest success-writes-verdict-and-returns-artifacts-and-metrics
  (let [captured (atom nil)
        http (fake-http captured (fn [_] {:status 200
                                          :body (ok-body {:content (verdict-content {"implemented" true
                                                                                     "evidence" "all checks green"
                                                                                     "issues" []})})}))
        adapter (rv/make-adapter {:url "http://router.local:8081" :http http})
        dir (temp-dir)
        result (run-adapter adapter (bundle "vm-x") (accepted) dir)
        verdict (json/read-str (slurp (str dir "/verdict.json")))]
    (is (= {"verdict" "verdict.json"} (get result "artifacts")))
    (is (= true (get verdict "implemented")))
    (is (= "all checks green" (get verdict "evidence")))
    (is (= [] (get verdict "issues")))
    (let [m (get result "metrics")]
      (is (= "vm-x" (get m "model")) "requested model recorded")
      (is (= "vm-resolved" (get m "actual_model")) "actual response model recorded")
      (is (= 11 (get m "input_tokens")))
      (is (= 7 (get m "output_tokens")))
      (is (nil? (get m "cost_usd")) "cost honestly nil")
      (is (pos? (get m "duration_seconds"))))
    (let [body (json/read-str (:body @captured))]
      (is (= "vm-x" (get body "model")) "request uses the reviewed verification_model")
      (is (= "/v1/chat/completions" (re-find #"/v1/chat/completions$" (:url @captured))))
      (is (string? (get-in body ["messages" 0 "content"]))))))

(deftest reviewed-verification-model-is-used-and-missing-model-fails-closed
  (let [captured (atom nil)
        http (fake-http captured (fn [_] {:status 200 :body (ok-body {:content (verdict-content {"implemented" false "evidence" "not done" "issues" ["x.clj missing"]})})}))]
    (run-adapter (rv/make-adapter {:url "http://x" :http http}) (bundle "deep-verifier-2") (accepted) (temp-dir))
    (is (= "deep-verifier-2" (get (json/read-str (:body @captured)) "model"))
        "the reviewed routing's verification_model is requested, never a hardcoded model"))
  (let [err (error-of #(run-adapter (rv/make-adapter {:url "http://x" :http (fake-http (atom nil) (fn [_] {:status 200 :body "{}"}))})
                                    (bundle nil) (accepted) (temp-dir)))]
    (is (some? err))
    (is (re-find #"verification_model" (ex-message err)))))

(deftest temperature-and-max-tokens-ride-the-request-when-set
  (let [captured (atom nil)
        http (fake-http captured (fn [_] {:status 200 :body (ok-body {:content (verdict-content {"implemented" true "evidence" "e" "issues" []})})}))
        adapter (rv/make-adapter {:url "http://x" :http http :temperature 0.2 :max-tokens 512})]
    (run-adapter adapter)
    (let [body (json/read-str (:body @captured))]
      (is (= 0.2 (get body "temperature")))
      (is (= 512 (get body "max_tokens")))))
  (let [captured (atom nil)
        http (fake-http captured (fn [_] {:status 200 :body (ok-body {:content (verdict-content {"implemented" true "evidence" "e" "issues" []})})}))]
    (run-adapter (rv/make-adapter {:url "http://x" :http http}))
    (let [body (json/read-str (:body @captured))]
      (is (not (contains? body "temperature")) "no wire fields when unset")
      (is (not (contains? body "max_tokens"))))))

(deftest fenced-json-is-accepted-but-validated-strictly
  (let [http (fake-http (atom nil) (fn [_] {:status 200
                                            :body (ok-body {:content (str "```json\n"
                                                                          (verdict-content {"implemented" true "evidence" "fenced" "issues" []})
                                                                          "\n```")})}))
        adapter (rv/make-adapter {:url "http://x" :http http})
        dir (temp-dir)]
    (run-adapter adapter (bundle "vm-x") (accepted) dir)
    (is (= true (get (json/read-str (slurp (str dir "/verdict.json"))) "implemented"))))
  (let [http (fake-http (atom nil) (fn [_] {:status 200
                                            :body (ok-body {:content "```json\n{\"implemented\": true}\n```"})}))
        err (error-of #(run-adapter (rv/make-adapter {:url "http://x" :http http})))]
    (is (some? err) "a fenced payload still validates strictly")
    (is (re-find #"evidence" (ex-message err)))))

(deftest invalid-verdicts-fail-closed-without-writing-verdict-json
  (doseq [[label content] [["missing implemented" {"evidence" "e" "issues" []}]
                           ["implemented not boolean" {"implemented" "yes" "evidence" "e" "issues" []}]
                           ["evidence not string" {"implemented" true "evidence" 42 "issues" []}]
                           ["blank evidence" {"implemented" true "evidence" "  " "issues" []}]
                           ["issues not array" {"implemented" true "evidence" "e" "issues" {"a" 1}}]]]
    (let [dir (temp-dir)
          http (fake-http (atom nil) (fn [_] {:status 200 :body (ok-body {:content (verdict-content content)})}))
          err (error-of #(run-adapter (rv/make-adapter {:url "http://x" :http http}) (bundle "vm-x") (accepted) dir))]
      (is (some? err) (str label " must fail closed"))
      (is (false? (:retryable (ex-data err))) (str label " is not worth another attempt"))
      (is (not (.exists (io/file dir "verdict.json"))) (str label " must not write a verdict artifact")))))

(deftest http-errors-fail-closed-without-leaking-the-api-key
  (let [secret "s3cr3t-value-xyz12"
        secreted (fn [respond]
                   (rv/make-adapter {:url "http://x" :api-key secret :http (fake-http (atom nil) respond)}))]
    (doseq [[label respond] [["non-200" (fn [_] {:status 500 :body "boom"})]
                             ["malformed body" (fn [_] {:status 200 :body "not json"})]
                             ["no choices" (fn [_] {:status 200 :body (json/write-str {"model" "m" "choices" []})})]
                             ["missing actual model" (fn [_] {:status 200 :body (json/write-str {"choices" [{"message" {"content" (verdict-content {"implemented" true "evidence" "e" "issues" []})}}]})})]
                             ["timeout" (fn [_] (throw (java.net.http.HttpTimeoutException. "timed out")))]
                             ["connection failure" (fn [_] (throw (java.net.ConnectException. "refused")))]
                             ["content not string" (fn [_] {:status 200 :body (json/write-str {"model" "m" "choices" [{"message" {"content" 42}}]})})]]]
      (let [err (error-of #(run-adapter (secreted respond)))]
        (is (some? err) (str label " must fail closed"))
        (is (false? (:retryable (ex-data err))))
        (is (not (str/includes? (ex-message err) secret)) (str label " must never print the API key"))))
    ;; the key IS sent as a bearer header when set
    (let [captured (atom nil)
          http (fake-http captured (fn [_] {:status 200 :body (ok-body {:content (verdict-content {"implemented" true "evidence" "e" "issues" []})})}))]
      (run-adapter (secreted http))
      (is (= (str "Bearer " secret) (get-in @captured [:headers "Authorization"]))))))

(deftest usage-key-variants-and-absence
  (doseq [[usage in-key out-key] [[{"prompt_tokens" 3 "completion_tokens" 4} 3 4]
                                  [{"input_tokens" 5 "output_tokens" 6} 5 6]
                                  [{"prompt_tokens" 7} 7 nil]
                                  [nil nil nil]]]
    (let [http (fake-http (atom nil)
                          (fn [_] {:status 200 :body (ok-body {:usage usage
                                                               :content (verdict-content {"implemented" true "evidence" "e" "issues" []})})}))
          result (run-adapter (rv/make-adapter {:url "http://x" :http http}))]
      (is (= in-key (get-in result ["metrics" "input_tokens"])) (str "usage " usage))
      (is (= out-key (get-in result ["metrics" "output_tokens"])) (str "usage " usage)))))

(deftest revision-and-outcome-evidence-is-bounded
  (let [captured (atom nil)
        huge (str (apply str (repeat 100000 "y")))
        http (fake-http captured (fn [_] {:status 200 :body (ok-body {:content (verdict-content {"implemented" true "evidence" "e" "issues" []})})}))
        big-accepted (mapv (fn [i] {"node_id" (str "n" i) "state" "done" "result" huge}) (range 30))]
    (run-adapter (rv/make-adapter {:url "http://x" :http http}) (bundle "vm-x") big-accepted (temp-dir))
    (is (< (count (:body @captured)) 200000) "the request body stays bounded")))

(deftest runner-shaped-accepted-map-renders-node-state-attempt-and-artifacts
  (let [captured (atom nil)
        http (fake-http captured (fn [_] {:status 200 :body (ok-body {:content (verdict-content {"implemented" true "evidence" "e" "issues" []})})}))
        ;; the runner's accepted-records shape: {node-id record}, no node_id/state keys
        accepted {"n1" {"attempt_id" "58f76a31-aaaa"
                        "model" "m"
                        "artifact_hashes" {"result" "h"}
                        "artifacts" {"result" "/runs/attempts/58f76a31-aaaa/output/result.md"}}}]
    (run-adapter (rv/make-adapter {:url "http://x" :http http}) (bundle "vm-x") accepted (temp-dir))
    (let [prompt (get-in (json/read-str (:body @captured)) ["messages" 1 "content"])]
      (is (str/includes? prompt "n1: state=done"))
      (is (str/includes? prompt "attempt=58f76a31-aaaa"))
      (is (str/includes? prompt "artifacts=result"))
      (is (not (str/includes? prompt "state=\n"))))))

;; ---------------------------------------------------------------------------
;; Real HTTP against a local fake router (com.sun.net.httpserver)

(defn- with-fake-router
  "Start a loopback HTTP server whose single handler is `handler` (a fn of
  {:method :path :headers :body} returning {:status :body :delay-ms}); call
  (f base-url requests-atom) and always stop the server."
  [handler f]
  (let [requests (atom [])
        server (com.sun.net.httpserver.HttpServer/create (java.net.InetSocketAddress. "127.0.0.1" 0) 0)]
    (.createContext server "/"
                    (reify com.sun.net.httpserver.HttpHandler
                      (handle [_ exchange]
                        (let [body (slurp (.getRequestBody exchange))
                              request {:method (.getRequestMethod exchange)
                                       :path (.getPath (.getRequestURI exchange))
                                       :auth (.getFirst (.getRequestHeaders exchange) "Authorization")
                                       :body body}
                              _ (swap! requests conj request)
                              {:keys [status body delay-ms] :or {status 200}} (handler request)
                              bytes (.getBytes (str body) "UTF-8")]
                          (when delay-ms (Thread/sleep (long delay-ms)))
                          (try
                            (.sendResponseHeaders exchange status (alength bytes))
                            (with-open [out (.getResponseBody exchange)]
                              (.write out bytes))
                            (catch java.io.IOException _ nil))))))
    (.start server)
    (try
      (f (str "http://127.0.0.1:" (.getPort (.getAddress server))) requests)
      (finally
        (.stop server 0)))))

(deftest real-http-round-trip-against-fake-router
  (let [secret "sk-liveSECRET1234567890"
        dir (temp-dir)]
    (with-fake-router
      (fn [_] {:body (ok-body {:content (verdict-content {"implemented" true "evidence" "real http" "issues" []})})})
      (fn [url requests]
        (let [result (run-adapter (rv/make-adapter {:url url :api-key secret :timeout-seconds 10})
                                  (bundle "vm-real") (accepted) dir)
              request (first @requests)]
          (is (= "POST" (:method request)))
          (is (= "/v1/chat/completions" (:path request)))
          (is (= (str "Bearer " secret) (:auth request)))
          (is (= "vm-real" (get (json/read-str (:body request)) "model")))
          (is (= "vm-resolved" (get-in result ["metrics" "actual_model"])))
          (is (= "real http" (get (json/read-str (slurp (str dir "/verdict.json"))) "evidence"))))))))

(deftest real-http-non-200-and-timeout-fail-closed-without-the-key
  (let [secret "sk-liveSECRET1234567890"]
    (with-fake-router
      (fn [_] {:status 500 :body (str "upstream echoed Bearer " secret)})
      (fn [url _]
        (let [err (error-of #(run-adapter (rv/make-adapter {:url url :api-key secret :timeout-seconds 10})))]
          (is (some? err))
          (is (re-find #"HTTP 500" (ex-message err)))
          (is (not (str/includes? (ex-message err) secret))))))
    (with-fake-router
      (fn [_] {:delay-ms 1500 :body "{}"})
      (fn [url _]
        (let [dir (temp-dir)
              err (error-of #(run-adapter (rv/make-adapter {:url url :api-key secret :timeout-seconds 0.3})
                                          (bundle "vm-x") (accepted) dir))]
          (is (some? err))
          (is (re-find #"timed out" (ex-message err)))
          (is (false? (:retryable (ex-data err))))
          (is (not (.exists (io/file dir "verdict.json")))))))))

;; ---------------------------------------------------------------------------
;; Credential redaction and evidence bounds

(deftest credentials-are-redacted-from-the-verdict-artifact
  (let [secret "sk-liveSECRET1234567890"
        dir (temp-dir)
        leaky {"implemented" true
               "evidence" (str "checked with key " secret " and header Bearer abc.def-123456 done")
               "issues" [(str "api_key=" secret) "plain issue"]}
        http (fake-http (atom nil) (fn [_] {:status 200 :body (ok-body {:content (verdict-content leaky)})}))]
    (run-adapter (rv/make-adapter {:url "http://x" :api-key secret :http http}) (bundle "vm-x") (accepted) dir)
    (let [text (slurp (str dir "/verdict.json"))
          verdict (json/read-str text)]
      (is (not (str/includes? text secret)) "the configured key never reaches the artifact")
      (is (not (str/includes? text "abc.def-123456")) "bearer tokens are redacted")
      (is (str/includes? (get verdict "evidence") "[REDACTED]"))
      (is (= "plain issue" (second (get verdict "issues")))))))

(deftest credentials-are-redacted-from-every-error-message
  (let [secret "sk-liveSECRET1234567890"
        leak (str "Bearer " secret)]
    (doseq [[label respond]
            [["connection failure echoing the header" (fn [_] (throw (java.net.ConnectException. (str "refused " leak))))]
             ["malformed content echoing the key" (fn [_] {:status 200 :body (ok-body {:content (str "not json " leak)})})]
             ["schema violation echoing the key" (fn [_] {:status 200 :body (ok-body {:content (verdict-content {"implemented" leak "evidence" "e" "issues" []})})})]]]
      (let [err (error-of #(run-adapter (rv/make-adapter {:url "http://x" :api-key secret
                                                          :http (fake-http (atom nil) respond)})))]
        (is (some? err) label)
        (is (not (str/includes? (ex-message err) secret)) (str label ": key in message"))
        (is (not (str/includes? (pr-str (ex-data err)) secret)) (str label ": key in data"))))))

(deftest verdict-evidence-and-issues-are-bounded
  (let [dir (temp-dir)
        huge (apply str (repeat 100000 "z"))
        http (fake-http (atom nil)
                        (fn [_] {:status 200
                                 :body (ok-body {:content (verdict-content {"implemented" true
                                                                            "evidence" huge
                                                                            "issues" (vec (repeat 500 huge))})})}))]
    (run-adapter (rv/make-adapter {:url "http://x" :http http}) (bundle "vm-x") (accepted) dir)
    (let [verdict (json/read-str (slurp (str dir "/verdict.json")))]
      (is (< (count (get verdict "evidence")) 10000))
      (is (<= (count (get verdict "issues")) 50))
      (is (every? #(< (count %) 10000) (get verdict "issues"))))))

(deftest adapter-option-validation
  (is (some? (rv/make-adapter {:url "http://x" :temperature 0 :http (fake-http (atom nil) (fn [_] {:status 200 :body "{}"}))})))
  (is (some? (rv/make-adapter {:url "http://x" :temperature 2 :max-tokens 1 :http (fake-http (atom nil) (fn [_] {:status 200 :body "{}"}))})))
  (doseq [[label opts] [["temperature above range" {:temperature 2.1}]
                        ["temperature below range" {:temperature -0.1}]
                        ["temperature not finite" {:temperature Double/NaN}]
                        ["max tokens zero" {:max-tokens 0}]
                        ["max tokens negative" {:max-tokens -4}]
                        ["max tokens fractional" {:max-tokens 1.5}]]]
    (is (thrown? clojure.lang.ExceptionInfo
                 (rv/make-adapter (merge {:url "http://x" :http (fake-http (atom nil) (fn [_] {:status 200 :body "{}"}))} opts)))
        label)))

(deftest router-call-artifact-records-success
  (let [dir (temp-dir)
        http (fake-http (atom nil) (fn [_] {:status 200
                                            :body (ok-body {:content (verdict-content {"implemented" true
                                                                                       "evidence" "ok"
                                                                                       "issues" []})})}))]
    (run-adapter (rv/make-adapter {:url "http://x" :http http}) (bundle "vm-x") (accepted) dir)
    (let [call (json/read-str (slurp (str dir "/router-call.json")))]
      (is (= "succeeded" (get call "outcome")))
      (is (= "vm-x" (get call "requested_model")))
      (is (= "vm-resolved" (get call "actual_model")))
      (is (= 200 (get call "http_status")))
      (is (string? (get call "request_sha256")))
      (is (string? (get call "response_sha256")))
      (is (map? (get call "usage"))))))

(deftest router-call-artifact-survives-failures-without-secret
  (let [secret "sk-liveSECRET1234567890"
        dir (temp-dir)
        http (fake-http (atom nil) (fn [_] {:status 502 :body (str "failure " secret)}))
        err (error-of #(run-adapter (rv/make-adapter {:url "http://x" :api-key secret :http http :sleep-fn (fn [_])})
                                    (bundle "vm-x") (accepted) dir))]
    (is (some? err))
    (let [text (slurp (str dir "/router-call.json"))
          call (json/read-str text)]
      (is (= "failed" (get call "outcome")))
      (is (= 502 (get call "http_status")))
      (is (not (str/includes? text secret))))))

(deftest remarks-are-kept-redacted-and-bounded
  (let [secret "sk-liv...7890"
        dir (temp-dir)
        verdict {"implemented" true "evidence" "e" "issues" []
                 "remarks" (into [(str "api_key=" secret) "known flake"] (repeat 60 "more"))}
        http (fake-http (atom nil) (fn [_] {:status 200 :body (ok-body {:content (verdict-content verdict)})}))]
    (run-adapter (rv/make-adapter {:url "http://x" :api-key secret :http http}) (bundle "vm-x") (accepted) dir)
    (let [text (slurp (str dir "/verdict.json"))
          remarks (get (json/read-str text) "remarks")]
      (is (= 50 (count remarks)))
      (is (= "known flake" (second remarks)))
      (is (not (str/includes? text secret))))))

(defn- run-with
  "Run the adapter over `responses`, the last one repeating; Throwables are thrown."
  [options & responses]
  (let [calls (atom []) sleeps (atom []) dir (temp-dir)
        http (fn [request]
               (swap! calls conj request)
               (let [r (nth responses (dec (count @calls)) (last responses))]
                 (if (instance? Throwable r) (throw r) r)))
        adapter (rv/make-adapter (merge {:url "http://x" :http http :sleep-fn #(swap! sleeps conj %)} options))
        error (error-of #(run-adapter adapter (bundle "vm-x") (accepted) dir))]
    {:error error :calls @calls :sleeps @sleeps
     :verdict? (.exists (io/file dir "verdict.json"))
     :call-text (slurp (str dir "/router-call.json"))}))

(def ^:private good-reply
  {:status 200 :body (ok-body {:content (verdict-content {"implemented" true "evidence" "e" "issues" []})})})

(deftest a-transient-router-failure-does-not-fail-the-verification
  (let [{:keys [error calls sleeps verdict? call-text]}
        (run-with {} {:status 429 :body ""} {:status 503 :body ""} good-reply)
        call (json/read-str call-text)]
    (is (nil? error))
    (is verdict?)
    (is (= 3 (count calls)))
    (is (apply = (map :body calls)))
    (is (= #{300000} (set (map :timeout-ms calls))) "the limit is per call")
    (is (= [5000 10000] sleeps))
    (is (= [[429 503 200] 200 "succeeded"] (map call ["http_statuses" "http_status" "outcome"])))))

(deftest a-persistent-router-failure-stops-after-three-calls
  (let [{:keys [error calls verdict? call-text]} (run-with {} {:status 502 :body ""})
        call (json/read-str call-text)]
    (is (= "verifier router HTTP 502" (ex-message error)))
    (is (= 3 (count calls)))
    (is (not verdict?))
    (is (= [[502 502 502] "failed"] (map call ["http_statuses" "outcome"])))))

(deftest only-transient-statuses-are-retried
  (doseq [response [{:status 500 :body ""}
                    (java.net.http.HttpTimeoutException. "t")
                    {:status 200 :body (ok-body {:content "{\"implemented\": 1}"})}]]
    (let [{:keys [error calls sleeps]} (run-with {} response)]
      (is (some? error))
      (is (= [1 []] [(count calls) sleeps])))))

(deftest a-key-the-jdk-rejects-stays-out-of-errors-and-artifacts
  ;; The JDK quotes the rejected header before it connects.
  (let [{:keys [error call-text]} (run-with {:url "http://127.0.0.1:1" :http nil :api-key "plain\nkey-value"})
        text (str (ex-message error) (pr-str (ex-data error)) call-text)]
    (is (str/includes? text "[REDACTED]"))
    (is (not (str/includes? text "key-value")))))
