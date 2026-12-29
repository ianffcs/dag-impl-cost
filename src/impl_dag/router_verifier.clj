(ns impl-dag.router-verifier
  "Host-side independent verifier backed by the Small Router's
  OpenAI-compatible `/v1/chat/completions` endpoint.

  This lane exists because the isolated bwrap verifier has no network
  (`--unshare-net`): verification must run on the host, outside the sandbox.
  The adapter is selected with `--verifier-router` and requests the REVIEWED
  routing's `verification_model` — never a hardcoded model.  The HTTP call is
  a pure request through the injectable `:http` seam (tests stand in a fake;
  production uses a JDK java.net.http client).

  Contract:
    * POST <SMALL_ROUTER_URL>/v1/chat/completions
      (default http://127.0.0.1:8081); `Authorization: Bearer
      <SMALL_ROUTER_API_KEY>` when the key is configured.  The key is never
      printed: failures name the phase and status only.
    * The revision and accepted outcomes are sent as BOUNDED prompt evidence;
      model output is validated strictly and never executed.  Node states and
      attempt ids are listed as controller facts; briefs and artifact names go
      in a delimited untrusted section.  The nodes' written evidence is not
      sent at all.
    * `implemented` true is recorded as false, naming the nodes, when the
      controller's outcome for any revision node is missing or not done.
    * The response content must be a JSON verdict {\"implemented\" boolean,
      \"evidence\" string, \"issues\" array}; a ```json fence is stripped when
      present.  Anything else fails closed: non-200, malformed JSON, wrong
      schema, HTTP error/timeout, or a response missing the actual model id.
    * `verdict.json` is written only for a valid verdict. `router-call.json`
      is always written with metadata-only call evidence (requested/actual model,
      HTTP outcome, usage, duration, request/response hashes, redacted error),
      including HTTP and validation failures. The adapter returns
      {\"artifacts\" {\"verdict\" \"verdict.json\"} \"metrics\" {...}} with
      requested/actual model, input/output usage, duration, and cost_usd honestly nil."
  (:require [clojure.data.json :as json]
            [clojure.string :as str]
            [impl-dag.hashing :as hashing]
            [impl-dag.cost :as cost]
            [impl-dag.errors :as errors]
            [impl-dag.judgment :as judgment]
            [impl-dag.prompts :as prompts]
            [impl-dag.router-chat :as chat]))

(def ^:private default-http-tries
  "Calls per verification when the router keeps answering 429, 502 or 503;
  1 turns the retry off.  Every extra call may be billed."
  3)

(def ^:private evidence-chars 4000)
(def ^:private fact-chars 300)
(def ^:private max-outcomes 50)
(def ^:private prompt-chars 60000)

(defn bounded
  [^long cap text]
  (let [text (str (or text ""))]
    (if (> (count text) cap)
      (str (subs text 0 cap) "\n[truncated]")
      text)))

(def ^:private max-verdict-evidence-chars 8000)
(def ^:private max-verdict-issues 50)
(def ^:private max-verdict-issue-chars 2000)

(def redact "Delegates to router-chat/redact." chat/redact)

(defn- redact-error
  "Rethrow-ready copy of `e` with the message and string/data content redacted."
  [api-key ^clojure.lang.ExceptionInfo e]
  (ex-info (redact api-key (ex-message e))
           (into {} (map (fn [[k v]] [k (if (string? v) (redact api-key v) v)])
                         (ex-data e)))))

(defn- finite-number? [x]
  (and (number? x) (Double/isFinite (double x))))

(defn- validate-options!
  [{:keys [temperature max-tokens]}]
  (when (some? temperature)
    (when-not (and (finite-number? temperature) (<= 0 (double temperature) 2))
      (errors/throw-error (str "verifier temperature must be a finite number in [0, 2], got: "
                               (pr-str temperature)))))
  (when (some? max-tokens)
    (when-not (and (integer? max-tokens) (not (instance? Boolean max-tokens)) (pos? max-tokens))
      (errors/throw-error (str "verifier max-tokens must be a positive integer, got: "
                               (pr-str max-tokens))))))

;; ---------------------------------------------------------------------------
;; prompt

(defn- reviewed-verification-model
  "The reviewed routing's verification_model from the dispatched revision
  bundle.  Fail closed when the reviewed routing does not name one."
  [bundle]
  (let [model (get (get bundle "routing") "verification_model")]
    (when-not (and (string? model) (not (str/blank? model)))
      (errors/fail-closed "verifier router requires the reviewed routing's verification_model; the bundle names none"))
    (str/trim model)))

(defn- node-summary [node]
  (str (get node "id") " (writes: " (str/join ", " (map str (get node "writes" []))) "): "
       (bounded 500 (get node "brief"))))

(defn- outcome-facts [outcome]
  (str (get outcome "node_id") ": state=" (get outcome "state")
       (when-let [attempt (get outcome "attempt_id")] (str " attempt=" attempt))))

(defn- artifact-names [outcome]
  (when-let [artifacts (seq (keys (get outcome "artifacts" {})))]
    (str (get outcome "node_id") " artifacts=" (str/join "," (map str artifacts)))))

(defn- normalize-outcomes
  "Outcome maps from `accepted`.  The runner passes {node-id record} where
  record is {\"attempt_id\" \"artifacts\" ...} with no node_id/state (accepted
  implies done); a sequence of outcome maps is also accepted."
  [accepted]
  (if (map? accepted)
    (map (fn [[node-id record]]
           (merge {"state" "done"} record {"node_id" node-id}))
         (sort-by key accepted))
    accepted))

(defn- observed-outcomes
  "The controller's outcomes, plus a `missing` one for each revision node that
  has none."
  [bundle accepted]
  (let [outcomes (normalize-outcomes accepted)
        known (into #{} (map #(get % "node_id")) outcomes)]
    (concat outcomes
            (for [node (get-in bundle ["dag" "nodes"])
                  :let [id (get node "id")]
                  :when (not (known id))]
              {"node_id" id "state" "missing"}))))

(defn- refuse-contradicted
  "`verdict` with implemented forced to false when the controller did not see
  every revision node finish."
  [verdict bundle outcomes]
  (let [required (into #{} (map #(get % "id")) (get-in bundle ["dag" "nodes"]))
        unfinished (filter #(and (required (get % "node_id")) (not= "done" (get % "state"))) outcomes)
        problem (str "verifier claimed success against controller-observed outcomes: "
                     (str/join "; " (map #(str "node " (get % "node_id") " state=" (get % "state")) unfinished)))]
    (if (and (get verdict "implemented") (seq unfinished))
      (-> verdict
          (assoc "implemented" false)
          (update "issues" #(into [(bounded max-verdict-issue-chars problem)] %)))
      verdict)))

(defn- bounded-evidence
  "Controller facts (revision digest, node states), then the untrusted section
  (task, node summaries, artifact names).  Each part is bounded and the whole
  capped, so a huge revision cannot blow up the request; the cap shortens the
  untrusted text, never the facts or the closing marker."
  [bundle all-outcomes]
  (let [nodes (get-in bundle ["dag" "nodes"])
        outcomes (take max-outcomes all-outcomes)
        more (when (> (count all-outcomes) max-outcomes)
               (str "\n... (" (- (count all-outcomes) max-outcomes) " more outcomes omitted)"))
        facts (str "CONTROLLER-OBSERVED FACTS\n"
                   "REVISION: " (get bundle "id") " digest=" (get bundle "digest") "\n"
                   (str/join "\n" (map #(bounded fact-chars (outcome-facts %)) outcomes))
                   more "\n")
        text (str "FEATURE: " (bounded 500 (get-in bundle ["dag" "task"])) "\n"
                  "NODES\n" (str/join "\n" (map node-summary nodes)) "\n"
                  "ARTIFACT NAMES\n"
                  (str/join "\n" (map #(bounded evidence-chars %) (keep artifact-names outcomes))))
        room (- prompt-chars (count facts) (count (prompts/untrusted-section "")))]
    (str facts (prompts/untrusted-section (bounded room text)))))

(defn- system-prompt []
  (str "You are the independent verifier of a reviewed implementation DAG. "
       "Decide whether the accepted node outcomes prove the feature implemented. "
       "Answer with ONLY a JSON object of exactly this shape: "
       "{\"implemented\": <boolean>, \"evidence\": <non-empty string>, \"issues\": [<string> ...], \"remarks\": [<string> ...]}. "
       "\"implemented\" is true only when the evidence proves completion; "
       "\"issues\" lists only defects of this change (empty when none); any issue rejects it. "
       "\"remarks\" is optional: notes, and failures that already exist without this change. "
       "Do not emit anything outside the JSON object."))

;; ---------------------------------------------------------------------------
;; verdict validation

(defn- parse-verdict-content
  "The validated verdict map from response content.  Fail closed on malformed
  JSON or schema violations."
  [content]
  (let [value (chat/content-object "verifier router" content)
        implemented (get value "implemented")
        evidence (get value "evidence")
        issues (get value "issues")]
    (when-not (instance? Boolean implemented)
      (errors/fail-closed (str "verifier router verdict \"implemented\" must be a boolean, got: "
                        (pr-str implemented))))
    (when-not (and (string? evidence) (not (str/blank? evidence)))
      (errors/fail-closed (str "verifier router verdict \"evidence\" must be a non-empty string, got: "
                        (pr-str evidence))))
    (when-not (sequential? issues)
      (errors/fail-closed (str "verifier router verdict \"issues\" must be an array, got: "
                        (pr-str issues))))
    (let [remarks (judgment/verdict-remarks value)]
      (cond-> {"implemented" implemented
               "evidence" evidence
               "issues" (vec issues)}
        (seq remarks) (assoc "remarks" remarks)))))

;; ---------------------------------------------------------------------------
;; adapter

(defn- response-text [body]
  (cond
    (string? body) body
    (instance? java.io.InputStream body) (String. (.readAllBytes ^java.io.InputStream body) "UTF-8")
    (map? body) (json/write-str body)
    (nil? body) ""
    :else ""))

(defn make-adapter
  "Build the host-side router verifier adapter.  Options:

    :url           Small Router base URL (default http://127.0.0.1:8081)
    :api-key       SMALL_ROUTER_API_KEY; sent as a bearer header, never printed
    :timeout-seconds  wall limit for each HTTP call (default 300)
    :temperature   optional finite number in [0, 2]; sent when set
    :max-tokens    optional positive integer; sent when set
    :http          request seam (tests inject a fake; default JDK client)
    :max-http-tries  calls allowed while the router answers 429, 502 or 503
                   (default `default-http-tries`); nothing else is retried
    :retry-backoff-ms  wait before call n+1 is n times this (default 5000)
    :sleep-fn      wait seam, called with milliseconds

  Returns a verifier executor: (fn [node inputs attempt-dir]) that reads the
  revision bundle from node \"bundle\", writes attempt-dir/verdict.json and
  returns {\"artifacts\" {\"verdict\" \"verdict.json\"} \"metrics\" m}.
  Every invocation also leaves router-call.json with metadata-only call evidence
  (http_statuses lists every response's status),
  including failures; prompts and responses are retained only as hashes."
  [{:keys [url api-key timeout-seconds temperature max-tokens http
           sleep-fn retry-backoff-ms max-http-tries]
    :or {timeout-seconds 300 max-http-tries default-http-tries}}]
  (validate-options! {:temperature temperature :max-tokens max-tokens})
  (let [timeout-ms (max 1 (Math/round (* 1000.0 (double timeout-seconds))))]
    (fn [node inputs attempt-dir]
      (let [started (System/nanoTime)
            evidence (atom {"outcome" "not_started"})]
        (try
          (let [bundle (get node "bundle")
                _ (when-not (map? bundle)
                    (errors/fail-closed "verifier router received no revision bundle"))
                model (reviewed-verification-model bundle)
                outcomes (observed-outcomes bundle inputs)
                user-content (bounded-evidence bundle outcomes)
                request-body (errors/assoc-some {"model" model}
                                      "messages" [{"role" "system" "content" (system-prompt)}
                                                  {"role" "user" "content" user-content}]
                                      "temperature" temperature
                                      "max_tokens" max-tokens)
                request-json (json/write-str request-body)
                _ (swap! evidence assoc "requested_model" model "request_sha256" (hashing/sha256-hex request-json))
                {:keys [content usage] actual :model}
                (chat/complete!
                 {:url url :api-key api-key :http http :request-timeout-ms timeout-ms
                  :sleep-fn sleep-fn :retry-backoff-ms retry-backoff-ms :max-http-tries max-http-tries
                  :on-response
                  (fn [{:keys [status body]}]
                    (swap! evidence #(-> %
                                         (assoc "http_status" status
                                                "response_sha256" (hashing/sha256-hex (response-text body)))
                                         (update "http_statuses" (fnil conj []) status))))}
                 "verifier router" request-json)]
            (when-not actual
              (errors/fail-closed "verifier router response did not name the actual model"))
            (let [counts (cost/read-usage usage)
                  _ (swap! evidence assoc "actual_model" actual "usage" usage)
                  bounded-list (fn [items]
                                 (->> items
                                      (take max-verdict-issues)
                                      (mapv #(bounded max-verdict-issue-chars (redact api-key %)))))
                  verdict (parse-verdict-content content)
                  verdict (cond-> (-> verdict
                                      (update "evidence" #(bounded max-verdict-evidence-chars (redact api-key %)))
                                      (update "issues" bounded-list))
                            (get verdict "remarks") (update "remarks" bounded-list)
                            true (refuse-contradicted bundle outcomes))
                  metrics (merge
                           {"model" model
                           "actual_model" (str actual)
                           "input_tokens" nil
                           "output_tokens" nil
                           "duration_seconds" (/ (- (System/nanoTime) started) 1e9)
                           "cost_usd" nil}
                           counts)]
              (spit (str attempt-dir "/verdict.json")
                    (json/write-str verdict {:escape-unicode false}))
              (swap! evidence assoc "outcome" "succeeded")
              {"artifacts" {"verdict" "verdict.json"}
               "metrics" metrics}))
          (catch clojure.lang.ExceptionInfo e
            (swap! evidence assoc "outcome" "failed" "error" (redact api-key (ex-message e)))
            (throw (redact-error api-key e)))
          (catch java.io.IOException e
            (swap! evidence assoc "outcome" "failed" "error" (redact api-key (ex-message e)))
            (throw (errors/feature-run-error
                    (redact api-key (str "verifier router could not write the verdict: " (ex-message e)))
                    {:retryable false})))
          (catch Throwable t
            (swap! evidence assoc "outcome" "failed" "error" (redact api-key (or (ex-message t) (str (class t)))))
            (throw t))
          (finally
            (try
              (spit (str attempt-dir "/router-call.json")
                    (json/write-str (assoc @evidence "duration_seconds"
                                           (/ (- (System/nanoTime) started) 1e9))
                                    {:escape-unicode false}))
              (catch Exception _ nil))))))))
