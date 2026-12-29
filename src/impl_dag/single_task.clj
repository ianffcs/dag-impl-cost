(ns impl-dag.single-task
  "`impl-dag single-task`: one original task, one SWE HTTP attempt, on the
  eligible live model with the cheapest token rate, plus same-usage
  reference-model repricing.

  No DAG, no planner, no manifest, no Qwen stage.  The task runs once through
  `impl-dag.swe/make-executor` in :http mode with max_attempts = 1, so SWE
  keeps its CGE envelope, process, rollback and evidence handling.  Small
  Router stays the inventory (`:fetch` or a catalog file) and pricing
  (`:fetch-pricing` or a model_price_snapshot/v1 file) authority.

  Selection (rule `cheapest-token-rate/v1`): live ids, narrowed by
  IMPL_DAG_MODELS and the provider policy, that the validated current
  snapshot prices; ranked by `balanced-routing/cost-rate` (input + output USD
  per million tokens), ties broken by model id.  Unpriced models are never
  candidates.  No success probability, history, or capability scoring.

  Accounting: only per-call usage from the SWE HTTP result is priced;
  aggregate usage is recorded but never added.  Actual cost prices each
  call's usage at the selected model's snapshot rates; reference cost prices
  the SAME usage at the reference model's rates from the SAME snapshot
  (`avoided-cost/usage-cost`), and `avoided-cost/price-calls` deduplicates by
  call id.  A call is exact only with complete usage, a matched model
  identity, and exact rates (cached tokens need cached rates on both sides).
  Totals are a point value only when every call is exact; otherwise only a
  priced subtotal with coverage is reported.  Costs are usage-derived, not
  provider-invoiced.

  `OUT_DIR/single-task.json` is written with the selection before dispatch
  and rewritten with the outcome after, including on failure."
  (:require [impl-dag.call-identity :as ci]
            [clojure.data.json :as json]
            [clojure.java.io :as io]
            [clojure.string :as str]
            [impl-dag.args :as cli-args]
            [impl-dag.avoided-cost :as avoided-cost]
            [impl-dag.balanced-routing :as balanced]
            [impl-dag.cost :as cost]
            [impl-dag.catalog :as catalog]
            [impl-dag.contract-versions :as versions]
            [impl-dag.errors :as errors]
            [impl-dag.hashing :refer [sha256-hex]]
            [impl-dag.price-snapshot :as snapshot]
            [impl-dag.run-store :as run-store]
            [impl-dag.swe :as swe]
            [impl-dag.stack-manifest :as stack-manifest]
            [observability.io :as obs-io]))

(def schema-version versions/result-schema)
(def selection-rule "cheapest-token-rate/v1")
(def artifact-name "single-task.json")
(def cost-basis "usage_derived_not_provider_invoiced")
(def task-id "single-task")

;; ---------------------------------------------------------------------------
;; small helpers


(defn- count? [x]
  (and (integer? x) (not (neg? x))))

(defn- now-instant ^java.time.Instant [system]
  (if-let [clock (:clock system)]
    (obs-io/now clock)
    (java.time.Instant/now)))

(defn- fail [message]
  (errors/throw-error (str "impl-dag single-task: error: " message)))

;; ---------------------------------------------------------------------------
;; inventory and pricing inputs

(defn catalog-ids
  "Model ids from a catalog document: a JSON array of ids, or an object whose
  \"models\" or \"data\" array holds ids or {\"id\": ...} maps.  Sorted,
  distinct, non-blank strings."
  [doc]
  (let [items (cond (sequential? doc) doc
                    (map? doc) (or (get doc "models") (get doc "data"))
                    :else nil)]
    (when-not (sequential? items)
      (fail "catalog must be a JSON array of model ids or an object with a models/data array"))
    (->> items
         (map #(if (map? %) (get % "id") %))
         (filter #(and (string? %) (not (str/blank? %))))
         distinct sort vec)))

(defn catalog-fingerprint
  "SHA-256 of the sorted distinct catalog ids as a JSON array."
  [ids]
  (sha256-hex (json/write-str (vec (sort (distinct ids))))))

(defn- snapshot-rates
  "Exact rate maps by model id from a validated snapshot, with a nil
  cached input rate when none is published (`price-snapshot/pricing` omits it)."
  [snap]
  (into {} (for [m (get snap "models") :when (= "priced" (get m "status"))]
             [(get m "id") {"input_per_million" (get m "input_per_million")
                            "output_per_million" (get m "output_per_million")
                            "cached_input_per_million" (get m "cached_input_per_million")
                            "provider" (get m "provider")}])))

(defn- wire-rates [rates]
  (when rates
    {"input_per_million" (get rates "input_per_million")
     "output_per_million" (get rates "output_per_million")
     "cached_input_per_million" (get rates "cached_input_per_million")
     "token_rate_per_million" (balanced/cost-rate ::m {::m rates})}))

;; ---------------------------------------------------------------------------
;; selection

(defn select-model
  "Cheapest-token-rate selection.  Options:
    :models          live catalog ids
    :snapshot        model_price_snapshot/v1 document
    :now-seconds     current epoch seconds (snapshot freshness)
    :env             environment (IMPL_DAG_MODELS, IMPL_DAG_PROVIDER_POLICY)
    :premium-model   reference model id

  Returns {\"status\" \"selected\"|\"no_candidate\"|\"invalid_snapshot\"|
  \"reference_unpriced\", \"selected_model\", \"candidates\", ...}.  Pure."
  [{:keys [models snapshot now-seconds env premium-model]}]
  (let [base {"rule" selection-rule
              "catalog_fingerprint" (catalog-fingerprint models)
              "catalog_size" (count models)
              "reference_model" premium-model}
        priced (try (snapshot/pricing snapshot now-seconds)
                    (catch Exception _ nil))]
    (if (nil? priced)
      (assoc base "status" "invalid_snapshot"
             "price_fingerprint" nil
             "candidates" [] "selected_model" nil
             "failure" "price snapshot is invalid, stale, or not model_price_snapshot/v1")
      (let [rates (snapshot-rates snapshot)
            policy (balanced/provider-policy env)
            live (catalog/selectable (constantly models) env)
            eligible (balanced/policy-eligible-models live priced policy)
            eligible-set (set eligible)
            rows (vec (for [m (sort (distinct models))
                            :let [rate (balanced/cost-rate m priced)
                                  reason (cond (not (contains? (set live) m)) "excluded_by_IMPL_DAG_MODELS"
                                               (not (contains? eligible-set m)) "excluded_by_provider_policy"
                                               (nil? rate) "unpriced")]]
                        (cond-> {"model" m
                                 "provider" (balanced/provider-of m priced)
                                 "eligible" (nil? reason)
                                 "token_rate_per_million" rate}
                          reason (assoc "excluded_reason" reason)
                          (nil? reason) (assoc "rates" (wire-rates (get rates m))))))
            ranked (->> rows (filter #(get % "eligible"))
                        (sort-by (juxt #(get % "token_rate_per_million") #(get % "model")))
                        vec)
            selected (get (first ranked) "model")
            reference-rates (get rates premium-model)
            result (assoc base
                          "price_fingerprint" (get snapshot "fingerprint")
                          "snapshot_generated_at" (get snapshot "generated_at")
                          "snapshot_expires_at" (get snapshot "expires_at")
                          "provider_policy" (:name policy)
                          "candidates" rows
                          "ranking" (mapv #(get % "model") ranked)
                          "selected_model" selected
                          "selected_rates" (wire-rates (get rates selected))
                          "reference_rates" (wire-rates reference-rates))]
      (cond
        (nil? selected)
        (assoc result "status" "no_candidate"
               "failure" "no live policy-eligible model has complete snapshot pricing")

        (nil? reference-rates)
        (assoc result "status" "reference_unpriced"
               "failure" (str "reference model " (pr-str premium-model)
                              " has no complete price in the snapshot"))

        :else (assoc result "status" "selected"))))))

;; ---------------------------------------------------------------------------
;; call normalization and accounting

(defn- call-identity [{:strs [requested_model provider_model identity]} selected]
  (ci/identity-status [{:requested-model requested_model :provider-model provider_model
                        :identity (some-> identity name keyword)}]
                      {:selected-model selected}))

(defn normalize-call
  "One SWE HTTP call (wire shape from swe.clj) as an artifact call row.  Usage
  stays per call; unknown counts stay nil."
  [call selected]
  (let [usage (cost/read-usage (get call "usage"))]
    (cond->
      {"call_id" (get call "call_id")
       "attempt" (get call "attempt")
       "status" (some-> (get call "status") (#(if (keyword? %) (name %) %)))
       "requested_model" (get call "requested_model")
       "reported_model" (get call "provider_model")
       "identity" (call-identity call selected)
       "input_tokens" (get usage "input_tokens")
       "output_tokens" (get usage "output_tokens")
       "cached_tokens" (get usage "cached_tokens")
       "duration_ms" (get call "elapsed_ms")}
      (get usage "cache_write_tokens") (assoc "cache_write_tokens" (get usage "cache_write_tokens")))))

(defn- rate-keys [rates]
  {:input_per_million (get rates "input_per_million")
   :output_per_million (get rates "output_per_million")
   :cached_input_per_million (get rates "cached_input_per_million")})

(defn- usage-map [row]
  {:input_tokens (get row "input_tokens")
   :output_tokens (get row "output_tokens")
   :cached_tokens (get row "cached_tokens")
   :cache_write_tokens (get row "cache_write_tokens")})

(defn- call-reasons
  "Why one call cannot be an exact point cost (empty when exact)."
  [row actual-rates reference-rates]
  (let [{:keys [input_tokens output_tokens cached_tokens cache_write_tokens]} (usage-map row)
        cached-rates? (some? (get actual-rates "cached_input_per_million"))
        ref-cached-rates? (some? (get reference-rates "cached_input_per_million"))]
    (cond-> []
      (not (and (count? input_tokens) (count? output_tokens)))
      (conj "missing_usage")

      (and (some? cached_tokens) (not (count? cached_tokens)))
      (conj "bad_cached_usage")

      (and (count? cached_tokens) (count? input_tokens) (> cached_tokens input_tokens))
      (conj "cached_exceeds_input")

      (and (nil? cached_tokens) (or cached-rates? ref-cached-rates?))
      (conj "cached_usage_unknown")

      (and (count? cached_tokens) (pos? cached_tokens) (not cached-rates?))
      (conj "actual_cached_rate_missing")

      (and (count? cached_tokens) (pos? cached_tokens) (not ref-cached-rates?))
      (conj "reference_cached_rate_missing")

      (and (some? cache_write_tokens) (not (zero? cache_write_tokens)))
      (conj "cache_write_rate_missing")

      (= "drift" (get row "identity")) (conj "identity_drift")
      (= "unknown" (get row "identity")) (conj "identity_unknown"))))

(defn- kw-reason [k] (str/replace (name k) "-" "_"))

(defn account
  "Price normalized call rows.  `actual-rates`/`reference-rates` are snapshot
  rate maps (string keys) for the selected and reference models.  Returns the
  artifact cost section."
  [rows {:keys [actual-rates reference-rates reference-model date]}]
  (let [rows (vec rows)
        priced-rows (mapv (fn [row]
                            (let [reasons (call-reasons row actual-rates reference-rates)
                                  usage (usage-map row)
                                  actual (avoided-cost/usage-cost usage (rate-keys actual-rates))
                                  reference (avoided-cost/usage-cost usage (rate-keys reference-rates))
                                  exact? (and (empty? reasons) (some? actual) (some? reference))]
                              (assoc row
                                     "actual_cost_usd" actual
                                     "reference_cost_usd" reference
                                     "cost_exact" exact?
                                     "unpriced_reasons" (cond-> reasons
                                                          (and (empty? reasons) (not exact?))
                                                          (conj "unpriced")))))
                          rows)
        reasons-by-id (into {} (for [r priced-rows :when (some? (get r "call_id"))]
                                 [(get r "call_id") (get r "unpriced_reasons")]))
        entries (mapv (fn [r] (assoc (usage-map r)
                                     :id (get r "call_id")
                                     :date date
                                     :cost_usd (when (get r "cost_exact") (get r "actual_cost_usd"))))
                      priced-rows)
        rate-rows (if reference-rates
                    [{"model" reference-model "effective" "1970-01-01"
                      "input_per_million" (get reference-rates "input_per_million")
                      "output_per_million" (get reference-rates "output_per_million")
                      "cached_input_per_million" (get reference-rates "cached_input_per_million")}]
                    [])
        {:keys [status actual-usd premium-usd avoided-usd coverage unpriced]}
        (if (seq entries)
          (avoided-cost/price-calls entries rate-rows reference-model)
          {:status :partial :coverage {:priced 0 :total 0} :unpriced []})
        unpriced (mapv (fn [{:keys [id reason]}]
                         {"call_id" id
                          "reasons" (if (and (= :missing-cost reason) (contains? reasons-by-id id))
                                      (get reasons-by-id id)
                                      [(kw-reason reason)])})
                       unpriced)
        priced-count (:priced coverage)
        cost-status (cond (and (= :complete status) (pos? priced-count)) "exact"
                          (pos? priced-count) "partial"
                          :else "unavailable")
        exact? (= "exact" cost-status)]
    {"cost_basis" cost-basis
     "status" cost-status
     "exact" exact?
     "actual_usd" (when exact? actual-usd)
     "reference_usd" (when exact? premium-usd)
     "avoided_usd" (when exact? avoided-usd)
     "priced_subtotal" (when (= "partial" cost-status)
                         {"actual_usd" actual-usd "reference_usd" premium-usd "avoided_usd" avoided-usd})
     "coverage" {"priced_calls" priced-count "total_calls" (:total coverage)
                 "reported_calls" (count rows)}
     "unpriced" (cond-> unpriced
                  (empty? rows) (conj {"call_id" nil "reasons" ["no_per_call_usage"]}))
     "calls" priced-rows}))

;; ---------------------------------------------------------------------------
;; artifact

(defn- write-json-atomic! [path value]
  (versions/check! :result value)
  (let [file (io/file path)
        tmp (io/file (str path ".tmp"))]
    (.mkdirs (.getParentFile (.getAbsoluteFile file)))
    (spit tmp (str (json/write-str value {:indent 2}) "\n"))
    (java.nio.file.Files/move (.toPath tmp) (.toPath file)
                              (into-array java.nio.file.CopyOption
                                          [java.nio.file.StandardCopyOption/REPLACE_EXISTING
                                           java.nio.file.StandardCopyOption/ATOMIC_MOVE]))
    path))

(defn- verification-section [evidence-path]
  (if (str/blank? (str evidence-path))
    {"status" "unavailable"
     "note" "standalone run: the SWE test gate is not independent verification"}
    (let [text (slurp evidence-path)
          doc (try (json/read-str text) (catch Exception _ nil))
          status (when (map? doc) (get doc "status"))]
      (when-not (contains? #{"passed" "failed"} status)
        (fail (str "--verification-evidence must be a JSON object with status passed or failed: "
                   evidence-path)))
      {"status" status
       "evidence_path" (.getAbsolutePath (io/file evidence-path))
       "evidence_sha256" (sha256-hex text)
       "source" "caller_supplied"})))

(defn saving-status
  "verified only with a succeeded execution, passed independent verification,
  and an exact cost; never verified for a failed or unverified result."
  [execution-status verification-status cost-status]
  (cond (not= "succeeded" execution-status) "not_a_saving_execution_failed"
        (not= "passed" verification-status) "unverified"
        (not= "exact" cost-status) "verified_execution_inexact_cost"
        :else "verified"))

;; ---------------------------------------------------------------------------
;; execution

(defn- failed-result
  "The failed execution result for `e`; `:attribution` (the SWE process's
  `errors/failure-attribution`: :error-kind, :router-code, :request-id) is
  present only when something is known."
  [e metrics]
  (let [attribution (errors/failure-attribution (ex-data e))]
    (cond-> {:status "failed" :metrics metrics :failure (ex-message e)}
      (seq attribution) (assoc :attribution attribution))))

(defn- dispatch!
  "Run the one SWE HTTP attempt.  Returns {:status :metrics :failure} and,
  on a failure with known attribution, :attribution."
  [executor node attempt-dir]
  (try
    (let [result (executor node {} attempt-dir)]
      {:status "succeeded" :metrics (get result "metrics" {})})
    (catch clojure.lang.ExceptionInfo e
      (failed-result e (or (:metrics (ex-data e)) {})))))

(defn run-single-task!
  "Select, persist, execute once, account, and write the artifact.  `opts`:
    :task :out-dir :writes :test-command :premium-model (required)
    :catalog :snapshot           parsed documents (else the system adapters)
    :worktree :repo :dispatcher-dir :profile :timeout-seconds
    :verification-evidence       optional JSON evidence file path
    :make-executor               seam (default impl-dag.swe/make-executor)
  Returns the final artifact map."
  [system {:keys [task out-dir writes test-command premium-model catalog snapshot
                  worktree repo dispatcher-dir profile timeout-seconds verification-evidence]
           :as opts}]
  (let [make-executor (or (:make-executor opts) swe/make-executor)
        out-dir (.getAbsolutePath (io/file out-dir))
        artifact-path (str out-dir "/" artifact-name)
        started (now-instant system)
        verification (verification-section verification-evidence)
        models (catalog-ids (or catalog ((or (:fetch system) (fail "no catalog: pass --catalog-file or configure the router")))))
        ;; a failed live pricing read never falls back: it yields no snapshot,
        ;; which selection reports as invalid_snapshot
        snap (cond snapshot snapshot
                   (:fetch-pricing system) (try ((:fetch-pricing system)) (catch Exception _ nil))
                   :else (fail "no price snapshot: pass --price-snapshot-file or configure the router"))
        selection (select-model {:models models :snapshot snap
                                 :now-seconds (.getEpochSecond started)
                                 :env (:env system) :premium-model premium-model})
        selected (get selection "selected_model")
        revision (sha256-hex (pr-str [task (vec writes) test-command profile selected]))
        attempt (str (random-uuid))
        base {"attempt_id" attempt "revision_id" revision
              "schema_version" schema-version
              "task" {"digest_sha256" (sha256-hex task) "chars" (count task)}
              "writes" (vec writes)
              "test_command" test-command
              "started_at" (str started)
              "selection" selection
              "execution" {"lane" "swe_http" "max_attempts" 1 "status" "pending"}
              "verification" verification
              "evidence" {"artifact" artifact-path}}]
    (run-store/ensure-run-dir! system out-dir)
    (if (not= "selected" (get selection "status"))
      (let [artifact (assoc base
                            "finished_at" (str (now-instant system))
                            "execution" {"lane" "swe_http" "max_attempts" 1 "status" "not_started"
                                         "failure" (get selection "failure")}
                            "cost" (account [] {:reference-model premium-model})
                            "saving_status" "not_a_saving_execution_failed")]
        (write-json-atomic! artifact-path artifact)
        artifact)
      (do
        ;; selection, candidates, rates and price fingerprint persist BEFORE dispatch
        (write-json-atomic! artifact-path (assoc base "phase" "selected"))
        (let [attempt-dir (str out-dir "/attempt-1")
              _ (.mkdirs (io/file attempt-dir))
              node (cond-> {"id" task-id "attempt_id" attempt "revision_id" revision
                            "brief" task
                            "writes" (vec writes)
                            "model" selected
                            "test_command" test-command
                            "max_attempts" 1}
                     profile (assoc "context_profile" profile))
              {:keys [status metrics failure attribution]}
              (try
                (dispatch! (make-executor (cond-> {:mode :http
                                                   :worktree-dir (or worktree (System/getProperty "user.dir"))
                                                   :repo-dir repo
                                                   :dispatcher-dir dispatcher-dir
                                                   :test-command test-command
                                                   :max-attempts 1
                                                   :run-process (:process system)
                                                   :env (or (:env system) {})}
                                            timeout-seconds (assoc :timeout-seconds timeout-seconds)))
                           node attempt-dir)
                (catch clojure.lang.ExceptionInfo e
                  (failed-result e {})))
              rows (mapv #(normalize-call % selected) (get metrics "calls"))
              rates (snapshot-rates snap)
              cost (account rows {:actual-rates (get rates selected)
                                  :reference-rates (get rates premium-model)
                                  :reference-model premium-model
                                  :date (subs (str started) 0 10)})
              evidence (into {"artifact" artifact-path}
                             (for [[k f] [["swe_task" "swe-task.edn"] ["swe_result" "swe-result.edn"]
                                          ["result_md" "result.md"]]
                                   :let [p (str attempt-dir "/" f)]
                                   :when (.isFile (io/file p))]
                               [k p]))
              artifact (assoc base
                              "phase" "finished"
                              "finished_at" (str (now-instant system))
                              "execution" (errors/assoc-some
                                           {"lane" "swe_http" "max_attempts" 1 "status" status
                                            "duration_seconds" (get metrics "duration_seconds")
                                            "requested_model" (get metrics "requested_model")
                                            "resolved_model" (get metrics "resolved_model")
                                            "identity_status" (get metrics "identity_status")
                                            "swe_metrics_usage"
                                            {"input_tokens" (get metrics "input_tokens")
                                             "output_tokens" (get metrics "output_tokens")
                                             "note" (str "SWE node-level totals; informational, never"
                                                         " added to or priced with per-call usage")}}
                                           "failure" failure
                                           "error_kind" (errors/error-kind-text (:error-kind attribution))
                                           "router_code" (:router-code attribution)
                                           "request_id" (:request-id attribution))
                              "cost" cost
                              "saving_status" (saving-status status (get verification "status")
                                                             (get cost "status"))
                              "evidence" evidence)]
          (write-json-atomic! artifact-path artifact)
          artifact)))))

;; ---------------------------------------------------------------------------
;; command

(def ^:private cli-spec
  {"--task" {}
   "--task-file" {}
   "--out-dir" {:required true}
   "--write" {:repeat true}
   "--test-command" {:required true}
   "--premium-model" {}
   "--catalog-file" {}
   "--price-snapshot-file" {}
   "--worktree" {}
   "--repo" {}
   "--swe-dispatcher" {}
   "--profile" {}
   "--timeout-seconds" {}
   "--verification-evidence" {}})

(defn- read-json-file [path what]
  (try (json/read-str (slurp path))
       (catch Exception e (fail (str "cannot read " what " " path ": " (ex-message e))))))

(defn parse-options
  "argv -> run-single-task! options.  Fails with exit-2 errors on bad input."
  [system args]
  (let [m (cli-args/parse "single-task" cli-spec args)
        env (or (:env system) {})
        task-text (cond
                    (and (get m "--task") (get m "--task-file"))
                    (fail "--task and --task-file are mutually exclusive")
                    (get m "--task") (get m "--task")
                    (get m "--task-file") (slurp (get m "--task-file"))
                    :else (fail "one of --task or --task-file is required"))
        premium (or (errors/blank->nil (get m "--premium-model"))
                    (errors/blank->nil (get env "IMPL_DAG_PREMIUM_MODEL"))
                    (fail "reference model required: --premium-model or IMPL_DAG_PREMIUM_MODEL"))
        writes (vec (get m "--write"))
        timeout (some-> (get m "--timeout-seconds")
                        (#(try (Long/parseLong %)
                               (catch NumberFormatException _
                                 (fail "--timeout-seconds must be an integer")))))]
    (when (str/blank? task-text) (fail "task is blank"))
    (when (empty? writes) (fail "at least one --write is required"))
    (when (str/blank? (get m "--test-command")) (fail "--test-command is blank"))
    (errors/assoc-some
     {:task task-text
      :out-dir (get m "--out-dir")
      :writes writes
      :test-command (get m "--test-command")
      :premium-model premium
      :dispatcher-dir (or (get m "--swe-dispatcher") (get env "SWE_DISPATCHER_DIR") (stack-manifest/swe-dispatcher-dir env))}
     :catalog (some-> (get m "--catalog-file") (read-json-file "catalog"))
     :snapshot (some-> (get m "--price-snapshot-file") (read-json-file "price snapshot"))
     :worktree (get m "--worktree")
     :repo (get m "--repo")
     :profile (get m "--profile")
     :timeout-seconds timeout
     :verification-evidence (get m "--verification-evidence"))))

(defn command
  "CLI handler: [system args] -> exit code.  0 when the attempt succeeded, 1
  when it failed or never started (the artifact is still written), 2 on
  argument errors."
  [system args]
  (let [artifact (run-single-task! system (parse-options system args))]
    (println (json/write-str {"artifact" (get-in artifact ["evidence" "artifact"])
                              "selected_model" (get-in artifact ["selection" "selected_model"])
                              "execution_status" (get-in artifact ["execution" "status"])
                              "cost_status" (get-in artifact ["cost" "status"])
                              "avoided_usd" (get-in artifact ["cost" "avoided_usd"])
                              "saving_status" (get artifact "saving_status")}))
    (if (= "succeeded" (get-in artifact ["execution" "status"])) 0 1)))
