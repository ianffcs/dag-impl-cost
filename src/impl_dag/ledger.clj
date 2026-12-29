(ns impl-dag.ledger
  "OBS-12: pure port of bet_ledger.py — the feature model-bet ledger.

  The LedgerStore reads and appends JSONL entries through the injected
  FileSystem adapter.  All domain logic (summarize, predict-from-entries,
  confidence, require-verified-done) is pure — no IO.

  LedgerError is a FeatureRunError.  Every bad-data failure is a LedgerError."
  (:require [clojure.data.json :as json]
            [clojure.set :as set]
            [malli.core :as m]
            [clojure.string :as str]
            [impl-dag.args :as cli-args]
            [impl-dag.cost :as cost]
            [impl-dag.errors :as errors]
            [impl-dag.feature :as feature]
            [impl-dag.iteration-cost :as iteration-cost]
            [impl-dag.judgment :as judgment]
            [impl-dag.output-lock :as output-lock]
            [impl-dag.paths :as paths]
            [impl-dag.persisted-schema :as schema]
            [impl-dag.revisions :as revisions]
            [impl-dag.run-store :as run-store]
            [observability.io :as io]))

;; The schema is deliberately permissive about oracle-owned optional fields,
;; while pinning the stable JSON contract and required verified-record facts.
(def model-bet-schema
  [:map
   ["node_id" :string] ["stage" :string] ["model" :string]
   ["outcome" [:enum "good" "wrong"]] ["weight" :int]
   ["rationale" :string]
   ["duration_seconds" [:maybe number?]] ["cost_usd" [:maybe number?]]
   ["predicted_minutes" [:maybe number?]] ["actual_minutes" [:maybe number?]]
   ["node_actual_minutes" [:maybe number?]] ["estimate_error_minutes" [:maybe number?]]
   ["predicted_cost_usd" [:maybe number?]] ["node_actual_cost_usd" [:maybe number?]]
   ["estimate_error_usd" [:maybe number?]]
   ["cost_precision" {:optional true} [:enum "exact" "upper_bound"]]])

(def prediction-schema
  "What `predict-from-entries` returns."
  [:map
   ["generated_at" :string] ["profile" :string] ["classification" [:maybe :map]]
   ["match" [:enum "domain+size" "domain" "global"]]
   ["sample_size" :int] ["confidence" [:enum "low" "medium" "high"]]
   ["predicted_minutes" [:maybe number?]] ["predicted_cost_usd" [:maybe number?]]
   ["cost_status" [:enum "estimated" "unavailable"]]
   ["cost_precision" {:optional true} [:enum "exact" "upper_bound"]]])

(def ledger-entry-schema
  [:map
   ["schema_version" [:= 1]] ["recorded_at" :string]
   ["feature_id" :string] ["project" :string] ["task" :string]
   ["profile" :string] ["strategy" [:maybe :string]]
   ["classification" [:map
                       ["domain" [:enum "api" "ui" "fullstack" "refactor" "infra" "docs" "data" "other"]]
                       ["size" [:enum "xs" "s" "m" "l" "xl"]]
                       ["risk" [:enum "low" "medium" "high"]]
                       ["complexity" [:enum "low" "medium" "high"]]]]
   ["prediction" [:maybe prediction-schema]]
   ["actual" [:map
               ["duration_seconds" [:maybe number?]]
               ["input_tokens" number?] ["output_tokens" number?]
               ["cost_usd" [:maybe number?]]
               ["cost_status" [:enum "measured" "upper_bound" "partial" "unavailable"]]
              ["cost_precision" {:optional true} [:enum "exact" "upper_bound"]]]]
   ["dispatch_mode" [:maybe :string]]
   ["verification" [:map ["state" [:= "passed"]]]]
   ["model_bets" [:vector model-bet-schema]]])

;; ---------------------------------------------------------------------------
;; LedgerError
;; ---------------------------------------------------------------------------

(defn ledger-error
  "Build a LedgerError (a FeatureRunError) with `message`."
  [message]
  (errors/feature-run-error message))

;; ---------------------------------------------------------------------------
;; Ledger path
;; ---------------------------------------------------------------------------

(defn ledger-path
  "Resolve IMPL_DAG_LEDGER first. Checkouts retain the historical ledger in
  the skill root; packaged installs keep mutable ledger data in user state."
  [env]
  (or (errors/blank->nil (get env "IMPL_DAG_LEDGER"))
      (str (if (paths/packaged-skill? env)
             (paths/state-root env)
             (paths/skill-root env))
           java.io.File/separator "bet-ledger.jsonl")))

;; ---------------------------------------------------------------------------
;; LedgerStore
;; ---------------------------------------------------------------------------

(defn parse-entries
  "Parse a string of JSONL lines into a vector of entry maps.  Throws a
  LedgerError with `invalid ledger JSON at <path>:<line>: <cause>` on any
  malformed line."
  [text path]
  (loop [entries []
         lines (str/split-lines text)
         number 1]
    (if (empty? lines)
      entries
      (let [line (first lines)]
        (if (str/blank? line)
          (recur entries (rest lines) (inc number))
          (let [parsed (try
                         (schema/decode line)
                         (catch Exception exc
                           (throw (ledger-error
                                   (str "invalid ledger JSON at " path ":" number ": " (ex-message exc))))))]
            (when-not (schema/supported? :ledger parsed)
              (throw (ledger-error (str "unsupported ledger schema at " path ":" number))))
            (recur (conj entries parsed) (rest lines) (inc number))))))))

(defn read-entries
  "Read all entries from the ledger at `path` through the injected filesystem.
  Returns [] when the file does not exist."
  [fs path]
  (let [text (io/read-file fs path)]
    (if (nil? text)
      []
      (parse-entries text path))))

(defn with-lock
  "Call `f` while holding the lock at `lock-path`, waiting for it if needed."
  [fs lock-path f]
  (let [handle (loop []
                 (if-let [handle (io/acquire-lock! fs lock-path)]
                   handle
                   (do (Thread/sleep 10) (recur))))]
    (try (f) (finally (io/release-lock! fs handle)))))

(defn with-ledger-lock
  "Call `f` while holding the lock that ledger appends take."
  [fs path f]
  ;; Closing a data fd can release this process's fcntl locks for that file.
  (with-lock fs (str (io/canonical-path fs path) ".lock") f))

(defn- append-under-lock!
  [fs path entry]
  (when-not (schema/supported? :ledger entry)
    (throw (ledger-error (str "unsupported ledger schema at " path))))
  (let [existing (read-entries fs path)
        feature-id (get entry "feature_id")]
    (when (some #(= (get % "feature_id") feature-id) existing)
      (throw (ledger-error (str "feature already recorded: " feature-id))))
    (io/append-line! fs path (json/write-str entry))))

(defn append-if-absent
  "Append an entry under the ledger lock. Reject a duplicate feature ID."
  [fs path entry]
  (with-ledger-lock fs path #(append-under-lock! fs path entry)))

;; ---------------------------------------------------------------------------
;; Classification validation
;; ---------------------------------------------------------------------------

(defn validate-classification
  "Validate a ledger classification.  Delegates to judgment/validate-classification
  and wraps any ContractError as a LedgerError."
  [value completed]
  (try
    (judgment/validate-classification value completed)
    (catch clojure.lang.ExceptionInfo exc
      (throw (ledger-error (ex-message exc))))))

;; ---------------------------------------------------------------------------
;; require-verified-done
;; ---------------------------------------------------------------------------

(defn require-verified-done
  "Raise a LedgerError unless `feature` has status \"done\" and `status` has
  verification state \"passed\"."
  [feature status]
  (let [feat-status (get feature "status")
        verif-state (get-in status ["verification" "state"])]
    (when-not (and (= feat-status "done") (= verif-state "passed"))
      (throw (ledger-error "only independently verified done features can enter the ledger")))))

(defn require-bets-for-metrics
  "Require one classification bet for every model represented in stage metrics."
  [metrics classification]
  (when (empty? metrics)
    (throw (ledger-error "no stage metrics found")))
  (let [missing (sort (set/difference
                       (set (map #(get % "model") metrics))
                       (set (keys (get classification "model_bets")))))]
    (when (seq missing)
      (throw (ledger-error (str "missing model bets: " (str/join ", " missing)))))))

(declare elapsed-seconds)

(defn build-bets
  "Build the oracle's per-stage bet facts from priced metrics and routing."
  [metrics classification routing profile]
  (->> metrics
       (remove #(false? (get % "accepted")))
       (mapv (fn [{:strs [stage node_id model duration_seconds cost_usd cost_precision]}]
               (let [;; Feature-level stages (verification) carry no node;
                     ;; attribute them to the runner's reserved node id.
                     node-id (or node_id (str "__" stage "__"))
                     bet (get-in classification ["model_bets" model])
                     decision (judgment/decision routing node-id)
                     predicted (when (= stage "exec") (judgment/time-estimate decision profile))
                     predicted-cost (when (= stage "exec") (judgment/estimated-usd decision))
                     actual-minutes (when-some [seconds duration_seconds]
                                      (/ (double seconds) 60.0))
                     node (cost/node-rollup metrics node-id)
                     node-minutes (:minutes node)
                     node-cost (:cost_usd node)]
                 (cond-> {"node_id" node-id "stage" stage "model" model
                  "outcome" (get bet "outcome") "weight" (get bet "weight")
                  "rationale" (get bet "rationale") "duration_seconds" duration_seconds
                  "cost_usd" cost_usd "predicted_minutes" predicted
                  "actual_minutes" actual-minutes "node_actual_minutes" node-minutes
                  "estimate_error_minutes" (when (and (some? node-minutes) (some? predicted))
                                             (- node-minutes predicted))
                  "predicted_cost_usd" predicted-cost "node_actual_cost_usd" node-cost
                  "estimate_error_usd" (when (and (some? node-cost) (some? predicted-cost))
                                          (- node-cost predicted-cost))}
                   (some? cost_usd) (assoc "cost_precision" (or cost_precision "exact"))))))))

(defn build-entry
  "Build a schema-checked ledger entry from a verified feature snapshot."
  [feature status planner routing classification metrics recorded-at project prior-doc]
  (let [actual-cost (cost/actual-cost-summary metrics)
        ;; always stated: an entry without it predates cached pricing
        actual-cost (cond->> actual-cost
                      (get actual-cost "cost_usd") (merge {"cost_precision" "exact"}))
        {:strs! [id] :strs [profile task prediction]} feature
        profile (or profile (judgment/profile routing))
        entry {"schema_version" 1
           "recorded_at" (cost/format-instant recorded-at)
           "feature_id" id "project" project "task" task
           "profile" profile "strategy" (get planner "strategy")
           "classification" (dissoc classification "model_bets")
           "prediction" prediction
           "actual" (merge {"duration_seconds" (elapsed-seconds feature metrics)
                            "input_tokens" (cost/py-sum (map #(or (get % "input_tokens") 0) metrics))
                            "output_tokens" (cost/py-sum (map #(or (get % "output_tokens") 0) metrics))}
                           actual-cost)
           "dispatch_mode" (judgment/dispatch-mode routing)
           "verification" (get status "verification")
           "model_bets" (build-bets metrics classification routing profile)}
        prior (when prior-doc (iteration-cost/prior-cost-summary prior-doc metrics))
        entry (cond-> entry
                prior (assoc "prior" prior
                             "combined" (cost/combined-cost (get entry "actual") prior)))]
      (when-not (m/validate ledger-entry-schema entry)
        (throw (ledger-error (str "ledger entry failed schema validation: "
                                  (pr-str (m/explain ledger-entry-schema entry))))))
    entry))

(defn- write-back [system out-dir feature-map entry ledger-path]
  (let [updated (assoc feature-map
                       "classification" (get entry "classification")
                       "actual" (get entry "actual")
                       "ledger" ledger-path)]
    ;; Each document is replaced atomically. The pending record below lets a
    ;; retry finish these idempotent writes after the ledger append committed.
    (feature/write-json system (feature/ledger-entry-path out-dir) entry)
    (feature/write-json system (feature/feature-path out-dir) updated)
    updated))

(defn- journal-path [out-dir]
  (str (str/replace (str out-dir) #"/+$" "") java.io.File/separator
       ".ledger-writeback.json"))

(defn- recover-writeback! [system out-dir ledger-path entries feature-id]
  (let [fs (:fs system)
        path (journal-path out-dir)
        text (io/read-file fs path)]
    (when-not (str/blank? text)
      (let [journal (try (json/read-str text)
                         (catch Exception exc
                           (throw (ledger-error (str "invalid ledger writeback journal at " path
                                                     ": " (ex-message exc))))))
            entry (get journal "entry")
            journal-feature-id (get entry "feature_id")
            target-ledger (or (get journal "ledger_path") ledger-path)
            recorded (some #(when (= journal-feature-id (get % "feature_id")) %) entries)]
        (cond
          (not= target-ledger ledger-path)
          (throw (ledger-error (str "pending ledger writeback targets " target-ledger
                                    "; retry with that ledger path")))

          (and recorded (not= journal-feature-id feature-id))
          (throw (ledger-error (str "pending ledger writeback belongs to feature " journal-feature-id)))

          (and recorded (= recorded entry))
          (do (write-back system out-dir (feature/read-json system (feature/feature-path out-dir))
                          entry ledger-path)
              (io/write-atomic! fs path "")
              entry)

          recorded
          (throw (ledger-error (str "ledger writeback journal conflicts with recorded feature: " journal-feature-id)))

          :else
          (do (io/write-atomic! fs path "") nil))))))

(declare record-new-feature!)

(defn- record-under-lock! [system out-dir classification-path ledger-path manifest store]
  (let [fs (:fs system)
        feature-map (feature/read-json system (feature/feature-path out-dir))
        feature-id (get feature-map "id")
        existing (read-entries fs ledger-path)
        recovered (recover-writeback! system out-dir ledger-path existing feature-id)]
    (if recovered
      recovered
      (do
        (when (some #(= feature-id (get % "feature_id")) existing)
          (throw (ledger-error (str "feature already recorded: " feature-id))))
        (record-new-feature! system out-dir classification-path ledger-path manifest store feature-map)))))

(defn- record-new-feature! [system out-dir classification-path ledger-path manifest store feature-map]
  (let [fs (:fs system)
        status (feature/read-json system (feature/status-path out-dir))
        _ (require-verified-done feature-map status)
        routing
        (if manifest
          (let [[bundle parsed-routing] (try (revisions/checked-active manifest)
                                             (catch clojure.lang.ExceptionInfo exc
                                               (throw (ledger-error (str "adaptive active revision is invalid: "
                                                                         (ex-message exc))))))
                revision-id (revisions/active-id manifest)
                accepted (get manifest "accepted" {})
                required (set (map #(get % "id") (get-in bundle ["dag" "nodes"])))
                problem (when (or (empty? bundle)
                                  (not= revision-id (get bundle "id"))
                                  (not= required (set (keys accepted))))
                          "adaptive run lacks fresh passing verification for its active revision")
                problem (or problem (run-store/verification-problem system store manifest revision-id accepted))]
            (when problem (throw (ledger-error (str "adaptive run lacks fresh passing verification: " problem))))
            parsed-routing)
          (judgment/routing (feature/read-json system (feature/routing-path out-dir))))
        classification (validate-classification (feature/read-json system classification-path) true)
        planner (feature/read-json system (feature/planner-decision-path out-dir))
        pricing (cost/system-pricing-table system)
        metrics (mapv #(cost/priced-metric % pricing)
                      (if manifest
                        (feature/stage-metrics system out-dir manifest)
                        (feature/stage-metrics system out-dir)))
        _ (require-bets-for-metrics metrics classification)
        _ (when (and manifest (not= "passed" (get-in manifest ["verification" "state"])))
            (throw (ledger-error "adaptive run lacks fresh passing verification for its active revision")))
        prior-doc (feature/read-json system (feature/prior-costs-path out-dir) false)
        entry (build-entry feature-map status planner routing classification metrics
                           (io/now (:clock system)) (System/getProperty "user.dir") prior-doc)
        path (journal-path out-dir)]
    (io/write-atomic! fs path (str (json/write-str {"entry" entry "ledger_path" ledger-path}) "\n"))
    (append-under-lock! fs ledger-path entry)
    (write-back system out-dir feature-map entry ledger-path)
    (io/write-atomic! fs path "")
    entry))

(defn record-feature
  "Record a verified done feature, serialize adaptive reads under its owner
  lock, and append/write back under the ledger lock."
  [system out-dir classification-path ledger-override]
  (let [fs (:fs system)
        out-dir (io/canonical-path fs out-dir)
        ledger-path (or ledger-override (ledger-path (:env system)))
        adaptive-path (feature/adaptive-manifest-path out-dir)]
    (if (io/exists? fs adaptive-path)
      (let [store (run-store/run-store system out-dir)]
        (run-store/with-owner system store
          (fn []
            (run-store/with-transaction!
              system store
              (fn [manifest _commit!]
                (output-lock/with-output-lock system out-dir
                  #(with-ledger-lock fs ledger-path
                     (fn [] (record-under-lock! system out-dir classification-path
                                                ledger-path
                                                (when (revisions/active-id manifest) manifest)
                                                store)))))))))
      (output-lock/with-output-lock system out-dir
        #(with-ledger-lock fs ledger-path
           (fn [] (record-under-lock! system out-dir classification-path ledger-path nil nil)))))))

(declare summarize)

(defn ledger-summary
  "Return per-model history from the current JSONL ledger."
  [fs path]
  (summarize (read-entries fs path)))

(def ^:private record-options
  {"--out-dir" {:required true} "--classification" {:required true} "--ledger" {}})

(def ^:private summary-options {"--ledger" {}})

(defn command
  "Shared CLI handler for `ledger record` and `ledger summary`.
  Takes `[system args]` and returns an exit code."
  [system args]
  (let [[operation & raw-args] args
        fs (:fs system)]
    (case operation
      "record"
      (let [args (cli-args/canonical "ledger record" record-options raw-args)
            out-dir (second (drop-while #(not= % "--out-dir") args))
            classification (second (drop-while #(not= % "--classification") args))
            ledger-arg (second (drop-while #(not= % "--ledger") args))
            entry (record-feature system out-dir classification ledger-arg)]
        (println (json/write-str entry {:indent 2}))
        0)

      "summary"
      (let [args (cli-args/canonical "ledger summary" summary-options raw-args)
            ledger-arg (second (drop-while #(not= % "--ledger") args))
            path (or ledger-arg (ledger-path (:env system)))
            summary (if (io/exists? fs path)
                      (with-ledger-lock fs path #(ledger-summary fs path))
                      (ledger-summary fs path))]
        (println (json/write-str summary {:indent 2}))
        0)

      (errors/throw-error "ledger requires a subcommand: record or summary"))))

;; ---------------------------------------------------------------------------
;; elapsed-seconds
;; ---------------------------------------------------------------------------

(defn elapsed-seconds
  "Compute elapsed wall-clock seconds from feature started_at to completed_at.
  Falls back to summing duration_seconds from metrics when the timestamps are
  unparseable or absent.

  Mirrors bet_ledger.elapsed_seconds: the fallback returns 0 for an empty
  metric list (Python's `sum([])`), and nil only when some metric lacks a
  duration_seconds value."
  [feature metrics]
  (try
    (let [start (java.time.Instant/parse (get feature "started_at"))
          end (java.time.Instant/parse (get feature "completed_at"))
          seconds (java.time.Duration/between start end)]
      (max 0.0 (double (.toSeconds seconds))))
    (catch Exception _
      (let [durations (map #(get % "duration_seconds") metrics)]
        (when (every? some? durations)
          (cost/py-sum durations))))))

;; ---------------------------------------------------------------------------
;; summarize
;; ---------------------------------------------------------------------------

(defn- median
  "Python statistics.median over a non-empty seq: the middle element for an
  odd count (its original numeric type), the mean of the two middle elements
  as a double for an even count."
  [values]
  (let [sorted (sort values)
        n (count sorted)]
    (if (odd? n)
      (nth sorted (quot n 2))
      (/ (+ (nth sorted (dec (quot n 2)))
            (nth sorted (quot n 2)))
         2.0))))

(defn- round-4
  "Python round(x, 4) on a double: scale by 10^4, round half to even, unscale.
  Matches CPython's round for the good_weight/weight ratios this produces."
  [x]
  (/ (Math/rint (* (double x) 10000.0)) 10000.0))

(defn- cost-samples
  "Costs to learn from in ledger `records` (bets or actuals): the exact ones,
  else whatever is known.  A record that states no precision was written when
  cached input was charged at the full rate, so it is an upper bound too.
  Returns {:costs [usd] :upper-bound? bool}."
  [records]
  (let [known (filter #(some? (get % "cost_usd")) records)
        exact (filter #(= "exact" (get % "cost_precision")) known)]
    {:costs (mapv #(get % "cost_usd") (if (seq exact) exact known))
     :upper-bound? (and (empty? exact) (boolean (seq known)))}))

(defn- mark-upper-bound
  "`m` with cost_precision as its last key; an array-map keeps its key order."
  [m upper-bound?]
  (if upper-bound?
    (apply array-map (concat (mapcat identity m) ["cost_precision" cost/UPPER_BOUND]))
    m))

(defn summarize
  "Summarize ledger entries per-model: bet counts, good/wrong, weight,
  median duration, median cost (see `cost-samples`).  Returns
  {\"feature_count\" <int> \"models\" <map>} with the Python oracle's
  snake_case string keys so JSON output matches bet_ledger.summarize."
  [entries]
  (let [models (reduce
                (fn [acc entry]
                  (reduce
                   (fn [acc bet]
                     (let [model (get bet "model")
                           outcome (get bet "outcome")
                           weight (get bet "weight" 0)
                           dur (get bet "duration_seconds")]
                       (update acc model
                               (fn [stat]
                                 (let [stat (or stat {"bets" 0 "good" 0 "wrong" 0 "weight" 0
                                                      "good_weight" 0
                                                      "durations_seconds" [] "bet_records" []})]
                                   (-> stat
                                       (update "bets" inc)
                                       (update outcome inc)
                                       (update "weight" + weight)
                                       (update "good_weight" + (if (= outcome "good") weight 0))
                                       (cond-> (some? dur) (update "durations_seconds" conj dur))
                                       (update "bet_records" conj bet)))))))
                   acc
                   (get entry "model_bets" [])))
                {}
                entries)
        ;; Python dicts keep insertion order (first bet per model, then the
        ;; fixed stat keys); array-maps keep that order in the JSON output.
        model-order (distinct (for [entry entries
                                    bet (get entry "model_bets" [])]
                                (get bet "model")))
        final-models
        (apply array-map
               (mapcat (fn [model]
                         (let [stat (get models model)
                               durations (get stat "durations_seconds")
                               {:keys [costs upper-bound?]} (cost-samples (get stat "bet_records"))
                               weight (get stat "weight")]
                           [model
                            (-> (array-map
                                 "bets" (get stat "bets")
                                 "good" (get stat "good")
                                 "wrong" (get stat "wrong")
                                 "weight" weight
                                 "good_weight" (get stat "good_weight")
                                 "good_rate" (if (pos? weight)
                                                 (round-4 (/ (get stat "good_weight") weight))
                                                 nil)
                                 "median_duration_seconds" (when (seq durations) (median durations))
                                 "median_cost_usd" (when (seq costs) (median costs))
                                 "cost_sample_count" (count costs))
                                (mark-upper-bound upper-bound?))]))
                       model-order))]
    {"feature_count" (count entries)
     "models" final-models}))

;; ---------------------------------------------------------------------------
;; confidence
;; ---------------------------------------------------------------------------

(defn confidence
  "Return a confidence string based on sample size: high >= 5, medium >= 3,
  else low."
  [sample-size]
  (cond
    (>= sample-size 5) "high"
    (>= sample-size 3) "medium"
    :else "low"))

;; ---------------------------------------------------------------------------
;; predict-from-entries
;; ---------------------------------------------------------------------------

(defn predict-from-entries
  "Prediction from in-memory ledger entries: the narrowest non-empty tier
  (domain+size, then domain, then global) among entries of this profile.
  `now` is the injected Instant for generated_at.  Returns a prediction map with the Python oracle's snake_case string keys
  (generated_at, profile, classification, match, sample_size, confidence,
  predicted_minutes, predicted_cost_usd, cost_status, model_stats)."
  [entries classification profile now]
  (let [profile-entries (filter #(= (get % "profile") profile) entries)
        exact (filter #(and (= (get-in % ["classification" "domain"])
                               (get classification "domain"))
                            (= (get-in % ["classification" "size"])
                               (get classification "size")))
                      profile-entries)
        domain (filter #(= (get-in % ["classification" "domain"])
                           (get classification "domain"))
                       profile-entries)
        [selected match] (cond
                           (seq exact) [exact "domain+size"]
                           (seq domain) [domain "domain"]
                           :else [profile-entries "global"])
        durations (keep (fn [entry]
                          (let [seconds (get-in entry ["actual" "duration_seconds"])]
                            (when (some? seconds) (/ (double seconds) 60.0))))
                        selected)
        {:keys [costs upper-bound?]} (cost-samples (map #(get % "actual") selected))
        cnt (count selected)]
    ;; array-map: ten keys in the Python dict's insertion order.
    (-> (array-map
         "generated_at" (cost/format-instant now)
         "profile" profile
         "classification" classification
         "match" match
         "sample_size" cnt
         "confidence" (confidence cnt)
         "predicted_minutes" (when (seq durations) (median durations))
         "predicted_cost_usd" (when (seq costs) (median costs))
         "cost_status" (if (seq costs) cost/COST_ESTIMATED cost/COST_UNAVAILABLE)
         "model_stats" (get (summarize selected) "models"))
        (mark-upper-bound upper-bound?))))
