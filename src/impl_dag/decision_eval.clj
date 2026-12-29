(ns impl-dag.decision-eval
  "Offline replay and calibration over exported decision cases.

  Lineage deduplication precedes temporal splitting. Unknown timestamps stay out
  of every split. Replay responses come only from injected adapters or static
  response documents; this namespace never calls a live model or activates a
  threshold/history mode."
  (:require [clojure.data.json :as json]
            [clojure.set :as set]
            [clojure.string :as str]
            [impl-dag.args :as cli-args]
            [impl-dag.decision-history :as history]
            [impl-dag.decision-memory :as memory]
            [impl-dag.errors :as errors]
            [observability.io :as obs-io])
  (:import [java.nio.charset StandardCharsets]
           [java.time Instant]))

(def ^:private max-export-bytes (* 50 1024 1024))
(def ^:private default-thresholds [0.0 0.1 0.2 0.3 0.4 0.5 0.6 0.7 0.8 0.9 0.95 0.99])

(defn- field [document key]
  (when (map? document)
    (or (get document (name key)) (get document (keyword key)))))

(defn- instant [value]
  (cond
    (instance? Instant value) value
    (string? value) (try (Instant/parse value) (catch Exception _ nil))
    :else value))

(defn parse-date [value]
  (instant value))

(defn- case-time [record]
  (instant (get record "timestamp")))

(defn- lineage-tokens [record]
  (let [correlation (get record "correlation" {})
        request (get record "request" {})]
    (into #{}
          (keep (fn [[document key prefix]]
                  (when-some [value (field document key)]
                    (str prefix value))))
          [[correlation :run-id "run:"]
           [correlation :revision-id "revision:"]
           [correlation :feature-id "feature:"]
           [correlation :lineage-id "lineage:"]
           [request :run_id "run:"]
           [request :run-id "run:"]
           [request :revision_id "revision:"]
           [request :revision-id "revision:"]
           [request :brief_id "brief:"]
           [request :brief-id "brief:"]
           [request :feature_id "feature:"]
           [request :feature-id "feature:"]
           [request :lineage_id "lineage:"]
           [request :lineage-id "lineage:"]])))

(defn- root-index [parent index]
  (loop [index index]
    (let [parent-index (nth parent index)]
      (if (= index parent-index) index (recur parent-index)))))

(defn deduplicate-by-lineage
  "Keep the earliest case in each transitive feature/revision lineage component."
  [records]
  (let [records (vec records)
        parent (atom (vec (range (count records))))
        token-indexes (reduce-kv
                       (fn [result index record]
                         (reduce (fn [acc token] (update acc token (fnil conj []) index))
                                 result (lineage-tokens record)))
                       {} records)]
    (doseq [[_ indexes] token-indexes
            :let [first-index (first indexes)]
            index (rest indexes)]
      (let [left (root-index @parent first-index)
            right (root-index @parent index)]
        (when-not (= left right)
          (swap! parent assoc right left))))
    (let [groups (vals (group-by (fn [[index _]] (root-index @parent index))
                                 (map-indexed vector records)))
          order (fn [[index record]]
                  [(if-some [timestamp (case-time record)]
                     (.toEpochMilli ^Instant timestamp)
                     Long/MAX_VALUE)
                   index])
          survivors (map (fn [group] (second (first (sort-by order group)))) groups)]
      (vec (sort-by (fn [record]
                      [(if-some [timestamp (case-time record)]
                         (.toEpochMilli ^Instant timestamp)
                         Long/MAX_VALUE)
                       (get record "case-id" "")])
                    survivors)))))

(defn split-temporal
  "Split after deduplication; unknown timestamps are reported, never trained on."
  [records validation-date holdout-date]
  (let [validation-date (instant validation-date)
        holdout-date (instant holdout-date)
        groups (group-by (fn [record]
                           (if-some [timestamp (case-time record)]
                             (cond
                               (and holdout-date
                                    (not (.isBefore ^Instant timestamp ^Instant holdout-date)))
                               :final-holdout
                               (and validation-date
                                    (not (.isBefore ^Instant timestamp ^Instant validation-date)))
                               :validation
                               :else :train)
                             :unknown-temporal))
                         records)]
    {:train (vec (get groups :train []))
     :validation (vec (get groups :validation []))
     :final-holdout (vec (get groups :final-holdout []))
     :unknown-temporal (vec (get groups :unknown-temporal []))}))

(defn latest-settled-records [records]
  (let [latest (reduce (fn [result record]
                         (if-some [case-id (get record "case-id")]
                           (assoc result case-id record)
                           result))
                       {} records)]
    (vec (keep (fn [[_ record]]
                 (when (contains? memory/settlement-outcomes (get record "status")) record))
               (sort-by key latest)))))

(defn- question-ids [record]
  (let [stored (get record "question-ids" [])
        request-questions (field (get record "request" {}) :questions)]
    (if (seq stored) (vec stored) (vec (keys (or request-questions {}))))))

(defn- first-present [document keys]
  (loop [remaining keys]
    (when-some [key (first remaining)]
      (if (contains? document key)
        (get document key)
        (recur (rest remaining))))))

(defn- prediction-for [record question-id known-count]
  (let [prediction (get record "prediction" {})
        answers (field prediction :answers)
        id (some-> question-id str)
        id-keyword (some-> question-id keyword)]
    (cond
      (not (map? prediction)) {"status" "unavailable" "reason" "prediction is not an object"}
      (and id (map? answers) (or (contains? answers id) (contains? answers id-keyword)))
      (or (get answers id) (get answers id-keyword))
      (= 1 known-count) prediction
      (and id (or (contains? prediction id) (contains? prediction id-keyword)))
      (get prediction id (get prediction id-keyword))
      :else {"status" "unavailable" "reason" "question-specific replay response unavailable"})))

(defn- decoded-gold-map [record]
  (let [gold (get-in record ["settlement" "gold_label"])]
    (cond
      (map? gold) gold
      (string? gold) (try
                       (let [decoded (json/read-str gold)]
                         (when (map? decoded) decoded))
                       (catch Exception _ nil))
      :else nil)))

(defn- gold-for [record question-id known-count]
  (let [gold (get-in record ["settlement" "gold_label"])
        gold-map (decoded-gold-map record)
        id (some-> question-id str)
        id-keyword (some-> question-id keyword)]
    (cond
      (and id gold-map (or (contains? gold-map id) (contains? gold-map id-keyword)))
      (or (get gold-map id) (get gold-map id-keyword))
      (= 1 known-count) gold
      :else nil)))

(defn evaluation-examples
  "Expand a case into question-specific examples without inventing labels."
  [record]
  (let [ids (question-ids record)
        known-count (count ids)
        ids (if (seq ids) ids [nil])]
    (mapv (fn [question-id]
            (let [question-type (when question-id
                                  (history/question-type-for-id question-id))]
              {"case-id" (get record "case-id")
               "question-id" (some-> question-id str)
               "question-type" (or question-type :unknown)
               "prediction" (prediction-for record question-id known-count)
               "gold-label" (gold-for record question-id known-count)}))
          ids)))

(defn- prediction-value [example]
  (let [prediction (get example "prediction" {})]
    (when (and (map? prediction) (not= "unavailable" (field prediction :status)))
      (first-present prediction
                     ["choice" "decision" "action" "readiness" "child_count"
                      "retry_budget" "implemented" "completed" "answer" "value" "count"
                      :choice :decision :action :readiness :child_count
                      :retry_budget :implemented :completed :answer :value :count]))))

(defn- label [value]
  (cond
    (nil? value) nil
    (keyword? value) (name value)
    (string? value) value
    (or (boolean? value) (number? value)) (str value)
    :else (json/write-str value)))

(defn- finite-probability [value]
  (when (number? value)
    (let [probability (double value)]
      (when (and (Double/isFinite probability) (<= 0.0 probability 1.0)) probability))))

(defn- prediction-confidence [example]
  (let [prediction (get example "prediction" {})
        direct (some #(field prediction %) [:confidence :probability :prob])
        probabilities (field prediction :probabilities)
        predicted (label (prediction-value example))]
    (or (finite-probability direct)
        (when (map? probabilities)
          (or (finite-probability (get probabilities predicted))
              (finite-probability (get probabilities (keyword predicted)))
              (some finite-probability (vals probabilities)))))))

(defn- brier-value [example]
  (let [gold (label (get example "gold-label"))
        predicted (label (prediction-value example))
        prediction (get example "prediction" {})
        probabilities (field prediction :probabilities)]
    (when (and gold predicted)
      (if (map? probabilities)
        (let [actions (set/union (set (map label (keys probabilities))) (set [gold predicted]))
              normalized (into {} (map (fn [[key value]] [(label key) (finite-probability value)]))
                               probabilities)]
          (when (every? some? (vals normalized))
            (reduce (fn [score action]
                      (let [observed (if (= gold action) 1.0 0.0)
                            probability (double (get normalized action 0.0))]
                        (+ score (* (- probability observed) (- probability observed)))))
                    0.0 actions)))
        (when-some [confidence (prediction-confidence example)]
          (let [observed (if (= gold predicted) 1.0 0.0)]
            (* (- confidence observed) (- confidence observed))))))))

(defn- accuracy-metrics [examples]
  (let [golden (filter #(some? (get % "gold-label")) examples)
        available (filter #(some? (prediction-value %)) golden)
        correct (count (filter #(= (label (get % "gold-label"))
                                   (label (prediction-value %))) available))]
    {:correct correct
     :total (count available)
     :ratio (when (pos? (count available)) (double (/ correct (count available))))
     :gold-without-prediction (- (count golden) (count available))}))

(defn- brier-metrics [examples]
  (let [scores (keep brier-value examples)]
    {:brier (when (seq scores) (double (/ (reduce + 0.0 scores) (count scores))))
     :count (count scores)
     :status (if (seq scores) "available" "unavailable")}))

(defn- confidence-stats [examples threshold]
  (let [eligible (filter #(and (some? (get % "gold-label"))
                               (some? (prediction-value %))
                               (some? (prediction-confidence %))) examples)
        selected (filter #(>= (prediction-confidence %) threshold) eligible)
        correct (count (filter #(= (label (get % "gold-label"))
                                   (label (prediction-value %))) selected))]
    {:threshold (double threshold)
     :coverage (if (seq eligible) (double (/ (count selected) (count eligible))) nil)
     :selective-accuracy (when (pos? (count selected)) (double (/ correct (count selected))))
     :total (count eligible)
     :selected (count selected)}))

(defn- example-metrics [examples]
  (let [examples (vec examples)]
    {:examples (count examples)
     :by-question-type (frequencies (map #(get % "question-type") examples))
     :with-gold-labels (count (filter #(some? (get % "gold-label")) examples))
     :accuracy (accuracy-metrics examples)
     :brier (brier-metrics examples)
     :confidence-coverage (mapv #(confidence-stats examples %) default-thresholds)
     :unavailable (count (filter #(nil? (prediction-value %)) examples))
     :unknown-type (count (filter #(= :unknown (get % "question-type")) examples))
     :unknown-confidence (count (filter #(and (some? (get % "gold-label"))
                                              (nil? (prediction-confidence %))) examples))}))

(defn evaluate [records]
  (let [examples (mapcat evaluation-examples records)
        grouped (group-by #(get % "question-type") examples)]
    (assoc (example-metrics examples)
           :total (count records)
           :per-question-type
           (into {} (map (fn [[question-type items]]
                           [question-type (example-metrics items)])) grouped))))

(defn- threshold-candidates [records]
  (let [examples (mapcat evaluation-examples records)
        observed (keep prediction-confidence examples)]
    (->> (concat default-thresholds observed)
         distinct
         sort
         vec)))

(defn evaluate-thresholds [records]
  (let [examples (mapcat evaluation-examples records)]
    (mapv #(confidence-stats examples %) (threshold-candidates records))))

(defn- recommend-threshold [entries]
  (when (seq entries)
    (let [rank (fn [entry]
                 [(or (:selective-accuracy entry) -1.0)
                  (or (:coverage entry) -1.0)
                  (- (:threshold entry))])
          selected (last (sort-by rank entries))]
      (assoc (select-keys selected [:threshold :coverage :selective-accuracy :total :selected])
             :selection_basis
             "Validation only: maximize selective accuracy, then coverage, then lower threshold."))))

(defn compare-replays
  "Evaluate injected two-argument adapters (fn [record context]) without live calls."
  ([records replay-adapters]
   (compare-replays records replay-adapters {}))
  ([records replay-adapters context]
   (into {}
         (map (fn [[adapter-name adapter]]
                (let [errors (atom 0)
                      replayed (mapv (fn [record]
                                       (try
                                         (let [prediction (adapter record context)]
                                           (if (map? prediction)
                                             (assoc record "prediction" prediction)
                                             (assoc record "prediction"
                                                    {"status" "unavailable"
                                                     "reason" "no replay response supplied"})))
                                         (catch Exception _
                                           (swap! errors inc)
                                           (assoc record "prediction"
                                                  {"status" "unavailable"
                                                   "reason" "replay adapter failed"}))))
                                     records)]
                  [adapter-name
                   (assoc (evaluate replayed)
                          :label (name adapter-name)
                          :adapter-errors @errors)])))
         (sort-by (comp str key) replay-adapters))))

(defn static-replay-adapters
  "Build offline adapters from {case-id {mode prediction}} response data."
  [responses]
  (into {}
        (map (fn [mode]
               (let [mode-name (name mode)]
                 [mode (fn [record _context]
                         (or (get-in responses [(get record "case-id") mode-name])
                             (get-in responses [(get record "case-id") (keyword mode-name)])
                             {"status" "unavailable"
                              "reason" "no static replay response supplied"}))])))
        [:legacy :compact-state :history-augmented]))

(defn run-evaluation
  [{:keys [store records validation-date holdout-date replay-adapters]}]
  (let [validation-date (instant validation-date)
        holdout-date (instant holdout-date)]
    (when (and validation-date holdout-date
               (not (.isBefore ^Instant validation-date ^Instant holdout-date)))
      (errors/throw-error "validation-date must be earlier than holdout-date"))
    (let [source (if store (memory/verified-cases store) (latest-settled-records (or records [])))
          deduplicated (deduplicate-by-lineage source)
          {:keys [train validation final-holdout unknown-temporal] :as split}
          (split-temporal deduplicated validation-date holdout-date)
          validation-thresholds (when (seq validation) (evaluate-thresholds validation))
          holdout-examples (mapcat evaluation-examples final-holdout)
          holdout-thresholds (when validation-thresholds
                               (mapv #(confidence-stats holdout-examples (:threshold %))
                                     validation-thresholds))
          replay-context {:train train
                          :split :final-holdout}]
      (errors/assoc-some
       {:input-count (count source)
        :deduplicated-count (count deduplicated)
        :lineage-removed (- (count source) (count deduplicated))
        :split (into {} (map (fn [[key value]] [key (count value)])) split)
        :train (evaluate train)}
       :validation (when (seq validation) (evaluate validation))
       :final-holdout (when (seq final-holdout) (evaluate final-holdout))
       :unknown-temporal (evaluate unknown-temporal)
       :threshold-evaluation
       (when validation-thresholds
         {:validation validation-thresholds
          :final-holdout holdout-thresholds
          :recommended-threshold (recommend-threshold validation-thresholds)
          :activation-status "not-activated"
          :reviewed-decision-required true})
       :replay-comparison
       (when (and replay-adapters (seq final-holdout))
         (compare-replays final-holdout replay-adapters replay-context))
       :interpretation
       "Offline metrics only; no production accuracy/savings improvement or activation is established."))))

(defn- read-document [fs path]
  (let [content (obs-io/read-file fs path)]
    (when (nil? content)
      (errors/throw-error (str "invalid or missing decision export " path ": file not found")))
    (when (> (alength (.getBytes content StandardCharsets/UTF_8)) max-export-bytes)
      (errors/throw-error (str "decision export exceeds " max-export-bytes " bytes")))
    content))

(defn read-cases [fs path]
  (let [content (read-document fs path)
        trimmed (str/trim content)]
    (if (str/starts-with? trimmed "[")
      (let [document (try (json/read-str trimmed)
                          (catch Exception exception
                            (errors/throw-error (str "invalid decision export: " (ex-message exception)))))]
        (when-not (vector? document) (errors/throw-error "decision export JSON must be an array"))
        document)
      (mapv (fn [[line-number line]]
              (try
                (json/read-str line)
                (catch Exception exception
                  (errors/throw-error
                   (str "invalid decision export at line " (inc line-number)
                        ": " (ex-message exception))))))
            (remove (fn [[_ line]] (str/blank? line))
                    (map-indexed vector (str/split-lines content)))))))

(defn read-responses [fs path]
  (let [content (read-document fs path)
        responses (try (json/read-str content)
                       (catch Exception exception
                         (errors/throw-error (str "invalid replay responses: " (ex-message exception)))))]
    (when-not (map? responses) (errors/throw-error "replay responses must be a JSON object"))
    responses))

(defn run [system args]
  (let [option (fn [flag] (second (drop-while #(not= % flag) args)))
        cases-path (option "--cases")
        validation-date (parse-date (option "--validation-date"))
        holdout-date (parse-date (option "--holdout-date"))]
    (when-not validation-date
      (errors/throw-error "decision-eval requires a valid ISO-8601 --validation-date"))
    (when-not holdout-date
      (errors/throw-error "decision-eval requires a valid ISO-8601 --holdout-date"))
    (let [records (read-cases (:fs system) cases-path)
          responses-path (option "--responses")
          adapters (when responses-path
                     (static-replay-adapters (read-responses (:fs system) responses-path)))
          result (run-evaluation {:records records
                                  :validation-date validation-date
                                  :holdout-date holdout-date
                                  :replay-adapters adapters})
          serialized (str (json/write-str result {:indent 2 :escape-slash false}) "\n")]
      (when-some [output (option "--output")]
        (obs-io/write-atomic! (:fs system) output serialized))
      (print serialized)
      0)))

(def ^:private cli-spec
  {"--cases" {:required true}
   "--validation-date" {:required true}
   "--holdout-date" {:required true}
   "--responses" {}
   "--output" {}})

(defn command [system args]
  (run system (cli-args/canonical "decision-eval" cli-spec args)))
