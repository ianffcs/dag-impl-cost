(ns impl-dag.iteration-cost
  "OBS-18 orchestration iteration accounting and CLI handlers."
  (:require [clojure.data.json :as json]
            [clojure.string :as str]
            [impl-dag.args :as cli-args]
            [impl-dag.cost :as cost]
            [impl-dag.errors :as errors]
            [impl-dag.feature :as feature]
            [impl-dag.output-lock :as output-lock]
            [impl-dag.run-store :as run-store]
            [observability.io :as io]))

(def current-item-id "kimi-current-orchestration")
(def default-kimi-model "kimi-k3-deepinfra")

(def ^:private stage-identity-keys
  ["stage" "node_id" "attempt" "attempt_id" "model" "input_tokens" "output_tokens"])

(defn- active-stage-key [record]
  (when (and (get record "id") (get record "stage"))
    (select-keys record stage-identity-keys)))

(defn- active-stage-duplicate?
  [record active-metrics]
  (when-let [key (active-stage-key record)]
    (some #(= key (select-keys % stage-identity-keys)) active-metrics)))

(defn prior-cost-summary
  "Summarize known prior spend. With active stage metrics, exclude only an
  attributed iteration whose complete stage identity and usage exactly match
  an active metric. Unattributed and different-attempt records are retained."
  ([prior-doc]
   (prior-cost-summary prior-doc nil))
  ([prior-doc active-metrics]
   (let [items (or (get prior-doc "items") [])
         records (mapcat (fn [item]
                           (if (seq (get item "iterations"))
                             (get item "iterations")
                             (let [actual (get item "actual_cost_usd")
                                   estimated (get item "estimated_cost_usd")
                                   has-components? (or (number? actual) (number? estimated))]
                               (cond-> []
                                 (number? actual) (conj {"usage_status" "actual" "cost_usd" actual})
                                 (number? estimated) (conj {"usage_status" "estimated" "cost_usd" estimated})
                                 (= "partial" (get item "cost_status")) (conj {"cost_status" "partial"})
                                 (not has-components?) (conj item)))))
                         items)
         records (remove #(active-stage-duplicate? % active-metrics) records)
         classify (fn [record]
                    (let [status (or (get record "usage_status") (get record "cost_status"))
                          amount (get record "cost_usd")]
                      (cond
                        (number? (get record "actual_cost_usd"))
                        ["actual" (get record "actual_cost_usd") false]
                        (number? (get record "estimated_cost_usd"))
                        ["estimated" (get record "estimated_cost_usd") false]
                        (and (number? amount) (contains? #{"actual" "measured" "partial"} status))
                        ["actual" amount (= status "partial")]
                        (and (number? amount) (= status "estimated"))
                        ["estimated" amount false]
                        (number? amount) ["unknown" amount true]
                        :else ["unknown" nil true])))
         classified (mapv classify records)
         priced (filter #(number? (second %)) classified)
         actual-values (map second (filter #(= "actual" (first %)) priced))
         estimated-values (map second (filter #(= "estimated" (first %)) priced))
         actual? (seq actual-values)
         estimated? (seq estimated-values)
         incomplete? (some #(or (= "unknown" (first %)) (nth % 2)) classified)
         status (cond
                  (empty? records) "unavailable"
                  incomplete? "partial"
                  (and actual? estimated?) "mixed"
                  actual? "actual"
                  estimated? "estimated"
                  :else "partial")]
     (cond-> {"cost_usd" (when (seq priced) (cost/py-sum (map second priced)))
             "cost_status" status
             "actual_cost_usd" (when actual? (cost/py-sum actual-values))
             "estimated_cost_usd" (when estimated? (cost/py-sum estimated-values))}
      (some cost/upper-bound? records) (assoc "cost_precision" cost/UPPER_BOUND)))))

(defn- parse-int [label value]
  (try
    (let [n (Long/parseLong value)]
      (when (neg? n) (errors/throw-error (str label " must be non-negative")))
      n)
    (catch NumberFormatException _ (errors/throw-error (str label " must be an integer")))))

(defn- acquire! [fs lock-path]
  (loop [attempt 0]
    (if-let [lock (io/acquire-lock! fs lock-path)]
      lock
      (if (< attempt 999)
        (do (Thread/sleep 10) (recur (inc attempt)))
        (errors/throw-error (str "could not acquire prior-costs lock " lock-path))))))

(defn- validate-attribution!
  "Validate optional attribution fields and return their persisted JSON keys."
  [{:keys [stage node-id attempt attempt-id]}]
  (doseq [[label value] [["stage" stage] ["node-id" node-id] ["attempt-id" attempt-id]]]
    (when (and (some? value) (or (not (string? value)) (str/blank? value)))
      (errors/throw-error (str label " must be a non-blank string"))))
  (when (and (some? attempt)
             (or (not (integer? attempt)) (instance? Boolean attempt) (not (pos? attempt))))
    (errors/throw-error "attempt must be a positive integer"))
  (when (and stage (nil? attempt) (nil? attempt-id))
    (errors/throw-error "stage requires attempt or attempt-id"))
  (when (and (= "exec" stage) (nil? node-id))
    (errors/throw-error "exec stage requires node-id"))
  (cond-> {}
    (some? stage) (assoc "stage" stage)
    (some? node-id) (assoc "node_id" node-id)
    (some? attempt) (assoc "attempt" attempt)
    (some? attempt-id) (assoc "attempt_id" attempt-id)))

(defn- record-iteration-under-lock!
  [system {:keys [out-dir iteration model input-tokens output-tokens cached-tokens usage-status
                  stage node-id attempt attempt-id]}]
  (when-not (contains? #{"actual" "estimated"} usage-status)
    (errors/throw-error "usage status must be actual or estimated"))
  (when (or (neg? input-tokens) (neg? output-tokens))
    (errors/throw-error "token counts must be non-negative"))
  (when (and cached-tokens (> cached-tokens input-tokens))
    (errors/throw-error "cached tokens are part of the input tokens and cannot exceed them"))
  (when (or (nil? iteration) (empty? iteration))
    (errors/throw-error "iteration ID must not be empty"))
  (let [attribution (validate-attribution! {:stage stage :node-id node-id
                                            :attempt attempt :attempt-id attempt-id})
        fs (:fs system)
        path (feature/prior-costs-path out-dir)
        lock-path (str path ".lock")
        lock (acquire! fs lock-path)]
    (try
      (let [doc (or (feature/read-json system path false) {"currency" "USD" "items" []})
            items (get doc "items")]
        (when-not (vector? items) (errors/throw-error (str "invalid items in " path)))
        (let [item (or (some #(when (= current-item-id (get % "id")) %) items)
                       {"id" current-item-id "label" "Orchestration / current DAG"
                        "source" "Orchestration token iterations" "iterations" []})
              its (vec (or (get item "iterations") []))]
          (when (some #(= iteration (get % "id")) its)
            (errors/throw-error (str "duplicate orchestration iteration ID: " iteration)))
          (let [record (merge {"id" iteration "model" model "input_tokens" input-tokens
                               "output_tokens" output-tokens "usage_status" usage-status
                               "recorded_at" (cost/format-instant (io/now (:clock system)))}
                              (when cached-tokens {"cached_tokens" cached-tokens})
                              attribution)
                priced (cost/priced-metric record (cost/system-pricing-table system))
                record (assoc priced "cost_status" (if (some? (get priced "cost_usd")) usage-status "unavailable"))
                rollup-input (mapv (fn [it] {:cost_usd (get it "cost_usd")
                                             :usage_status (get it "usage_status")
                                             :input_tokens (get it "input_tokens")
                                             :output_tokens (get it "output_tokens")})
                                   (conj its record))
                rollup (cost/rollup-iterations rollup-input)
                updated-item (merge item rollup)
                updated-item (assoc updated-item "iterations" (conj its record)
                                    "basis" "Token counts are priced at the matching model USD-per-million rates; actual and estimated portions remain separate.")
                new-items (if (some #(= current-item-id (get % "id")) items)
                            (mapv #(if (= current-item-id (get % "id")) updated-item %) items)
                            (conj items updated-item))
                new-doc (assoc doc "items" new-items)]
            (feature/write-json system path new-doc)
            updated-item)))
      (finally (io/release-lock! fs lock)))))

(defn record-iteration!
  "Record an orchestration iteration atomically with respect to ledger snapshots."
  [{:keys [fs] :as system} {:keys [out-dir] :as iteration}]
  (let [out-dir (io/canonical-path fs out-dir)]
    (output-lock/with-output-lock system out-dir
      #(record-iteration-under-lock! system (assoc iteration :out-dir out-dir)))))

(defn- parse-attempt [value]
  (when (some? value)
    (parse-int "attempt" value)))

(defn- command* [system args default-model command-name]
  (let [spec {"--out-dir" {:required true} "--iteration" {:required true}
              "--model" (cond-> {} (nil? default-model) (assoc :required true))
              "--input-tokens" {:required true} "--output-tokens" {:required true}
              "--cached-tokens" {}
              "--usage-status" {:choices ["actual" "estimated"] :default "estimated"}
              "--stage" {} "--node-id" {} "--attempt" {} "--attempt-id" {}}
        parsed (merge {"--model" default-model "--usage-status" "estimated"}
                      (cli-args/parse command-name spec args))
        out-dir (.getCanonicalPath (java.io.File. (get parsed "--out-dir")))
        _ (run-store/ensure-run-dir! system out-dir)
        result (record-iteration! system {:out-dir out-dir
                                           :iteration (get parsed "--iteration")
                                           :model (get parsed "--model" default-model)
                                           :input-tokens (parse-int "input tokens" (get parsed "--input-tokens"))
                                           :output-tokens (parse-int "output tokens" (get parsed "--output-tokens"))
                                           :cached-tokens (some->> (get parsed "--cached-tokens") (parse-int "cached tokens"))
                                           :usage-status (get parsed "--usage-status" "estimated")
                                           :stage (get parsed "--stage")
                                           :node-id (get parsed "--node-id")
                                           :attempt (parse-attempt (get parsed "--attempt"))
                                           :attempt-id (get parsed "--attempt-id")})
        _summary (prior-cost-summary {"items" [result]})
        precision (get (last (get result "iterations")) "cost_precision")]
    (println (json/write-str (cond-> {"iteration" (get parsed "--iteration")
                              "iteration_cost_usd" (get (last (get result "iterations")) "cost_usd")
                              "iteration_cost_status" (get (last (get result "iterations")) "cost_status")
                              "total_cost_usd" (get result "cost_usd")
                              "total_cost_status" (get result "cost_status")
                              "actual_cost_usd" (get result "actual_cost_usd")
                              "estimated_cost_usd" (get result "estimated_cost_usd")}
                               precision (assoc "iteration_cost_precision" precision))
                             :indent 2))
    0))

(defn command [system args]
  (command* system args nil "iteration-cost"))

(defn kimi-command [system args]
  (command* system args default-kimi-model "kimi-cost"))
