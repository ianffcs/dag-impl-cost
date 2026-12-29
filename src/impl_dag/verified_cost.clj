(ns impl-dag.verified-cost
  "Reconcile trusted request IDs against complete router attempt-ledger rows."
  (:require [clojure.data.json :as json]
            [clojure.java.io :as io]
            [clojure.string :as str]))

(def ^:private aggregate-tolerance-usd 1.0e-12)

(defn- valid-usd? [value]
  (and (number? value)
       (Double/isFinite (double value))
       (not (neg? (double value)))))

(defn- decimal [value]
  (bigdec (str value)))

(defn- duplicate-values [values]
  (->> values frequencies
       (keep (fn [[value n]] (when (> n 1) value)))
       (sort-by pr-str) vec))

(defn- known-cost? [attempt]
  (and (= true (get attempt "priced"))
       (= true (get attempt "cost_exact"))
       (= "upstream" (get attempt "usage_source"))
       (valid-usd? (get attempt "cost_usd"))))

(defn- aggregate-known? [record]
  (and (= true (get record "priced"))
       (= true (get record "cost_exact"))
       (valid-usd? (get record "cost_usd"))))

(defn- close-usd? [left right]
  (<= (Math/abs (- (double (decimal left)) (double (decimal right))))
      aggregate-tolerance-usd))

(defn- valid-attempt? [request-id attempt expected-seq]
  (let [cost (get attempt "cost_usd")
        exact? (and (= true (get attempt "priced"))
                    (= true (get attempt "cost_exact")))]
    (and (map? attempt)
         (= expected-seq (get attempt "seq"))
         (= (str request-id "." expected-seq) (get attempt "attempt_id"))
         (contains? #{"failed" "served" "aborted" "skipped"} (get attempt "result"))
         (or (not (contains? attempt "cost_usd"))
             (nil? cost)
             (valid-usd? cost))
         (or (not exact?) (valid-usd? cost)))))

(defn- record-errors [request-id record]
  (let [log (get record "attempt_log")
        attempts (when (sequential? log) (vec log))
        aggregate (get record "cost_usd")
        all-known? (and attempts (every? known-cost? attempts))
        subtotal (when all-known?
                   (reduce + BigDecimal/ZERO (map #(decimal (get % "cost_usd")) attempts)))]
    (cond-> []
      (not (map? record)) (conj {:kind :invalid-ledger-record :request-id request-id})
      (not (string? (get record "request_id")))
      (conj {:kind :invalid-request-id :request-id request-id})
      (not= request-id (get record "request_id"))
      (conj {:kind :request-id-mismatch :request-id request-id})
      (not (sequential? log))
      (conj {:kind :invalid-attempt-log :request-id request-id})
      (and attempts (or (not (integer? (get record "attempts")))
                        (not= (count attempts) (get record "attempts"))))
      (conj {:kind :attempt-count-mismatch :request-id request-id})
      (and attempts (empty? attempts))
      (conj {:kind :empty-attempt-log :request-id request-id})
      (and attempts
           (some true? (map-indexed (fn [idx attempt]
                                      (not (valid-attempt? request-id attempt (inc idx))))
                                    attempts)))
      (conj {:kind :invalid-attempt-row :request-id request-id})
      (and (contains? record "cost_usd")
           (some? aggregate)
           (not (valid-usd? aggregate)))
      (conj {:kind :invalid-request-cost :request-id request-id})
      (and (contains? record "cost_usd")
           (nil? aggregate)
           (aggregate-known? record))
      (conj {:kind :invalid-request-cost :request-id request-id})
      (and all-known? (aggregate-known? record)
           (not (close-usd? aggregate subtotal)))
      (conj {:kind :request-attempt-sum-mismatch :request-id request-id}))))

(defn reconcile
  "Reconcile independent trusted request IDs with complete router ledger rows.

  Returns :measured, :partial, :unavailable, or :mismatch. Unknown spend stays
  unknown; known partial spend is returned as a subtotal. Mismatches fail closed."
  [trusted-request-ids ledger-records]
  (let [expected (vec trusted-request-ids)
        records (vec ledger-records)
        ids (map #(when (map? %) (get % "request_id")) records)
        request-id-set (set ids)
        log-attempts (mapcat (fn [record]
                               (let [log (when (map? record) (get record "attempt_log"))]
                                 (when (sequential? log) log))) records)
        errors (vec (concat
                     (when (empty? expected) [{:kind :empty-expected-request-ids}])
                     (when (some #(or (not (string? %)) (empty? %)) expected)
                       [{:kind :invalid-expected-request-id}])
                     (when (seq (duplicate-values expected))
                       [{:kind :duplicate-expected-request-id :ids (duplicate-values expected)}])
                     (when (seq (duplicate-values ids))
                       [{:kind :duplicate-request-id :ids (duplicate-values ids)}])
                     (when (seq (remove (set expected) ids))
                       [{:kind :unexpected-request-id}])
                     (when (seq (remove request-id-set expected))
                       [{:kind :missing-request-id}])
                     (mapcat (fn [request-id record]
                               (record-errors request-id record))
                             expected
                             (map (fn [request-id]
                                    (first (filter #(and (map? %) (= request-id (get % "request_id"))) records)))
                                  expected))
                     (when (seq (duplicate-values (map #(when (map? %) (get % "attempt_id")) log-attempts)))
                       [{:kind :duplicate-attempt-id}])))
        attempts (vec log-attempts)
        known (filter known-cost? attempts)
        known-sum (reduce + BigDecimal/ZERO (map #(decimal (get % "cost_usd")) known))
        status (cond
                 (seq errors) :mismatch
                 (= (count known) (count attempts)) :measured
                 (seq known) :partial
                 :else :unavailable)]
    {:status status
     :cost-usd (when (and (not= status :mismatch) (seq known)) (double known-sum))
     :errors errors
     :attempt-count (when-not (seq errors) (count attempts))
     :failed-count (when-not (seq errors) (count (filter #(= "failed" (get % "result")) attempts)))
     :served-count (when-not (seq errors) (count (filter #(= "served" (get % "result")) attempts)))
     :usage-unknown-attempts (when-not (seq errors) (count (remove #(= "upstream" (get % "usage_source")) attempts)))}))

     (defn read-ledger-records
       "Read matching rows from direct, regular monthly ledger files only.
       Missing or malformed evidence is unavailable, never zero spend."
       ([] (read-ledger-records (or (System/getenv "SMALL_ROUTER_STATE_DIR")
                                    (str (System/getProperty "user.home")
                                         "/.local/state/small-router")) nil))
       ([directory] (read-ledger-records directory nil))
       ([directory request-ids]
        (try
          (let [ids (when (some? request-ids) (set request-ids))
                files (filter (fn [file]
                                (and (re-matches #"requests-[0-9]{4}-(0[1-9]|1[0-2])[.]jsonl"
                                                 (.getName file))
                                     (.isFile file)
                                     (not (java.nio.file.Files/isSymbolicLink (.toPath file)))))
                              (or (.listFiles (io/file directory)) []))]
            (into []
                  (mapcat (fn [file]
                            (with-open [reader (io/reader file)]
                              (into []
                                    (keep (fn [line]
                                            (when-not (str/blank? line)
                                              (let [record (json/read-str line)]
                                                (when (or (nil? ids)
                                                          (contains? ids (get record "request_id")))
                                                  record)))))
                                    (line-seq reader))))
                  files)))
                  (catch Exception _ []))))

     (defn receipt-request-ids [receipt {:keys [node-id revision-id attempt-id]}]
       (let [field (fn [m k] (or (get m k) (get m (name k))))
             identity (field receipt :identity)
             refs (field receipt :api-request-refs)
             ids (when (vector? refs) (mapv #(field % :request-id) refs))]
         (when (and (map? receipt)
                    (= "swe-execution-receipt/v1" (field receipt :schema))
                    (contains? #{:done "done"} (field receipt :status))
                    (string? (field receipt :receipt-id))
                    (not (str/blank? (field receipt :receipt-id)))
                    (= node-id (field identity :node-id))
                    (= attempt-id (field identity :attempt-id))
                    (= revision-id (field identity :revision-id))
                    (vector? refs)
                    (seq refs)
                    (every? #(and (map? %)
                                  (string? (field % :request-id))
                                  (not (str/blank? (field % :request-id)))
                                  (= attempt-id (field % :attempt-id))
                                  (integer? (field % :attempt))
                                  (pos? (field % :attempt))
                                  (contains? #{:router-response-header "router-response-header"}
                                             (field % :source))) refs)
                    (= (count ids) (count (distinct ids))))
           ids)))

(defn settle-receipt
  "Compute cost only for a passing independent verifier and an A2 receipt
  bound to the exact accepted execution attempt. Receipt refs are the only
  request-ID join; time, task text, and model names are never join keys."
  [receipt accepted verification-state ledger-records]
  (if-not (= "passed" verification-state)
    {:status :unverified :cost-usd nil}
    (if-let [request-ids (receipt-request-ids receipt accepted)]
      (let [trusted-ids (set request-ids)
            trusted-records (filterv #(contains? trusted-ids (get % "request_id")) ledger-records)]
        (assoc (reconcile request-ids trusted-records)
               :receipt-id (or (:receipt-id receipt) (get receipt "receipt-id"))
               :request-ids request-ids))
      {:status :mismatch :cost-usd nil :errors [{:kind :invalid-receipt}]})))
