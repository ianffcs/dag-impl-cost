(ns impl-dag.quote
  "Pure, immutable record of the pre-execution cost estimate behind a decision.

  A quote is built from the inputs and output of
  `impl-dag.probabilistic-cost/select-action` and keeps the numbers as they were
  used, so a later price refresh or correction produces another quote and never
  changes this one. No IO, clock or randomness: `:created-at` comes from the
  caller, and storing the result of `record-quote` is the caller's job."
  (:require [clojure.string :as str]
            [impl-dag.errors :as errors]
            [impl-dag.probabilistic-cost :as cost]
            [impl-dag.revisions :as revisions]))

(def default-policy
  "The parameters `select-action` applies when its opts omit them. Quotes record
  effective values, so a later change of defaults cannot reinterpret a quote."
  {:minimum-success-probability 0.65
   :prior-successes 1.0
   :prior-failures 3.0
   :max-expected-full-path-cost-usd nil})

(def ^:private cost-tolerance
  "Relative difference attributed to floating-point summation order."
  1e-9)

(defn- canonical
  "Text of a value that ignores map and set order. Doubles use their bits, as in
  `price-snapshot/fingerprint`; keywords and strings stay distinct because the
  selector distinguishes them. Printer settings are fixed so that the calling
  thread cannot change the text."
  [value]
  (cond
    (map? value)
    (str "{"
         (str/join "," (sort (map (fn [[k v]] (str (canonical k) " " (canonical v)))
                                  value)))
         "}")
    (set? value) (str "#{" (str/join "," (sort (map canonical value))) "}")
    (sequential? value) (str "[" (str/join "," (map canonical value)) "]")
    (float? value) (format "#double %016x" (Double/doubleToLongBits (double value)))
    :else (binding [*print-readably* true *print-dup* false *print-meta* false]
            (pr-str value))))

(defn- inputs-digest
  "Digest of every evidence row and candidate field the selector can read."
  [rows candidates]
  (revisions/sha256-hex
   (canonical
    {:evidence (sort (map #(canonical [(cost/context %) (if (cost/failed? %) :failed :passed)
                                       (cost/known-cost (:cost-usd %))])
                          rows))
     :candidates (sort (map #(canonical [(cost/context %) (not= false (:eligible? %))
                                         (cost/known-cost (:estimated-cost-usd %))
                                         (or (cost/known-cost (:follow-up-cost-usd %)) 0.0)
                                         (cost/known-cost (:redispatch-cost-usd %))])
                            candidates))})))

(defn- quote-id [record]
  (revisions/sha256-hex
   (canonical [:impl-dag.quote/v1
               (select-keys record [:inputs-digest :selected-action :policy
                                    :price-observation-id])])))

(defn- candidate-estimate
  "Offer the candidate to the selector alone: a win returns its estimate, a
  refusal lists it under `:estimates`. This avoids repeating the formula here."
  [evidence opts candidate]
  (let [decision (cost/select-action evidence [candidate] opts)
        estimate (or (first (:estimates decision)) decision)]
    {:action (:action candidate)
     :scope (:scope candidate)
     :failure-type (:failure-type candidate)
     :eligible? (not= false (:eligible? candidate))
     :probability (:probability estimate)
     :expected-cost-usd (:expected-cost-usd estimate)}))

(def evidence-coverage
  "See `impl-dag.probabilistic-cost/evidence-coverage`."
  cost/evidence-coverage)

(def ranking-stability
  "See `impl-dag.probabilistic-cost/ranking-stability`."
  cost/ranking-stability)

(defn build-quote
  "Freeze the estimate behind `decision`, which must be the result of
  `(select-action evidence candidates opts)`. The optional map takes
  `:price-observation-id` and `:created-at`; each key is absent when not given.

  `:quote/id` is a SHA-256 over `:inputs-digest`, `:selected-action`, `:policy`
  and `:price-observation-id`, so it can be recomputed from a stored quote.
  `:inputs-digest` covers every cost and outcome the selector reads, even when a
  change leaves the mean alone. Three things are deliberately outside the id:
  - `:created-at`, so rebuilding the same quote later gives the same id;
  - `:candidates`, `:evidence-coverage` and `:ranking-stability`, which derive
    from the digested inputs;
  - rows and fields that the selector ignores.

  Ineligible candidates are listed with nil `:probability` and
  `:expected-cost-usd`, because the selector does not estimate them. The same
  holds for every candidate when the policy is invalid."
  ([evidence candidates opts decision]
   (build-quote evidence candidates opts decision nil))
  ([evidence candidates opts decision {:keys [price-observation-id created-at]}]
   (let [rows (filter (cost/considered-by candidates) evidence)
         policy (merge default-policy (select-keys opts (keys default-policy)))
         record (-> {:selected-action (:action decision)
                     :candidates (vec (sort-by canonical
                                               (map #(candidate-estimate evidence opts %)
                                                    candidates)))
                     :policy (update-vals policy cost/number->double)
                     :evidence-coverage (evidence-coverage evidence candidates)
                     :ranking-stability (ranking-stability evidence candidates opts)
                     :inputs-digest (inputs-digest rows candidates)}
                    (errors/assoc-some :price-observation-id price-observation-id)
                    (errors/assoc-some :created-at created-at))]
     (assoc record :quote/id (quote-id record)))))

(defn- same-cost? [left right]
  (or (= left right)
      (and (number? left) (number? right)
           (<= (abs (- left right))
               (* cost-tolerance (max (abs left) (abs right)))))))

(defn- same-content?
  "Equal apart from `:created-at` and floating-point noise in expected costs."
  [left right]
  (let [costs #(map :expected-cost-usd (:candidates %))
        others (fn [record]
                 (canonical (-> (dissoc record :created-at)
                                (update :candidates
                                        (partial mapv #(dissoc % :expected-cost-usd))))))]
    (and (= (others left) (others right))
         (every? true? (map same-cost? (costs left) (costs right))))))

(defn record-quote
  "Add `new-quote` under `decision-id` to `quotes`, a map of decision id to quote.
  Recording the same content again returns `quotes` unchanged, keeping the first
  `:created-at`. Different content is refused, like `settle-decision!`."
  [quotes decision-id new-quote]
  (if-some [existing (get quotes decision-id)]
    (if (same-content? existing new-quote)
      quotes
      (throw (errors/feature-run-error
              (str "Decision " decision-id " already has a different quote"))))
    (assoc quotes decision-id new-quote)))

(defn- document-key [k]
  (-> (if-let [prefix (namespace k)] (str prefix "_" (name k)) (name k))
      (str/replace "?" "")
      (str/replace "-" "_")))

(defn quote-document
  "The quote in the manifest's style: snake_case string keys, keywords as their
  names. `:quote/id` becomes `quote_id` and `:eligible?` becomes `eligible`.
  JSON has no NaN or infinity, so an invalid policy value of that kind becomes
  its text."
  [value]
  (cond
    (map? value) (into {} (map (fn [[k v]] [(document-key k) (quote-document v)])) value)
    (sequential? value) (mapv quote-document value)
    (keyword? value) (name value)
    (and (float? value) (not (Double/isFinite (double value)))) (str value)
    :else value))
