(ns impl-dag.model-facts
  "A8: deterministic, sourced model facts for the shortlist.

  A fact map is built ONLY for an exact model id that the router returned from
  its authorized `/v1/models` listing; pinned pricing never adds ids.  Every
  field is a fact with a source or nil (unknown):

    {:id           exact wire id (a `-di` suffix is part of the identity and
                   is never stripped, normalised or interpreted)
     :provider     string or nil, with :provider-source (:producer or :pinned)
                   and :provider-conflict true when sources disagree (then
                   :provider is nil: conflicting evidence proves nothing)
     :price        nil or {:input_per_million :output_per_million :basis
                   :as_of :alias_of}  -- basis is :producer-declared,
                   :pinned-exact or :pinned-alias
     :price-status :declared | :pinned-fresh | :pinned-stale |
                   :pinned-unknown-age | :unknown
     :capabilities vector of strings, or nil
     :context      positive integer, or nil}

  Price precedence is fixed: (1) the producer's declared pricing for the exact
  id, (2) the pinned pricing table entry keyed by the exact id, (3) a pinned
  entry that lists the exact id in an explicit `aliases` array.  Anything else
  is unknown: no suffix stripping, no dotted-to-dashed rewriting, no name
  tokens, never zero.  Provider evidence AUGMENTS identity checks (see
  `provider-evidence`); it never proves independence by itself.
  Pure: no IO."
  (:require [clojure.string :as str])
  (:import (java.time Duration Instant)))

(def price-unit "USD_PER_MILLION_TOKENS")

(defn- bad-entry? [entry]
  (or (not (map? entry))
      (not= "model" (get entry "object"))
      (not (string? (get entry "id")))
      (str/blank? (get entry "id"))
      (and (contains? entry "provider") (not (string? (get entry "provider"))))
      (and (contains? entry "context") (not (pos-int? (get entry "context"))))
      (and (contains? entry "capabilities")
           (not (and (sequential? (get entry "capabilities"))
                     (every? string? (get entry "capabilities")))))
      (and (contains? entry "pricing")
           (let [pricing (get entry "pricing")]
             (not (and (map? pricing)
                       (= price-unit (get pricing "unit"))
                       (every? #(and (number? %) (not (neg? %)))
                               (cond-> [(get pricing "input_per_million") (get pricing "output_per_million")]
                                 (contains? pricing "cached_input_per_million")
                                 (conj (get pricing "cached_input_per_million"))))))))))

(defn catalog-warning [payload]
  (let [data (get payload "data")]
    (cond
      (not (and (map? payload) (= "list" (get payload "object")) (contains? payload "data")
                (or (nil? data) (sequential? data)))) :invalid-list
      (some bad-entry? data) :invalid-model
      (not= (map #(get % "id") data) (sort (distinct (map #(get % "id") data)))) :unordered-or-duplicate
      (some (fn [entry] (some #(contains? entry %) ["ready" "readiness" "availability" "status"])) data)
      :unexpected-readiness)))

(def default-max-age-days
  "A pinned price older than this (when its as_of is known) is stale."
  30)

;; ---------------------------------------------------------------------------
;; catalog entries -> sorted unique entries
;; ---------------------------------------------------------------------------

(defn entries
  "Normalise the `data` list of a /v1/models payload into a vector of entry
  maps (string keys), sorted by exact id, unique, non-blank ids only.  Entries
  repeated with different content collapse to a bare {\"id\" id}: conflicting
  evidence is dropped, never merged."
  [data]
  (->> (if (sequential? data) data [])
       (filter map?)
       (keep (fn [m] (let [id (some-> (get m "id") str)]
                       (when-not (str/blank? id)
                         (assoc m "id" id)))))
       (group-by #(get % "id"))
       (sort-by key)
       (mapv (fn [[id group]]
               (if (apply = group) (first group) {"id" id})))))

;; ---------------------------------------------------------------------------
;; field validators (fail closed to nil = unknown)
;; ---------------------------------------------------------------------------

(defn- non-negative-number? [v]
  (and (number? v) (not (instance? Boolean v))
       (not (Double/isNaN (double v))) (not (Double/isInfinite (double v)))
       (>= (double v) 0.0)))

(defn- rate-pair
  "{:input_per_million :output_per_million} when both are valid non-negative
  numbers, else nil."
  [m]
  (let [i (get m "input_per_million") o (get m "output_per_million")]
    (when (and (non-negative-number? i) (non-negative-number? o))
      {:input_per_million i :output_per_million o})))

(defn- producer-price
  "The producer's pricing block when it carries both rates and the exact unit
  USD_PER_MILLION_TOKENS; nil otherwise (an unknown unit is unknown pricing)."
  [entry]
  (let [p (get entry "pricing")]
    (when (and (map? p) (= price-unit (get p "unit")))
      (some-> (rate-pair p) (assoc :basis :producer-declared)))))

(defn- aliases-of [pinned-entry]
  (let [a (get pinned-entry "aliases")]
    (if (and (sequential? a) (every? string? a)) a [])))

(defn- pinned-match
  "[pinned-key pinned-entry basis] for the exact id, else for the single
  pinned entry explicitly listing the id in `aliases`; nil when absent or when
  more than one entry claims the alias (ambiguous)."
  [pinned id]
  (let [exact (get pinned id)]
    (if (map? exact)
      [id exact :pinned-exact]
      (let [claims (->> pinned
                        (filter (fn [[_ e]] (and (map? e) (some #{id} (aliases-of e)))))
                        (sort-by key))]
        (when (= 1 (count claims))
          (let [[k e] (first claims)] [k e :pinned-alias]))))))

(defn- pinned-price [[k e basis]]
  (some-> (rate-pair e)
          (assoc :basis basis :as_of (get e "as_of")
                 :alias_of (when (= basis :pinned-alias) k))))

(defn- parse-instant [s]
  (try (when (string? s) (Instant/parse s)) (catch Exception _ nil)))

(defn- pinned-status
  "Freshness of a pinned price.  Unknown age is not fresh; without a `now` a
  known as_of cannot be judged and is reported as unknown age too."
  [price now max-age-days]
  (let [as-of (parse-instant (:as_of price))]
    (cond
      (nil? as-of) :pinned-unknown-age
      (nil? now) :pinned-unknown-age
      (.isAfter (.minus ^Instant now (Duration/ofDays (long max-age-days))) as-of) :pinned-stale
      :else :pinned-fresh)))

(defn- clean-string [v]
  (when (and (string? v) (not (str/blank? v))) v))

(defn- caps [entry]
  (let [c (get entry "capabilities")]
    (when (and (sequential? c) (seq c) (every? #(and (string? %) (not (str/blank? %))) c))
      (vec c))))

(defn- context [entry]
  (let [c (get entry "context")]
    (when (and (integer? c) (pos? c)) (long c))))

;; ---------------------------------------------------------------------------
;; one fact
;; ---------------------------------------------------------------------------

(defn fact
  "The fact map for one /v1/models `entry` given the `pinned` pricing table
  (id -> map, possibly empty).  `opts` {:now Instant :max-age-days n}."
  ([entry pinned] (fact entry pinned {}))
  ([entry pinned {:keys [now max-age-days] :or {max-age-days default-max-age-days}}]
   (let [id (get entry "id")
         match (pinned-match pinned id)
         pinned-p (some-> match pinned-price)
         prod-p (producer-price entry)
         price (or prod-p pinned-p)
         prod-prov (clean-string (get entry "provider"))
         pin-prov (some-> match second (get "provider") clean-string)
         conflict? (boolean (and prod-prov pin-prov (not= prod-prov pin-prov)))
         provider (when-not conflict? (or prod-prov pin-prov))]
     (cond-> {:id id
              :provider provider
              :price price
              :price-status (cond prod-p :declared
                                  pinned-p (pinned-status pinned-p now max-age-days)
                                  :else :unknown)
              :capabilities (caps entry)
              :context (context entry)}
       provider (assoc :provider-source (if prod-prov :producer :pinned))
       conflict? (assoc :provider-conflict true)))))

(defn facts
  "id -> fact for every sorted unique authorized entry."
  ([raw-entries pinned] (facts raw-entries pinned {}))
  ([raw-entries pinned opts]
   (into (sorted-map)
         (map (fn [e] [(get e "id") (fact e (or pinned {}) opts)]))
         raw-entries)))

;; ---------------------------------------------------------------------------
;; derived, comparable values
;; ---------------------------------------------------------------------------

(defn blended-rate
  "input+output USD per million tokens (the measure balanced-routing uses), or
  nil when the price is unknown.  Never 0 for an unknown price."
  [f]
  (when-let [p (:price f)]
    (+ (double (:input_per_million p)) (double (:output_per_million p)))))

(defn price-tier
  "0 current price (declared or fresh pinned), 1 pinned but stale or of unknown
  age, 2 unknown.  Lower is preferred; a tier never turns unknown into free."
  [f]
  (case (:price-status f)
    (:declared :pinned-fresh) 0
    (:pinned-stale :pinned-unknown-age) 1
    2))

(defn any-price?
  "True when at least one fact carries a price."
  [fact-map]
  (boolean (some :price (vals fact-map))))

(defn provider-evidence
  "Provider evidence for a verifier/executor pair.  Returns :proven-different
  only when BOTH providers are known facts that differ; :same when both are
  known and equal; :unproven otherwise (unknown, conflicting or missing
  facts).  Callers must keep their identity checks and may only use
  :same to refuse; :proven-different never replaces them."
  [fact-map id-a id-b]
  (let [a (get fact-map id-a) b (get fact-map id-b)
        pa (:provider a) pb (:provider b)]
    (cond
      (or (nil? pa) (nil? pb)) :unproven
      (= (str/lower-case pa) (str/lower-case pb)) :same
      :else :proven-different)))

(defn summarize
  "JSON-ready view of a fact for catalog output: unknown stays null."
  [f]
  (let [p (:price f)]
    {"provider" (:provider f)
     "provider_source" (some-> (:provider-source f) name)
     "provider_conflict" (boolean (:provider-conflict f))
     "price" (when p {"input_per_million" (:input_per_million p)
                      "output_per_million" (:output_per_million p)
                      "basis" (name (:basis p))
                      "as_of" (:as_of p)
                      "alias_of" (:alias_of p)})
     "price_status" (name (:price-status f))
     "capabilities" (:capabilities f)
     "context" (:context f)}))
