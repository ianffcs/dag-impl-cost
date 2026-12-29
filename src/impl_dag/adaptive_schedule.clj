(ns impl-dag.adaptive-schedule
  "Pure deterministic admission of already-ready DAG nodes."
  (:require [clojure.string :as str])
  )

(defn- valid-nonnegative-number? [x]
  (and (number? x) (not (neg? x)) (Double/isFinite (double x))))

(defn- candidate-key [history {:keys [id evidence-quality diversity-key estimated-cost]}]
  [(if (number? evidence-quality) (- (double evidence-quality)) Double/POSITIVE_INFINITY)
   (get history (or diversity-key id) -1)
   (if (valid-nonnegative-number? estimated-cost) (double estimated-cost) Double/POSITIVE_INFINITY)
   (str id)])

(defn- write-scopes-overlap? [a b]
  (let [a (str/replace (str a) #"/$" "")
        b (str/replace (str b) #"/$" "")]
    (or (= a b)
        (.startsWith ^String a (str b "/"))
        (.startsWith ^String b (str a "/")))))

(defn- never-limits
  "Limits that keep `candidate` out even as the only pick with all resources free."
  [{:keys [remaining-budget caps]} {:keys [resources estimated-cost]}]
  (let [requests (or resources {})]
    (cond-> (if (map? requests)
              (into []
                    (keep (fn [[r amount]]
                            (when-not (and (contains? caps r)
                                           (valid-nonnegative-number? amount)
                                           (<= amount (get caps r)))
                              {:limit :resource :resource r :needs amount :capacity (get caps r)})))
                    requests)
              [{:limit :resource :needs requests}])
      (and (some? remaining-budget)
           (or (not (valid-nonnegative-number? estimated-cost))
               (> estimated-cost remaining-budget)))
      (conj {:limit :budget :needs estimated-cost :left remaining-budget}))))

(defn- deferred-limits
  "Limits that keep `candidate`, which has no never-limits, from joining `wave`."
  [{:keys [slots remaining-budget caps reserve-write-scopes? write-scopes-in-use]}
   {:keys [picked spent used]}
   {:keys [resources writes estimated-cost]}]
  (let [ids (fn [pred] (into [] (comp (filter pred) (map :id)) picked))
        overlaps? (fn [held]
                    (some (fn [scope] (some #(write-scopes-overlap? scope %) held)) writes))]
    (cond-> []
      (= slots (count picked))
      (conj {:limit :slots :to (mapv :id picked)})
      (and (some? remaining-budget) (> (+ spent estimated-cost) remaining-budget))
      (conj {:limit :budget :to (ids #(pos? (:estimated-cost %)))})
      true
      (into (keep (fn [[r amount]]
                    (when (> (+ (get used r 0) amount) (get caps r))
                      {:limit :resource :resource r
                       :to (ids #(pos? (get-in % [:resources r] 0)))})))
            resources)
      (and reserve-write-scopes?
           (or (overlaps? write-scopes-in-use) (some #(overlaps? (:writes %)) picked)))
      (conj {:limit :write-scope :to (ids #(overlaps? (:writes %)))}))))

(defn- greedy-wave
  "Fill a wave from `candidates`, re-ranking after each pick."
  [{:keys [slots initial] :as env} diversity-history candidates]
  (loop [remaining candidates
         {:keys [picked spent used] :as wave} {:picked [] :spent 0 :used initial}
         history diversity-history
         ordinal (inc (reduce max -1 (filter number? (vals diversity-history))))]
    (if (or (empty? remaining) (= slots (count picked)))
      wave
      (let [{:keys [id resources estimated-cost diversity-key] :as candidate}
            (first (sort-by #(candidate-key history %) remaining))
            remaining (into [] (remove #(= (:id %) id)) remaining)]
        (if (seq (deferred-limits env wave candidate))
          (recur remaining wave history ordinal)
          (recur remaining
                 {:picked (conj picked candidate)
                  :spent (+ spent (or estimated-cost 0))
                  :used (merge-with + used (or resources {}))}
                 (assoc history (or diversity-key id) ordinal)
                 (inc ordinal)))))))

(defn select-wave
  "Select up to `:slots` candidates without exceeding budget or resource bounds.

  Candidates are maps with a unique :id, optional numeric :evidence-quality,
  :diversity-key, :estimated-cost, :resources (resource->amount) and :writes.
  Options include :remaining-budget (nil means uncapped), :resource-capacities,
  :resource-in-use, :diversity-history (key->last-selection ordinal),
  :reserve-write-scopes? and :write-scopes-in-use.

  Selection is greedy: repeatedly take the highest-ranked remaining candidate
  that still fits. Rank is highest evidence first, then the least recently used
  diversity key, then lowest cost, then id; diversity is re-ranked after each
  pick. It does not maximise a total.

  Returns selected candidate maps in dispatch order, aggregate reservations,
  and :verdicts, id->{:verdict v} for every candidate, where v is :selected,
  :deferred (does not fit this wave) or :never (cannot fit even alone with all
  resources free: malformed request, undeclared resource, request above
  capacity, or under a finite budget a missing, invalid or too large cost).
  :deferred and :never also carry a non-empty :limits vector; a deferred
  limit's :to names the picks holding it, empty when running work or
  :resource-in-use does."
  [candidates {:keys [slots remaining-budget resource-capacities resource-in-use diversity-history
                      reserve-write-scopes? write-scopes-in-use]
               :or {resource-capacities {} resource-in-use {} diversity-history {}}}]
  (when-not (and (integer? slots) (not (neg? slots)))
    (throw (ex-info "slots must be a non-negative integer" {:slots slots})))
  (when-not (or (nil? remaining-budget) (valid-nonnegative-number? remaining-budget))
    (throw (ex-info "remaining budget must be non-negative or nil" {:remaining-budget remaining-budget})))
  (let [caps (merge (zipmap (keys resource-capacities) (repeat 0)) resource-capacities)
        initial (merge (zipmap (keys caps) (repeat 0)) resource-in-use)
        valid-cap? (fn [[_ amount]] (valid-nonnegative-number? amount))]
    (when-not (every? valid-cap? caps)
      (throw (ex-info "resource capacities must be non-negative numbers" {:resource-capacities caps})))
    (when-not (every? valid-cap? initial)
      (throw (ex-info "resource usage must be non-negative numbers" {:resource-in-use initial})))
    (let [env {:slots slots :remaining-budget remaining-budget :caps caps :initial initial
               :reserve-write-scopes? reserve-write-scopes? :write-scopes-in-use write-scopes-in-use}
          never (into {} (map (juxt :id #(never-limits env %))) candidates)
          {:keys [picked spent] :as wave}
          (greedy-wave env diversity-history (into [] (filter #(empty? (never (:id %)))) candidates))
          picked-ids (into #{} (map :id) picked)]
      {:selected picked
       :budget-reserved spent
       :resource-reserved (reduce (fn [acc {:keys [resources]}]
                                    (merge-with + acc resources)) {} picked)
       :verdicts (into {}
                       (map (fn [{:keys [id] :as candidate}]
                              [id (cond
                                    (seq (never id)) {:verdict :never :limits (never id)}
                                    (picked-ids id) {:verdict :selected}
                                    :else {:verdict :deferred
                                           :limits (deferred-limits env wave candidate)})]))
                       candidates)})))

(defn describe-verdict
  "A verdict's limits as one line of text, joined with \"; \"."
  [{:keys [verdict limits]}]
  (str/join
    "; "
    (map (fn [{:keys [limit resource needs left capacity to] :as l}]
           (let [subject (case limit
                           :resource (str "resource " resource)
                           :write-scope "write scope"
                           (name limit))]
             (cond
               (= :deferred verdict) (if (seq to)
                                       (str subject " lost to " (str/join ", " to))
                                       (str subject " held by running work or the caller's baseline"))
               (= :budget limit) (if (valid-nonnegative-number? needs)
                                   (str "estimated cost " needs " exceeds the remaining budget " left)
                                   "estimated cost is missing or invalid under a finite budget")
               (not (contains? l :resource)) "resource request is malformed"
               (nil? capacity) (str subject " has no declared capacity")
               :else (str subject " needs " needs " but capacity is " capacity))))
         limits)))
