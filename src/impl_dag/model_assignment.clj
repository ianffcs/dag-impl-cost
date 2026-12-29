(ns impl-dag.model-assignment
  "Model assignment: the named independence rules between model roles.  It
  returns a whole assignment or the rules that conflict.  Pure."
  (:require [clojure.string :as str]
            [impl-dag.errors :as errors]))

(def rules
  "The named rules.  A rule's `:role` model must differ from every model of the
  `:against` roles: by id (`:model`), by known provider (`:provider`), or by
  proven provider (`:provider-proof`)."
  [{:id :verifier-differs-from-execution :role :verification :against [:execution] :differ-by :model}
   {:id :verifier-differs-from-plan :role :verification :against [:plan] :differ-by :model}
   {:id :verifier-provider-differs-from-execution :role :verification :against [:execution] :differ-by :provider}
   {:id :revisor-differs-from-work :role :revisor :against [:execution :plan] :differ-by :model}
   {:id :revisor-provider-differs-from-work :role :revisor :against [:execution :plan] :differ-by :provider}
   {:id :revisor-provider-proven :role :revisor :against [:execution :plan] :differ-by :provider-proof}])

(defn provider-of
  "The provider for `model` id: the pricing entry's `provider`, else
  `deepinfra` when the id itself says so (mirroring deepinfra-candidates),
  else `unknown`."
  [model pricing]
  (let [entry (get pricing model)]
    (if (and (map? entry) (not (str/blank? (str (get entry "provider" "")))))
      (str (get entry "provider"))
      (if (str/includes? (str/lower-case model) "deepinfra")
        "deepinfra"
        "unknown"))))

(defn cost-rate
  "A comparable cost rate for `model`: input+output USD per million tokens,
  or nil when unpriced.  Cost-first selection treats unpriced models as
  worst, never as free."
  [model pricing]
  (let [entry (get pricing model)]
    (when (and (map? entry)
               (number? (get entry "input_per_million"))
               (number? (get entry "output_per_million")))
      (+ (double (get entry "input_per_million"))
         (double (get entry "output_per_million"))))))

(defn- rule [id]
  (or (some #(when (= id (:id %)) %) rules)
      (errors/throw-error (str "unknown model assignment rule " id))))

(defn- broken? [differ-by evidence model other]
  (case differ-by
    :model (= model other)
    :provider (= :same (evidence model other))
    :provider-proof (= :unproven (evidence model other))))

(defn conflicts
  "The requested rules that the `:pins` break, as
  {:rule :role :model :other-role :other} maps; nil models are ignored."
  [{:keys [pins pricing provider-evidence] requested :rules}]
  (let [evidence (or provider-evidence
                     (fn [a b]
                       (if (= (provider-of a pricing) (provider-of b pricing))
                         :same
                         :proven-different)))]
    (vec (for [{:keys [id role against differ-by]} (mapv rule requested)
               model (get pins role)
               :when (some? model)
               other-role against
               other (get pins other-role)
               :when (and (some? other) (broken? differ-by evidence model other))]
           {:rule id :role role :model model :other-role other-role :other other}))))

(defn compatible-models
  "The `models` that break no rule when each is pinned alone to `role`."
  [request role models]
  (filterv #(empty? (conflicts (assoc-in request [:pins role] [%]))) models))

(defn- exact-rate
  "The cost rate as an exact number, so sums do not depend on float rounding;
  nil when unpriced or not finite."
  [model pricing]
  (when-let [rate (cost-rate model pricing)]
    (when (Double/isFinite rate)
      (rationalize rate))))

(defn- preference
  "Ordering key of a whole assignment; smallest wins."
  [{:keys [choose pricing]} assignment]
  (let [chosen (mapv assignment choose)
        rates (mapv #(exact-rate % pricing) chosen)]
    [(count (filter nil? rates)) (reduce +' 0 (remove nil? rates)) chosen]))

(defn- enumerate
  "The enumeration adapter: the best {role model} for `problem`, or nil."
  [{:keys [choose allowed] :as problem}]
  (->> choose
       (reduce (fn [partials role]
                 (for [partial-assignment partials
                       model (get allowed role)
                       :let [extended (assoc partial-assignment role model)]
                       :when (empty? (conflicts
                                      (update problem :pins merge (update-vals extended vector))))]
                   extended))
               [{}])
       (sort-by #(preference problem %))
       first))

(defn- subsets
  "The subsets of `xs` with `n` members, in the order of `xs`."
  [xs n]
  (cond
    (zero? n) [[]]
    (seq xs) (concat (map #(into [(first xs)] %) (subsets (rest xs) (dec n)))
                     (subsets (rest xs) n))
    :else []))

(defn assign
  "A whole assignment for the `:choose` roles, or the smallest set of requested
  rules that makes one impossible."
  ([request] (assign request nil))
  ([{:keys [pins choose allowed] :as request} {:keys [adapter] :or {adapter :enumeration}}]
   (let [solve (case adapter
                 :enumeration enumerate
                 (errors/throw-error (str "unknown model assignment adapter " adapter)))
         choose (vec choose)
         allowed (into {} (map (fn [role] [role (vec (distinct (get allowed role)))])) choose)
         empty-roles (filterv #(empty? (get allowed %)) choose)
         problem (assoc request :choose choose :allowed allowed)
         attempt (fn [candidate]
                   (when (empty? (conflicts candidate))
                     (if (empty? choose) {} (solve candidate))))]
     (when (some #(contains? pins %) choose)
       (errors/throw-error "a role cannot be both chosen and pinned"))
     (if (seq empty-roles)
       {:status :conflict :rules [] :roles-without-models empty-roles}
       (if-let [assignment (attempt problem)]
         {:status :assigned :assignment assignment}
         (let [requested (filterv (set (:rules request)) (map :id rules))]
           {:status :conflict
            :rules (vec (some (fn [n]
                                (some #(when-not (attempt (assoc problem :rules %)) %)
                                      (subsets requested n)))
                              (range 1 (inc (count requested)))))
            :roles-without-models []}))))))
