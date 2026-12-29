(ns impl-dag.probabilistic-cost
  "Pure, evidence-based selection among eligible adaptive actions.

  Inputs are deliberately normalized by the runtime: only independently
  verified outcomes belong in `:evidence`; censored, stale, and unverified
  attempts must be omitted. Candidate costs represent expected spend through
  verification, including likely follow-up work."
  )

(def ^:private default-alpha 1.0)
(def ^:private default-beta 3.0)

(def ^:private invalid-policy "invalid probability, prior, or cost ceiling policy")

(defn number->double
  "Numbers as doubles, as the selector reads them; -0.0 becomes 0.0."
  [value]
  (if (number? value) (+ 0.0 (double value)) value))

(defn known-cost
  "The cost as the selector would use it, or nil when it would ignore it."
  [value]
  (when (number? value)
    (let [amount (number->double value)]
      (when (and (Double/isFinite amount) (not (neg? amount))) amount))))

(defn- finite-nonnegative? [x]
  (some? (known-cost x)))

(def context
  "The fields that tie an evidence row to a candidate."
  (juxt :action :scope :failure-type))

(defn failed? [row]
  (contains? #{:failed "failed"} (:verification row)))

(defn considered-by
  "Predicate for the evidence rows that match any of `candidates` and count as
  verified outcomes for the selector."
  [candidates]
  (let [contexts (set (map context candidates))]
    #(and (contains? #{:passed :failed "passed" "failed"} (:verification %))
          (contains? contexts (context %)))))

(defn evidence-coverage
  "Count the verified outcomes that match a supplied candidate, and how many
  carry a usable cost. `:failed-cost-coverage` is the priced share of failures,
  nil when there are none."
  [evidence candidates]
  (let [rows (filter (considered-by candidates) evidence)
        priced? #(some? (known-cost (:cost-usd %)))
        failures (filter failed? rows)]
    {:outcome-count (count rows)
     :priced-count (count (filter priced? rows))
     :failed-count (count failures)
     :failed-cost-coverage (when (seq failures)
                             (double (/ (count (filter priced? failures))
                                        (count failures))))}))

(def ^:private coverage-keys [:priced-count :outcome-count :failed-cost-coverage])

(defn- exact
  "The decimal value that a cost is written as, without binary rounding."
  [amount]
  (rationalize (double amount)))

(defn- estimate [evidence candidate opts]
  (let [rows (filterv (considered-by [candidate]) evidence)
        passed (count (filter #(#{:passed "passed"} (:verification %)) rows))
        failed (- (count rows) passed)
        alpha (+ (double (:prior-successes opts default-alpha)) passed)
        beta (+ (double (:prior-failures opts default-beta)) failed)
        probability (/ alpha (+ alpha beta))
        costs (keep #(known-cost (:cost-usd %)) rows)
        follow-up (if (finite-nonnegative? (:follow-up-cost-usd candidate))
                    (exact (:follow-up-cost-usd candidate)) 0)
        with-follow-up #(when (finite-nonnegative? %) (+ (exact %) follow-up))
        exact-cost (or (with-follow-up (:redispatch-cost-usd candidate))
                          (if (seq costs)
                            (/ (transduce (map exact) + 0 costs) (count costs))
                            (with-follow-up (:estimated-cost-usd candidate))))]
    (merge {:action (:action candidate)
            :probability probability
            :expected-cost-usd (some-> exact-cost double)
            :exact-cost exact-cost
            :sample-size (count rows)
            :passed passed
            :failed failed
            :candidate candidate}
           (select-keys (evidence-coverage rows [candidate]) coverage-keys))))

(defn- choose
  "The decision of `select-action`, with coverage in every estimate."
  [evidence candidates opts]
  (let [threshold-value (:minimum-success-probability opts 0.65)
        alpha-value (:prior-successes opts default-alpha)
        beta-value (:prior-failures opts default-beta)
        threshold (if (number? threshold-value) (double threshold-value) -1.0)
        alpha (if (number? alpha-value) (double alpha-value) 0.0)
        beta (if (number? beta-value) (double beta-value) 0.0)
        ceiling (:max-expected-full-path-cost-usd opts)
        valid-policy? (and (Double/isFinite threshold) (Double/isFinite alpha)
                           (Double/isFinite beta) (<= 0.0 threshold 1.0)
                           (pos? alpha) (pos? beta)
                           (or (nil? ceiling) (finite-nonnegative? ceiling)))]
    (if-not valid-policy?
      {:action :stop :reason invalid-policy
       :minimum-success-probability threshold}
      (let [estimates (mapv #(estimate evidence % opts)
                            (filter #(not= false (:eligible? %)) candidates))
            priced (filter #(some? (:expected-cost-usd %)) estimates)
            limit (some-> ceiling exact)
            viable (filter #(and (>= (:probability %) threshold)
                                 (or (nil? ceiling)
                                     (<= (:exact-cost %) limit))) priced)
            chosen (first (sort-by (juxt :exact-cost #(str (:action %))) viable))]
        (cond
          chosen
          (dissoc (assoc chosen :reason "lowest expected full-path cost meeting success threshold")
                  :candidate :exact-cost)

          :else
          {:action :stop
           :reason (cond
                     (empty? estimates) "no eligible actions"
                     (empty? priced) "eligible actions have no full-path cost estimate"
                     (and ceiling (some #(> (:exact-cost %) limit) priced)
                          (not-any? #(>= (:probability %) threshold) priced))
                     "no action meets probability threshold and full-path cost ceiling"
                     ceiling "no eligible action meets probability threshold and cost ceiling"
                     :else "no eligible action meets minimum verified-success probability")
           :minimum-success-probability threshold
           :max-expected-full-path-cost-usd ceiling
           :estimates (mapv #(dissoc % :candidate :exact-cost) estimates)})))))

(defn without-coverage
  "The decision as `select-action` returns it."
  [decision]
  (let [strip #(apply dissoc % :ranking-stability coverage-keys)]
    (cond-> (strip decision)
      (:estimates decision) (update :estimates (partial mapv strip)))))

(defn select-action
  "Choose the least expensive eligible candidate whose posterior mean
  probability of independently verified success meets the threshold.

  `evidence` contains normalized rows with `:action`, `:scope`,
  `:failure-type`, `:verification` (`:passed` or `:failed`), and optional
  `:cost-usd` for the full path through verification. `candidates` are ordered
  maps with the same context keys, `:estimated-cost-usd` (plus optional
  `:follow-up-cost-usd`), and optional `:eligible?`. A candidate's
  `:redispatch-cost-usd` (plus follow-up) is its expected cost, ahead of
  evidence costs and `:estimated-cost-usd`. `opts` supports
  `:minimum-success-probability` (default 0.65), `:prior-successes` (default
  1), and `:prior-failures` (default 3).

  Costs are summed and compared as exact decimals, so the order of evidence
  rows never matters. Equal costs are decided by action name, alphabetically.

  Returns a decision map. When no action meets the threshold, `:action` is
  `:stop` and `:reason` explains whether candidates were unavailable, costs
  were unknown, or evidence-adjusted probabilities were too low. No IO or
  randomness is used, so recorded inputs replay identically."
  [evidence candidates opts]
  (without-coverage (choose evidence candidates opts)))

(defn ranking-stability
  "Would `select-action` choose differently if every unpriced failed row cost the
  highest known cost among all candidates' priced rows?

  Returns `:stable` when the action stays the same (including when no failure is
  unpriced), `:unstable` when it changes, and `:unknown` when unpriced failures
  exist but no row has a known cost. Only rows matching a supplied candidate
  count; candidate estimates are not known costs. Unpriced successes stay
  unpriced.

  `:stable` is based on the highest known cost only. A failure may have cost
  more than anything observed, so it does not prove that the ranking is right."
  [evidence candidates opts]
  (let [considered? (considered-by candidates)
        unpriced-failure? #(and (considered? %) (failed? %)
                                (nil? (known-cost (:cost-usd %))))
        known (keep #(when (considered? %) (known-cost (:cost-usd %))) evidence)]
    (cond
      (not-any? unpriced-failure? evidence) :stable
      (empty? known) :unknown
      :else
      (let [bound (reduce max known)
            bounded (mapv #(if (unpriced-failure? %) (assoc % :cost-usd bound) %)
                          evidence)]
        (if (= (:action (choose evidence candidates opts))
               (:action (choose bounded candidates opts)))
          :stable
          :unstable)))))

(defn select-action-with-coverage
  "`select-action`, plus what the evidence leaves unknown. The choice is the same.

  Each estimate (the chosen one, or those under `:estimates`) adds
  `:outcome-count`, `:priced-count` and `:failed-cost-coverage` for its own
  candidate; see `evidence-coverage`. An expected cost averages priced rows only,
  so low coverage of failures can make an action look cheap. The decision adds
  `:ranking-stability`; `:stable` there is based on the highest known cost and
  does not prove that the ranking is right. A refused policy adds nothing."
  [evidence candidates opts]
  (let [decision (choose evidence candidates opts)]
    (cond-> decision
      (not= invalid-policy (:reason decision))
      (assoc :ranking-stability (ranking-stability evidence candidates opts)))))

(defn decision-document
  "Convert a selector result into a stable JSON-friendly decision record."
  [decision]
  (cond-> {"action" (name (:action decision))
           "reason" (:reason decision)}
    (some? (:probability decision))
    (assoc "verified_success_probability" (:probability decision))
    (some? (:expected-cost-usd decision))
    (assoc "expected_full_path_cost_usd" (:expected-cost-usd decision))
    (some? (:sample-size decision))
    (assoc "evidence_count" (:sample-size decision))
    (some? (:max-expected-full-path-cost-usd decision))
    (assoc "max_expected_full_path_cost_usd"
           (:max-expected-full-path-cost-usd decision))))
