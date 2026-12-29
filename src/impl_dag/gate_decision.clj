(ns impl-dag.gate-decision
  "The Breaking gate's rule for one node's next action, as plain data.

  `decide` turns one round's answers into an action and the reason for it;
  `retry-step` says whether a rephrase or split may run and what follows it.
  Both read only their arguments.  `impl-dag.breaking-gate` asks, applies and
  records."
  (:require [impl-dag.retry-budget-adapter :as retry-budget]))

(def threshold-keys
  "The gate options the rules read."
  [:readiness-threshold :success-threshold :low-confidence-threshold
   :low-confidence-policy :max-low-confidence :max-brief-revisions
   :confirm-threshold :max-escalations])

(defn low-confidence? [thresholds confidence]
  (retry-budget/low-confidence? (:low-confidence-threshold thresholds) confidence))

(defn act-on-low-confidence?
  "True when a numeric but low confidence should still drive a bounded
  rephrase/split retry instead of deferring the node."
  [thresholds confidence]
  (and (= "act" (:low-confidence-policy thresholds))
       (number? confidence)
       (not (instance? Boolean confidence))))

(defn confirms?
  "True when the judge picked `choice` with at least :confirm-threshold."
  [thresholds {:strs [probability] judged "choice"} choice]
  (and (= choice judged)
       (number? probability)
       (>= (double probability) (double (:confirm-threshold thresholds)))))

(defn- success-likely? [thresholds probability]
  (>= (double (or probability 0)) (double (:success-threshold thresholds))))

(defn- threshold-passed? [thresholds {:strs [choice confidence]} probability]
  (and (= "ready" choice)
       (number? confidence)
       (>= (double confidence) (double (:readiness-threshold thresholds)))
       (success-likely? thresholds probability)))

(defn- shortfall [{:keys [thresholds probability basis]}]
  (str "Probability of success is " (int (* (or probability 0) 100))
       "%, below the " (int (* (:success-threshold thresholds) 100))
       "% threshold: " (or basis "unknown")))

(defn- decide-unsure
  "A numeric but low confidence: act on the threshold anyway.  The judgment's
  leaning picks split or rephrase; the retry budget and ladder bound the loop."
  [{:keys [answers probability confirmation counters thresholds] :as facts} passed?]
  (let [{:strs [choice rationale]} (get answers "node_action")]
    (cond
      passed?
      {:action :route-cheap :reason :threshold-passed}

      (and (:confirm-threshold thresholds) (nil? confirmation))
      {:action :ask-for-confirmation :reason :low-confidence}

      ;; a confirmed route-cheap still needs the success estimate
      (and confirmation (= "route-cheap" choice)
           (confirms? thresholds confirmation choice)
           (success-likely? thresholds probability))
      {:action :route-cheap :reason :route-cheap-confirmed}

      (= "split-node" choice)
      {:action :split :reason :split-chosen}

      (= "split" (get-in answers ["brief_readiness" "choice"]))
      {:action :split :reason :readiness-split}

      ;; break more: a confident judge asking for a split, or rephrases used up
      ;; without lifting probability_success
      (and confirmation (confirms? thresholds confirmation "split-node"))
      {:action :split :reason :judge-split}

      (>= (:brief counters) (:max-brief-revisions thresholds))
      {:action :split :reason :brief-revisions-exhausted}

      :else
      {:action :refine :reason :success-below-threshold
       :feedback (str rationale (when rationale " ") (shortfall facts))})))

(defn- decide-deferral [{:keys [counters thresholds]}]
  (if (>= (inc (:low counters)) (:max-low-confidence thresholds))
    {:action :stop :reason :repeated-low-confidence}
    {:action :defer :reason :low-confidence}))

(defn- decide-confident [{:keys [answers] :as facts} passed?]
  (let [{:strs [choice rationale]} (get answers "node_action")
        readiness (get answers "brief_readiness")]
    (if (or (not= "route-cheap" choice) passed?)
      ;; no default: an answer outside the vocabulary must throw
      (case choice
        "route-cheap" {:action :route-cheap :reason :threshold-passed}
        "refine-brief" {:action :refine :reason :refine-chosen :feedback rationale}
        "split-node" {:action :split :reason :split-chosen})
      (case (get readiness "choice")
        "refine" {:action :refine :reason :readiness-refine
                  :feedback (or (get readiness "rationale")
                                "brief_readiness suggests refinement")}
        "split" {:action :split :reason :readiness-split}
        {:action :refine :reason :success-below-threshold :feedback (shortfall facts)}))))

(defn decide
  "The next action for one node from one round of answers.  Facts:
    :answers       the node_action and brief_readiness answers
    :probability   probability_success value, :basis its stated basis
    :confirmation  the judge's {\"choice\" \"probability\"}, once asked
    :counters      {:brief rephrases at this tier, :low low confidences in a row}
    :thresholds    `threshold-keys` of the gate config
  Returns :action, :reason, :threshold-passed?, :low-confidence? (acting on a
  low confidence) and, for :refine, :feedback.  Actions: :route-cheap :refine
  :split :defer :stop, or :ask-for-confirmation, after which the caller decides
  again with :confirmation."
  [{:keys [answers probability thresholds] :as facts}]
  (let [confidence (get-in answers ["node_action" "confidence"])
        passed? (threshold-passed? thresholds (get answers "brief_readiness") probability)
        low? (low-confidence? thresholds confidence)
        unsure? (and low? (act-on-low-confidence? thresholds confidence))]
    (assoc (cond
             unsure? (decide-unsure facts passed?)
             low? (decide-deferral facts)
             :else (decide-confident facts passed?))
           :threshold-passed? passed?
           :low-confidence? unsure?)))

(defn retry-step
  "What a rephrase or split retry does next.  `status` is nil before it runs,
  then its result's :split, :continue or :unresolved; :tier-state is the node's
  {:tier :retries :budget}.  Actions: :attempt the retry, :keep-result,
  :escalate to :next-tier, or :stop on a spent budget the ladder cannot renew."
  [{:keys [status tier-state ladder-size thresholds]}]
  (let [{:keys [tier retries budget]} tier-state
        failed? (= :unresolved status)
        spent? (and (not failed?) (>= retries budget))
        next-tier (inc tier)]
    (cond
      (= :split status) {:action :keep-result}
      (not (or failed? spent?)) {:action (if status :keep-result :attempt)}
      (and (< tier (:max-escalations thresholds)) (< next-tier ladder-size))
      {:action :escalate :next-tier next-tier
       :reason (if spent? :retry-budget-exhausted :retry-failed)}
      spent? {:action :stop :reason :retry-budget-exhausted}
      :else {:action :keep-result})))
