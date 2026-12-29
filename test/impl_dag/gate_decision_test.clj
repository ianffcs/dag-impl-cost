(ns impl-dag.gate-decision-test
  "The Breaking gate's next-action rule as plain data in, plain data out."
  (:require [clojure.test :refer [deftest is testing]]
            [impl-dag.gate-decision :as decision]))

(def ^:private thresholds
  {:readiness-threshold 0.80
   :success-threshold 0.70
   :low-confidence-threshold 0.5
   :low-confidence-policy "act"
   :max-low-confidence 2
   :max-brief-revisions 4
   :max-escalations 2})

(def ^:private judged (assoc thresholds :confirm-threshold 0.8))

(defn- facts
  "`action` and `readiness` are [choice confidence rationale]."
  [action readiness probability & {:as more}]
  (let [answer (fn [[choice confidence rationale]]
                 {"choice" choice "confidence" confidence "rationale" rationale})]
    (merge {:answers {"node_action" (answer action) "brief_readiness" (answer readiness)}
            :probability probability
            :basis "too vague"
            :counters {:brief 0 :low 0}
            :thresholds thresholds}
           more)))

(def ^:private ready ["ready" 0.9])
(def ^:private unsure ["route-cheap" 0.3])
(def ^:private shortfall "Probability of success is 40%, below the 70% threshold: too vague")

(defn- confirmation [choice probability]
  {"choice" choice "probability" probability})

(deftest one-row-per-branch
  (doseq [[branch input expected]
          [["confident, threshold passed"
            (facts ["route-cheap" 0.9] ready 0.9)
            {:action :route-cheap :reason :threshold-passed :threshold-passed? true}]
           ["confident refine-brief, even when the threshold passed"
            (facts ["refine-brief" 0.9 "name it"] ready 0.9)
            {:action :refine :reason :refine-chosen :feedback "name it" :threshold-passed? true}]
           ["confident refine-brief without a rationale leaves the feedback empty"
            (facts ["refine-brief" 0.9] ready 0.9)
            {:action :refine :reason :refine-chosen :feedback nil :threshold-passed? true}]
           ["confident split-node"
            (facts ["split-node" 0.9] ready 0.9)
            {:action :split :reason :split-chosen :threshold-passed? true}]
           ["route-cheap below the threshold, readiness refine"
            (facts ["route-cheap" 0.9] ["refine" 0.9 "name it"] 0.4)
            {:action :refine :reason :readiness-refine :feedback "name it"}]
           ["route-cheap below the threshold, readiness refine without a rationale"
            (facts ["route-cheap" 0.9] ["refine" 0.9] 0.4)
            {:action :refine :reason :readiness-refine
             :feedback "brief_readiness suggests refinement"}]
           ["route-cheap below the threshold, readiness split"
            (facts ["route-cheap" 0.9] ["split" 0.9] 0.4)
            {:action :split :reason :readiness-split}]
           ["route-cheap, ready, improbable"
            (facts ["route-cheap" 0.9] ready 0.4)
            {:action :refine :reason :success-below-threshold :feedback shortfall}]
           ["low confidence, threshold passed: the judge is not asked"
            (facts ["split-node" 0.3] ready 0.9 :thresholds judged)
            {:action :route-cheap :reason :threshold-passed :threshold-passed? true
             :low-confidence? true}]
           ["low confidence, threshold failed, judge configured"
            (facts unsure ready 0.4 :thresholds judged)
            {:action :ask-for-confirmation :reason :low-confidence :low-confidence? true}]
           ["confirmed route-cheap, probable"
            (facts unsure ["ready" 0.3] 0.9
                   :thresholds judged :confirmation (confirmation "route-cheap" 0.8))
            {:action :route-cheap :reason :route-cheap-confirmed :low-confidence? true}]
           ["confirmed route-cheap, improbable"
            (facts unsure ready 0.4
                   :thresholds judged :confirmation (confirmation "route-cheap" 0.9))
            {:action :refine :reason :success-below-threshold :feedback shortfall
             :low-confidence? true}]
           ["judge agrees below its threshold"
            (facts unsure ["ready" 0.3] 0.9
                   :thresholds judged :confirmation (confirmation "route-cheap" 0.79))
            {:action :refine :reason :success-below-threshold :low-confidence? true
             :feedback "Probability of success is 90%, below the 70% threshold: too vague"}]
           ["judge failed"
            (facts unsure ready 0.4 :thresholds judged :confirmation (confirmation nil nil))
            {:action :refine :reason :success-below-threshold :feedback shortfall
             :low-confidence? true}]
           ["low-confidence split-node, whatever the judge says"
            (facts ["split-node" 0.3] ready 0.4
                   :thresholds judged :confirmation (confirmation "route-cheap" 0.9))
            {:action :split :reason :split-chosen :low-confidence? true}]
           ["low confidence, readiness split"
            (facts unsure ["split" 0.9] 0.4)
            {:action :split :reason :readiness-split :low-confidence? true}]
           ["confident judge picks a split"
            (facts unsure ready 0.4
                   :thresholds judged :confirmation (confirmation "split-node" 0.8))
            {:action :split :reason :judge-split :low-confidence? true}]
           ["unsure judge picks a split"
            (facts unsure ready 0.4
                   :thresholds judged :confirmation (confirmation "split-node" 0.79))
            {:action :refine :reason :success-below-threshold :feedback shortfall
             :low-confidence? true}]
           ["low confidence, rephrases used up"
            (facts unsure ready 0.4 :counters {:brief 4 :low 0})
            {:action :split :reason :brief-revisions-exhausted :low-confidence? true}]
           ["low confidence rephrase carries the rationale first"
            (facts ["route-cheap" 0.3 "too broad"] ready 0.4)
            {:action :refine :reason :success-below-threshold
             :feedback (str "too broad " shortfall) :low-confidence? true}]
           ["no probability and no basis"
            (facts unsure ready nil :basis nil)
            {:action :refine :reason :success-below-threshold :low-confidence? true
             :feedback "Probability of success is 0%, below the 70% threshold: unknown"}]
           ["missing confidence defers"
            (facts ["route-cheap" nil] ready 0.9 :thresholds judged)
            {:action :defer :reason :low-confidence :threshold-passed? true}]
           ["missing confidence again stops"
            (facts ["route-cheap" nil] ready 0.9 :counters {:brief 0 :low 1})
            {:action :stop :reason :repeated-low-confidence :threshold-passed? true}]
           ["defer policy, numeric low confidence"
            (facts unsure ready 0.4 :thresholds (assoc judged :low-confidence-policy "defer"))
            {:action :defer :reason :low-confidence}]]]
    (testing branch
      (is (= (merge {:threshold-passed? false :low-confidence? false} expected)
             (decision/decide input))))))

(deftest the-pass-rule-needs-every-part
  (let [passed? #(:threshold-passed? (decision/decide (facts ["route-cheap" 0.9] %1 %2)))]
    (is (passed? ["ready" 0.80] 0.70) "both thresholds are inclusive")
    (doseq [[readiness probability] [[["ready" 0.79] 0.9] [["ready" nil] 0.9]
                                     [["refine" 0.9] 0.9] [ready 0.69] [ready nil]]]
      (is (not (passed? readiness probability))))))

(deftest an-answer-outside-the-vocabulary-is-never-given-an-action
  (is (thrown? IllegalArgumentException
               (decision/decide (facts ["merge" 0.9] ready 0.9)))))

(deftest retry-and-escalation-choice
  (doseq [[branch status tier retries budget ladder-size expected]
          [["budget left before a retry" nil 0 2 3 2 {:action :attempt}]
           ["budget already spent" nil 0 3 3 2
            {:action :escalate :next-tier 1 :reason :retry-budget-exhausted}]
           ["retry worked, budget left" :continue 0 2 3 2 {:action :keep-result}]
           ["retry worked and spent the budget" :continue 0 3 3 2
            {:action :escalate :next-tier 1 :reason :retry-budget-exhausted}]
           ["an activated split ends the node even on a spent budget" :split 0 3 3 2
            {:action :keep-result}]
           ["failed retry climbs before the budget is spent" :unresolved 0 0 3 2
            {:action :escalate :next-tier 1 :reason :retry-failed}]
           ["failed retry on the top tier" :unresolved 1 0 3 2 {:action :keep-result}]
           ["spent budget on the top tier" :continue 1 3 3 2
            {:action :stop :reason :retry-budget-exhausted}]
           ["escalation limit reached" nil 2 3 3 9
            {:action :stop :reason :retry-budget-exhausted}]]]
    (testing branch
      (is (= expected
             (decision/retry-step {:status status
                                   :tier-state {:tier tier :retries retries :budget budget}
                                   :ladder-size ladder-size
                                   :thresholds thresholds}))))))
