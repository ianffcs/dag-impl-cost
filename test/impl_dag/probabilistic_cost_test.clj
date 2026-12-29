(ns impl-dag.probabilistic-cost-test
  (:require [clojure.test :refer [deftest is testing]]
            [impl-dag.probabilistic-cost :as cost]))

(def ^:private retry-candidate
  {:action :retry :scope :node :failure-type :transient
   :estimated-cost-usd 1})

(defn- outcome [evidence candidates opts]
  (try
    (cost/select-action evidence candidates opts)
    (catch Exception e {:threw (.getName (class e))})))

(deftest malformed-policy-refuses-before-estimation
  (doseq [key [:prior-successes :prior-failures]
          value ["bad" nil 0 -1 ##NaN ##Inf ##-Inf]]
    (testing (pr-str [key value])
      (is (= {:action :stop
              :reason "invalid probability, prior, or cost ceiling policy"
              :minimum-success-probability 0.65}
             (outcome [] [retry-candidate] {key value}))))))

(deftest invalid-policy-does-not-consume-ranking-inputs
  (doseq [opts [{:prior-successes "bad"}
               {:prior-failures nil}
               {:minimum-success-probability "bad"}
               {:max-expected-full-path-cost-usd "bad"}]]
    (testing (pr-str opts)
      (let [unavailable (lazy-seq (throw (ex-info "ranking input consumed" {})))
            decision (outcome unavailable unavailable opts)]
        (is (= :stop (:action decision)))
        (is (= "invalid probability, prior, or cost ceiling policy"
               (:reason decision)))
        (is (not (contains? decision :estimates)))
        (is (not (contains? decision :threw)))))))

(deftest malformed-threshold-and-ceiling-refuse
  (doseq [[key values] [[:minimum-success-probability ["bad" nil -0.1 1.1 ##NaN ##Inf ##-Inf]]
                        [:max-expected-full-path-cost-usd ["bad" -1 ##NaN ##Inf ##-Inf]]]
          value values]
    (testing (pr-str [key value])
      (let [decision (outcome [] [retry-candidate] {key value})]
        (is (= :stop (:action decision)))
        (is (= "invalid probability, prior, or cost ceiling policy"
               (:reason decision)))
        (is (not (contains? decision :estimates)))
        (is (not (contains? decision :threw)))))))

(deftest valid-contextual-evidence-and-stable-document
  (let [evidence [(assoc retry-candidate :verification :passed :cost-usd 2)
                  (assoc retry-candidate :verification "passed" :cost-usd 4)
                  (assoc retry-candidate :verification :failed :cost-usd 3)
                  (assoc retry-candidate :scope :other :verification :failed :cost-usd 100)
                  (assoc retry-candidate :failure-type :permanent :verification :failed :cost-usd 100)
                  (assoc retry-candidate :action :repair :verification :failed :cost-usd 100)
                  (assoc retry-candidate :verification :unverified :cost-usd 100)]
        opts {:prior-successes 2 :prior-failures 1
              :minimum-success-probability 0.65
              :max-expected-full-path-cost-usd 3}
        expected {:action :retry :probability (/ 4.0 6.0)
                  :expected-cost-usd 3.0 :sample-size 3 :passed 2 :failed 1
                  :reason "lowest expected full-path cost meeting success threshold"}
        decision (cost/select-action evidence [retry-candidate] opts)]
    (is (= expected decision))
    (is (= expected (cost/select-action evidence [retry-candidate] opts)))
    (is (= {"action" "retry"
            "reason" "lowest expected full-path cost meeting success threshold"
            "verified_success_probability" (/ 4.0 6.0)
            "expected_full_path_cost_usd" 3.0 "evidence_count" 3}
           (cost/decision-document decision)))
    (is (= :stop (:action (cost/select-action evidence [retry-candidate]
                                            (assoc opts :max-expected-full-path-cost-usd 2.99)))))))

(deftest redispatch-cost-overrides-evidence-and-static
  (let [repair (assoc retry-candidate :action :repair :estimated-cost-usd 0.45
                      :follow-up-cost-usd 0.15 :redispatch-cost-usd 0.10)
        evidence [(assoc repair :verification :passed :cost-usd 2.0)]
        decision (cost/select-action evidence [repair] {:prior-successes 3 :prior-failures 1})]
    (is (= 0.25 (:expected-cost-usd decision)))
    (is (= 0.8 (:probability decision)) "evidence still sets the probability")))

(deftest valid-eligibility-costs-ties-and-boundaries
  (let [opts {:prior-successes 3 :prior-failures 1}
        repair (assoc retry-candidate :action :repair :estimated-cost-usd 2)
        retry-with-follow-up (assoc retry-candidate :follow-up-cost-usd 2)
        disabled (assoc retry-candidate :action :disabled :eligible? false :estimated-cost-usd 0)]
    (is (= :repair (:action (cost/select-action [] [disabled retry-with-follow-up repair] opts))))
    (is (= :retry (:action (cost/select-action [] [retry-candidate]
                                             (assoc opts :max-expected-full-path-cost-usd 1)))))
    (is (= 1.0 (:expected-cost-usd (cost/select-action [] [retry-candidate] opts))))
    (is (= :repair (:action (cost/select-action [] [retry-candidate (assoc repair :estimated-cost-usd 1)] opts))))
    (is (= "no eligible actions" (:reason (cost/select-action [] [disabled] opts))))
    (is (= "eligible actions have no full-path cost estimate"
           (:reason (cost/select-action [] [(dissoc retry-candidate :estimated-cost-usd)] opts))))
    (is (= :retry (:action (cost/select-action [] [retry-candidate]
                                             {:minimum-success-probability 0
                                              :max-expected-full-path-cost-usd nil})))))
  (is (= {"action" "stop" "reason" "invalid probability, prior, or cost ceiling policy"}
         (cost/decision-document
          (cost/select-action [] [retry-candidate] {:minimum-success-probability -1})))))

(def ^:private retry {:action :retry :scope :node :failure-type :transient})
(def ^:private repair (assoc retry :action :repair))

(defn- outcomes [candidate verification costs]
  (mapv #(assoc candidate :verification verification :cost-usd %) costs))

(defn- retry-against-repair [failed-retry-cost repair-costs]
  (vec (concat (outcomes retry :passed (repeat 9 0.04))
               (outcomes retry :failed [failed-retry-cost])
               (outcomes repair :passed (butlast repair-costs))
               (outcomes repair :failed [(last repair-costs)]))))

(def ^:private coverage-keys
  [:outcome-count :priced-count :failed-cost-coverage :ranking-stability])

(deftest coverage-shows-the-failure-without-a-cost
  ;; At 0.14 the means tie, so the chosen action is not checked there.
  (doseq [[failed-cost expected priced coverage] [[nil :retry 9 0.0]
                                                  [0.13 :retry 10 1.0]
                                                  [0.14 nil 10 1.0]
                                                  [0.15 :repair 10 1.0]
                                                  [0.24 :repair 10 1.0]]]
    (testing (pr-str failed-cost)
      (let [evidence (retry-against-repair failed-cost (repeat 10 0.05))
            decision (cost/select-action-with-coverage evidence [retry repair] {})
            ;; An impossible threshold lists every estimate.
            stopped (cost/select-action-with-coverage
                     evidence [retry repair] {:minimum-success-probability 1})]
        (when expected (is (= expected (:action decision))))
        (is (= :stable (:ranking-stability decision)))
        (is (= :stop (:action stopped)))
        (is (= [[10 priced coverage nil] [10 10 1.0 nil]]
               (map (apply juxt coverage-keys) (:estimates stopped))))
        (is (= (cost/select-action evidence [retry repair] {})
               (cost/without-coverage decision))
            "coverage does not change the decision")))))

(deftest a-reversible-choice-is-unstable
  ;; Repair also averages 0.05, but its 0.23 row raises the bound: retry would
  ;; then average (0.36 + 0.23) / 10 = 0.059.
  (let [evidence (retry-against-repair nil (conj (vec (repeat 9 0.03)) 0.23))]
    (is (= {:action :retry :outcome-count 10 :priced-count 9
            :failed-cost-coverage 0.0 :ranking-stability :unstable}
           (select-keys (cost/select-action-with-coverage evidence [retry repair] {})
                        (cons :action coverage-keys))))))

(deftest coverage-is-absent-or-nil-when-it-says-nothing
  (is (= [1 0 nil :stable]
         ((apply juxt coverage-keys)
          (cost/select-action-with-coverage
           (outcomes retry :passed [nil]) [(assoc retry :estimated-cost-usd 1)]
           {:prior-successes 3 :prior-failures 1}))))
  (let [refused (cost/select-action-with-coverage [] [retry] {:prior-successes 0})]
    (is (= :stop (:action refused)))
    (is (not-any? #(contains? refused %) coverage-keys))))

(deftest an-exact-tie-ignores-evidence-order
  ;; At 0.14 both actions average exactly 0.05; the first name wins.
  (let [evidence (retry-against-repair 0.14 (repeat 10 0.05))
        failure-first (into [(nth evidence 9)]
                            (concat (subvec evidence 0 9) (subvec evidence 10)))
        orders (list* evidence failure-first (rseq evidence)
                      (repeatedly 200 #(shuffle evidence)))]
    (doseq [candidates [[retry repair] [repair retry]]
            opts [{} {:max-expected-full-path-cost-usd 0.05}]]
      (let [decisions (set (map #(cost/select-action-with-coverage % candidates opts)
                                orders))]
        (is (= 1 (count decisions)))
        (is (= [:repair 0.05]
               ((juxt :action :expected-cost-usd) (first decisions))))))))
