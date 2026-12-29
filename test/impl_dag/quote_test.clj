(ns impl-dag.quote-test
  (:require [clojure.test :refer [deftest is testing]]
            [impl-dag.probabilistic-cost :as cost]
            [impl-dag.quote :as quote]))

(def ^:private retry {:action :retry :scope :node :failure-type :transient})
(def ^:private repair (assoc retry :action :repair))
(def ^:private candidates [retry repair])

(defn- outcomes [candidate verification costs]
  (mapv #(assoc candidate :verification verification :cost-usd %) costs))

(defn- evidence-with [failed-retry-cost]
  (vec (concat (outcomes retry :passed (repeat 9 0.04))
               (outcomes retry :failed [failed-retry-cost])
               (outcomes repair :passed (repeat 9 0.05))
               (outcomes repair :failed [0.05]))))

(def ^:private unstable-evidence
  "Repair also averages 0.05, but one 0.23 row raises the bound: retry would
  then average (0.36 + 0.23) / 10 = 0.059."
  (vec (concat (outcomes retry :passed (repeat 9 0.04))
               (outcomes retry :failed [nil])
               (outcomes repair :passed (repeat 9 0.03))
               (outcomes repair :failed [0.23]))))

(defn- quote-for
  ([evidence] (quote-for evidence candidates {} nil))
  ([evidence candidates opts extra]
   (quote/build-quote evidence candidates opts
                      (cost/select-action evidence candidates opts) extra)))

(defn- estimate-of [frozen action]
  (first (filter #(= action (:action %)) (:candidates frozen))))

(deftest failed-cost-decides-the-synthetic-selection
  (doseq [[failed-cost expected] [[nil :retry]
                                  [0.13 :retry]
                                  [0.15 :repair]
                                  [0.24 :repair]]]
    (testing (pr-str failed-cost)
      (is (= expected (:selected-action (quote-for (evidence-with failed-cost)))))))
  ;; At 0.14 both means are exactly 0.05. The first action name wins, and the
  ;; row order changes neither the selection nor the quote id.
  (testing "tie at 0.14"
    (let [failure-last (evidence-with 0.14)
          failure-first (into [(nth failure-last 9)]
                              (concat (subvec failure-last 0 9)
                                      (subvec failure-last 10)))]
      (is (= :repair (:selected-action (quote-for failure-first))
             (:selected-action (quote-for failure-last))))
      (is (= (:quote/id (quote-for failure-first))
             (:quote/id (quote-for failure-last)))))))

(deftest quote-holds-the-estimates-policy-and-coverage
  (let [evidence (evidence-with nil)
        decision (cost/select-action evidence candidates {})
        frozen (quote-for evidence candidates {}
                          {:price-observation-id "prices-1"
                           :created-at "2026-01-01T00:00:00Z"})]
    (is (= #{:quote/id :inputs-digest :selected-action :candidates :policy
             :evidence-coverage :ranking-stability :price-observation-id :created-at}
           (set (keys frozen))))
    (is (re-matches #"[0-9a-f]{64}" (:quote/id frozen)))
    (is (= (assoc retry :eligible? true
                  :probability (:probability decision)
                  :expected-cost-usd (:expected-cost-usd decision))
           (estimate-of frozen :retry)))
    (is (= (/ 10.0 14.0) (:probability (estimate-of frozen :repair))))
    (is (< (abs (- 0.05 (:expected-cost-usd (estimate-of frozen :repair)))) 1e-12))
    (is (= {:minimum-success-probability 0.65 :prior-successes 1.0
            :prior-failures 3.0 :max-expected-full-path-cost-usd nil}
           (:policy frozen)))
    (is (= {:outcome-count 20 :priced-count 19 :failed-count 2
            :failed-cost-coverage 0.5}
           (:evidence-coverage frozen)))
    (is (= "prices-1" (:price-observation-id frozen)))
    (is (= "2026-01-01T00:00:00Z" (:created-at frozen))))
  (testing "optional keys are absent and coverage is nil without failures"
    (let [frozen (quote-for (outcomes retry :passed [0.04 nil]))]
      (is (not-any? #(contains? frozen %) [:price-observation-id :created-at]))
      (is (= {:outcome-count 2 :priced-count 1 :failed-count 0
              :failed-cost-coverage nil}
             (:evidence-coverage frozen))))))

(deftest recorded-default-policy-matches-the-selector
  (doseq [evidence [[] (evidence-with nil) (outcomes retry :failed [0.1])]]
    (is (= (cost/select-action evidence candidates {})
           (cost/select-action evidence candidates quote/default-policy))))
  (let [{:keys [minimum-success-probability]} (cost/select-action [] [] {})]
    (is (= minimum-success-probability
           (:minimum-success-probability quote/default-policy)))))

(deftest refused-and-ineligible-candidates-stay-visible
  (let [evidence (evidence-with 0.13)
        stopped (quote-for evidence candidates {:minimum-success-probability 0.9} nil)
        ineligible (quote-for evidence [retry (assoc repair :eligible? false)] {} nil)
        invalid (quote-for evidence candidates {:prior-successes "bad"} nil)]
    (is (= :stop (:selected-action stopped)))
    (is (= [(/ 10.0 14.0) (/ 10.0 14.0)] (map :probability (:candidates stopped))))
    (is (every? some? (map :expected-cost-usd (:candidates stopped))))
    (is (= (assoc repair :eligible? false :probability nil :expected-cost-usd nil)
           (estimate-of ineligible :repair)))
    (is (= :stop (:selected-action invalid)))
    (is (= "bad" (get-in invalid [:policy :prior-successes])))
    (is (= [nil nil] (map :probability (:candidates invalid))))))

(deftest equivalent-inputs-keep-the-id
  (let [evidence (evidence-with 0.13)
        original (quote-for evidence)
        same-id? #(= (:quote/id original) (:quote/id %))]
    (testing "row, candidate and map key order"
      (is (same-id? (quote-for (vec (reverse evidence)))))
      (is (same-id? (quote-for (vec (shuffle evidence)))))
      (is (same-id? (quote-for evidence (vec (reverse candidates)) {} nil)))
      (is (same-id? (quote-for (mapv #(into (sorted-map) (reverse %)) evidence)))))
    (testing "spelling that the selector reads the same way"
      (is (same-id? (quote-for (mapv #(update % :verification name) evidence))))
      (is (same-id? (quote-for evidence candidates quote/default-policy nil)))
      (is (same-id? (quote-for evidence candidates {:prior-successes 1 :unrelated 7} nil))))
    (testing "rows that the selector ignores"
      (is (same-id? (quote-for (conj evidence
                                     (assoc retry :verification :unverified :cost-usd 9)
                                     (assoc retry :scope :other :verification :failed
                                            :cost-usd 9))))))
    (testing "created-at"
      (is (same-id? (quote-for evidence candidates {} {:created-at "later"}))))
    (testing "printer settings of the calling thread"
      (is (same-id? (binding [*print-namespace-maps* true *print-readably* false]
                      (quote-for evidence)))))))

(deftest any-price-outcome-or-policy-change-changes-the-id
  (let [evidence (evidence-with 0.13)
        priced [(assoc retry :estimated-cost-usd 1) repair]
        ids (map :quote/id
                 [(quote-for evidence)
                  (quote-for (evidence-with nil))
                  (quote-for (evidence-with 0.0))
                  (quote-for (evidence-with (Math/nextUp 0.13)))
                  ;; Two price changes that cancel out in the mean.
                  (quote-for (-> evidence
                                 (assoc-in [10 :cost-usd] 0.04)
                                 (assoc-in [11 :cost-usd] 0.06)))
                  (quote-for (assoc-in evidence [0 :verification] :failed))
                  (quote-for (pop evidence))
                  (quote-for (conj evidence (peek evidence)))
                  (quote-for evidence priced {} nil)
                  (quote-for evidence (assoc-in priced [0 :follow-up-cost-usd] 1) {} nil)
                  (quote-for evidence (assoc-in priced [0 :redispatch-cost-usd] 1) {} nil)
                  (quote-for evidence [retry (assoc repair :eligible? false)] {} nil)
                  (quote-for evidence candidates {:minimum-success-probability 0.6} nil)
                  (quote-for evidence candidates {:prior-successes 2} nil)
                  (quote-for evidence candidates {:prior-failures 2} nil)
                  (quote-for evidence candidates {:max-expected-full-path-cost-usd 1} nil)
                  (quote-for evidence candidates {} {:price-observation-id "prices-1"})
                  (quote-for evidence candidates {} {:price-observation-id "prices-2"})])]
    (is (apply distinct? ids))))

(deftest ranking-stability-follows-the-known-cost-bound
  (testing "the synthetic nil case is stable: the bound is 0.05, so retry would
            average (0.36 + 0.05) / 10 = 0.041, still below repair's 0.05. The
            true cost could be 0.15, which would select repair: the bound is an
            assumption"
    (is (= :stable (quote/ranking-stability (evidence-with nil) candidates {}))))
  (testing "no unpriced failure"
    (is (= :stable (quote/ranking-stability (evidence-with 0.24) candidates {})))
    (is (= :stable (quote/ranking-stability [] candidates {}))))
  (testing "the bound reverses the ranking"
    (is (= :retry (:action (cost/select-action unstable-evidence candidates {}))))
    (is (= :unstable (quote/ranking-stability unstable-evidence candidates {})))
    (is (= :unstable (:ranking-stability (quote-for unstable-evidence)))))
  (testing "the bound pushes the only candidate over the ceiling"
    (is (= :unstable (quote/ranking-stability
                      (into (outcomes retry :passed (conj (vec (repeat 8 0.04)) 0.2))
                            (outcomes retry :failed [nil]))
                      [retry] {:max-expected-full-path-cost-usd 0.06}))))
  (testing "no known cost can serve as a bound"
    (let [priced-elsewhere (assoc retry :scope :other :verification :passed :cost-usd 1)
          evidence (conj (outcomes retry :failed [nil ##NaN -1]) priced-elsewhere)
          estimated (mapv #(assoc % :estimated-cost-usd 1) candidates)]
      (is (= :unknown (quote/ranking-stability evidence estimated {}))))))

(deftest stored-quotes-refuse-different-content
  (let [evidence (evidence-with 0.13)
        original (quote-for evidence candidates {} {:created-at "first"})
        quotes (quote/record-quote {} "decision-1" original)
        refused? #(try (quote/record-quote quotes "decision-1" %)
                       false
                       (catch Exception e
                         (= "Decision decision-1 already has a different quote"
                            (ex-message e))))]
    (is (= {"decision-1" original} quotes))
    (testing "the same content is accepted and the first record is kept"
      (is (identical? quotes (quote/record-quote quotes "decision-1" original)))
      (is (= quotes (quote/record-quote
                     quotes "decision-1"
                     (quote-for (vec (reverse evidence)) candidates {}
                                {:created-at "second"})))))
    (testing "a refreshed price, outcome or policy is refused"
      (is (refused? (quote-for (evidence-with 0.24))))
      (is (refused? (quote-for (assoc-in evidence [0 :verification] :failed))))
      (is (refused? (quote-for evidence candidates {:prior-failures 2} nil))))
    (testing "derived content is compared even when the id was carried over"
      (is (refused? (assoc-in original [:candidates 0 :expected-cost-usd] 0.9)))
      (is (refused? (assoc original :ranking-stability :unknown)))
      (is (refused? (assoc original :candidates []))))
    (testing "another decision has its own quote"
      (let [other (quote-for (evidence-with 0.24))]
        (is (= {"decision-1" original "decision-2" other}
               (quote/record-quote quotes "decision-2" other)))))))

(deftest document-uses-the-manifest-key-style
  (let [frozen (quote-for (evidence-with nil) [retry (assoc repair :eligible? false)] {}
                          {:created-at "2026-01-01T00:00:00Z"})]
    (is (= {"quote_id" (:quote/id frozen)
            "inputs_digest" (:inputs-digest frozen)
            "selected_action" "retry"
            "candidates" [{"action" "repair" "scope" "node" "failure_type" "transient"
                           "eligible" false "probability" nil "expected_cost_usd" nil}
                          {"action" "retry" "scope" "node" "failure_type" "transient"
                           "eligible" true
                           "probability" (:probability (estimate-of frozen :retry))
                           "expected_cost_usd" (:expected-cost-usd (estimate-of frozen :retry))}]
            "policy" {"minimum_success_probability" 0.65 "prior_successes" 1.0
                      "prior_failures" 3.0 "max_expected_full_path_cost_usd" nil}
            "evidence_coverage" {"outcome_count" 20 "priced_count" 19 "failed_count" 2
                                 "failed_cost_coverage" 0.5}
            "ranking_stability" "stable"
            "created_at" "2026-01-01T00:00:00Z"}
           (update (quote/quote-document frozen) "candidates"
                   (partial sort-by #(get % "action"))))))
  (testing "values that JSON cannot hold"
    (is (= "NaN" (get-in (quote/quote-document
                          (quote-for [] candidates {:prior-successes ##NaN} nil))
                         ["policy" "prior_successes"])))))
