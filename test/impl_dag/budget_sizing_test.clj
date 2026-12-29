(ns impl-dag.budget-sizing-test
  "Offline tests for directional budget sizing: the frozen-brief request,
  ceiling enforcement, and the explicit fallback recording when a provided
  Judgment recommender is unavailable or unusable.  No Judgment server is touched."
  (:require [clojure.string :as str]
            [clojure.test :refer [deftest is testing]]
            [impl-dag.budget-sizing :as budget-sizing]))

(def ^:private brief "Ship the widget with tests.")

(def ^:private ceilings {:forward-rounds 8 :backward-rounds 8 :forward-nodes 64})

(defn- size
  [{:keys [recommend]}]
  (budget-sizing/size-budgets {:brief brief :ceilings ceilings :recommend recommend}))

(defn- numbers
  "The sized budget figures, without the metadata keys."
  [result]
  (select-keys result [:forward-rounds :backward-rounds :forward-node-cap]))

(deftest a-valid-recommendation-applies-under-the-ceilings
  (let [result (size {:recommend (fn [_] {"forward_rounds" 3 "backward_rounds" 1 "forward_nodes" 4})})]
    (is (= {:forward-rounds 3 :backward-rounds 1 :forward-node-cap 4}
           (numbers result)))
    (testing "a real Judgment judgment records no fallback"
      (is (not (contains? result :fallback?)))
      (is (= "judgment" (:source result))))
    (is (= (budget-sizing/brief-id brief) (:brief-id result)))))

(deftest a-valid-recommendation-is-clamped-by-the-ceilings
  (is (= {:forward-rounds 8 :backward-rounds 8 :forward-node-cap 64}
         (numbers (size {:recommend (fn [_] {"forward_rounds" 99 "backward_rounds" 99
                                             "forward_nodes" 99})})))))

(deftest a-throwing-recommender-records-an-explicit-fallback
  (let [result (size {:recommend (fn [_] (throw (ex-info "judgment transport down" {:boom true})))})]
    (testing "numeric behavior is unchanged: defaults under the ceilings"
      (is (= {:forward-rounds 2 :backward-rounds 2 :forward-node-cap 64}
             (numbers result))))
    (testing "the fallback is recorded so callers can tell it apart from a real judgment"
      (is (true? (:fallback? result)))
      (is (str/includes? (:fallback-reason result) "judgment transport down"))
      (is (= "default" (:source result))))))

(deftest an-unparseable-recommendation-records-an-explicit-fallback
  (let [result (size {:recommend (fn [_] "not json at all")})]
    (is (= {:forward-rounds 2 :backward-rounds 2 :forward-node-cap 64}
           (numbers result)))
    (is (true? (:fallback? result)))
    (is (str/includes? (:fallback-reason result) "not valid JSON"))))

(deftest a-non-object-recommendation-records-an-explicit-fallback
  (let [result (size {:recommend (fn [_] "[1, 2, 3]")})]
    (is (= {:forward-rounds 2 :backward-rounds 2 :forward-node-cap 64}
           (numbers result)))
    (is (true? (:fallback? result)))
    (is (str/includes? (:fallback-reason result) "not a JSON object"))))

(deftest an-incomplete-recommendation-records-an-explicit-fallback
  (let [result (size {:recommend (fn [_] {"forward_rounds" 3})})]
    (is (= {:forward-rounds 2 :backward-rounds 2 :forward-node-cap 64}
           (numbers result)))
    (is (true? (:fallback? result)))
    (is (str/includes? (:fallback-reason result) "forward_rounds"))))

(deftest a-recommender-that-returns-nothing-records-an-explicit-fallback
  (let [result (size {:recommend (fn [_] nil)})]
    (is (= {:forward-rounds 2 :backward-rounds 2 :forward-node-cap 64}
           (numbers result)))
    (is (true? (:fallback? result)))
    (is (str/includes? (:fallback-reason result) "no document"))))

(deftest no-recommender-means-deterministic-defaults-without-a-fallback-record
  (let [result (size {})]
    (is (= {:forward-rounds 2 :backward-rounds 2 :forward-node-cap 64}
           (numbers result)))
    (is (= "default" (:source result)))
    (is (not (contains? result :fallback?))
        "standalone planning is not a Judgment fallback; nothing failed")))

(deftest fallback-numbers-stay-under-tight-ceilings
  (let [result (budget-sizing/size-budgets
                {:brief brief
                 :ceilings {:forward-rounds 1 :backward-rounds 0 :forward-nodes 2}
                 :recommend (fn [_] (throw (ex-info "down" {})))})]
    (is (= {:forward-rounds 1 :backward-rounds 0 :forward-node-cap 2}
           (numbers result)))
    (is (true? (:fallback? result)))))
