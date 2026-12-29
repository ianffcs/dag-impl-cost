(ns impl-dag.weighted-samples-test
  (:require [clojure.test :refer [deftest is testing]]
            [impl-dag.python-random :as random]
            [impl-dag.weighted-samples :as samples]))

(deftest resampling
  (testing "keeps the count, prefers heavy particles and makes them equal"
    (is (= [[[2.0] [2.0] [2.0] [2.0]] [0.25 0.25 0.25 0.25]]
           (samples/resample (random/seeded 1) [[1.0] [2.0] [3.0] [4.0]] [0.0 1.0 0.0 0.0]))))
  (testing "keeps every particle when all weigh the same"
    (is (= [[1.0] [2.0]] (first (samples/resample (random/seeded 1) [[1.0] [2.0]] [0.5 0.5]))))))

(deftest weighted-moments
  (is (= [7.0] (samples/mean [[2.0] [12.0]] [0.5 0.5])))
  (is (= [[25.0]] (samples/covariance [[2.0] [12.0]] [0.5 0.5] [7.0])))
  (is (= [[1.0 -2.0] [-2.0 4.0]] (samples/covariance [[0.0 4.0] [2.0 0.0]] [0.5 0.5] [1.0 2.0]))))
