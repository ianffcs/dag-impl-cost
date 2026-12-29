(ns impl-dag.dated-rates-test
  (:require [clojure.test :refer [deftest is testing]]
            [impl-dag.dated-rates :as rates]))

(def jan {"model" "m" "effective" "2026-01-01" "input_per_million" 1 "output_per_million" 2})
(def jun {"model" "m" "effective" "2026-06-01" "input_per_million" 0 "output_per_million" 3})
(def other {"model" "n" "effective" "2026-03-01" "input_per_million" 9 "output_per_million" 9})
(def rows [jun other jan])

(deftest selects-latest-row-on-or-before-date
  (testing "exact date match returns that row"
    (is (identical? jun (rates/rates-at rows "m" "2026-06-01"))))
  (testing "date between rows returns the earlier row"
    (is (identical? jan (rates/rates-at rows "m" "2026-05-31"))))
  (testing "date after every row returns the newest row"
    (is (identical? jun (rates/rates-at rows "m" "2027-01-01"))))
  (testing "zero and missing prices are preserved unchanged"
    (is (= 0 (get (rates/rates-at rows "m" "2026-07-01") "input_per_million")))
    (is (not (contains? (rates/rates-at rows "m" "2026-07-01") "cached_input_per_million")))))

(deftest returns-nil-when-no-single-answer
  (testing "date before every row"
    (is (nil? (rates/rates-at rows "m" "2025-12-31"))))
  (testing "rows for other models are ignored"
    (is (nil? (rates/rates-at rows "n" "2026-02-01")))
    (is (nil? (rates/rates-at rows "absent" "2026-07-01"))))
  (testing "invalid call date"
    (is (nil? (rates/rates-at rows "m" "2026-13-01")))
    (is (nil? (rates/rates-at rows "m" "yesterday")))
    (is (nil? (rates/rates-at rows "m" nil))))
  (testing "two rows share the newest eligible date"
    (is (nil? (rates/rates-at (conj rows (assoc jun "input_per_million" 5)) "m" "2026-07-01"))))
  (testing "rows with unparseable effective dates are not candidates"
    (is (identical? jan (rates/rates-at [jan (assoc jun "effective" "junk")] "m" "2026-07-01")))))
