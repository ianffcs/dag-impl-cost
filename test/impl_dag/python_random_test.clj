(ns impl-dag.python-random-test
  "The generator against values recorded from Python (test/fixtures/state_tracking)."
  (:require [clojure.data.json :as json]
            [clojure.edn :as edn]
            [clojure.test :refer [deftest is testing]]
            [impl-dag.python-random :as random]))

(def ^:private recorded
  (edn/read-string (slurp "test/fixtures/state_tracking/random.edn")))

(defn- gauss-calls [rng]
  [(random/gauss! rng 0.0 1.0) (random/gauss! rng 0.0 1.0) (random/gauss! rng 0.0 1.0)
   (random/random! rng) (random/gauss! rng 5.0 0.1) (random/gauss! rng 0.0 1.0)])

(deftest same-numbers-as-python-for-an-integer-seed
  (is (= 8 (count recorded)))
  (doseq [{:keys [seed] :as python} recorded]
    (testing (str "seed " seed)
      (let [rng (random/seeded seed)
            calls (vec (repeatedly 700 #(random/random! rng)))]
        (is (= (:random python) (map calls [0 1 311 312 699])) "random() is equal bit for bit"))
      ;; log, sin and cos may differ from the C library in the last digit.
      (is (every? #(< (abs %) 1e-15) (map - (:gauss python) (gauss-calls (random/seeded seed))))))))

(deftest a-restored-state-continues-the-same-sequence
  (doseq [gauss-calls-before [1 2]]
    (testing (str gauss-calls-before " gauss calls before the save, so the second value of a pair is "
                  (if (odd? gauss-calls-before) "held" "used"))
      (let [rng (random/seeded 42)]
        (dotimes [_ gauss-calls-before] (random/gauss! rng 0.0 1.0))
        (let [saved (json/read-str (json/write-str (random/state rng)))]
          (is (= (gauss-calls rng) (gauss-calls (random/restore saved)))))))))

(deftest a-damaged-state-is-refused
  (let [[version words gauss] (random/state (random/seeded 1))]
    (is (random/state? [version words gauss]))
    (doseq [bad [nil [] {} [2 words gauss] [version (pop words) gauss] [version (assoc words 3 -1) gauss]
                 [version (assoc words 3 0.5) gauss] [version (assoc words 624 625) gauss] [version words "x"]]]
      (is (not (random/state? bad))))))
