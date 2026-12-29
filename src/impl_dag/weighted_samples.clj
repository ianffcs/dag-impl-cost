(ns impl-dag.weighted-samples
  "Arithmetic on particles, vectors of numbers that each have a weight. The
  weights sum to 1."
  (:require [impl-dag.python-random :as random]))

(set! *warn-on-reflection* true)

(defn resample
  "Systematic resampling: as many particles, chosen by weight, all equal again."
  [rng particles weights]
  (let [n (count particles)
        reached (vec (reductions + weights))
        share (/ 1.0 n)]
    (loop [chosen [] j 0 u (/ (random/random! rng) n)]
      (cond
        (= n (count chosen)) [chosen (vec (repeat n share))]
        (and (< j (dec n)) (< (nth reached j) u)) (recur chosen (inc j) u)
        :else (recur (conj chosen (nth particles j)) j (+ u share))))))

(defn mean [particles weights]
  (reduce (fn [total [particle w]] (mapv #(+ %1 (* %2 w)) total particle))
          (vec (repeat (count (first particles)) 0.0))
          (map vector particles weights)))

(defn covariance
  "Covariance around `center`."
  [particles weights center]
  (let [dimensions (range (count center))]
    (mapv (fn [i]
            (mapv (fn [j]
                    (reduce + 0.0 (map (fn [p w] (* w (- (p i) (center i)) (- (p j) (center j))))
                                       particles weights)))
                  dimensions))
          dimensions)))
