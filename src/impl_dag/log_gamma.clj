(ns impl-dag.log-gamma
  "The logarithm of the gamma function, which java.lang.Math does not have.")

(set! *warn-on-reflection* true)

(def ^:private lanczos-g 6.024680040776729583740234375)

(def ^:private lanczos-terms
  "Numerator and denominator coefficients, highest power first."
  (mapv vector
        [2.506628274631000270164908177133837338626 210.8242777515793458725097339207133627117
         8071.672002365816210638002902272250613822 186056.2653952234950402949897160456992822
         2876370.628935372441225409051620849613599 31426415.58540019438061423162831820536287
         248874557.8620541565114603864132294232 1439720407.311721673663223072794912393972
         6039542586.352028005064291644307297921 17921034426.03720969991975575445893111267
         35711959237.35566804944018545154716670596 42919803642.64909876895789904700198885093
         23531376880.41075968857200767445163675473076]
        [1.0 66.0 1925.0 32670.0 357423.0 2637558.0 13339535.0 45995730.0 105258076.0
         150917976.0 120543840.0 39916800.0 0.0]))

(defn log-gamma
  "ln gamma(x) for x > 0, by the Lanczos sum that Python's math.lgamma uses."
  [x]
  (let [x (double x)
        horner (fn [z terms]
                 (reduce (fn [[n d] [a b]] [(+ (* n z) a) (+ (* d z) b)]) [0.0 0.0] terms))
        [n d] (if (< x 5.0)
                (horner x lanczos-terms)
                (horner (/ 1.0 x) (rseq lanczos-terms)))]
    (if (or (== x 1.0) (== x 2.0))
      0.0
      (+ (- (StrictMath/log (/ n d)) lanczos-g)
         (* (- x 0.5) (- (StrictMath/log (- (+ x lanczos-g) 0.5)) 1.0))))))
