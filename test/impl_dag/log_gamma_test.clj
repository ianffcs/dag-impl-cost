(ns impl-dag.log-gamma-test
  (:require [clojure.test :refer [deftest is]]
            [impl-dag.log-gamma :refer [log-gamma]]))

(deftest log-gamma-equals-python
  ;; math.lgamma of Python 3.14.10, within 1e-14 of its size.
  (doseq [[x expected] {1e-05 11.512919692895824, 0.3 1.0957979948180752, 0.5 0.5723649429247004
                        1.0 0.0, 1.5 -0.12078223763524543, 2 0.0, 2.5 0.2846828704729196
                        3.7 1.4280723266653883, 10.5 13.940625219403763
                        100.0 359.1342053695754, 1234.5 7550.550901077896}]
    (is (<= (abs (- (log-gamma x) expected)) (* 1e-14 (max 1.0 (abs expected)))) (str x))))
