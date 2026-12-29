(ns impl-dag.adaptive-number-flags-test
  (:require [clojure.test :refer [deftest is testing]]
            [impl-dag.worker-config]))

(def temperature @#'impl-dag.worker-config/parse-temperature)
(def max-tokens @#'impl-dag.worker-config/parse-max-tokens)

(defn- message [parse flag raw]
  (try (parse {flag raw} flag) nil (catch Exception e (ex-message e))))

(deftest temperature-flags
  (doseq [flag ["--swe-temperature" "--verifier-temperature"]]
    (testing flag
      (is (nil? (temperature {} flag)))
      (is (= [0.0 0.5 2.0] (map #(temperature {flag %} flag) ["0" "0.5" "2"])))
      (doseq [raw ["2.5" "-1" "hot" "NaN" "Infinity"]]
        (is (= (str "argument " flag " must be a finite number in [0, 2], got: " (pr-str raw))
               (message temperature flag raw)))))))

(deftest max-token-flags
  (doseq [flag ["--swe-max-tokens" "--verifier-max-tokens"]]
    (testing flag
      (is (nil? (max-tokens {} flag)))
      (is (= 256 (max-tokens {flag "256"} flag)))
      (doseq [raw ["0" "1.5" "-3" "many"]]
        (is (= (str "argument " flag " must be a positive integer, got: " (pr-str raw))
               (message max-tokens flag raw)))))))