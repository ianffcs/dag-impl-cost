(ns impl-dag.judgment-test
  "Dispatch tunables in reviewed routing decisions: optional per-node
  effort/temperature/max_tokens/timeout_seconds with vocabulary validation.
  Invalid values are a contract violation like any other bad routing field;
  valid values ride the routing document into the reviewed digest."
  (:require [clojure.test :refer [deftest is testing]]
            [impl-dag.judgment :as judgment]))

(def ^:private base
  {"needs_plan" false
   "exec_model" "em"
   "time_estimates" {"cost" 15 "fast" 5}
   "cost_estimate" {"status" "unavailable" "usd" nil "reason" "test"}})

(deftest tunable-accessors-read-the-decision
  (let [d (merge base {"effort" "high" "temperature" 0.5 "max_tokens" 4096 "timeout_seconds" 600})]
    (is (= "high" (judgment/effort d)))
    (is (= 0.5 (judgment/temperature d)))
    (is (= 4096 (judgment/max-tokens d)))
    (is (= 600 (judgment/timeout-seconds d))))
  (is (nil? (judgment/effort base)))
  (is (nil? (judgment/temperature base)))
  (is (nil? (judgment/max-tokens base)))
  (is (nil? (judgment/timeout-seconds base)))
  (is (nil? (judgment/max-attempts base)))
  (is (= ["effort" "temperature" "max_tokens" "timeout_seconds" "max_attempts"] judgment/tunable-keys)))

(deftest max-attempts-is-an-integer-between-one-and-ten
  (doseq [v [1 3 10]]
    (is (= {"max_attempts" v} (judgment/validate-tunables "n1" (assoc base "max_attempts" v)))))
  (doseq [v [0 -1 11 1.5 "3" true]]
    (is (thrown-with-msg? clojure.lang.ExceptionInfo #"max_attempts"
                          (judgment/validate-tunables "n1" (assoc base "max_attempts" v)))
        (str "max_attempts=" (pr-str v) " is invalid"))))

(deftest valid-tunables-are-accepted
  (doseq [[field value] [["effort" "low"] ["effort" "medium"] ["effort" "high"]
                         ["effort" "xhigh"] ["effort" "max"]
                         ["temperature" 0] ["temperature" 0.5] ["temperature" 2]
                         ["max_tokens" 1] ["max_tokens" 4096]
                         ["timeout_seconds" 90] ["timeout_seconds" 3600]]]
    (is (= {field value}
           (judgment/validate-tunables "n1" (assoc base field value)))
        (str field "=" value " is a valid reviewed tunable")))
  (is (nil? (judgment/validate-tunables "n1" base))
      "a decision without tunables validates to nil"))

(deftest invalid-tunables-are-contract-errors
  (doseq [[field value] [["effort" "ultra"] ["effort" "LOW"] ["effort" 1]
                         ["temperature" -0.1] ["temperature" 2.1] ["temperature" "hot"]
                         ["temperature" ##NaN]
                         ["max_tokens" 0] ["max_tokens" -1] ["max_tokens" 1.5] ["max_tokens" "many"]
                         ["max_tokens" true]
                         ["timeout_seconds" 60] ["timeout_seconds" 89] ["timeout_seconds" 90.5]
                         ["timeout_seconds" "90"] ["timeout_seconds" true]]]
    (let [error (try (judgment/validate-tunables "n1" (assoc base field value))
                     nil
                     (catch clojure.lang.ExceptionInfo e e))]
      (is (some? error) (str field "=" value " must be refused"))
      (is (re-find (re-pattern field) (ex-message error)))
      (is (re-find #"n1" (ex-message error))))))

(deftest valid-probability-in-range
  (is (true? (judgment/valid-probability? {"value" 0.8 "basis" "test heuristic"})))
  (is (true? (judgment/valid-probability? {"value" 0.0 "basis" "certain failure"})))
  (is (true? (judgment/valid-probability? {"value" 1.0 "basis" "certain success"})))
  (is (true? (judgment/valid-probability? {"value" 0 "basis" "integer zero"})))
  (is (true? (judgment/valid-probability? {"value" 1 "basis" "integer one"}))))

(deftest valid-probability-out-of-range
  (is (false? (judgment/valid-probability? {"value" -0.1 "basis" "negative"})))
  (is (false? (judgment/valid-probability? {"value" 1.1 "basis" "above one"})))
  (is (false? (judgment/valid-probability? {"value" 1.5 "basis" "way above"}))))

(deftest valid-probability-non-number
  (is (false? (judgment/valid-probability? {"value" "0.8" "basis" "string value"})))
  (is (false? (judgment/valid-probability? {"value" true "basis" "boolean value"})))
  (is (false? (judgment/valid-probability? {"value" nil "basis" "nil value"}))))

(deftest valid-probability-blank-basis
  (is (false? (judgment/valid-probability? {"value" 0.8 "basis" ""})))
  (is (false? (judgment/valid-probability? {"value" 0.8 "basis" "   "})))
  (is (false? (judgment/valid-probability? {"value" 0.8}))))

(deftest valid-probability-not-a-map
  (is (false? (judgment/valid-probability? nil)))
  (is (false? (judgment/valid-probability? "string")))
  (is (false? (judgment/valid-probability? 42))))

(deftest validate-routing-checks-tunables-per-node
  (let [document {"dispatch_mode" "parallel"
                  "verification_model" "vm"
                  "decisions" {"a" (merge base {"effort" "high" "timeout_seconds" 120})
                               "b" base}}]
    (is (= ["vm" "em"] (judgment/validate-routing document ["a" "b"])))
    (testing "the digest-visible document carries the tunables into validation"
      (let [bad (assoc-in document ["decisions" "b" "temperature"] 3.0)
            error (try (judgment/validate-routing bad ["a" "b"]) nil
                       (catch clojure.lang.ExceptionInfo e e))]
        (is (some? error))
        (is (re-find #"b" (ex-message error)))
        (is (re-find #"temperature" (ex-message error)))))))
