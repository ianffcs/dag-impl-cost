(ns impl-dag.ledger-prediction-test
  (:require [clojure.test :refer [deftest is testing]]
            [impl-dag.judgment :as judgment]
            [impl-dag.ledger :as ledger]))

(def now (java.time.Instant/parse "2026-01-01T00:00:00Z"))
(def classification {"domain" "api" "size" "s" "risk" "low" "complexity" "low"
                     "model_bets" {"m" {"outcome" "good" "weight" 2 "rationale" "test"}}})

(defn- entry [prediction]
  (ledger/build-entry
   {"id" "f" "profile" "cost" "task" "t" "prediction" prediction}
   {"verification" {"state" "passed"}} {"strategy" "single-node"}
   (judgment/parse-routing {"dispatch_mode" "serial" "verification_model" "v" "decisions" {}} [])
   classification
   [{"stage" "planner" "attempt" 1 "model" "m" "input_tokens" 100 "output_tokens" 50
     "duration_seconds" 60 "cost_usd" 0.25}]
   now "test" nil))

(defn- predict [entries] (ledger/predict-from-entries entries classification "cost" now))

(deftest predictions-from-the-planner-are-accepted
  (doseq [p [nil (predict []) (predict [(entry nil)])]]
    (is (= p (get (entry p) "prediction")))))

(deftest malformed-predictions-are-rejected
  (doseq [[why p] {"text" "soon"
                   "minutes" (assoc (predict []) "predicted_minutes" "ten")
                   "missing match" (dissoc (predict []) "match")}]
    (testing why (is (thrown? Exception (entry p))))))