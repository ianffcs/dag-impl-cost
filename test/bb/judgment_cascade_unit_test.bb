(ns judgment-cascade-unit-test
  (:require [clojure.test :refer [deftest is run-tests successful? testing]]))

(load-file "scripts/judgment-cascade-adapter.bb")
(alias 'jca 'judgment.cascade-adapter)

(require '[impl-dag.judgment-cascade :as cascade])

(deftest test-get-tier-cascade
  (testing "Returns the tier cascade with proper configuration"
    (let [cascade (jca/get-tier-cascade)]
        (is (= 3 (count cascade)))
        (is (= "L1" (:level (first cascade))))
        (is (= "L2" (:level (second cascade))))
        (is (= "L3" (:level (nth cascade 2))))
        (is (= "http://127.0.0.1:11434/v1/systemone" (:url (first cascade))))
        (is (= 0.9 (:threshold (first cascade))))
        (is (= "tev1:0.8b" (:model (first cascade)))))))

(deftest test-tiers-match-impl-dag
  (testing "The adapter walks L1 to L3 exactly as impl-dag.judgment-cascade defines them"
    (is (= (->> (cascade/cascade (into {} (System/getenv)))
                (filter (comp #{"L1" "L2" "L3"} :level))
                (mapv (fn [{:keys [level endpoint threshold model]}]
                        {:level level :url endpoint :threshold threshold :model model})))
           (jca/get-tier-cascade)))))

(deftest test-tiers-come-from-impl-dag
  (testing "A tier changed in impl-dag.judgment-cascade changes the adapter"
    (with-redefs [cascade/tiers (assoc-in cascade/tiers [1 :threshold] 0.42)]
      (is (= [0.42 0.60 0.80] (mapv :threshold (jca/get-tier-cascade)))))))

(deftest test-walk-question-mock
  (testing "Walks a question through the cascade with mocked responses"
    (let [state "test-state"
          question-content "question1"
          cascade [{:level "L1" :url "http://test-url" :threshold 0.9 :model "test-model"}
                   {:level "L2" :url "http://test-url2" :threshold 0.6 :model "test-model2"}]]
      (with-redefs [jca/send-request
                    (fn [url _data _timeout]
                      (cond
                        (= url "http://test-url")
                        {:answers [{:answer "response1" :meta {:confidence 0.85}}]}
                        (= url "http://test-url2")
                        {:answers [{:answer "response2" :meta {:confidence 0.75}}]}
                        :else
                        nil))]
        (let [answer (jca/walk-question state question-content cascade)]
          (is (= "response2" (:answer answer)))
          (is (= "L2" (:judgment_tier answer)))
          (is (= "test-model2" (:judgment_model answer))))))))

(deftest test-walk-cascade-mock
  (testing "Walks multiple questions through the cascade with mocked responses"
    (let [state "test-state"
          questions {"q1" "question1" "q2" "question2"}
          cascade [{:level "L1" :url "http://test-url" :threshold 0.9 :model "test-model"}]]
      (with-redefs [jca/send-request
                    (fn [_url _data _timeout]
                      {:answers [{:answer "response1" :meta {:confidence 0.95}}]})]
        (let [answers (jca/walk-cascade state questions cascade)]
          (is (= 2 (count answers)))
          (is (= "response1" (get-in answers ["q1" :answer])))
          (is (= "response1" (get-in answers ["q2" :answer])))
          (is (= "L1" (get-in answers ["q1" :judgment_tier])))
          (is (= "test-model" (get-in answers ["q1" :judgment_model]))))))))

(when-not (successful? (run-tests 'judgment-cascade-unit-test))
  (System/exit 1))
