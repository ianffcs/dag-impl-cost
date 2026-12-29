(ns judgment-cascade-adapter-test
  (:require [babashka.http-client]
            [clojure.test :refer [deftest is run-tests successful? testing]]))

(load-file "scripts/judgment-cascade-adapter.bb")
(alias 'jca 'judgment.cascade-adapter)

(deftest test-read-request
  (testing "Reads a request from stdin"
    (with-in-str "{\"state\": \"test-state\", \"questions\": {\"q1\": \"question1\"}}"
      (let [request (jca/read-request)]
        (is (= "test-state" (:state request)))
        (is (= "question1" (get-in request [:questions :q1])))))))

(deftest test-send-request
  (testing "Sends a request and gets a response"
    (with-redefs [babashka.http-client/post
                  (fn [_url _opts]
                    {:body "{\"answers\": {\"q1\": {\"answer\": \"response1\", \"meta\": {\"confidence\": 0.95}}}}"})]
      (let [response (jca/send-request "http://test-url" {:state "test-state"} 1000)]
        (is (= "response1" (get-in response [:answers :q1 :answer])))))))

(deftest test-walk-question-all-accept-at-L1
  (testing "Walks a question and accepts at L1 when confidence is high enough"
    (let [state "test-state"
          question-content "question1"
          cascade [{:level "L1" :url "http://test-url" :threshold 0.9 :model "test-model"}
                   {:level "L2" :url "http://test-url2" :threshold 0.6 :model "test-model2"}]]
      (with-redefs [babashka.http-client/post
                    (fn [_url _opts]
                      {:body "{\"answers\": [{\"answer\": \"response1\", \"meta\": {\"confidence\": 0.95}}]}"})]
        (let [answer (jca/walk-question state question-content cascade)]
          (is (= "response1" (:answer answer)))
          (is (= "L1" (:judgment_tier answer)))
          (is (= "test-model" (:judgment_model answer))))))))

(deftest test-walk-question-escalation-L1-to-L2
  (testing "Walks a question and escalates from L1 to L2 when confidence is too low"
    (let [state "test-state"
          question-content "question1"
          cascade [{:level "L1" :url "http://test-url" :threshold 0.9 :model "test-model"}
                   {:level "L2" :url "http://test-url2" :threshold 0.6 :model "test-model2"}]]
      (with-redefs [babashka.http-client/post
                    (fn [url _opts]
                      (if (= url "http://test-url")
                        {:body "{\"answers\": [{\"answer\": \"response1\", \"meta\": {\"confidence\": 0.85}}]}"}
                        {:body "{\"answers\": [{\"answer\": \"response2\", \"meta\": {\"confidence\": 0.75}}]}"}))]
        (let [answer (jca/walk-question state question-content cascade)]
          (is (= "response2" (:answer answer)))
          (is (= "L2" (:judgment_tier answer)))
          (is (= "test-model2" (:judgment_model answer))))))))

(deftest test-walk-question-unreachable-L1-skipped-to-L2
  (testing "Walks a question and skips to L2 when L1 is unreachable"
    (let [state "test-state"
          question-content "question1"
          cascade [{:level "L1" :url "http://test-url" :threshold 0.9 :model "test-model"}
                   {:level "L2" :url "http://test-url2" :threshold 0.6 :model "test-model2"}]]
      (with-redefs [babashka.http-client/post
                    (fn [url _opts]
                      (if (= url "http://test-url")
                        (throw (ex-info "Connection failed" {}))
                        {:body "{\"answers\": [{\"answer\": \"response2\", \"meta\": {\"confidence\": 0.75}}]}"}))]
        (let [answer (jca/walk-question state question-content cascade)]
          (is (= "response2" (:answer answer)))
          (is (= "L2" (:judgment_tier answer)))
          (is (= "test-model2" (:judgment_model answer))))))))

(deftest test-walk-question-single-tier-passthrough
  (testing "Walks a question with single-tier passthrough without escalation"
    (let [state "test-state"
          question-content "question1"
          cascade [{:level "L1" :url "http://test-url" :model "test-model"}]] ; No threshold means always accept
      (with-redefs [babashka.http-client/post
                    (fn [_url _opts]
                      {:body "{\"answers\": [{\"answer\": \"response1\", \"meta\": {\"confidence\": 0.5}}]}"})]
        (let [answer (jca/walk-question state question-content cascade)]
          (is (= "response1" (:answer answer)))
          (is (= "L1" (:judgment_tier answer)))
          (is (= "test-model" (:judgment_model answer))))))))

(deftest test-walk-question-all-tiers-down
  (testing "Returns nil when all tiers are down"
    (let [state "test-state"
          question-content "question1"
          cascade [{:level "L1" :url "http://test-url" :threshold 0.9 :model "test-model"}
                   {:level "L2" :url "http://test-url2" :threshold 0.6 :model "test-model2"}]]
      (with-redefs [babashka.http-client/post
                    (fn [_url _opts]
                      (throw (ex-info "Connection failed" {})))]
        (let [answer (jca/walk-question state question-content cascade)]
          (is (nil? answer)))))))

(deftest test-walk-cascade
  (testing "Walks the cascade and returns answers for multiple questions"
    (let [state "test-state"
          questions {"q1" "question1" "q2" "question2"}
          cascade [{:level "L1" :url "http://test-url" :threshold 0.9 :model "test-model"}]]
      (with-redefs [babashka.http-client/post
                    (fn [_url _opts]
                      {:body "{\"answers\": [{\"answer\": \"response1\", \"meta\": {\"confidence\": 0.95}}]}"})]
        (let [answers (jca/walk-cascade state questions cascade)]
          (is (= 2 (count answers)))
          (is (= "response1" (get-in answers ["q1" :answer])))
          (is (= "response1" (get-in answers ["q2" :answer]))))))))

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

(when-not (successful? (run-tests 'judgment-cascade-adapter-test))
  (System/exit 1))
