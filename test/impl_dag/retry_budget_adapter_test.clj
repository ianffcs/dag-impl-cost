(ns impl-dag.retry-budget-adapter-test
  "The pure retry_budget/v1 boundary: validation, fallback, record and replay."
  (:require [clojure.data.json :as json]
            [clojure.string :as str]
            [clojure.test :refer [deftest is testing]]
            [impl-dag.questions :as questions]
            [impl-dag.retry-budget-adapter :as adapter]))

(def ^:private facts
  {"revision" (apply str (repeat 64 "a"))
   "failure_class" "gate-failed"
   "remaining_attempts" 6
   "outcomes" [{"status" "failed" "failure_class" "gate-failed"}]
   "evidence_coverage" {"outcome_count" 4 "priced_count" 3 "failed_count" 2
                        "failed_cost_coverage" 0.5}})

(def ^:private good
  {"version" "retry_budget/v1" "choice" 5 "reason_code" "complex-or-ambiguous" "confidence" 0.8})

(defn- settle [response & {:as overrides}]
  (adapter/adapt (merge {:request (adapter/build-request facts) :response response
                         :confidence-threshold 0.5}
                        overrides)))

(deftest a-valid-response-is-used-and-recorded
  (let [{:keys [choice source fallback-reason record]} (settle good)]
    (is (= [5 "model" nil] [choice source fallback-reason]))
    (is (= {"version" "retry_budget/v1"
            "request" (adapter/build-request facts)
            "policy" {"fixed_retries" nil "confidence_threshold" 0.5}
            "response" good "response_digest" nil
            "choice" 5 "source" "model" "fallback_used" false "fallback_reason" nil}
           (dissoc record "request_digest")))
    (is (re-matches #"sha256:[0-9a-f]{64}" (get record "request_digest")))))

(deftest every-unusable-response-falls-back-to-three
  (doseq [[reason response]
          [["missing-response" nil]
           ["malformed-response" "5"]
           ["malformed-response" [good]]
           ["malformed-response" (dissoc good "confidence")]
           ["malformed-response" (assoc good "rationale" "extra")]
           ["unsupported-version" (assoc good "version" "retry_budget/v2")]
           ["unsupported-version" (dissoc good "version")]
           ["choice-out-of-set" (assoc good "choice" 6)]
           ["choice-out-of-set" (assoc good "choice" 2)]
           ["choice-out-of-set" (assoc good "choice" "5")]
           ["choice-out-of-set" (assoc good "choice" 5.0)]
           ["choice-out-of-set" (assoc good "choice" nil)]
           ["unknown-reason-code" (assoc good "reason_code" "because")]
           ["confidence-out-of-range" (assoc good "confidence" 1.01)]
           ["confidence-out-of-range" (assoc good "confidence" -0.1)]
           ["confidence-out-of-range" (assoc good "confidence" ##NaN)]
           ["confidence-out-of-range" (assoc good "confidence" ##Inf)]
           ["confidence-out-of-range" (assoc good "confidence" "0.9")]
           ["confidence-out-of-range" (assoc good "confidence" true)]
           ["confidence-out-of-range" (assoc good "confidence" nil)]]]
    (testing (pr-str response)
      (let [{:keys [choice source fallback-reason record]} (settle response)]
        (is (= [3 "fallback" reason] [choice source fallback-reason]))
        (is (nil? (get record "response")))
        (is (= (some? response) (some? (get record "response_digest"))))
        (is (= record (json/read-str (json/write-str record))) "the record is plain JSON")))))

(deftest the-gates-confidence-threshold-decides
  (is (= [3 "low-confidence"] ((juxt :choice :fallback-reason) (settle (assoc good "confidence" 0.49)))))
  (is (= [5 nil] ((juxt :choice :fallback-reason) (settle (assoc good "confidence" 0.5)))))
  (is (= 1.0 (get-in (settle (assoc good "confidence" 1)) [:record "response" "confidence"]))))

(deftest a-failed-or-late-call-falls-back
  (doseq [reason ["call-failed" "call-timed-out"]]
    (is (= [3 "fallback" reason]
           ((juxt :choice :source :fallback-reason) (settle nil :rejection reason)))))
  (is (= "malformed-response" (:fallback-reason (settle nil :rejection "token=SECRET")))
      "a reason outside the closed set is not echoed"))

(deftest remaining-attempts-bound-the-choice
  (doseq [[remaining model fallback] [[0 0 0] [2 2 2] [4 4 3] [6 5 3]]
          :let [request (adapter/build-request (assoc facts "remaining_attempts" remaining))]]
    (is (= model (:choice (settle good :request request))))
    (is (= fallback (:choice (settle nil :request request)))))
  (doseq [bad [nil -1 1.5 "3"]]
    (is (thrown? clojure.lang.ExceptionInfo
                 (adapter/build-request (assoc facts "remaining_attempts" bad))))))

(deftest a-fixed-setting-always-wins
  (doseq [response [good nil (assoc good "choice" 99)]]
    (let [{:keys [choice source record]}
          (settle response :fixed 9
                  :request (adapter/build-request (assoc facts "remaining_attempts" 1)))]
      (is (= [9 "fixed"] [choice source]))
      (is (= [nil nil false] (map record ["response" "fallback_reason" "fallback_used"]))))))

(deftest live-answers-map-onto-v1
  (doseq [choice (keys (get-in (questions/retry-budget) ["retry_budget" "criteria"]))
          :let [answer (questions/parse-retry-budget {"choice" choice "confidence" 0.9
                                                      "rationale" "SECRET"})
                {:keys [source record] :as settled}
                (settle (adapter/live-answer->response answer))]]
    (is (= [(parse-long choice) "model"] [(:choice settled) source]))
    (is (not (str/includes? (pr-str record) "SECRET"))))
  (is (nil? (adapter/live-answer->response nil))))

(deftest no-free-text-reaches-the-record
  (let [secret "sk-live-SECRET"
        request (adapter/build-request
                 {"revision" secret "failure_class" secret "remaining_attempts" 5 "brief" secret
                  "outcomes" (repeat 3 {"status" secret "failure_class" secret "error" secret})
                  "evidence_coverage" {"outcome_count" secret "priced_count" -1 "note" secret
                                       "failed_cost_coverage" ##NaN}})]
    (is (= request (adapter/build-request request)) "rebuilding is idempotent")
    (is (= 2 (count (get request "outcomes"))))
    (doseq [response (cons secret
                           (cons {secret secret}
                                 (cons (assoc good secret 1)
                                       (map #(assoc good % secret) (keys good)))))]
      (is (not (str/includes? (json/write-str (:record (settle response :request request)))
                              "SECRET"))))))

;; ---------------------------------------------------------------------------
;; replay
;; ---------------------------------------------------------------------------

(defn- entry [node response & more]
  {"node" node adapter/record-key (:record (apply settle response more))})

(deftest replay-recomputes-recorded-cases
  (let [ledger [(entry "a" good)
                (entry "b" (assoc good "confidence" 0.1))
                (entry "c" (assoc good "choice" 9))
                (entry "d" nil :rejection "call-timed-out")
                (entry "e" nil :fixed 7)
                {"node" "f" "action" "route-cheap"}]
        stored (json/read-str (json/write-str ledger))
        report (adapter/replay stored)]
    (is (= {:total 5 :fallbacks 3 :differing 0
            :reasons {"low-confidence" 1 "choice-out-of-set" 1 "call-timed-out" 1}}
           (dissoc report :cases)))
    (is (= [["a" 5 5 []] ["b" 3 3 []] ["c" 3 3 []] ["d" 3 3 []] ["e" 7 7 []]]
           (map (juxt :node :recorded :recomputed :differences) (:cases report))))
    (is (= report (adapter/replay stored)))))

(deftest replay-reports-differences
  (let [differences (fn [recorded-case]
                      (-> (adapter/replay [recorded-case]) :cases first :differences))
        edit (fn [path value] (assoc-in (entry "a" good) (into [adapter/record-key] path) value))]
    (is (= ["choice"] (differences (edit ["choice"] 4))))
    (is (= ["request_digest" "choice"] (differences (edit ["request" "remaining_attempts"] 2))))
    (is (= ["source" "fallback_used" "fallback_reason" "choice"]
           (sort-by {"source" 0 "fallback_used" 1 "fallback_reason" 2 "choice" 3}
                    (differences (edit ["policy" "confidence_threshold"] 0.9)))))
    (doseq [damaged [(edit ["request"] nil) (edit ["request" "remaining_attempts"] "x")
                     (edit ["policy"] nil) {"node" "a" adapter/record-key nil}]]
      (is (= ["unreplayable"] (differences damaged))))))

(deftest replay-revalidates-a-supplied-response
  (let [bad (assoc good "choice" 9)
        differences #(-> (adapter/replay [%]) :cases first :differences)]
    (is (= [] (differences (assoc (entry "a" bad) "response" bad))))
    (is (= ["response_digest"]
           (differences (assoc (entry "a" bad) "response" (assoc good "choice" 8)))))
    (is (= [] (differences (assoc (entry "a" nil) "response" nil))))))
