(ns impl-dag.questions-test
  "Offline tests for the code-owned Judgment question vocabulary: question
  shapes, answer parsing and validation, the parent-completion wire form,
  and fail-closed ask semantics through the injected decision-backend seam.
  No network, process, or paid model is touched."
  (:require [clojure.string :as str]
            [clojure.test :refer [deftest is testing]]
            [impl-dag.decision-backends :as backends]
            [impl-dag.questions :as questions]))

(defn- check-shape!
  "Assert one choice question map has a non-empty instructions string, type
  \"choice\", and a criteria map whose keys are exactly `choices` with
  non-empty string descriptions.  Returns the question."
  [question id choices]
  (is (= "choice" (get question "type")) (str id " type"))
  (is (string? (get question "instructions")))
  (is (not (str/blank? (get question "instructions")))
      (str id " instructions non-empty"))
  (is (= (set choices) (set (keys (get question "criteria"))))
      (str id " criteria keys are exactly the choices"))
  (doseq [choice choices]
    (is (string? (get-in question ["criteria" choice]))
        (str id " criterion " choice " description is a string"))
    (is (not (clojure.string/blank? (get-in question ["criteria" choice])))
        (str id " criterion " choice " description non-empty")))
  question)

(deftest node-action-question-shape
  (let [qs (questions/node-action)]
    (is (= #{"node_action"} (set (keys qs))))
    (check-shape! (get qs "node_action") "node_action"
                  ["route-cheap" "refine-brief" "split-node"])))

(deftest split-review-question-shape
  (let [qs (questions/split-review)]
    (is (= #{"split_review"} (set (keys qs))))
    (check-shape! (get qs "split_review") "split_review"
                  ["accept-split" "revise-split" "reject-split"])))

(deftest brief-readiness-question-shape
  (let [qs (questions/brief-readiness)]
    (is (= #{"brief_readiness"} (set (keys qs))))
    (check-shape! (get qs "brief_readiness") "brief_readiness"
                  ["ready" "refine" "split"])))

(deftest child-count-question-shape
  (testing "default range offers 2..12 plus stop"
    (let [qs (questions/child-count)
          choices (get-in qs ["child_count" "criteria"])]
      (is (= "choice" (get-in qs ["child_count" "type"])))
      (is (string? (get-in qs ["child_count" "instructions"])))
      (is (contains? choices "2"))
      (is (contains? choices "9"))
      (is (contains? choices "12"))
      (is (not (contains? choices "13")))
      (is (contains? choices "stop"))))
  (testing "explicit max limits the range"
    (let [qs (questions/child-count :min 3 :max 5)
          choices (get-in qs ["child_count" "criteria"])]
      (is (not (contains? choices "2")))
      (is (contains? choices "3"))
      (is (contains? choices "5"))
      (is (not (contains? choices "6")))
      (is (contains? choices "stop"))))
  (testing "min is at least 2"
    (let [qs (questions/child-count :min 1 :max 4)
          choices (get-in qs ["child_count" "criteria"])]
      (is (not (contains? choices "1")))
      (is (contains? choices "2"))
      (is (contains? choices "4"))))
  (testing "the supplied maximum is not clamped to a hidden ceiling"
    (let [qs (questions/child-count :min 2 :max 20)
          choices (get-in qs ["child_count" "criteria"])]
      (is (contains? choices "12"))
      (is (contains? choices "13"))
      (is (contains? choices "20"))
      (is (not (contains? choices "21"))))))

(deftest parse-child-count-validates
  (testing "a valid numeric choice parses"
    (is (= {"choice" "4" "confidence" nil "rationale" nil}
           (questions/parse-child-count "4"))))
  (testing "stop parses"
    (is (= {"choice" "stop" "confidence" nil "rationale" nil}
           (questions/parse-child-count "stop"))))
  (testing "an out-of-range choice raises"
    (is (thrown? clojure.lang.ExceptionInfo
                 (questions/parse-child-count "13"))))
  (testing "a non-numeric choice raises"
    (is (thrown? clojure.lang.ExceptionInfo
                 (questions/parse-child-count "maybe")))))

(deftest parent-completion-question-shape
  (testing "with obligations, three sub-questions cover implemented, bdd coverage, missing obligation"
    (let [qs (questions/parent-completion ["renders the widget" "persists the widget"])]
      (is (= #{"implemented" "bdd_tests" "missing_obligation"} (set (keys qs))))
      (check-shape! (get qs "implemented") "implemented" ["yes" "no"])
      (check-shape! (get qs "bdd_tests") "bdd_tests" ["yes" "no"])
      (check-shape! (get qs "missing_obligation") "missing_obligation"
                    ["renders the widget" "persists the widget" "none"])))
  (testing "without obligations, no missing-obligation sub-question is declared"
    (let [qs (questions/parent-completion [])]
      (is (= #{"implemented" "bdd_tests"} (set (keys qs)))))))

(deftest parent-completion-wire-matches-the-legacy-request-form
  (testing "the completion-check wire form is byte-identical to the historical request questions"
    (is (= [{"id" "implemented" "choices" ["yes" "no"]
             "question" "Is the parent brief's behavior fully implemented?"}
            {"id" "bdd_tests" "choices" ["yes" "no"]
             "question" (str "Are the behaviors covered by behavior-driven tests (given/when/then style "
                             "assertions on observable behavior, not vacuous or implementation-only)?")}
            {"id" "missing_obligation" "choices" ["renders the widget" "persists the widget" "none"]
             "question" "Which obligation of the parent brief is missing, if any?"}]
           (questions/parent-completion-wire ["renders the widget" "persists the widget"]))))
  (testing "without obligations the third question is omitted, as before"
    (is (= ["implemented" "bdd_tests"]
           (mapv #(get % "id") (questions/parent-completion-wire []))))))

(deftest parse-accepts-valid-answers-and-normalizes-them
  (testing "a plain string answer is the choice, with no confidence or rationale"
    (is (= {"choice" "route-cheap" "confidence" nil "rationale" nil}
           (questions/parse-node-action "route-cheap"))))
  (testing "a full answer passes choice, confidence, and rationale through"
    (is (= {"choice" "split-node" "confidence" 0.73 "rationale" "two outcomes"}
           (questions/parse-node-action {"choice" "split-node" "confidence" 0.73
                                         "rationale" "two outcomes"}))))
  (testing "probability is accepted as the confidence alias used by the completion check"
    (is (= 0.8 (get (questions/parse-split-review {"choice" "accept-split" "probability" 0.8})
                    "confidence"))))
  (testing "evidence and reason lists normalize into the rationale"
    (is (= "found it" (get (questions/parse-brief-readiness {"choice" "ready" "evidence" "found it"})
                           "rationale")))
    (is (= "one; two" (get (questions/parse-node-action {"choice" "refine-brief" "reasons" ["one" "two"]})
                           "rationale"))))
  (testing "answer is accepted as the choice alias"
    (is (= "split" (get (questions/parse-brief-readiness {"answer" "split"}) "choice")))))

(deftest parse-rejects-malformed-answers-and-unknown-choices
  (doseq [[label raw] [["unknown choice" {"choice" "replan"}]
                       ["string answer outside the criteria" "replan"]
                       ["empty string" ""]
                       ["missing answer" {}]
                       ["nil answer" nil]
                       ["non-string, non-map answer" 42]]]
    (testing label
      (let [error (try (questions/parse-node-action raw)
                       (catch clojure.lang.ExceptionInfo exc exc))]
        (is (instance? clojure.lang.ExceptionInfo error))
        (is (re-find #"node_action" (ex-message error)))
        (is (re-find #"route-cheap" (ex-message error))
            "the message names the criteria keys")))))

(deftest parse-parent-completion-validates-every-sub-answer
  (let [response {"answers"
                  {"implemented" {"choice" "yes" "probability" 0.9}
                   "bdd_tests" {"choice" "yes" "probability" 0.8}
                   "missing_obligation" {"choice" "none" "probability" 0.7}}}]
    (testing "a complete valid response normalizes each sub-answer"
      (is (= {"implemented" {"choice" "yes" "confidence" 0.9 "rationale" nil}
              "bdd_tests" {"choice" "yes" "confidence" 0.8 "rationale" nil}
              "missing_obligation" {"choice" "none" "confidence" 0.7 "rationale" nil}}
             (questions/parse-parent-completion ["a" "b"] response))))
    (testing "string answers are accepted"
      (is (= {"choice" "yes" "confidence" nil "rationale" nil}
             (get (questions/parse-parent-completion ["a"]
                                                     {"answers" {"implemented" "yes"
                                                                 "bdd_tests" {"choice" "yes"}
                                                                 "missing_obligation" {"choice" "none"}}})
                  "implemented")))))
  (testing "an unknown missing obligation is malformed"
    (let [error (try (questions/parse-parent-completion
                      ["a" "b"]
                      {"answers" {"implemented" {"choice" "yes"}
                                  "bdd_tests" {"choice" "yes"}
                                  "missing_obligation" {"choice" "typo"}}})
                     (catch clojure.lang.ExceptionInfo exc exc))]
      (is (instance? clojure.lang.ExceptionInfo error))
      (is (re-find #"missing_obligation" (ex-message error)))))
  (testing "a missing answers object is malformed"
    (is (thrown? clojure.lang.ExceptionInfo
                 (questions/parse-parent-completion ["a"] {})))))

(deftest ask-fails-closed-when-the-backend-is-unavailable
  (let [error (try (questions/ask {} (questions/node-action) {"brief" "ship it"})
                   (catch clojure.lang.ExceptionInfo exc exc))]
    (is (backends/unavailable? error) "no adapter means an explicit unavailable error, not a default")
    (is (nil? (:answers (ex-data error))))))

(deftest ask-embeds-the-questions-and-parses-the-answers
  (let [seen (atom nil)
        system {:decision-backends
                {"judgment" (fn [request]
                          (reset! seen request)
                          {"answers" {"node_action" {"choice" "route-cheap"
                                                     "confidence" 0.66
                                                     "rationale" "one outcome"}}})}}
        decision (questions/ask system (questions/node-action) {"brief" "ship it"})]
    (is (= (questions/node-action) (get @seen "questions"))
        "the questions ride the request under \"questions\"")
    (is (= {"brief" "ship it"} (select-keys @seen ["brief"])))
    (is (= {"node_action" {"choice" "route-cheap" "confidence" 0.66 "rationale" "one outcome"}}
           decision))))

(deftest ask-fails-closed-on-malformed-answers
  (testing "an unknown choice raises instead of fabricating a decision"
    (let [system {:decision-backends {"judgment" (fn [_] {"answers" {"node_action" {"choice" "replan"}}})}}
          error (try (questions/ask system (questions/node-action) {})
                     (catch clojure.lang.ExceptionInfo exc exc))]
      (is (instance? clojure.lang.ExceptionInfo error))
      (is (not (backends/unavailable? error)))
      (is (re-find #"node_action" (ex-message error)))))
  (testing "a response without an answers object raises"
    (let [system {:decision-backends {"judgment" (fn [_] {"decision" "something else"})}}]
      (is (thrown? clojure.lang.ExceptionInfo (questions/ask system (questions/node-action) {}))))))
