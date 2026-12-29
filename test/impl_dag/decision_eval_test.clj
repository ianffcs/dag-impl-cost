(ns impl-dag.decision-eval-test
  (:require [clojure.data.json :as json]
            [clojure.string :as str]
            [clojure.test :refer [deftest is testing]]
            [impl-dag.decision-eval :as decision-eval]
            [observability.fakes :as fakes]
            [observability.io :as obs-io])
  (:import [java.time Instant]))

(defn- case-record
  ([id timestamp prediction gold]
   (case-record id timestamp prediction gold {}))
  ([id timestamp prediction gold extra]
   (merge {"case-id" id
           "timestamp" timestamp
           "status" "verified"
           "question-ids" ["node_action"]
           "request" {"brief" (str "Brief " id)
                      "questions" {"node_action" {"type" "choice"}}}
           "prediction" prediction
           "settlement" {"outcome" "verified" "observed" {} "gold_label" gold}}
          extra)))

(defn- close-to [expected actual]
  (and (number? actual) (< (Math/abs (- (double expected) (double actual))) 1.0e-9)))

(deftest lineage-deduplication-uses-transitive-components-and-earliest-case
  (let [a (case-record "a" "2026-01-01T00:00:00Z" {"choice" "a"} "a"
                       {"correlation" {"run-id" "r1" "revision-id" "v1"}})
        b (case-record "b" "2026-01-02T00:00:00Z" {"choice" "b"} "b"
                       {"correlation" {"run-id" "r1" "revision-id" "v2"}})
        c (case-record "c" "2026-01-03T00:00:00Z" {"choice" "c"} "c"
                       {"correlation" {"run-id" "r2" "revision-id" "v2"}})
        independent (case-record "d" "2025-12-31T00:00:00Z" {"choice" "d"} "d")
        deduplicated (decision-eval/deduplicate-by-lineage [c b a independent])]
    (is (= ["d" "a"] (mapv #(get % "case-id") deduplicated)))))

(deftest deduplication-precedes-temporal-split
  (let [records [(case-record "train" "2026-01-01T00:00:00Z" {"choice" "a"} "a"
                              {"correlation" {"run-id" "r1" "revision-id" "v1"}})
                 (case-record "validation-duplicate" "2026-01-02T00:00:00Z" {"choice" "b"} "b"
                              {"correlation" {"run-id" "r1" "revision-id" "v2"}})
                 (case-record "holdout-duplicate" "2026-01-03T00:00:00Z" {"choice" "c"} "c"
                              {"correlation" {"run-id" "r2" "revision-id" "v2"}})
                 (case-record "independent-holdout" "2026-01-04T00:00:00Z" {"choice" "d"} "d")]
        seen (atom nil)
        result (decision-eval/run-evaluation
                {:records records
                 :validation-date (Instant/parse "2026-01-02T00:00:00Z")
                 :holdout-date (Instant/parse "2026-01-03T00:00:00Z")
                 :replay-adapters {:legacy (fn [record _]
                                             (reset! seen (get record "case-id"))
                                             {"choice" "d"})}})]
    (is (= 2 (:deduplicated-count result)))
    (is (= 2 (:lineage-removed result)))
    (is (= {:train 1 :validation 0 :final-holdout 1 :unknown-temporal 0} (:split result)))
    (is (= "independent-holdout" @seen)
        "Only the independent case survives into final-holdout replay")))

(deftest temporal-split-keeps-unknown-timestamps-out-of-all-training-sets
  (let [records [(case-record "train" "2026-01-01T00:00:00Z" {"choice" "a"} "a")
                 (case-record "validation" "2026-01-02T00:00:00Z" {"choice" "b"} "b")
                 (case-record "holdout" "2026-01-03T00:00:00Z" {"choice" "c"} "c")
                 (case-record "unknown" nil {"choice" "d"} "d")]
        split (decision-eval/split-temporal records
                                            (Instant/parse "2026-01-02T00:00:00Z")
                                            (Instant/parse "2026-01-03T00:00:00Z"))]
    (is (= ["train"] (mapv #(get % "case-id") (:train split))))
    (is (= ["validation"] (mapv #(get % "case-id") (:validation split))))
    (is (= ["holdout"] (mapv #(get % "case-id") (:final-holdout split))))
    (is (= ["unknown"] (mapv #(get % "case-id") (:unknown-temporal split))))))

(deftest latest-settled-records-excludes-pending-and-keeps-latest-projection
  (let [pending (case-record "a" "2026-01-01T00:00:00Z" {"choice" "old"} "old"
                             {"status" "pending" "settlement" nil})
        settled (case-record "a" "2026-01-01T00:00:00Z" {"choice" "new"} "new")
        other-pending (case-record "b" "2026-01-02T00:00:00Z" {"choice" "b"} "b"
                                   {"status" "pending" "settlement" nil})]
    (is (= ["a"] (mapv #(get % "case-id")
                       (decision-eval/latest-settled-records [pending other-pending settled]))))
    (is (= "new" (get-in (first (decision-eval/latest-settled-records [pending settled]))
                         ["prediction" "choice"])))))

(deftest binary-metrics-match-hand-calculated-values
  (let [correct (case-record "correct" "2026-01-01T00:00:00Z"
                             {"choice" "route-cheap" "confidence" 0.8} "route-cheap")
        wrong (case-record "wrong" "2026-01-02T00:00:00Z"
                           {"choice" "refine-brief" "confidence" 0.7} "route-cheap")
        unavailable (case-record "unavailable" "2026-01-03T00:00:00Z"
                                 {"status" "unavailable"} "route-cheap")
        unknown (case-record "unknown" "2026-01-04T00:00:00Z"
                             {"choice" "other" "confidence" 0.6} nil
                             {"question-ids" ["custom_question"]})
        no-gold (case-record "no-gold" "2026-01-05T00:00:00Z"
                             {"choice" "route-cheap" "confidence" 0.9} nil)
        report (decision-eval/evaluate [correct wrong unavailable unknown no-gold])
        coverage-05 (first (filter #(= 0.5 (:threshold %)) (:confidence-coverage report)))
        coverage-09 (first (filter #(= 0.9 (:threshold %)) (:confidence-coverage report)))]
    (is (= 5 (:total report)))
    (is (= {:node_action 4 :unknown 1} (:by-question-type report)))
    (is (= 3 (:with-gold-labels report)))
    (is (= {:correct 1 :total 2 :ratio 0.5 :gold-without-prediction 1} (:accuracy report)))
    (is (= 2 (get-in report [:brier :count])))
    (is (close-to 0.265 (get-in report [:brier :brier])))
    (is (= 1.0 (:coverage coverage-05)))
    (is (= 0.5 (:selective-accuracy coverage-05)))
    (is (= 0.0 (:coverage coverage-09)))
    (is (nil? (:selective-accuracy coverage-09)))
    (is (= 1 (:unavailable report)))
    (is (= 1 (:unknown-type report)))
    (is (= 1 (:unknown-confidence report)))
    (is (= 0.5 (get-in report [:per-question-type :node_action :accuracy :ratio])))))

(deftest multiclass-brier-uses-full-probability-vector
  (let [first-case (case-record "p1" "2026-01-01T00:00:00Z"
                                {"choice" "a" "probabilities" {"a" 0.7 "b" 0.2 "c" 0.1}} "a")
        second-case (case-record "p2" "2026-01-02T00:00:00Z"
                                 {"choice" "b" "probabilities" {"a" 0.1 "b" 0.2 "c" 0.7}} "a")
        report (decision-eval/evaluate [first-case second-case])]
    (is (close-to 0.74 (get-in report [:brier :brier])))
    (is (= 2 (get-in report [:brier :count])))
    (is (= 0.5 (get-in report [:accuracy :ratio])))))

(deftest false-is-a-real-prediction-not-unavailable
  (let [record (case-record "boolean" "2026-01-01T00:00:00Z"
                            {"implemented" false "confidence" 0.9} "false"
                            {"question-ids" ["implemented"]})
        report (decision-eval/evaluate [record])]
    (is (= 0 (:unavailable report)))
    (is (= 1.0 (get-in report [:accuracy :ratio])))
    (is (close-to 0.01 (get-in report [:brier :brier])))))

(deftest multi-question-responses-and-gold-labels-stay-question-specific
  (let [gold (json/write-str {"node_action" "route-cheap" "split_review" "revise-split"})
        record (case-record "multi" "2026-01-01T00:00:00Z"
                            {"answers" {"node_action" {"choice" "route-cheap" "probability" 0.8}
                                        "split_review" {"choice" "accept-split" "probability" 0.6}}}
                            gold {"question-ids" ["node_action" "split_review"]})
        report (decision-eval/evaluate [record])]
    (is (= {:node_action 1 :split_review 1} (:by-question-type report)))
    (is (= 2 (:with-gold-labels report)))
    (is (= 0.5 (get-in report [:accuracy :ratio])))
    (is (= 1.0 (get-in report [:per-question-type :node_action :accuracy :ratio])))
    (is (= 0.0 (get-in report [:per-question-type :split_review :accuracy :ratio])))))

(deftest thresholds-come-from-validation-and-never-activate
  (let [records [(case-record "train" "2026-01-01T00:00:00Z"
                              {"choice" "a" "confidence" 0.5} "a")
                 (case-record "validation" "2026-01-02T00:00:00Z"
                              {"choice" "a" "confidence" 0.8} "a")
                 (case-record "holdout" "2026-01-03T00:00:00Z"
                              {"choice" "a" "confidence" 0.12345} "a")]
        result (decision-eval/run-evaluation
                {:records records
                 :validation-date (Instant/parse "2026-01-02T00:00:00Z")
                 :holdout-date (Instant/parse "2026-01-03T00:00:00Z")})
        thresholds (get-in result [:threshold-evaluation :validation])]
    (is (not (some #(= 0.12345 (:threshold %)) thresholds)))
    (is (= (mapv :threshold thresholds)
           (mapv :threshold (get-in result [:threshold-evaluation :final-holdout]))))
    (is (some? (get-in result [:threshold-evaluation :recommended-threshold])))
    (is (= "not-activated" (get-in result [:threshold-evaluation :activation-status])))
    (is (true? (get-in result [:threshold-evaluation :reviewed-decision-required])))))

(deftest replay-adapters-receive-training-context-and-fail-honestly
  (let [records [(case-record "train" "2026-01-01T00:00:00Z" {"choice" "a"} "a")
                 (case-record "validation" "2026-01-02T00:00:00Z" {"choice" "a"} "a")
                 (case-record "holdout" "2026-01-03T00:00:00Z" {"choice" "a"} "a")]
        seen (atom nil)
        adapters {:legacy (fn [_ _] {"choice" "a" "confidence" 0.8})
                  :compact-state (fn [_ _] nil)
                  :history-augmented (fn [record context]
                                       (reset! seen {:record (get record "case-id") :context context})
                                       {"choice" "a" "confidence" 0.9})}
        result (decision-eval/run-evaluation
                {:records records
                 :validation-date (Instant/parse "2026-01-02T00:00:00Z")
                 :holdout-date (Instant/parse "2026-01-03T00:00:00Z")
                 :replay-adapters adapters})]
    (is (= "holdout" (:record @seen)))
    (is (= ["train"] (mapv #(get % "case-id") (get-in @seen [:context :train]))))
    (is (= :final-holdout (get-in @seen [:context :split])))
    (is (= 1.0 (get-in result [:replay-comparison :legacy :accuracy :ratio])))
    (is (= 1 (get-in result [:replay-comparison :compact-state :unavailable])))
    (is (= 1.0 (get-in result [:replay-comparison :history-augmented :accuracy :ratio])))))

(deftest replay-adapter-errors-are-counted-without-exception-details
  (let [record (case-record "holdout" "2026-01-03T00:00:00Z" {"choice" "a"} "a")
        result (decision-eval/compare-replays
                [record] {:history-augmented (fn [_ _] (throw (ex-info "private detail" {})))})]
    (is (= 1 (get-in result [:history-augmented :adapter-errors])))
    (is (= 1 (get-in result [:history-augmented :unavailable])))
    (is (not (str/includes? (pr-str result) "private detail")))))

(deftest static-replay-adapters-use-only-supplied-responses
  (let [record (case-record "case" "2026-01-03T00:00:00Z" {"choice" "old"} "a")
        adapters (decision-eval/static-replay-adapters
                  {"case" {"legacy" {"choice" "a" "confidence" 0.8}}})
        result (decision-eval/compare-replays [record] adapters)]
    (is (= 1.0 (get-in result [:legacy :accuracy :ratio])))
    (is (= 1 (get-in result [:compact-state :unavailable])))
    (is (= 1 (get-in result [:history-augmented :unavailable])))))

(defn- write-jsonl [fs path records]
  (obs-io/write-atomic! fs path (str (str/join "\n" (map json/write-str records)) "\n")))

(deftest command-consumes-jsonl-and-static-responses-and-writes-report
  (let [fs (:filesystem (fakes/fake-filesystem))
        records [(case-record "train" "2026-01-01T00:00:00Z" {"choice" "a"} "a")
                 (case-record "validation" "2026-01-02T00:00:00Z" {"choice" "a"} "a")
                 (case-record "holdout" "2026-01-03T00:00:00Z" {"choice" "old"} "a")]
        responses {"holdout" {"legacy" {"choice" "a" "confidence" 0.8}
                              "compact-state" {"choice" "a" "confidence" 0.7}
                              "history-augmented" {"choice" "a" "confidence" 0.9}}}
        _ (write-jsonl fs "/cases.jsonl" records)
        _ (obs-io/write-atomic! fs "/responses.json" (json/write-str responses))
        output (java.io.StringWriter.)
        code (binding [*out* output]
               (decision-eval/command
                {:fs fs}
                ["--cases" "/cases.jsonl"
                 "--validation-date" "2026-01-02T00:00:00Z"
                 "--holdout-date" "2026-01-03T00:00:00Z"
                 "--responses" "/responses.json"
                 "--output" "/report.json"]))
        report (json/read-str (str output))]
    (is (= 0 code))
    (is (= {"train" 1 "validation" 1 "final-holdout" 1 "unknown-temporal" 0}
           (get report "split")))
    (is (= 1.0 (get-in report ["replay-comparison" "legacy" "accuracy" "ratio"])))
    (is (= "not-activated" (get-in report ["threshold-evaluation" "activation-status"])))
    (is (= report (json/read-str (obs-io/read-file fs "/report.json"))))))

(deftest command-accepts-a-json-array-export
  (let [fs (:filesystem (fakes/fake-filesystem))
        records [(case-record "train" "2026-01-01T00:00:00Z" {"choice" "a"} "a")]
        _ (obs-io/write-atomic! fs "/cases.json" (json/write-str records))]
    (is (= records (decision-eval/read-cases fs "/cases.json")))))

(deftest command-rejects-invalid-inputs-and-date-order
  (let [fs (:filesystem (fakes/fake-filesystem))
        record (case-record "train" "2026-01-01T00:00:00Z" {"choice" "a"} "a")
        _ (write-jsonl fs "/cases.jsonl" [record])
        valid-args ["--cases" "/cases.jsonl"
                    "--validation-date" "2026-01-02T00:00:00Z"
                    "--holdout-date" "2026-01-03T00:00:00Z"]]
    (testing "missing required option"
      (is (thrown-with-msg? clojure.lang.ExceptionInfo #"required"
            (decision-eval/command {:fs fs} ["--cases" "/cases.jsonl"]))))
    (testing "unknown option"
      (is (thrown-with-msg? clojure.lang.ExceptionInfo #"unrecognized"
            (decision-eval/command {:fs fs} (conj valid-args "--activate")))))
    (testing "invalid date"
      (is (thrown-with-msg? clojure.lang.ExceptionInfo #"validation-date"
            (decision-eval/command {:fs fs} (assoc valid-args 3 "not-a-date")))))
    (testing "missing export"
      (is (thrown-with-msg? clojure.lang.ExceptionInfo #"file not found"
            (decision-eval/command {:fs fs} (assoc valid-args 1 "/missing.jsonl")))))
    (testing "reversed dates"
      (is (thrown-with-msg? clojure.lang.ExceptionInfo #"earlier"
            (decision-eval/command {:fs fs}
                                   (assoc valid-args 5 "2026-01-01T00:00:00Z")))))
    (testing "invalid replay response document"
      (obs-io/write-atomic! fs "/responses.json" "[]")
      (is (thrown-with-msg? clojure.lang.ExceptionInfo #"JSON object"
            (decision-eval/command {:fs fs}
                                   (into valid-args ["--responses" "/responses.json"])))))))
