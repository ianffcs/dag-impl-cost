(ns impl-dag.bet-ledger-test
  "OBS-12: ledger read/predict/summarize parity tests against the Python
  oracle fixture test/fixtures/python-contracts/bet_ledger.json, plus
  focused positive/negative tests for every pure function."
  (:require [clojure.data.json :as json]
            [clojure.string :as str]
            [clojure.test :refer [deftest is testing]]
            [impl-dag.errors :as errors]
            [impl-dag.judgment :as judgment]
            [impl-dag.ledger :as ledger]
            [impl-dag.settings :as settings]
            [observability.fakes :as fakes]
            [observability.io :as io]))

(def fixture
  (json/read-str (slurp "test/fixtures/python-contracts/bet_ledger.json")))

(def ^:private fixed-now (java.time.Instant/parse "2026-11-15T02:17:24.271661Z"))

(defn- err-message [f]
  (try (f) nil (catch clojure.lang.ExceptionInfo e (ex-message e))))

;; ---------------------------------------------------------------------------
;; Helpers
;; ---------------------------------------------------------------------------

(defn- bet-entry
  "Build a ledger entry matching Python's _bet_entry()."
  [& {:keys [domain size minutes cost profile feature-id bets]
      :or {domain "api" size "s" profile "cost"
           feature-id "f" bets []}}]
  {"feature_id" feature-id
   "profile" profile
   "classification" {"domain" domain "size" size}
   "actual" {"duration_seconds" (when minutes (* minutes 60)) "cost_usd" cost}
   "model_bets" (vec bets)})

(defn- bet
  "Build a model bet matching Python's _bet()."
  [& {:keys [model outcome weight duration cost]
      :or {model "m" outcome "good" weight 2 duration 60}}]
  (cond->
   {"model" model "outcome" outcome "weight" weight
    "duration_seconds" duration}
    (some? cost) (assoc "cost_usd" cost)))

;; ---------------------------------------------------------------------------
;; parse-entries
;; ---------------------------------------------------------------------------

(deftest parse-entries-empty
  (is (= [] (ledger/parse-entries "" "/dev/null"))))

(deftest parse-entries-blank-lines
  (is (= [] (ledger/parse-entries "\n\n  \n" "/dev/null"))))

(deftest parse-entries-valid-jsonl
  (let [text "{\"a\":1}\n{\"b\":2}"]
    (is (= [{"a" 1} {"b" 2}] (ledger/parse-entries text "/dev/null")))))

(deftest parse-entries-invalid-json
  (let [msg (err-message #(ledger/parse-entries "{\"a\":1}\nnot-json" "/ledger.jsonl"))]
    (is (.startsWith msg "invalid ledger JSON at /ledger.jsonl:2: "))))

;; ---------------------------------------------------------------------------
;; read-entries — missing file returns []
;; ---------------------------------------------------------------------------

(deftest read-entries-missing-file
  (let [fs (:filesystem (fakes/fake-filesystem))]
    (is (= [] (ledger/read-entries fs "/nonexistent.jsonl")))))

(deftest read-entries-existing-file
  (let [fs (:filesystem (fakes/fake-filesystem))]
    (.write-atomic! fs "/ledger.jsonl" "{\"a\":1}\n{\"b\":2}")
    (is (= [{"a" 1} {"b" 2}] (ledger/read-entries fs "/ledger.jsonl")))))

;; ---------------------------------------------------------------------------
;; append-if-absent
;; ---------------------------------------------------------------------------

(deftest append-if-absent-first-entry
  (let [fs (:filesystem (fakes/fake-filesystem))
        entry (bet-entry :feature-id "f1")]
    (is (= "/ledger.jsonl" (ledger/append-if-absent fs "/ledger.jsonl" entry)))
    (is (= [entry] (ledger/read-entries fs "/ledger.jsonl")))))

(deftest append-if-absent-duplicate
  (let [fs (:filesystem (fakes/fake-filesystem))
        entry (bet-entry :feature-id "dup")]
    (ledger/append-if-absent fs "/ledger.jsonl" entry)
    (is (= "feature already recorded: dup"
           (err-message #(ledger/append-if-absent fs "/ledger.jsonl" entry))))))

(deftest append-if-absent-line-count
  (let [fs (:filesystem (fakes/fake-filesystem))
        entry (bet-entry :feature-id "f1")]
    (ledger/append-if-absent fs "/ledger.jsonl" entry)
    (let [content (io/read-file fs "/ledger.jsonl")]
      (is (some? content))
      (is (= 1 (count (str/split-lines content)))))))

;; ---------------------------------------------------------------------------
;; :strs! document-seam guards (Clojure 1.13)
;; ---------------------------------------------------------------------------

(deftest build-entry-rejects-feature-without-id
  (is (thrown-with-msg? java.lang.IllegalArgumentException #"Missing required key"
                        (ledger/build-entry
                         {"profile" "cost" "task" "t" "prediction" nil}
                         {"status" "done"} {"strategy" "single-node"}
                         (judgment/parse-routing
                          {"dispatch_mode" "parallel" "verification_model" "vm"
                           "decisions" {}}
                          [])
                         {"domain" "api" "size" "s" "risk" "low" "complexity" "low"}
                         [] (java.time.Instant/now) "test" nil))))

;; ---------------------------------------------------------------------------
;; require-verified-done
;; ---------------------------------------------------------------------------

(deftest require-verified-done-accepted
  (is (nil? (ledger/require-verified-done {"status" "done"}
                                          {"verification" {"state" "passed"}}))))

(deftest require-verified-done-unverified
  (is (= "only independently verified done features can enter the ledger"
         (err-message #(ledger/require-verified-done
                        {"status" "done"}
                        {"verification" {"state" "failed"}})))))

(deftest require-verified-done-not-done
  (is (= "only independently verified done features can enter the ledger"
         (err-message #(ledger/require-verified-done
                        {"status" "running"}
                        {"verification" {"state" "passed"}})))))

;; ---------------------------------------------------------------------------
;; validate-classification
;; ---------------------------------------------------------------------------

(deftest validate-classification-valid
  (let [valid {"domain" "api" "size" "s" "risk" "low" "complexity" "low"
               "feature_weight" 3
               "model_bets" {"m" {"outcome" "good" "weight" 2 "rationale" "r"}}}]
    (is (= valid (ledger/validate-classification valid true)))))

(deftest validate-classification-missing-domain
  (is (= "classification missing domain"
         (err-message #(ledger/validate-classification
                        {"size" "s" "risk" "low" "complexity" "low"} true)))))

(deftest validate-classification-bad-size
  (is (= "classification domain or size is outside the ledger vocabulary"
         (err-message #(ledger/validate-classification
                        {"domain" "api" "size" "huge" "risk" "low" "complexity" "low"} true)))))

(deftest validate-classification-bad-weight
  (let [valid {"domain" "api" "size" "s" "risk" "low" "complexity" "low"
               "feature_weight" 9
               "model_bets" {"m" {"outcome" "good" "weight" 2 "rationale" "r"}}}]
    (is (= "feature_weight must be an integer from 1 to 5"
           (err-message #(ledger/validate-classification valid true))))))

(deftest validate-classification-bad-bet-outcome
  (let [valid {"domain" "api" "size" "s" "risk" "low" "complexity" "low"
               "feature_weight" 3
               "model_bets" {"m" {"outcome" "meh" "weight" 2 "rationale" "r"}}}]
    (is (= "model bet for m must be good or wrong"
           (err-message #(ledger/validate-classification valid true))))))

(deftest validate-classification-no-rationale
  (let [valid {"domain" "api" "size" "s" "risk" "low" "complexity" "low"
               "feature_weight" 3
               "model_bets" {"m" {"outcome" "good" "weight" 2 "rationale" ""}}}]
    (is (= "model bet for m needs evidence rationale"
           (err-message #(ledger/validate-classification valid true))))))

;; ---------------------------------------------------------------------------
;; confidence
;; ---------------------------------------------------------------------------

(deftest confidence-thresholds
  (testing "matches Python oracle confidence_thresholds"
    (doseq [[count-str expected] (get fixture "confidence_thresholds")]
      (is (= expected (ledger/confidence (Long/parseLong count-str)))
          (str "confidence for " count-str)))))

;; ---------------------------------------------------------------------------
;; predict-from-entries — match tiers
;; ---------------------------------------------------------------------------

(deftest predict-exact-match
  (let [entries [(bet-entry :domain "api" :size "s" :minutes 10 :cost 1.0)
                 (bet-entry :domain "api" :size "m" :minutes 99 :cost 9.0)
                 (bet-entry :domain "ui" :size "s" :minutes 99 :cost 9.0)]
        classification {"domain" "api" "size" "s"}
        result (ledger/predict-from-entries entries classification "cost" fixed-now)
        expected (get fixture "prediction_exact")]
    (is (= (get expected "profile") (get result "profile")))
    (is (= (get expected "match") (get result "match")))
    (is (= (get expected "sample_size") (get result "sample_size")))
    (is (= (get expected "confidence") (get result "confidence")))
    (is (= (get expected "predicted_minutes") (get result "predicted_minutes")))
    (is (= (get expected "predicted_cost_usd") (get result "predicted_cost_usd")))
    (is (= (get expected "cost_status") (get result "cost_status")))))

(deftest predict-domain-match
  (let [entries [(bet-entry :domain "api" :size "m" :minutes 10 :cost 1.0)
                 (bet-entry :domain "api" :size "l" :minutes 20 :cost 3.0)
                 (bet-entry :domain "ui" :size "s" :minutes 99 :cost 9.0)]
        classification {"domain" "api" "size" "s"}
        result (ledger/predict-from-entries entries classification "cost" fixed-now)
        expected (get fixture "prediction_domain")]
    (is (= (get expected "profile") (get result "profile")))
    (is (= (get expected "match") (get result "match")))
    (is (= (get expected "sample_size") (get result "sample_size")))
    (is (= (get expected "confidence") (get result "confidence")))
    (is (= (get expected "predicted_minutes") (get result "predicted_minutes")))
    (is (= (get expected "predicted_cost_usd") (get result "predicted_cost_usd")))
    (is (= (get expected "cost_status") (get result "cost_status")))))

(deftest predict-global-match
  (let [entries [(bet-entry :domain "ui" :size "s" :minutes 10 :cost 1.0)
                 (bet-entry :domain "db" :size "m" :minutes 30 :cost 3.0)]
        classification {"domain" "api" "size" "s"}
        result (ledger/predict-from-entries entries classification "cost" fixed-now)
        expected (get fixture "prediction_global")]
    (is (= (get expected "profile") (get result "profile")))
    (is (= (get expected "match") (get result "match")))
    (is (= (get expected "sample_size") (get result "sample_size")))
    (is (= (get expected "confidence") (get result "confidence")))
    (is (= (get expected "predicted_minutes") (get result "predicted_minutes")))
    (is (= (get expected "predicted_cost_usd") (get result "predicted_cost_usd")))
    (is (= (get expected "cost_status") (get result "cost_status")))))

;; ---------------------------------------------------------------------------
;; predict-from-entries — edge cases
;; ---------------------------------------------------------------------------

(deftest predict-empty-ledger
  (let [result (ledger/predict-from-entries [] {"domain" "api" "size" "s"} "cost" fixed-now)]
    (is (= "global" (get result "match")))
    (is (zero? (get result "sample_size")))
    (is (= "low" (get result "confidence")))
    (is (nil? (get result "predicted_minutes")))
    (is (nil? (get result "predicted_cost_usd")))
    (is (= "unavailable" (get result "cost_status")))))

(deftest predict-profile-filtering
  (let [entries [(bet-entry :profile "fast" :minutes 5 :cost 0.1)
                 (bet-entry :profile "cost" :minutes 10 :cost 0.5)]
        classification {"domain" "api" "size" "s"}]
    (testing "fast profile only sees fast entries"
      (let [result (ledger/predict-from-entries entries classification "fast" fixed-now)]
        (is (= 1 (get result "sample_size")))
        (is (= 5.0 (get result "predicted_minutes")))))
    (testing "cost profile only sees cost entries"
      (let [result (ledger/predict-from-entries entries classification "cost" fixed-now)]
        (is (= 1 (get result "sample_size")))
        (is (= 10.0 (get result "predicted_minutes")))))))

(deftest predict-nil-actuals
  (let [entry (bet-entry :minutes nil :cost nil)
        result (ledger/predict-from-entries [entry] {"domain" "api" "size" "s"} "cost" fixed-now)]
    (is (= 1 (get result "sample_size")))
    (is (nil? (get result "predicted_minutes")))
    (is (nil? (get result "predicted_cost_usd")))
    (is (= "unavailable" (get result "cost_status")))))

(deftest predict-generated-at-isoformat
  (let [result (ledger/predict-from-entries [] {"domain" "api" "size" "s"} "cost" fixed-now)]
    (is (re-matches #"\d{4}-\d{2}-\d{2}T\d{2}:\d{2}:\d{2}\.\d{6}\+00:00"
                    (get result "generated_at")))))

;; ---------------------------------------------------------------------------
;; summarize
;; ---------------------------------------------------------------------------

(deftest summarize-empty
  (is (= {"feature_count" 0 "models" {}} (ledger/summarize []))))

(deftest summarize-single-entry
  (let [entries [(bet-entry :bets [(bet :model "m1" :outcome "good" :weight 3 :duration 60 :cost 0.05)
                                   (bet :model "m2" :outcome "wrong" :weight 1 :duration 120 :cost 0.10)])]
        result (ledger/summarize entries)]
    (is (= 1 (get result "feature_count")))
    (let [m1 (get-in result ["models" "m1"])
          m2 (get-in result ["models" "m2"])]
      (is (= 1 (get m1 "bets")))
      (is (= 1 (get m1 "good")))
      (is (= 0 (get m1 "wrong")))
      (is (= 3 (get m1 "weight")))
      (is (= 3 (get m1 "good_weight")))
      (is (= 1.0 (get m1 "good_rate")))
      (is (= 60 (get m1 "median_duration_seconds")))
      (is (= 0.05 (get m1 "median_cost_usd")))
      (is (= 1 (get m1 "cost_sample_count")))
      (is (= 1 (get m2 "bets")))
      (is (= 0 (get m2 "good")))
      (is (= 1 (get m2 "wrong")))
      (is (= 1 (get m2 "weight")))
      (is (= 0 (get m2 "good_weight")))
      (is (= 0.0 (get m2 "good_rate"))))))

(deftest summarize-good-rate-rounds-to-4
  (let [entries [(bet-entry :bets [(bet :model "m" :outcome "good" :weight 1 :duration 60)
                                   (bet :model "m" :outcome "wrong" :weight 2 :duration 60)])]
        result (ledger/summarize entries)]
    (is (= 0.3333 (get-in result ["models" "m" "good_rate"])))))

(deftest summarize-median-even-count
  (let [entries [(bet-entry :bets [(bet :model "m" :outcome "good" :weight 1 :duration 60 :cost 0.01)
                                   (bet :model "m" :outcome "good" :weight 1 :duration 120 :cost 0.03)])]
        result (ledger/summarize entries)]
    (is (= 90.0 (get-in result ["models" "m" "median_duration_seconds"])))
    (is (= 0.02 (get-in result ["models" "m" "median_cost_usd"])))))

(deftest summarize-median-odd-count
  (let [entries [(bet-entry :bets [(bet :model "m" :outcome "good" :weight 1 :duration 60 :cost 0.01)
                                   (bet :model "m" :outcome "good" :weight 1 :duration 120 :cost 0.03)
                                   (bet :model "m" :outcome "good" :weight 1 :duration 90 :cost 0.02)])]
        result (ledger/summarize entries)]
    (is (= 90 (get-in result ["models" "m" "median_duration_seconds"])))
    (is (= 0.02 (get-in result ["models" "m" "median_cost_usd"])))))

(deftest summarize-nil-costs
  (let [entries [(bet-entry :bets [(bet :model "m" :outcome "good" :weight 1 :duration 60 :cost nil)])]
        result (ledger/summarize entries)]
    (is (nil? (get-in result ["models" "m" "median_cost_usd"])))
    (is (zero? (get-in result ["models" "m" "cost_sample_count"])))))

(deftest summarize-nil-durations
  (let [entries [(bet-entry :bets [(bet :model "m" :outcome "good" :weight 1 :duration nil :cost 0.01)])]
        result (ledger/summarize entries)]
    (is (nil? (get-in result ["models" "m" "median_duration_seconds"])))))

;; ---------------------------------------------------------------------------
;; elapsed-seconds
;; ---------------------------------------------------------------------------

(deftest elapsed-seconds-from-timestamps
  (let [feature {"started_at" "2026-01-01T00:00:00Z"
                 "completed_at" "2026-01-01T00:01:30Z"}
        metrics []]
    ;; Python datetime.total_seconds() is a float.
    (is (= 90.0 (ledger/elapsed-seconds feature metrics)))))

(deftest elapsed-seconds-falls-back-to-metrics
  (let [feature {"started_at" "bad-date"}
        metrics [{"duration_seconds" 60} {"duration_seconds" 30}]]
    (is (= 90 (ledger/elapsed-seconds feature metrics)))))

(deftest elapsed-seconds-empty-metrics-is-zero
  ;; Python: sum([]) == 0 when every (vacuously) duration is non-nil.
  (let [feature {"started_at" "bad-date"}
        metrics []]
    (is (= 0 (ledger/elapsed-seconds feature metrics)))))

(deftest elapsed-seconds-partial-metrics
  (let [feature {"started_at" "bad-date"}
        metrics [{"duration_seconds" 60} {"duration_seconds" nil}]]
    (is (nil? (ledger/elapsed-seconds feature metrics)))))

;; ---------------------------------------------------------------------------
;; ledger-path
;; ---------------------------------------------------------------------------

(deftest ledger-path-default
  (is (= (str settings/base-dir "/bet-ledger.jsonl") (ledger/ledger-path {}))))

(deftest ledger-path-from-env
  (is (= "/custom/ledger.jsonl" (ledger/ledger-path {"IMPL_DAG_LEDGER" "/custom/ledger.jsonl"}))))

(deftest ledger-path-blank-env
  (is (= (str settings/base-dir "/bet-ledger.jsonl") (ledger/ledger-path {"IMPL_DAG_LEDGER" "  "}))))

;; ---------------------------------------------------------------------------
;; LedgerError is a FeatureRunError
;; ---------------------------------------------------------------------------

(deftest ledger-error-is-feature-run-error
  (is (errors/feature-run-error? (ledger/ledger-error "test"))))
(deftest build-entry-counts-attributed-active-planner-once
  (testing "active planner 0.25 plus estimated orchestration 0.50 yields prior 0.50 and combined 0.75"
    (let [metric {"stage" "planner" "attempt" 1 "model" "m"
                  "input_tokens" 100 "output_tokens" 50
                  "duration_seconds" 60 "cost_usd" 0.25}
          prior {"items" [{"iterations" [{"id" "planner-1" "stage" "planner" "attempt" 1
                                          "model" "m" "input_tokens" 100 "output_tokens" 50
                                          "usage_status" "actual" "cost_usd" 0.25}
                                         {"id" "orchestration" "usage_status" "estimated"
                                          "cost_usd" 0.5}]}]}
          classification {"domain" "api" "size" "s" "risk" "low" "complexity" "low"
                          "model_bets" {"m" {"outcome" "good" "weight" 2 "rationale" "test"}}}
          entry (ledger/build-entry
                 {"id" "f" "profile" "cost" "task" "t" "prediction" nil}
                 {"verification" {"state" "passed"}} {"strategy" "single-node"}
                 (judgment/parse-routing {"dispatch_mode" "serial" "verification_model" "v"
                                          "decisions" {}}
                                         [])
                 classification [metric] fixed-now "test" prior)]
      (is (= 0.25 (get-in entry ["actual" "cost_usd"])))
      (is (= 0.5 (get-in entry ["prior" "cost_usd"])))
      (is (= 0.5 (get-in entry ["prior" "estimated_cost_usd"])))
      (is (= 0.75 (get-in entry ["combined" "cost_usd"]))))))

(deftest summarize-and-predict-keep-python-key-order
  (testing "JSON key order matches Python dict insertion order (first-seen models, fixed stat keys)"
    (let [models (map #(str "model-" %) [9 3 7 1 8 2 6 4 5 0])
          entries [(assoc-in (bet-entry :minutes 2 :cost 0.5
                                        :bets (map #(bet :model %) models))
                             ["actual" "cost_precision"] "exact")]
          summary (ledger/summarize entries)
          prediction (ledger/predict-from-entries entries {"domain" "api" "size" "s"} "cost" fixed-now)]
      (is (= models (keys (get summary "models"))))
      (is (= ["bets" "good" "wrong" "weight" "good_weight" "good_rate"
              "median_duration_seconds" "median_cost_usd" "cost_sample_count"]
             (keys (get-in summary ["models" "model-9"]))))
      (is (= ["generated_at" "profile" "classification" "match" "sample_size" "confidence"
              "predicted_minutes" "predicted_cost_usd" "cost_status" "model_stats"]
             (keys prediction)))
      (is (str/starts-with? (json/write-str prediction) "{\"generated_at\":")))))
