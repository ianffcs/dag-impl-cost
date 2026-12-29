(ns impl-dag.iteration-cost-test
  (:require [clojure.data.json :as json]
            [clojure.test :refer [deftest is]]
            [impl-dag.iteration-cost :as iteration]
            [observability.fakes :as fakes]
            [observability.io :as io]))

(defn test-system []
  (let [fs (fakes/fake-filesystem)
        clock (fakes/fake-clock (java.time.Instant/parse "2026-11-18T00:00:00Z"))]
    (io/write-atomic! (:filesystem fs) "/pricing.json"
                      (json/write-str {"controller-x" {"input_per_million" 1
                                                       "output_per_million" 2}
                                       "kimi-k3-deepinfra" {"input_per_million" 1
                                                            "output_per_million" 2}}))
    {:fs (:filesystem fs) :clock (:clock clock)
     :env {"IMPL_DAG_PRICING" "/pricing.json"} :fake fs}))

(deftest prior-summary-preserves-status-and-legacy-items
  (is (= {"cost_usd" 3.0 "cost_status" "mixed"
          "actual_cost_usd" 1.0 "estimated_cost_usd" 2.0}
         (iteration/prior-cost-summary
          {"items" [{"iterations" [{"usage_status" "actual" "cost_usd" 1.0}
                                    {"usage_status" "estimated" "cost_usd" 2.0}]}]})))
  (is (= "actual" (get (iteration/prior-cost-summary
                         {"items" [{"cost_status" "actual" "cost_usd" 0.5}]})
                        "cost_status")))
  (is (= {"cost_usd" 1.25 "cost_status" "actual"
          "actual_cost_usd" 1.25 "estimated_cost_usd" nil}
         (iteration/prior-cost-summary
          {"items" [{"cost_status" "measured" "cost_usd" 1.25}]})))
  (is (= {"cost_usd" 1.25 "cost_status" "partial"
          "actual_cost_usd" nil "estimated_cost_usd" nil}
         (iteration/prior-cost-summary {"items" [{"cost_usd" 1.25}]})))
  (is (= {"cost_usd" 3.0 "cost_status" "mixed"
          "actual_cost_usd" 1.0 "estimated_cost_usd" 2.0}
         (iteration/prior-cost-summary
          {"items" [{"cost_status" "mixed" "cost_usd" 3.0
                     "actual_cost_usd" 1.0 "estimated_cost_usd" 2.0}]}))))

(deftest record-prices-explicit-model-and-rejects-duplicate
  (let [system (test-system)
        args {:out-dir "/runs/x" :iteration "try-1" :model "controller-x"
              :input-tokens 1000000 :output-tokens 500000 :usage-status "actual"}
        item (iteration/record-iteration! system args)]
    (is (= "actual" (get item "cost_status")))
    (is (= 2.0 (get item "cost_usd")))
    (is (= 2.0 (get (iteration/prior-cost-summary {"items" [item]}) "actual_cost_usd")))
    (is (thrown-with-msg? clojure.lang.ExceptionInfo #"duplicate"
                          (iteration/record-iteration! system args)))))

(deftest concurrent-iterations-are-not-lost
  (let [system (test-system)
        futures (doall (for [n (range 12)]
                         (future (iteration/record-iteration!
                                  system {:out-dir "/runs/concurrent"
                                          :iteration (str "i" n) :model "missing-model"
                                          :input-tokens 1 :output-tokens 1
                                          :usage-status "estimated"}))))]
    (doseq [f futures] @f)
    (let [text (get-in @(:state (:fake system)) [:files "/runs/concurrent/prior-costs.json"])
          item (first (get (json/read-str text) "items"))]
      (is (= 12 (count (get item "iterations"))))
      (is (= "partial" (get item "cost_status")))
      (is (nil? (get item "cost_usd"))))))

(deftest commands-persist-string-keyed-rollups-and-print-totals
  (let [system (test-system)
        out-dir "/runs/commands"
        actual-args ["--out-dir" out-dir "--iteration" "a" "--model" "controller-x"
                     "--input-tokens" "1000000" "--output-tokens" "0" "--usage-status" "actual"]
        estimated-args ["--out-dir" out-dir "--iteration" "b" "--model" "controller-x"
                        "--input-tokens" "0" "--output-tokens" "500000"]
        actual-json (json/read-str (with-out-str (iteration/command system actual-args)))
        estimated-json (json/read-str (with-out-str (iteration/command system estimated-args)))
        path (str out-dir "/prior-costs.json")
        item (first (get (json/read-str (get-in @(:state (:fake system)) [:files path])) "items"))]
    (is (= 1.0 (get actual-json "total_cost_usd")))
    (is (= "actual" (get actual-json "total_cost_status")))
    (is (= 1.0 (get estimated-json "actual_cost_usd")))
    (is (= 1.0 (get estimated-json "estimated_cost_usd")))
    (is (= 2.0 (get estimated-json "total_cost_usd")))
    (is (= "mixed" (get estimated-json "total_cost_status")))
    (is (= 2 (get item "iteration_count")))
    (is (= 2.0 (get item "cost_usd")))
    (is (= 1.0 (get item "actual_cost_usd")))
    (is (= 1.0 (get item "estimated_cost_usd")))
    (is (not-any? keyword? (keys item)))
    (is (= ["a" "b"] (mapv #(get % "id") (get item "iterations"))))))

(def planner-metric
  {"stage" "planner" "attempt" 1 "model" "controller-x"
   "input_tokens" 100 "output_tokens" 50 "duration_seconds" 60 "cost_usd" 0.25})

(def planner-iteration
  {"id" "planner-1" "stage" "planner" "attempt" 1 "model" "controller-x"
   "input_tokens" 100 "output_tokens" 50 "usage_status" "actual" "cost_usd" 0.25})

(deftest prior-summary-excludes-only-exact-active-stage
  (let [doc {"items" [{"iterations" [planner-iteration
                                      {"id" "orchestration" "usage_status" "estimated" "cost_usd" 0.5}]}]}]
    (is (= 0.75 (get (iteration/prior-cost-summary doc) "cost_usd")))
    (is (= {"cost_usd" 0.5 "cost_status" "estimated"
            "actual_cost_usd" nil "estimated_cost_usd" 0.5}
           (iteration/prior-cost-summary doc [planner-metric])))))

(deftest prior-summary-retains-different-attempt-and-legacy-identical-usage
  (let [other-attempt (assoc planner-iteration "id" "planner-2" "attempt" 2)
        legacy (dissoc planner-iteration "stage" "attempt")
        doc {"items" [{"iterations" [planner-iteration other-attempt legacy]}]}
        summary (iteration/prior-cost-summary doc [planner-metric])]
    (is (= 0.5 (get summary "cost_usd")))
    (is (= 0.5 (get summary "actual_cost_usd")))))

(deftest prior-summary-supports-adaptive-attempt-id
  (let [iteration (assoc planner-iteration
                         "stage" "exec" "node_id" "n1" "attempt_id" "attempt-uuid"
                         "attempt" nil)
        metric (assoc planner-metric
                      "stage" "exec" "node_id" "n1" "attempt_id" "attempt-uuid"
                      "attempt" nil)
        doc {"items" [{"iterations" [iteration]}]}]
    (is (= 0.25 (get (iteration/prior-cost-summary doc) "cost_usd")))
    (is (nil? (get (iteration/prior-cost-summary doc [metric]) "cost_usd")))))

(deftest record-iteration-with-attribution
  (let [system (test-system)
        args {:out-dir "/runs/attributed" :iteration "try-1" :model "controller-x"
              :input-tokens 1000000 :output-tokens 0 :usage-status "actual"
              :stage "exec" :node-id "n1" :attempt 1 :attempt-id "a1"}
        item (iteration/record-iteration! system args)
        record (last (get item "iterations"))]
    (is (= "exec" (get record "stage")))
    (is (= "n1" (get record "node_id")))
    (is (= 1 (get record "attempt")))
    (is (= "a1" (get record "attempt_id")))
    (is (= 1.0 (get record "cost_usd")))))

(deftest record-iteration-rejects-invalid-attribution
  (let [system (test-system)
        base {:out-dir "/runs/bad" :iteration "try-1" :model "controller-x"
              :input-tokens 1 :output-tokens 1 :usage-status "estimated"}]
    (doseq [[k message] [[:stage #"stage must be a non-blank string"]
                         [:node-id #"node-id must be a non-blank string"]
                         [:attempt-id #"attempt-id must be a non-blank string"]]]
      (is (thrown-with-msg? clojure.lang.ExceptionInfo message
                            (iteration/record-iteration! system (assoc base k 42))))
      (is (thrown-with-msg? clojure.lang.ExceptionInfo message
                            (iteration/record-iteration! system (assoc base k "  ")))))
    (is (thrown-with-msg? clojure.lang.ExceptionInfo #"positive integer"
                          (iteration/record-iteration! system (assoc base :attempt "x"))))
    (is (thrown-with-msg? clojure.lang.ExceptionInfo #"positive integer"
                          (iteration/record-iteration! system (assoc base :attempt 0))))
    (is (thrown-with-msg? clojure.lang.ExceptionInfo #"stage requires attempt or attempt-id"
                          (iteration/record-iteration! system (assoc base :stage "planner"))))
    (is (thrown-with-msg? clojure.lang.ExceptionInfo #"exec stage requires node-id"
                          (iteration/record-iteration! system (assoc base :stage "exec" :attempt 1))))))

(deftest command-accepts-attribution-flags
  (let [system (test-system)
        out-dir "/runs/attributed-cmd"
        args ["--out-dir" out-dir "--iteration" "a" "--model" "controller-x"
              "--input-tokens" "1000000" "--output-tokens" "0" "--usage-status" "actual"
              "--stage" "exec" "--node-id" "n1" "--attempt" "1" "--attempt-id" "a1"]
        _ (with-out-str (iteration/command system args))
        path (str out-dir "/prior-costs.json")
        item (first (get (json/read-str (get-in @(:state (:fake system)) [:files path])) "items"))
        record (last (get item "iterations"))]
    (is (= "exec" (get record "stage")))
    (is (= "n1" (get record "node_id")))
    (is (= 1 (get record "attempt")))
    (is (= "a1" (get record "attempt_id")))))

(deftest cached-tokens-are-part-of-an-iteration-cost
  (let [{:keys [fs] :as system} (test-system)
        _ (io/write-atomic! fs "/pricing.json"
                            (json/write-str {"m" {"input_per_million" 1 "output_per_million" 2
                                                  "cached_input_per_million" 0.5}}))
        out-dir (str (java.nio.file.Files/createTempDirectory
                      "iter-cached" (make-array java.nio.file.attribute.FileAttribute 0)))
        record (fn [id & more]
                 (json/read-str
                  (with-out-str
                    (iteration/command system (into ["--out-dir" out-dir "--iteration" id "--model" "m"
                                                     "--usage-status" "actual"
                                                     "--input-tokens" "1000000" "--output-tokens" "0"] more)))))
        shown (fn [r] [(get r "iteration_cost_usd") (get r "iteration_cost_precision")])]
    (is (= [0.75 nil] (shown (record "known" "--cached-tokens" "500000"))))
    (is (= [1.0 "upper_bound"] (shown (record "unknown"))))
    (is (thrown-with-msg? clojure.lang.ExceptionInfo #"cannot exceed"
                          (record "bad" "--cached-tokens" "1000001")))))
