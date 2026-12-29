(ns impl-dag.verified-cost-learning-test
  "Standalone attempt-ledger cost reconciliation and unknown cost evidence."
  (:require [clojure.test :refer [deftest is testing]]
            [clojure.data.json :as json]
            [clojure.java.io :as io]
            [impl-dag.adaptive-fixtures :as fx]
            [impl-dag.cost :as cost]
            [impl-dag.revisions :as revisions]
            [impl-dag.run-store :as store]
            [impl-dag.runner :as runner]
            [impl-dag.verified-cost :as verified-cost]))

(declare fixture-ledger)

(defn- run-settlement-case [receipt-kind verifier-passes?]
  (fx/with-temp-dir
    (fn [dir]
      (let [s (store/run-store (fx/make-system) dir)
            bundle (fx/reviewed (fx/dag-of (fx/node "only" [])) (fx/routing-for "only"))
            _ (revisions/activate! (:system s) s bundle nil)
            calls (atom 0)
            ledger-reads (atom 0)
            _ (when (= receipt-kind :duplicate)
                (store/update! (:system s) s
                               #(assoc % "action_decisions"
                                       [{"decision_id" "prior" "action" "retry"
                                         "executed_revision_id" "prior-revision"
                                         "verification" "passed"
                                         "verified_cost_status" "measured"
                                         "observed_cost_usd" 0.25
                                         "verified_request_ids" ["req_fixture"]}])))
            receipt-for (fn [node]
                          (let [attempt-id (get node "attempt_id")
                                node-id (if (= receipt-kind :malformed) "other-node" "only")]
                            {:schema "swe-execution-receipt/v1"
                             :receipt-id "receipt-fixture"
                             :mode :subagent
                             :status :done
                             :identity {:task-id "only" :node-id node-id :attempt-id attempt-id
                                        :revision-id (get node "revision_id")
                                        :context-digest "context" :artifact-id "artifact"}
                             :api-request-refs (if (= receipt-kind :invalid-refs)
                                                 42
                                                 [{:request-id "req_fixture" :attempt-id attempt-id
                                                   :attempt 1 :source :router-response-header}])}))
            executor (fn [node _ attempt-dir]
                       (if (= 1 (swap! calls inc))
                         (throw (runner/retryable-error "temporary"))
                         (do
                           (fx/write-file! (str attempt-dir "/result.md") "result")
                           (cond-> {"artifacts" {"result" "result.md"} "metrics" {}}
                             (not= receipt-kind :absent)
                             (assoc :receipt (receipt-for node))))))
                             verifier (fn [& _]
                       {"implemented" verifier-passes?
                        "evidence" (if verifier-passes? "independent pass" "independent rejection")
                        "issues" (if verifier-passes? [] ["rejected"])})
            result (runner/run! (:system s) s
                                {:executor executor :verifier verifier
                                 :isolated? true :max-attempts 2 :max-total-attempts 3
                                 :manager-route {"provider" "manager-provider" "model" "manager-model"}
                                 :manager-recommender
                                 (fn [context]
                                   (when-not (= receipt-kind :no-action)
                                     {:kind "retry" :revision-id (get-in context [:revision "id"])
                                      :node-id "only"}))
                                 :action-policy {:minimum-success-probability 0.65
                                                 :prior-successes 3 :prior-failures 1
                                                 :actions {:retry {:estimated-cost-usd 1.0}}}
                                 :verified-cost-ledger-reader (fn [_request-ids]
                                                                (swap! ledger-reads inc)
                                                                [(fixture-ledger)])
                                 :on-progress (fn [& _])})
            decision (first (filter #(get % "manager_action")
                                    (get-in result ["manifest" "action_decisions"]))) ]
        {:result result :decision decision :ledger-reads @ledger-reads}))))

(deftest verified-cost-settlement-uses-real-runner-and-store
  (testing "matching A2 receipt refs and trusted A3 attempt rows are learned once"
    (let [{:keys [result decision ledger-reads]} (run-settlement-case :valid true)]
      (is (= "done" (get result "status")) (pr-str result))
      (is (= "passed" (get decision "verification")) (pr-str (select-keys (get result "manifest") ["verification" "accepted" "action_decisions"])))
      (is (= "measured" (get decision "verified_cost_status")))
      (is (= 0.000077 (get decision "observed_cost_usd")))
      (is (= "receipt-fixture" (get decision "receipt_id")))
      (is (= ["req_fixture"] (get decision "verified_request_ids")))
      (is (= 1 ledger-reads))))
  (testing "mismatched receipt identity fails closed"
    (let [{:keys [decision ledger-reads]} (run-settlement-case :malformed true)]
      (is (= "mismatch" (get decision "verified_cost_status")))
      (is (nil? (get decision "observed_cost_usd")))
      (is (zero? ledger-reads))))
  (testing "invalid refs do not read the ledger"
    (let [{:keys [decision ledger-reads]} (run-settlement-case :invalid-refs true)]
      (is (= "mismatch" (get decision "verified_cost_status")))
      (is (nil? (get decision "observed_cost_usd")))
      (is (zero? ledger-reads))))
      (testing "a rejected independent verifier cannot promote cost"
    (let [{:keys [decision ledger-reads]} (run-settlement-case :valid false)]
      (is (= "failed" (get decision "verification")))
      (is (= "unverified" (get decision "verified_cost_status")))
      (is (nil? (get decision "observed_cost_usd")))
      (is (zero? ledger-reads))))
      (testing "an absent receipt remains unavailable, not zero"
    (let [{:keys [decision ledger-reads]} (run-settlement-case :absent true)]
      (is (= "unavailable" (get decision "verified_cost_status")))
      (is (nil? (get decision "observed_cost_usd")))
      (is (zero? ledger-reads))))
    (testing "prior measured request IDs cannot be attributed again"
    (let [{:keys [decision ledger-reads]} (run-settlement-case :duplicate true)]
      (is (= "mismatch" (get decision "verified_cost_status")))
      (is (nil? (get decision "observed_cost_usd")))
      (is (zero? ledger-reads))))
    (testing "no eligible decision does not read the ledger"
    (let [{:keys [decision ledger-reads]} (run-settlement-case :no-action true)]
      (is (nil? decision))
      (is (zero? ledger-reads)))))

(defn- fixture-ledger []
  (let [path (io/file (System/getProperty "user.dir") "test" "impl_dag"
                      "fixtures" "small-router-attempt-ledger.json")]
    (json/read-str (slurp path))))

(deftest production-ledger-reader-loads-only-a3-monthly-jsonl-files
  (fx/with-temp-dir
    (fn [dir]
      (spit (str dir "/requests-2026-12.jsonl") (str (json/write-str (fixture-ledger)) "\n"))
      (spit (str dir "/untrusted.jsonl") (json/write-str {"request_id" "ignored"}))
      (is (= ["req_fixture"] (mapv #(get % "request_id")
                                    (verified-cost/read-ledger-records dir)))))))

(deftest production-ledger-reader-rejects-nested-symlink-and-malformed-evidence
  (fx/with-temp-dir
    (fn [dir]
      (let [nested (io/file dir "nested")
            target (io/file nested "requests-2026-12.jsonl")
            valid-line (str (json/write-str (fixture-ledger)) "\n")]
        (.mkdir nested)
        (spit target valid-line)
        (is (= [] (verified-cost/read-ledger-records dir)) "nested month")
        (spit (io/file dir "requests-2026-13.jsonl") valid-line)
        (is (= [] (verified-cost/read-ledger-records dir)) "invalid month")
        (java.nio.file.Files/createSymbolicLink
         (.toPath (io/file dir "requests-2026-10.jsonl")) (.toPath (.getAbsoluteFile target))
         (make-array java.nio.file.attribute.FileAttribute 0))
        (is (= [] (verified-cost/read-ledger-records dir)) "linked month")
        (spit (io/file dir "requests-2026-11.jsonl") valid-line)
        (is (= [(fixture-ledger)] (verified-cost/read-ledger-records dir)))
        (spit (io/file dir "requests-2026-11.jsonl") "{\"request_id\":\n" :append true)
        (is (= [] (verified-cost/read-ledger-records dir)) "truncated after a valid row")))))

(deftest actual-small-router-ledger-reconciles-provider-attempts-once
  (let [ledger (fixture-ledger)
        ;; Trusted request IDs are independent of the records being reconciled.
        expected ["req_fixture"]
        result (verified-cost/reconcile expected [ledger])]
    (is (= :measured (:status result)))
    (is (< (Math/abs (- 0.000077 (double (:cost-usd result)))) 1.0e-12))
    (is (= 2 (:attempt-count result)))
    (is (= 1 (:failed-count result)))
    (is (= 1 (:served-count result)))
    (is (empty? (:errors result)))))

(deftest settle-receipt-fails-closed-for-non-sequential-request-refs
  (is (= :mismatch
         (:status (verified-cost/settle-receipt
                   {:api-request-refs 42} {} "passed" [])))))

(deftest reconciliation-fails-closed-on-identity-and-total-defects
  (let [ledger (fixture-ledger)
        expected ["req_fixture"]]
    (testing "a duplicate settlement is rejected rather than counted twice"
      (is (= :mismatch (:status (verified-cost/reconcile expected [ledger ledger])))))
    (testing "a missing expected request is rejected"
      (is (= :mismatch
              (:status (verified-cost/reconcile
                        (conj expected "req_missing") [ledger])))))
    (testing "a mismatched attempt ID is rejected"
      (let [bad (update-in ledger ["attempt_log" 0 "attempt_id"]
                            (constantly "other-request.1"))]
        (is (= :mismatch
               (:status (verified-cost/reconcile expected [bad]))))))
    (testing "the request aggregate must agree with attempt spend"
      (let [bad (assoc ledger "cost_usd" 0.5)]
        (is (= :mismatch
               (:status (verified-cost/reconcile expected [bad]))))))
    (testing "duplicate request IDs are rejected"
      (is (= :mismatch
             (:status (verified-cost/reconcile expected [ledger ledger])))))))

(deftest reconciliation-validates-complete-contiguous-ledger-rows
  (let [ledger (fixture-ledger)
        expected ["req_fixture"]]
    (testing "attempt count must match the attempt log"
      (is (= :mismatch
             (:status (verified-cost/reconcile expected
                                               [(assoc ledger "attempts" 3)])))))
    (testing "sequence must start at one and be contiguous"
      (is (= :mismatch
             (:status (verified-cost/reconcile
                       expected [(assoc-in ledger ["attempt_log" 1 "seq"] 9)])))))
    (testing "negative attempt cost is malformed"
      (is (= :mismatch
             (:status (verified-cost/reconcile
                       expected [(assoc-in ledger ["attempt_log" 0 "cost_usd"] -1.0)])))))
    (testing "negative request total is malformed"
      (is (= :mismatch
             (:status (verified-cost/reconcile expected [(assoc ledger "cost_usd" -1.0)])))))
    (testing "negative aggregate cannot agree with negative attempt subtotal"
      (let [negative (-> ledger
                         (assoc "cost_usd" -2.0)
                         (assoc-in ["attempt_log" 0 "cost_usd"] -1.0)
                         (assoc-in ["attempt_log" 1 "cost_usd"] -1.0))]
        (is (= :mismatch
               (:status (verified-cost/reconcile expected [negative]))))))))

(deftest request-level-reconciliation-rejects-incomplete-or-invalid-ledgers
  (let [ledger (fixture-ledger)
        expected ["req_fixture"]]
    (testing "trusted input is request IDs, not one ID per attempt"
      (let [result (verified-cost/reconcile expected [ledger])]
        (is (= :measured (:status result)))
        (is (= 2 (:attempt-count result)))
        (is (= 0 (:usage-unknown-attempts result)))))
    (testing "declared attempts must match the complete log"
      (is (= :mismatch
             (:status (verified-cost/reconcile expected [(assoc ledger "attempts" 3)])))))
    (testing "sequence and attempt ID must identify the same contiguous position"
      (let [bad (-> ledger
                    (assoc-in ["attempt_log" 0 "seq"] 9)
                    (assoc-in ["attempt_log" 0 "attempt_id"] "req_fixture.1"))]
        (is (= :mismatch (:status (verified-cost/reconcile expected [bad]))))))
    (testing "negative attempt and matching negative aggregate are rejected"
      (let [bad (-> ledger
                    (assoc "cost_usd" -2.0)
                    (assoc-in ["attempt_log" 0 "cost_usd"] -1.0)
                    (assoc-in ["attempt_log" 1 "cost_usd"] -1.0))]
        (is (= :mismatch (:status (verified-cost/reconcile expected [bad]))))))
    (testing "non-finite attempt and request costs are rejected"
      (doseq [bad [(assoc-in ledger ["attempt_log" 0 "cost_usd"] Double/POSITIVE_INFINITY)
                   (assoc ledger "cost_usd" Double/NaN)]]
        (is (= :mismatch (:status (verified-cost/reconcile expected [bad]))))))
    (testing "an empty attempt log cannot claim a completed request"
      (is (= :mismatch
             (:status (verified-cost/reconcile expected
                                               [(assoc ledger "attempts" 0 "attempt_log" [])])))))
    (testing "non-map attempt rows are rejected"
      (is (= :mismatch
             (:status (verified-cost/reconcile expected
                                               [(assoc ledger "attempt_log" [nil])])))))))

(deftest unknown-and-partial-attempt-spend-stays-explicit
  (let [ledger (fixture-ledger)
        expected ["req_fixture"]
        unknown (-> ledger
                    (assoc "cost_usd" nil "priced" false "cost_exact" false)
                    (assoc-in ["attempt_log" 0 "cost_usd"] nil)
                    (assoc-in ["attempt_log" 0 "priced"] false)
                    (assoc-in ["attempt_log" 0 "cost_exact"] false)
                    (assoc-in ["attempt_log" 0 "usage_source"] "missing")
                    (assoc-in ["attempt_log" 1 "cost_usd"] nil)
                    (assoc-in ["attempt_log" 1 "priced"] false)
                    (assoc-in ["attempt_log" 1 "cost_exact"] false))
        partial (-> unknown
                    (assoc "cost_usd" 7.0e-6 "priced" true "cost_exact" true)
                    (assoc-in ["attempt_log" 1 "cost_usd"] 7.0e-6)
                    (assoc-in ["attempt_log" 1 "priced"] true)
                    (assoc-in ["attempt_log" 1 "cost_exact"] true))]
    (testing "no known attempt costs remains unavailable, not zero"
      (let [result (verified-cost/reconcile expected [unknown])]
        (is (= :unavailable (:status result)))
        (is (nil? (:cost-usd result)))))
    (testing "a known subtotal with an unknown attempt remains partial"
      (let [result (verified-cost/reconcile expected [partial])]
        (is (= :partial (:status result)))
        (is (= 7.0e-6 (double (:cost-usd result))))
        (is (= 1 (:failed-count result)))
        (is (= 1 (:served-count result)))
        (is (= 1 (:usage-unknown-attempts result)))))))

(deftest unknown-stage-cost-remains-unknown-in-rollup
  (testing "all unknown inputs do not become a zero-cost observation"
    (is (= {"cost_usd" nil "cost_status" "unavailable"}
           (cost/actual-cost-summary [{"cost_usd" nil}]))))
  (testing "known partial spend stays separate from the missing stage"
    (is (= {"cost_usd" 0.25 "cost_status" "partial"}
           (cost/actual-cost-summary [{"cost_usd" 0.25}
                                      {"cost_usd" nil}])))))
