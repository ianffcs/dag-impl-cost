(ns impl-dag.draft-cost-test
  "Candidate 4: one pure cost objective for the loop.

  `draft-cost` answers \"what does this DRAFT DAG + Routing cost?\" before
  any dispatch.  Node figures come from each Node decision's cost_estimate,
  the figure status uses the cost-accounting words (measured/estimated/
  partial/unavailable), and unknown prices are never free, never zero,
  never invented."
  (:require [clojure.test :refer [deftest is testing]]
            [impl-dag.draft-cost :as draft-cost]
            [impl-dag.judgment :as judgment]))

(defn- node
  [id]
  {"id" id "deps" [] "writes" [] "brief" (str "implement " id)})

(defn- dag
  [& node-ids]
  {"nodes" (mapv node node-ids)})

(defn- decision
  ([] (decision {}))
  ([overrides]
   (merge {"needs_plan" false
           "exec_model" "code"
           "time_estimates" {"cost" 15 "fast" 5}
           "cost_estimate" {"usd" 0.25}}
          overrides)))

(defn- routing-doc
  ([decisions] (routing-doc decisions {}))
  ([decisions overrides]
   (merge {"dispatch_mode" "parallel"
           "verification_model" "verifier"
           "decisions" decisions}
          overrides)))

(deftest fully-priced-draft-is-measured
  (testing "bare numeric prices (the report-fixture shape) measure every node"
    (let [doc (routing-doc {"a" (decision {"cost_estimate" {"usd" 0.25}
                                           "time_estimates" {"cost" 15 "fast" 5}})
                            "b" (decision {"cost_estimate" {"usd" 0.125}
                                           "time_estimates" {"cost" 30 "fast" 15}})})
          figure (draft-cost/draft-cost (dag "a" "b") (judgment/routing doc))]
      (is (= :measured (:status figure)))
      (is (= 0.375 (:total-usd figure)))
      (is (= [{:node-id "a" :usd 0.25 :status :measured}
              {:node-id "b" :usd 0.125 :status :measured}]
             (:per-node figure)))
      (is (= 45 (:serial-minutes figure)))
      (is (nil? (:basis figure))))))

(deftest one-estimated-node-marks-the-figure-estimated
  (testing "a declared estimate outweighs measured prices, but never unknowns"
    (let [doc (routing-doc {"a" (decision {"cost_estimate" {"status" "estimated"
                                                            "usd" 0.25
                                                            "basis" "prior"}})
                            "b" (decision {"cost_estimate" {"usd" 0.125}})})
          figure (draft-cost/draft-cost (dag "a" "b") doc)]
      (is (= :estimated (:status figure)))
      (is (= 0.375 (:total-usd figure)))
      (is (= [{:node-id "a" :usd 0.25 :status :estimated}
              {:node-id "b" :usd 0.125 :status :measured}]
             (:per-node figure))))))

(deftest unavailable-pricing-is-nil-never-zero
  (testing "a validated Routing record with no known price anywhere"
    (let [doc (routing-doc {"a" (decision {"cost_estimate" {"status" "unavailable"
                                                            "usd" nil
                                                            "reason" "no pricing for code"}})
                            "b" (decision {"cost_estimate" {"status" "unavailable"
                                                            "usd" nil
                                                            "reason" "no pricing for code"}})})
          figure (draft-cost/draft-cost (dag "a" "b") (judgment/parse-routing doc ["a" "b"]))]
      (is (= :unavailable (:status figure)))
      (is (nil? (:total-usd figure)))
      (is (not= 0 (:total-usd figure)))
      (is (= [{:node-id "a" :usd nil :status :unavailable}
              {:node-id "b" :usd nil :status :unavailable}]
             (:per-node figure))))))

(deftest mixed-known-and-unknown-pricing-is-partial
  (testing "known nodes contribute a subtotal; unknown nodes stay unknown"
    (let [doc (routing-doc {"a" (decision)
                            "b" (decision {"cost_estimate" {"status" "unavailable"
                                                            "usd" nil
                                                            "reason" "no pricing"}})})
          figure (draft-cost/draft-cost (dag "a" "b" "c") doc)]
      (is (= :partial (:status figure)))
      (is (= 0.25 (:total-usd figure)))
      (is (= [{:node-id "a" :usd 0.25 :status :measured}
              {:node-id "b" :usd nil :status :unavailable}
              {:node-id "c" :usd nil :status :unavailable}]
             (:per-node figure))))))

(deftest empty-draft-costs-nothing-and-measures-it
  (is (= {:status :measured
          :total-usd 0.0
          :per-node []
          :serial-minutes 0
          :basis nil}
         (draft-cost/draft-cost {"nodes" []} (routing-doc {})))))

(deftest basis-passes-through
  (let [doc (routing-doc {"a" (decision)}
                         {"cost_estimate_basis" "token budgets and dated pricing"})]
    (is (= "token budgets and dated pricing"
           (:basis (draft-cost/draft-cost (dag "a") doc)))))
  (is (nil? (:basis (draft-cost/draft-cost (dag "a") (routing-doc {"a" (decision)}))))))

(deftest serial-minutes-sums-cost-buckets-and-vanishes-when-any-is-missing
  (let [doc (routing-doc {"a" (decision {"time_estimates" {"cost" 15 "fast" 5}})
                          "b" (decision {"time_estimates" {"cost" 30 "fast" 15}})})]
    (is (= 45 (:serial-minutes (draft-cost/draft-cost (dag "a" "b") doc)))))
  (let [doc (routing-doc {"a" (decision {"time_estimates" {"cost" 15 "fast" 5}})
                          "b" (decision {"time_estimates" {"fast" 15}})})]
    (is (nil? (:serial-minutes (draft-cost/draft-cost (dag "a" "b") doc))))))
