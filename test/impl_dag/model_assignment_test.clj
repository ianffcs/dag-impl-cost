(ns impl-dag.model-assignment-test
  "The Model assignment module: named independence rules and enumeration."
  (:require [clojure.test :refer [deftest is testing]]
            [impl-dag.model-assignment :as ma]))

(defn- rate [provider input output]
  {"provider" provider "input_per_million" input "output_per_million" output})

(deftest equal-verifier-and-execution-ids-conflict
  (is (= [{:rule :verifier-differs-from-execution
           :role :verification :model "m"
           :other-role :execution :other "m"}]
         (ma/conflicts {:pins {:execution ["x" "m"] :verification ["m"]}
                        :rules [:verifier-differs-from-execution]}))))

(deftest plan-rule-only-applies-when-requested
  (let [pins {:plan ["m"] :verification ["m"]}]
    (is (= [] (ma/conflicts {:pins pins :rules [:verifier-differs-from-execution]})))
    (is (= [:verifier-differs-from-plan]
           (some->> (ma/conflicts {:pins pins :rules [:verifier-differs-from-execution
                                                      :verifier-differs-from-plan]})
                    (mapv :rule))))))

(deftest two-unknown-pricing-providers-count-as-the-same
  (is (= [:verifier-provider-differs-from-execution]
         (some->> (ma/conflicts {:pins {:execution ["a"] :verification ["b"]}
                                 :pricing {}
                                 :rules [:verifier-provider-differs-from-execution]})
                  (mapv :rule)))))

(deftest unproven-evidence-breaks-only-the-proof-rule
  (is (= [:revisor-provider-proven]
         (some->> (ma/conflicts {:pins {:execution ["a"] :revisor ["b"]}
                                 :provider-evidence (fn [_ _] :unproven)
                                 :rules [:revisor-differs-from-work
                                         :revisor-provider-differs-from-work
                                         :revisor-provider-proven]})
                  (mapv :rule)))))

(deftest nil-models-are-ignored
  (is (= [] (ma/conflicts {:pins {:execution [nil] :verification [nil]}
                           :rules [:verifier-differs-from-execution]}))))

(deftest unknown-rules-throw
  (is (thrown-with-msg? clojure.lang.ExceptionInfo #"unknown model assignment rule"
                        (ma/conflicts {:pins {} :rules [:nope]}))))

(deftest compatible-models-keeps-order-and-duplicates
  (let [request {:pins {:verification ["v"]} :rules [:verifier-differs-from-execution]}]
    (is (= ["b" "a" "b"] (ma/compatible-models request :execution ["b" "v" "a" "b"]))))
  (testing "a nil verifier excludes nothing"
    (is (= ["a" "b"] (ma/compatible-models {:pins {:verification [nil]}
                                            :rules [:verifier-differs-from-execution]}
                                           :execution ["a" "b"])))))

(deftest providers-and-cost-rates-come-from-pricing
  (is (= "p" (ma/provider-of "a" {"a" (rate "p" 1 2)})))
  (is (= "deepinfra" (ma/provider-of "DeepInfra/x" {})))
  (is (= "unknown" (ma/provider-of "a" {})))
  (is (= 3.0 (ma/cost-rate "a" {"a" (rate "p" 1 2)})))
  (is (nil? (ma/cost-rate "a" {}))))

(defn- assigned [models pricing]
  (get-in (ma/assign {:choose [:execution] :allowed {:execution models}
                      :pricing pricing :rules []})
          [:assignment :execution]))

(deftest assign-picks-the-cheapest-then-the-id-and-unpriced-last
  (is (= "cheap" (assigned ["dear" "cheap"] {"dear" (rate "p" 5 5) "cheap" (rate "p" 1 1)})))
  (is (= "a" (assigned ["b" "a"] {"a" (rate "p" 1 1) "b" (rate "p" 1 1)})))
  (is (= "z" (assigned ["a" "z"] {"z" (rate "p" 100 100)})))
  (testing "a non-finite rate is unpriced"
    (is (= "z" (assigned ["a" "z"] {"a" (rate "p" ##-Inf 0) "z" (rate "p" 100 100)})))))

(deftest assign-chooses-roles-together
  (is (= {:status :assigned :assignment {:execution "a" :verification "b"}}
         (ma/assign {:choose [:execution :verification]
                     :allowed {:execution ["a" "b"] :verification ["a" "b"]}
                     :pricing {"a" (rate "p1" 1 1) "b" (rate "p2" 2 2)}
                     :rules [:verifier-differs-from-execution]}
                    {:adapter :enumeration}))))

(deftest assign-reports-the-smallest-conflicting-rules
  (testing "one rule alone is impossible"
    (is (= {:status :conflict
            :rules [:verifier-provider-differs-from-execution]
            :roles-without-models []}
           (ma/assign {:pins {:execution ["a"]}
                       :choose [:verification]
                       :allowed {:verification ["a" "b"]}
                       :pricing {"a" (rate "p" 1 1) "b" (rate "p" 1 1)}
                       :rules [:verifier-differs-from-execution
                               :verifier-provider-differs-from-execution]}))))
  (testing "two rules are needed, listed in the module's order"
    (is (= [:verifier-differs-from-execution :verifier-differs-from-plan]
           (:rules (ma/assign {:pins {:execution ["a"] :plan ["b"]}
                               :choose [:verification]
                               :allowed {:verification ["a" "b"]}
                               :rules [:verifier-differs-from-plan
                                       :verifier-differs-from-execution]})))))
  (testing "pins alone can conflict"
    (is (= [:verifier-differs-from-execution]
           (:rules (ma/assign {:pins {:execution ["a"] :verification ["a"]}
                               :rules [:verifier-differs-from-execution]}))))))

(deftest assign-with-nothing-to-choose-is-an-empty-assignment
  (is (= {:status :assigned :assignment {}}
         (ma/assign {:pins {:execution ["a"] :verification ["b"]}
                     :rules [:verifier-differs-from-execution]}))))

(deftest assign-names-roles-without-models
  (is (= {:status :conflict :rules [] :roles-without-models [:verification]}
         (ma/assign {:choose [:verification] :allowed {:verification []} :rules []}))))

(deftest assign-rejects-bad-requests
  (is (thrown-with-msg? clojure.lang.ExceptionInfo #"both chosen and pinned"
                        (ma/assign {:pins {:execution ["a"]} :choose [:execution]
                                    :allowed {:execution ["a"]} :rules []})))
  (is (thrown-with-msg? clojure.lang.ExceptionInfo #"unknown model assignment adapter"
                        (ma/assign {:rules []} {:adapter :nope}))))
