(ns impl-dag.coordination-test
  (:require [clojure.test :refer [deftest is testing]]
            [impl-dag.coordination :as coordination]
            [impl-dag.revisions :as revisions]))

(def ^:private dag {"nodes" [{"id" "a" "brief" "work" "writes" []}]})
(def ^:private routing {"dispatch_mode" "serial" "verification_model" "verify"
                        "decisions" {"a" {"needs_plan" false "exec_model" "worker"
                                            "time_estimates" {"cost" 5 "fast" 5}
                                            "cost_estimate" {"status" "unavailable" "usd" nil
                                                             "reason" "test fixture"}}}})

(deftest context-is-scoped-to-role-and-omits-credentials
  (let [manifest {"active_revision" nil "attempts" {"a1" {"id" "a1" "state" "done"}}
                  "passes" {"p1" {"id" "p1"}} "accepted" {"a" "a1"}}
        evidence {:feature {"id" "f1" "api_key" "secret"}
                  :manifest manifest :artifacts [{"path" "a/out.md"}]
                  :dag dag :routing routing}]
    (is (= "f1" (get-in (coordination/role-context "planner" evidence) [:feature "id"])))
    (is (nil? (get-in (coordination/role-context "planner" evidence) [:feature "api_key"])))
    (is (= ["a1"] (mapv #(get % "id") (:attempts (coordination/role-context "manager" evidence)))))
    (is (nil? (:attempts (coordination/role-context "worker" evidence))))
    (is (thrown? clojure.lang.ExceptionInfo (coordination/role-context "unknown" evidence)))))

(deftest recommendation-is-injected-and-action-must-pass-caps
  (let [seen (atom nil)
        action (coordination/recommend "manager"
                                       (fn [context] (reset! seen context)
                                         {:kind "retry" :revision-id "rev-1" :node-id "a"})
                                       {:feature {"id" "f"}})
        policy {:revision-id "rev-1" :max-actions 2 :action-count 1
                :allowed-kinds #{"retry"} :allowed-nodes #{"a"} :max-attempts 3 :attempt-count 1}]
    (is (= "manager" (:role @seen)))
    (is (= action (coordination/authorize-action policy action)))
    (testing "stale, unauthorized and capped actions are rejected"
      (is (thrown? clojure.lang.ExceptionInfo
                   (coordination/authorize-action policy (assoc action :revision-id "old"))))
      (is (thrown? clojure.lang.ExceptionInfo
                   (coordination/authorize-action policy (assoc action :kind "delete"))))
      (is (thrown? clojure.lang.ExceptionInfo
                   (coordination/authorize-action (assoc policy :action-count 2) action)))
      (is (thrown? clojure.lang.ExceptionInfo
                   (coordination/authorize-action (assoc policy :attempt-count 3) action))))))

(deftest activation-delegates-to-digest-and-parent-cas-validation
  (let [bundle (revisions/build-bundle dag routing
                                       {"decision" "accept" "digest" (revisions/digest dag routing)}
                                       "parent")]
    (is (thrown? clojure.lang.ExceptionInfo
                 (coordination/activate-proposal! nil bundle
                                                  {:revision-id "other" :max-actions 1})))
    (is (thrown? clojure.lang.ExceptionInfo
                 (coordination/activate-proposal! nil bundle
                                                  {:revision-id "parent" :max-actions 1
                                                   :action-count 1})))))
