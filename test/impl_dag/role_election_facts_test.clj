(ns impl-dag.role-election-facts-test
  "A8: role election carries sourced facts; independence is never weakened.
  Pure fixtures only: no live router, no backend call."
  (:require [clojure.string :as str]
            [clojure.test :refer [deftest is testing]]
            [impl-dag.model-facts :as mf]
            [impl-dag.role-election :as re])
  (:import (java.time Instant)))

(def now (Instant/parse "2026-12-13T12:00:00Z"))

(defn- facts [entries pinned]
  (mf/facts (mf/entries entries) pinned {:now now}))

(def declared
  {"id" "a-di" "provider" "deepinfra"
   "pricing" {"input_per_million" 0.14 "output_per_million" 0.42 "unit" "USD_PER_MILLION_TOKENS"}})

(def question #'re/role-election-question)
(def inputs #'re/freshness-inputs)
(def digest #'re/input-digest)

(defn- criteria-text [q] (get-in q ["role_election" "criteria" "revisor"]))

(deftest legacy-question-text-is-unchanged-without-facts
  (is (= (question ["a-di" "b-di"] "plan")
         (question ["a-di" "b-di"] "plan" nil)))
  (is (str/includes? (criteria-text (question ["a-di" "b-di"] "plan")) "[\"a-di\" \"b-di\"]")))

(deftest question-with-facts-shows-price-and-unknown-never-zero
  (let [fm (facts [declared {"id" "b-di"}] {})
        text (criteria-text (question ["a-di" "b-di"] "plan" fm))]
    (is (str/includes? text "a-di [price: 0.14/0.42 USD per 1M in/out, declared; provider: deepinfra]"))
    (is (str/includes? text "b-di [price: unknown; provider: unknown]"))
    (is (not (str/includes? text "b-di [price: 0")))
    (is (str/includes? (get-in (question ["a-di"] "plan" fm) ["role_election" "instructions"])
                       "unknown provider is not proof of independence"))))

(deftest digest-without-facts-is-the-historical-digest
  (is (= {:eligible ["a-di" "b-di"] :dag-label "plan" :backend nil}
         (inputs ["b-di" "a-di"] "plan" nil))))

(deftest digest-changes-when-a-rate-or-provider-changes
  (let [d (fn [e] (digest (inputs ["a-di"] "plan" nil (facts [e] {}))))
        base (d declared)]
    (is (= base (d declared)) "deterministic")
    (is (not= base (d (assoc-in declared ["pricing" "input_per_million"] 0.15))))
    (is (not= base (d (assoc declared "provider" "anthropic"))))
    (is (not= base (digest (inputs ["a-di"] "plan" nil nil))) "facts vs no facts")))

(deftest unknown-fact-is-distinct-from-missing-id
  (let [fm (facts [{"id" "a-di"}] {})]
    (is (= {"price" nil "provider" nil}
           (select-keys (get-in (inputs ["a-di" "ghost-di"] "p" nil fm) [:facts "ghost-di"])
                        ["price" "provider"])))))

;; ---------------------------------------------------------------------------
;; independence: exact-id rule stays, provider facts only tighten
;; ---------------------------------------------------------------------------

(def election {:revisor {:model "rev-di"}})
(def routing {"n1" {"exec_model" "exec-di"} "n2" {"exec_model" "x2-di" "needs_plan" true "plan_model" "plan-di"}})

(deftest exact-id-rule-is-unchanged
  (is (nil? (re/check-revisor-independent! election routing)))
  (is (thrown-with-msg? clojure.lang.ExceptionInfo #"must differ"
                        (re/check-revisor-independent! election {"n" {"exec_model" "rev-di"}})))
  (testing "facts cannot excuse a same-id revisor"
    (let [fm (facts [{"id" "rev-di" "provider" "p1"}] {})]
      (is (thrown? clojure.lang.ExceptionInfo
                   (re/check-revisor-independent! election {"n" {"exec_model" "rev-di"}} fm))))))

(deftest same-provider-fact-is-refused
  (let [fm (facts [{"id" "rev-di" "provider" "deepinfra"} {"id" "exec-di" "provider" "deepinfra"}] {})]
    (is (thrown-with-msg? clojure.lang.ExceptionInfo #"shares provider"
                          (re/check-revisor-independent! election routing fm)))))

(deftest unknown-or-conflicting-provider-neither-passes-nor-fails-the-provider-check
  (testing "unknown provider: exact-id rule alone decides (unchanged behaviour)"
    (is (nil? (re/check-revisor-independent! election routing (facts [{"id" "rev-di"}] {})))))
  (testing "different known providers: still only the exact-id rule decides"
    (is (nil? (re/check-revisor-independent!
               election routing
               (facts [{"id" "rev-di" "provider" "a"} {"id" "exec-di" "provider" "b"}] {})))))
  (testing "conflicting provider evidence is unknown, not a match"
    (is (nil? (re/check-revisor-independent!
               election routing
               (facts [{"id" "rev-di" "provider" "deepinfra"} {"id" "exec-di" "provider" "deepinfra"}]
                      {"rev-di" {"provider" "other" "input_per_million" 1 "output_per_million" 1}}))))))
