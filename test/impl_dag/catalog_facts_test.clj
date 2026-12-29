(ns impl-dag.catalog-facts-test
  "A8: the shortlist is ranked by sourced facts, not name tokens.  Isolated
  offline fixtures only (fake filesystem, pure maps)."
  (:require [clojure.data.json :as json]
            [clojure.test :refer [deftest is testing]]
            [impl-dag.catalog :as catalog]
            [impl-dag.cli :as cli]
            [impl-dag.deepinfra-candidates :as di]
            [impl-dag.model-facts :as mf]
            [impl-dag.system :as system]
            [observability.fakes :as fakes]
            [observability.io :as io])
  (:import (java.time Instant)))

(def now (Instant/parse "2026-12-13T12:00:00Z"))

(defn- priced [id in out & [prov]]
  (cond-> {"id" id "pricing" {"input_per_million" in "output_per_million" out
                              "unit" "USD_PER_MILLION_TOKENS"}}
    prov (assoc "provider" prov)))

(defn- fm
  ([entries] (fm entries {}))
  ([entries pinned] (mf/facts (mf/entries entries) pinned {:now now})))

;; ---------------------------------------------------------------------------
;; fact-shortlist
;; ---------------------------------------------------------------------------

(deftest priced-rate-beats-name-tokens
  (testing "a `pro`-named cheap model outranks `flash`/`cheap`-named dearer ones"
    (let [facts (fm [(priced "pro-big" 0.1 0.2) (priced "flash-x" 3 6) (priced "cheap" 2 4)])]
      (is (= ["pro-big" "cheap" "flash-x"]
             (catalog/fact-shortlist facts ["cheap" "flash-x" "pro-big"] "cost" {}))))))

(deftest unknown-price-is-retained-after-priced-never-first
  (let [facts (fm [(priced "dear" 50 80) {"id" "cheap-named-unknown-di"}])]
    (is (= ["dear" "cheap-named-unknown-di"]
           (catalog/fact-shortlist facts ["cheap-named-unknown-di" "dear"] "cost" {})))))

(deftest current-price-tier-precedes-stale-or-unknown-age-pinned
  (let [pinned {"pinned-cheap" {"input_per_million" 0.01 "output_per_million" 0.01}
                "stale-cheap" {"input_per_million" 0.01 "output_per_million" 0.01
                               "as_of" "2026-01-01T00:00:00Z"}}
        facts (fm [(priced "declared-dear" 9 9) {"id" "pinned-cheap"} {"id" "stale-cheap"}
                   {"id" "unknown-z"}]
                  pinned)]
    (is (= ["declared-dear" "pinned-cheap" "stale-cheap" "unknown-z"]
           (catalog/fact-shortlist facts ["unknown-z" "stale-cheap" "pinned-cheap" "declared-dear"]
                                   "cost" {})))))

(deftest ties-are-broken-by-exact-id-deterministically
  (let [facts (fm [(priced "b-di" 1 1) (priced "a-di" 1 1) {"id" "y-di"} {"id" "x-di"}])]
    (is (= ["a-di" "b-di" "x-di" "y-di"]
           (catalog/fact-shortlist facts ["y-di" "b-di" "x-di" "a-di"] "cost" {})))
    (is (= ["a-di" "b-di" "x-di" "y-di"]
           (catalog/fact-shortlist facts ["a-di" "x-di" "b-di" "y-di"] "cost" {})))))

(deftest size-limit-and-fallback-models
  (let [facts (fm [(priced "a" 1 1) (priced "b" 2 2) (priced "c" 3 3) (priced "reasoning" 99 99)])]
    (is (= ["a" "b" "reasoning"]
           (catalog/fact-shortlist facts ["a" "b" "c" "reasoning"] "cost"
                                   {"IMPL_DAG_SHORTLIST_SIZE" "2"}))
        "size 2 then the missing fallback model is appended as in the legacy shortlist")))

(deftest fast-profile-has-no-latency-fact-so-ids-stay-ordered
  (let [facts (fm [(priced "z-fast" 0.1 0.1) (priced "a-slow" 9 9)])]
    (is (= ["a-slow" "z-fast"]
           (catalog/fact-shortlist facts ["z-fast" "a-slow"] "fast" {})))))

;; ---------------------------------------------------------------------------
;; fact-overview: basis selection
;; ---------------------------------------------------------------------------

(deftest overview-without-any-price-uses-legacy-heuristic-labelled
  (let [ids ["cheap" "code" "flash-x" "pro-big" "reasoning" "zeta"]
        o (catalog/fact-overview (mapv (fn [i] {"id" i}) ids) {} {} "cost" {:now now})]
    (is (= "legacy-name-heuristic" (:basis o)))
    (is (= (catalog/shortlist ids "cost") (:candidates o)))
    (is (= ids (:selectable o)))))

(deftest overview-with-prices-uses-facts
  (let [o (catalog/fact-overview [(priced "pro-big" 0.1 0.2) (priced "flash-x" 3 6)]
                                 {} {} "cost" {:now now})]
    (is (= "facts" (:basis o)))
    (is (= ["pro-big" "flash-x"] (:candidates o)))))

(deftest overview-operator-list-is-unchanged-and-labelled
  (let [o (catalog/fact-overview [(priced "a" 1 1) (priced "b" 2 2) {"id" "c"}]
                                 {} {"IMPL_DAG_MODELS" "c, nonexistent, a"} "cost" {:now now})]
    (is (= "operator-list" (:basis o)))
    (is (= ["c" "a"] (:selectable o)))
    (is (= ["c" "a"] (:candidates o)))))

(deftest overview-never-adds-ids-from-pinned-pricing
  (let [o (catalog/fact-overview [{"id" "only-authorized"}]
                                 {"not-authorized" {"input_per_million" 0.001 "output_per_million" 0.001}}
                                 {} "cost" {:now now})]
    (is (= ["only-authorized"] (:selectable o)))
    (is (not-any? #{"not-authorized"} (:candidates o)))))

;; ---------------------------------------------------------------------------
;; catalog command end to end
;; ---------------------------------------------------------------------------

(defn- run-catalog [{:keys [fetch-facts fetch env pinned]}]
  (let [fs (:filesystem (fakes/fake-filesystem))
        _ (when pinned (.write-atomic! fs "/run/pricing.json" (json/write-str pinned)))
        system (system/make-system
                {:env (merge {"IMPL_DAG_LEDGER" "/run/ledger.jsonl"}
                             (when pinned {"IMPL_DAG_PRICING" "/run/pricing.json"})
                             env)
                 :fs fs
                 :clock (reify io/Clock (now [_] now))
                 :fetch (or fetch (fn [] ["a" "b"]))
                 :fetch-facts fetch-facts})
        out (java.io.StringWriter.) err (java.io.StringWriter.)
        code (binding [*out* out *err* err] (cli/main ["catalog" "--profile" "cost"] system))]
    {:code code :data (when (seq (str out)) (json/read-str (str out))) :err (str err)}))

(deftest catalog-command-reports-basis-and-candidate-facts
  (let [r (run-catalog {:fetch-facts (fn [] (mf/entries [(priced "z-di" 0.5 1.0 "deepinfra")
                                                         {"id" "a-di"}]))
                        :pinned {}})]
    (is (zero? (:code r)) (:err r))
    (is (= ["z-di" "a-di"] (get-in r [:data "candidates"])))
    (is (= "facts" (get-in r [:data "basis"])))
    (is (= 2 (get-in r [:data "catalog_size"])))
    (let [cf (get-in r [:data "candidate_facts"])]
      (is (= 0.5 (get-in cf ["z-di" "price" "input_per_million"])))
      (is (= "declared" (get-in cf ["z-di" "price_status"])))
      (is (= "deepinfra" (get-in cf ["z-di" "provider"])))
      (is (nil? (get-in cf ["a-di" "price"])) "unknown stays null, never 0")
      (is (= "unknown" (get-in cf ["a-di" "price_status"]))))))

(deftest catalog-command-legacy-path-output-keys-unchanged
  (let [r (run-catalog {:fetch (fn [] ["cheap" "flash-x"])})]
    (is (zero? (:code r)) (:err r))
    (is (= #{"profile" "candidates" "catalog_size" "history_size" "model_stats"}
           (set (keys (:data r)))))))

;; ---------------------------------------------------------------------------
;; deepinfra eligibility: facts augment, never replace
;; ---------------------------------------------------------------------------

(deftest deepinfra-by-producer-provider-fact-for-exact-di-id
  (let [facts (fm [{"id" "x-di" "provider" "deepinfra"} {"id" "y-di"} {"id" "z-di" "provider" "anthropic"}])]
    (is (= ["x-di"] (vec (di/deepinfra-models ["z-di" "y-di" "x-di"] {} facts)))
        "unknown provider and non-deepinfra provider are not eligible; -di suffix alone proves nothing")))

(deftest deepinfra-legacy-rules-are-kept
  (testing "two-arity behaviour is unchanged"
    (is (= ["a-deepinfra" "m"]
           (vec (di/deepinfra-models ["m" "a-deepinfra" "other"]
                                     {"m" {"provider" "deepinfra"}})))))
  (testing "facts do not remove a pricing.json provider mark"
    (is (= ["m"] (vec (di/deepinfra-models ["m"] {"m" {"provider" "deepinfra"}} (fm [{"id" "m"}])))))))

(deftest conflicting-provider-fact-excludes-a-name-match
  (let [facts (fm [{"id" "x-deepinfra" "provider" "anthropic"}])]
    (is (= [] (vec (di/deepinfra-models ["x-deepinfra"] {} facts)))
        "an explicit conflicting provider fact fails closed over the name rule")))
