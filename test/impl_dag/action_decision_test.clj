(ns impl-dag.action-decision-test
  "Pure core of the adaptive action decision: data in, selection and effect
  data out. No store, clock, uuid, manager or filesystem access."
  (:require [clojure.edn :as edn]
            [clojure.java.io :as jio]
            [clojure.test :refer [deftest is testing]]
            [clojure.walk :as walk]
            [impl-dag.action-decision :as ad]))

(def ^:private policy
  {:minimum-success-probability 0.65 :prior-successes 3 :prior-failures 1
   :actions {:retry {:estimated-cost-usd 1.0}
             :repair {:estimated-cost-usd 2.5}}})

(defn- row [action verification cost & {:keys [executed manager]}]
  (cond-> {"action" action "scope" "node" "failure_type" "transient"
           "verification" verification "observed_cost_usd" cost}
    executed (assoc "executed_at" "2026-01-01T00:00:00Z")
    manager (assoc "manager_action" "retry")))

(def ^:private base-input
  {:policy policy :scope nil :failure-type :transient :candidates [:retry]
   :revision "rev-1" :node-id "n1" :failure-key nil
   :decisions [] :evidence [] :manager? false :manager-route nil
   :attempt-count 0 :max-attempts 32})

(def ^:private ids {:decision-id "d-1" :recorded-at "2026-01-02T03:04:05Z"})

(defn- data-only? [x]
  (let [fns (atom 0)]
    (walk/postwalk (fn [v] (when (fn? v) (swap! fns inc)) v) x)
    (zero? @fns)))

(deftest namespace-is-independently-importable-and-pure
  (let [src (slurp (jio/resource "impl_dag/action_decision.clj"))
        ns-form (read-string src)
        requires (->> ns-form (filter #(and (seq? %) (= :require (first %)))) first rest
                      (map first) set)]
    (is (= #{'impl-dag.probabilistic-cost} requires))
    (is (not-any? #(and (seq? %) (= :import (first %))) ns-form))
    (is (not (re-find #"\(swap!|\(reset!|\(atom |\(rand|System/|\(slurp|\(spit" src)))))

(deftest evidence-rows-use-only-executed-verified-decisions
  (is (= [{:action :retry :scope "node" :failure-type :transient :verification :passed :cost-usd 2.0}
          {:action :repair :scope "node" :failure-type :transient :verification :failed :cost-usd nil}]
         (ad/evidence-rows [(row "retry" "passed" 2.0 :executed true)
                            (row "retry" "passed" 9.0)
                            (row "retry" "rejected" 9.0 :executed true)
                            (dissoc (row "repair" "failed" 1.0 :executed true) "observed_cost_usd")
                            {"action" "retry"}])))
  (is (= [] (ad/evidence-rows nil))))

(deftest candidate-rows-merge-policy-with-context
  (is (= [{:estimated-cost-usd 1.0 :scope "unknown" :failure-type :transient
           :action :retry :eligible? true}]
         (ad/candidate-rows {:actions {:retry {:estimated-cost-usd 1.0}}} nil :transient [:retry])))
  (is (= [{:scope "node" :failure-type :transient :action :other :eligible? true}]
         (ad/candidate-rows policy "node" :transient [:other]))))

(deftest policy-entry-cannot-set-the-redispatch-price
  (let [priced (assoc-in policy [:actions :retry :redispatch-cost-usd] 0.01)
        selection (:model-selection (ad/prepare (assoc base-input :policy priced)))]
    (is (= 1.0 (:expected-cost-usd selection)))))

(deftest prepare-without-manager-has-no-effects
  (let [p (ad/prepare base-input)]
    (is (= [] (:effects p)))
    (is (= :retry (get-in p [:model-selection :action])))
    (is (data-only? p))))

(deftest prepare-emits-manager-effect-as-data
  (let [p (ad/prepare (assoc base-input :manager? true :candidates [:retry :repair]
                             :decisions [(row "retry" "passed" 1.0 :manager true)
                                         (row "retry" "passed" 1.0)]
                             :attempt-count 5 :max-attempts 9))
        [effect :as effects] (:effects p)]
    (is (= 1 (count effects)))
    (is (= {:effect :manager/recommend :role "manager"
            :request {:revision-id "rev-1" :node-id "n1" :failure-type "transient"
                      :candidates ["retry" "repair"]}
            :authorize {:revision-id "rev-1" :max-actions 8 :action-count 1
                        :allowed-kinds #{"retry" "repair"} :allowed-nodes #{"n1"}
                        :attempt-count 5 :max-attempts 9}}
           effect))
    (is (= p (edn/read-string (pr-str p))) "prepared state survives an EDN round trip"))
  (testing "no manager effect without a manager or without candidates"
    (is (= [] (:effects (ad/prepare (assoc base-input :manager? true :candidates [])))))
    (is (= [] (:effects (ad/prepare base-input)))))
  (testing "max-attempts is passed through verbatim, nil included"
    (is (nil? (get-in (ad/prepare (assoc base-input :manager? true :max-attempts nil))
                      [:effects 0 :authorize :max-attempts])))))

(deftest conflict-is-data-and-compares-with-the-cost-selection
  (let [p (ad/prepare base-input)
        stop (ad/prepare (assoc base-input :policy {:actions {}}))]
    (is (nil? (ad/conflict p nil)))
    (is (nil? (ad/conflict p {:kind "retry"})))
    (is (= {:error :manager-conflicts-with-cost-policy
            :message "manager action conflicts with deterministic cost policy"}
           (ad/conflict p {:kind "repair"})))
    (is (= :stop (get-in stop [:model-selection :action])))
    (is (some? (ad/conflict stop {:kind "retry"})))
    (is (nil? (ad/conflict stop nil)))))

(deftest settle-builds-entry-and-explicit-append-effect
  (let [out (ad/settle (ad/prepare (assoc base-input :scope "node" :failure-key "fk"))
                       ids)
        entry (get-in out [:effects 0 :value])]
    (is (= {:action :retry :probability 0.75 :expected-cost-usd 1.0 :sample-size 0
            :passed 0 :failed 0
            :reason "lowest expected full-path cost meeting success threshold"
            :decision-id "d-1"}
           (:selected out)))
    (is (= {"action" "retry" "reason" "lowest expected full-path cost meeting success threshold"
            "verified_success_probability" 0.75 "expected_full_path_cost_usd" 1.0
            "evidence_count" 0 "revision_id" "rev-1" "node_id" "n1" "scope" "node"
            "failure_type" "transient" "decision_id" "d-1"
            "recorded_at" "2026-01-02T03:04:05Z" "failure_key" "fk"}
           entry))
    (is (= [{:effect :manifest/append :key "action_decisions" :value entry}] (:effects out)))
    (is (= entry (:entry out)))
    (is (nil? (:conflict out)))
    (is (data-only? out))
    (is (= "unknown" (get (:entry (ad/settle (ad/prepare base-input) ids)) "scope")))
    (is (not (contains? (:entry (ad/settle (ad/prepare base-input) ids)) "failure_key")))))

(deftest settle-records-manager-keys-and-nil-route
  (let [p (ad/prepare (assoc base-input :manager? true :manager-route {"provider" "mp"}))
        entry (:entry (ad/settle p (assoc ids :manager-action {:kind "retry"})))
        no-route (:entry (ad/settle (ad/prepare (assoc base-input :manager? true))
                                    (assoc ids :manager-action {:kind "retry"})))]
    (is (= "retry" (get entry "manager_action")))
    (is (= "manager" (get entry "manager_role")))
    (is (= {"provider" "mp"} (get entry "manager_route")))
    (is (and (contains? no-route "manager_route") (nil? (get no-route "manager_route"))))))

(deftest settle-refuses-conflict-without-entry-or-effects
  (let [out (ad/settle (ad/prepare base-input) (assoc ids :manager-action {:kind "repair"}))]
    (is (= :manager-conflicts-with-cost-policy (get-in out [:conflict :error])))
    (is (nil? (:entry out)))
    (is (= [] (:effects out)))))

(deftest persisted-evidence-and-opts-evidence-shape-the-selection
  (let [decisions (concat (repeat 3 (row "retry" "passed" 2.0 :executed true))
                          [(row "retry" "passed" 9.0) (row "retry" "rejected" 9.0 :executed true)])
        out (ad/settle (ad/prepare (assoc base-input :scope "node" :decisions decisions))
                       ids)]
    (is (= 3 (get-in out [:entry "evidence_count"])))
    (is (= 2.0 (get-in out [:entry "expected_full_path_cost_usd"])))
    (testing "opts evidence comes first, then persisted rows"
      (let [opts-row {:action :retry :scope "node" :failure-type :transient
                      :verification :passed :cost-usd 4.0}
            p (ad/prepare (assoc base-input :scope "node" :evidence [opts-row]
                                 :decisions [(row "retry" "passed" 1.0 :executed true)]))]
        (is (= [opts-row (first (ad/evidence-rows [(row "retry" "passed" 1.0 :executed true)]))]
               (get-in p [:state :evidence])))))))

(def ^:private priced-input
  (assoc base-input
         :policy {:minimum-success-probability 0.65 :prior-successes 3 :prior-failures 1
                  :actions {:retry {:estimated-cost-usd 0.30}
                            :repair {:estimated-cost-usd 0.45 :follow-up-cost-usd 0.15}}}
         :candidates [:retry :repair]
         :action-costs {:repair {:redispatch-cost-usd 0.10 :redispatched ["a" "b"]}}))

(deftest action-costs-price-the-repair
  (let [selection (:model-selection (ad/prepare priced-input))]
    (is (= :repair (:action selection)))
    (is (= 0.25 (:expected-cost-usd selection)))))

(deftest stop-records-repair-estimate
  (let [input (assoc-in priced-input [:policy :max-expected-full-path-cost-usd] 0.20)
        entry (:entry (ad/settle (ad/prepare input) ids))]
    (is (= "stop" (get entry "action")))
    (is (= {"redispatch_cost_usd" 0.10 "redispatched" ["a" "b"]}
           (get entry "repair_estimate")))))

(deftest replay-is-deterministic-and-matches-composition
  (let [recorded {:input (assoc base-input :manager? true :failure-key "fk")
                  :manager-action {:kind "retry"} :decision-id "d-9"
                  :recorded-at "2026-01-02T03:04:05Z"}
        a (ad/replay recorded)
        b (ad/replay (edn/read-string (pr-str recorded)))
        p (ad/prepare (:input recorded))]
    (is (= a b))
    (is (= (:effects p) (:prepared-effects a)))
    (is (= (ad/settle p {:manager-action {:kind "retry"} :decision-id "d-9"
                         :recorded-at "2026-01-02T03:04:05Z"})
           (:settled a)))
    (is (data-only? a))
    (is (= a (edn/read-string (pr-str a))))
    (is (= :manager-conflicts-with-cost-policy
           (get-in (ad/replay (assoc recorded :manager-action {:kind "repair"}))
                   [:conflict :error])))
    (is (nil? (:settled (ad/replay (assoc recorded :manager-action {:kind "repair"})))))))

(def ^:private golden
  (delay (into {} (edn/read-string (slurp (jio/resource "impl_dag/fixtures/action_decision_golden.edn"))))))

(defn- parity [case-name input-fn]
  (let [g (get @golden case-name)
        g-entry (first (:appended g))
        out (ad/replay {:input (assoc (input-fn) :revision (get g-entry "revision_id"))
                        :manager-action nil
                        :decision-id (get-in g [:result :decision-id])
                        :recorded-at (get g-entry "recorded_at")})]
    [g out]))

(deftest core-replay-reproduces-pre-extraction-golden
  (doseq [[case-name input-fn]
          [["retry-priced-default-scope" #(assoc base-input :scope nil)]
           ["failure-key-and-scope" #(assoc base-input :scope "node" :failure-key "fk-1")]
           ["cheapest-of-retry-and-repair"
            #(assoc base-input :scope "node" :candidates [:repair :retry])]
           ["no-cost-estimate-stops" #(assoc base-input :policy {:minimum-success-probability 0.65 :actions {}})]
           ["empty-candidates-stops" #(assoc base-input :failure-type :implementation :candidates []
                                             :failure-key "fk-2")]
           ["persisted-evidence-filters-rows"
            #(assoc base-input :scope "node"
                    :policy (assoc policy :prior-successes 1 :prior-failures 3)
                    :decisions [(row "retry" "passed" 2.0 :executed true)
                                (row "retry" "passed" 2.0 :executed true)
                                (row "retry" "passed" 2.0 :executed true)
                                (row "retry" "passed" 9.0)
                                (row "retry" "rejected" 9.0 :executed true)
                                (row "repair" "passed" 9.0 :executed true)])]]]
    (let [[g out] (parity case-name input-fn)]
      (is (= (:appended g) [(get-in out [:settled :entry])]) case-name)
      (is (= (:result g) (get-in out [:settled :selected])) case-name))))

(deftest a-supplied-quote-is-stored-and-ignored-as-evidence
  (let [recorded (assoc ids :input (assoc base-input :scope "node"))
        old (get-in (ad/replay recorded) [:settled :entry])
        quoted (get-in (ad/replay (assoc recorded :quote {"quote_id" "q-1"}))
                       [:settled :entry])
        executed #(assoc % "executed_at" "2026-01-03T00:00:00Z" "verification" "passed"
                         "observed_cost_usd" 1.0)]
    (is (not (contains? old "quote")))
    (is (= (assoc old "quote" {"quote_id" "q-1"}) quoted))
    (is (= 1 (count (ad/evidence-rows [(executed old)]))))
    (is (= (ad/evidence-rows [(executed old)])
           (ad/evidence-rows [(executed quoted)])))))
