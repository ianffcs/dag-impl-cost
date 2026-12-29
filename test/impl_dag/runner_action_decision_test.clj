(ns impl-dag.runner-action-decision-test
  "Characterization of the private continuation `action-decision!` against a
  real temporary RunStore (fake clock and uuids). Captured on the pre-extraction
  tree; the golden file pins behavior across the pure-core extraction."
  (:require [clojure.edn :as edn]
            [clojure.java.io :as jio]
            [clojure.test :refer [deftest is testing]]
            [impl-dag.adaptive-fixtures :as fx]
            [impl-dag.continuation :as continuation]
            [impl-dag.quote :as quote]
            [impl-dag.revisions :as revisions]
            [impl-dag.run-store :as store]))

(def ^:private golden-resource "impl_dag/fixtures/action_decision_golden.edn")

(def ^:private policy
  {:minimum-success-probability 0.65 :prior-successes 3 :prior-failures 1
   :actions {:retry {:estimated-cost-usd 1.0}
             :repair {:estimated-cost-usd 2.5}}})

(defn- decision-row [action verification cost & {:keys [executed manager]}]
  (cond-> {"action" action "scope" "node" "failure_type" "transient"
           "verification" verification "observed_cost_usd" cost}
    executed (assoc "executed_at" "2026-01-01T00:00:00Z")
    manager (assoc "manager_action" "retry")))

(defn- seed-decisions [rows]
  (fn [manifest _] (assoc manifest "action_decisions" (vec rows))))

(defn- seed-attempts [n]
  (fn [manifest _]
    (assoc manifest "attempts" (into {} (map (fn [i] [(str "a" i) {"id" (str "a" i)}])) (range n)))))

(defn- both [& fs] (fn [manifest rev] (reduce (fn [m f] (f m rev)) manifest fs)))

(defn- manager [kind & {:keys [rev] :or {rev ::active}}]
  (fn [ctx] {:kind kind :revision-id (if (= rev ::active) (get-in ctx [:revision "id"]) rev)
             :node-id "n1"}))

(def ^:private cases
  [["no-policy-returns-nil" {:opts {} :args [:transient [:retry] nil]}]
   ["retry-priced-default-scope"
    {:opts {:action-policy policy} :args [:transient [:retry] nil]}]
   ["failure-key-and-scope"
    {:opts {:action-policy policy :action-scope "node"} :args [:transient [:retry] "fk-1"]}]
   ["cheapest-of-retry-and-repair"
    {:opts {:action-policy policy :action-scope "node"} :args [:transient [:repair :retry] nil]}]
   ["no-cost-estimate-stops"
    {:opts {:action-policy {:minimum-success-probability 0.65 :actions {}}}
     :args [:transient [:retry] nil]}]
   ["empty-candidates-stops"
    {:opts {:action-policy policy} :args [:implementation [] "fk-2"]}]
   ["default-priors-below-threshold-stop"
    {:opts {:action-policy {:actions {:retry {:estimated-cost-usd 1.0}}}}
     :args [:transient [:retry] nil]}]
   ["cost-ceiling-stops"
    {:opts {:action-policy (assoc policy :max-expected-full-path-cost-usd 0.5)}
     :args [:transient [:retry] nil]}]
   ["invalid-policy-stops"
    {:opts {:action-policy (assoc policy :minimum-success-probability 2)}
     :args [:transient [:retry] nil]}]
   ["persisted-evidence-filters-rows"
    {:opts {:action-policy (assoc policy :prior-successes 1 :prior-failures 3) :action-scope "node"}
     :seed (seed-decisions [(decision-row "retry" "passed" 2.0 :executed true)
                            (decision-row "retry" "passed" 2.0 :executed true)
                            (decision-row "retry" "passed" 2.0 :executed true)
                            (decision-row "retry" "passed" 9.0)
                            (decision-row "retry" "rejected" 9.0 :executed true)
                            (decision-row "repair" "passed" 9.0 :executed true)])
     :args [:transient [:retry] nil]}]
   ["opts-evidence-precedes-persisted"
    {:opts {:action-policy (assoc policy :prior-successes 1 :prior-failures 3) :action-scope "node"
            :action-evidence [{:action :retry :scope "node" :failure-type :transient
                               :verification :passed :cost-usd 4.0}
                              {:action :retry :scope "node" :failure-type :transient
                               :verification :passed :cost-usd 4.0}]}
     :seed (seed-decisions [(decision-row "retry" "passed" 1.0 :executed true)])
     :args [:transient [:retry] nil]}]
   ["manager-agrees"
    {:opts {:action-policy policy :manager-recommender (manager "retry")
            :manager-route {"provider" "mp" "model" "mm"}}
     :args [:transient [:retry] "fk-3"]}]
   ["manager-agrees-no-route"
    {:opts {:action-policy policy :manager-recommender (manager "retry")}
     :args [:transient [:retry] nil]}]
   ["manager-conflicts-with-cost-selection"
    {:opts {:action-policy policy :manager-recommender (manager "repair")}
     :args [:transient [:retry :repair] nil]}]
   ["manager-kind-on-stop-selection-conflicts"
    {:opts {:action-policy {:actions {}} :manager-recommender (manager "retry")}
     :args [:transient [:retry] nil]}]
   ["manager-kind-not-a-candidate"
    {:opts {:action-policy policy :manager-recommender (manager "repair")}
     :args [:transient [:retry] nil]}]
   ["manager-stale-revision"
    {:opts {:action-policy policy :manager-recommender (manager "retry" :rev "stale")}
     :args [:transient [:retry] nil]}]
   ["manager-not-called-without-candidates"
    {:opts {:action-policy policy
            :manager-recommender (fn [_] (throw (ex-info "must not be called" {})))}
     :args [:implementation [] nil]}]
   ["manager-action-cap-counts-manager-rows-only-below"
    {:opts {:action-policy policy :manager-recommender (manager "retry")}
     :seed (seed-decisions (concat (repeat 7 (decision-row "retry" "passed" 1.0 :manager true))
                                   (repeat 5 (decision-row "retry" "passed" 1.0))))
     :args [:transient [:retry] nil]}]
   ["manager-action-cap-reached"
    {:opts {:action-policy policy :manager-recommender (manager "retry")}
     :seed (seed-decisions (repeat 8 (decision-row "retry" "passed" 1.0 :manager true)))
     :args [:transient [:retry] nil]}]
   ["manager-default-attempt-cap-31-ok"
    {:opts {:action-policy policy :manager-recommender (manager "retry")}
     :seed (seed-attempts 31) :args [:transient [:retry] nil]}]
   ["manager-default-attempt-cap-32-refused"
    {:opts {:action-policy policy :manager-recommender (manager "retry")}
     :seed (seed-attempts 32) :args [:transient [:retry] nil]}]
   ["manager-manifest-attempt-limit-overrides-default"
    {:opts {:action-policy policy :manager-recommender (manager "retry")}
     :seed (both (seed-attempts 2)
                 (fn [m _] (assoc m "adaptive_limits" {"max_total_attempts" 2})))
     :args [:transient [:retry] nil]}]
   ["conflict-consumes-no-uuid-then-next-call-gets-first-uuid"
    {:opts {:action-policy policy :manager-recommender (manager "repair")}
     :args [:transient [:retry :repair] nil]
     :then {:opts {:action-policy policy} :args [:transient [:retry] nil]}}]])

(defn- fresh-store []
  (let [dir (fx/temp-dir)
        s (store/run-store (fx/make-system) dir)
        bundle (fx/reviewed (fx/dag-of (fx/node "n1" [])) (fx/routing-for "n1"))]
    (revisions/activate! (:system s) s bundle nil)
    {:store s :dir dir :revision (get bundle "id")}))

(defn- call [{:keys [store revision]} opts [failure-type candidates failure-key]]
  (let [seen (atom nil)
        opts (cond-> opts
               (:manager-recommender opts)
               (update :manager-recommender
                       (fn [f] (fn [ctx] (reset! seen (dissoc ctx :feature)) (f ctx)))))
        outcome (try {:result (#'continuation/action-decision! {:system (:system store) :store store :opts opts} revision "n1"
                                                          failure-type candidates failure-key)}
                     (catch Exception e {:error (ex-message e)}))]
    (cond-> outcome @seen (assoc :manager-context @seen))))

(defn- run-case [[_ {:keys [opts seed args then]}]]
  (let [env (fresh-store)
        store (:store env)]
    (try
      (when seed (store/update! (:system store) store #(seed % (:revision env))))
      (let [before (count (get (store/load-manifest (:system store) store) "action_decisions" []))
            first-call (call env opts args)
            second-call (when then (call env (:opts then) (:args then)))
            entries (vec (drop before (get (store/load-manifest (:system store) store) "action_decisions" [])))]
        (cond-> (assoc first-call :appended entries)
          second-call (assoc :then second-call)))
      (finally (fx/delete-tree! (:dir env))))))

(defn run-cases
  "Ordered vector of [case-name outcome], normalized through EDN."
  []
  (edn/read-string (pr-str (mapv (fn [c] [(first c) (run-case c)]) cases))))

(defn- outcome [results case-name] (second (first (filter #(= case-name (first %)) results))))

(deftest characterization-matches-golden
  (let [golden (edn/read-string (slurp (jio/resource golden-resource)))
        actual (run-cases)]
    (is (= (mapv first golden) (mapv first actual)))
    ;; The golden predates quotes. Every new entry has one; the rest is unchanged.
    (doseq [[g [case-name result]] (map vector golden actual)]
      (is (every? #(map? (get % "quote")) (:appended result)) case-name)
      (is (= g [case-name (update result :appended (partial mapv #(dissoc % "quote")))])
          case-name))))

(def ^:private repair-priced-policy
  {:minimum-success-probability 0.65 :prior-successes 3 :prior-failures 1
   :actions {:retry {:estimated-cost-usd 0.30}
             :repair {:estimated-cost-usd 0.45 :follow-up-cost-usd 0.15}}})

(defn- priced-outcome
  "action-decision! over a fresh store, with a repair-cost closure that records
  the manifests it was asked to price."
  [candidates]
  (let [env (fresh-store)
        asked (atom [])]
    (try
      (let [repair-cost (fn [manifest]
                          (swap! asked conj manifest)
                          {:redispatch-cost-usd 0.10 :redispatched ["n1"]})]
        {:result (:result (call env {:action-policy repair-priced-policy
                                     :repair-cost repair-cost}
                                [:transient candidates nil]))
         :asked (count @asked)})
      (finally (fx/delete-tree! (:dir env))))))

(deftest repair-price-comes-from-the-supplied-closure
  (let [{:keys [result asked]} (priced-outcome [:retry :repair])]
    (is (= :repair (:action result)))
    (is (= 0.25 (:expected-cost-usd result)))
    (is (= 1 asked))))

;; Guard: green before the closure was wired.
(deftest retry-only-decision-does-not-price-a-repair
  (let [{:keys [result asked]} (priced-outcome [:retry])]
    (is (= :retry (:action result)))
    (is (zero? asked))))

(deftest characterization-pins-key-behaviors-independent-of-golden
  (let [results (run-cases)
        o (partial outcome results)]
    (is (nil? (:result (o "no-policy-returns-nil"))))
    (is (empty? (:appended (o "no-policy-returns-nil"))))
    (is (= :retry (get-in (o "retry-priced-default-scope") [:result :action])))
    (is (= "unknown" (get-in (o "retry-priced-default-scope") [:appended 0 "scope"])))
    (is (not (contains? (get-in (o "retry-priced-default-scope") [:appended 0]) "failure_key")))
    (is (= "fk-1" (get-in (o "failure-key-and-scope") [:appended 0 "failure_key"])))
    (is (= :stop (get-in (o "no-cost-estimate-stops") [:result :action])))
    (is (= "retry" (get-in (o "manager-agrees") [:appended 0 "manager_action"])))
    (is (= "manager" (get-in (o "manager-agrees") [:appended 0 "manager_role"])))
    (is (and (contains? (get-in (o "manager-agrees-no-route") [:appended 0]) "manager_route")
             (nil? (get-in (o "manager-agrees-no-route") [:appended 0 "manager_route"])))
        "absent route is recorded as an explicit nil, as before extraction")
    (doseq [c ["manager-conflicts-with-cost-selection" "manager-kind-on-stop-selection-conflicts"]]
      (is (= "manager action conflicts with deterministic cost policy" (:error (o c))) c)
      (is (empty? (:appended (o c))) c))
    (is (= "coordination attempt cap reached" (:error (o "manager-default-attempt-cap-32-refused"))))
    (is (some? (:result (o "manager-default-attempt-cap-31-ok"))))
    (is (= "coordination action cap reached" (:error (o "manager-action-cap-reached"))))
    (is (some? (:result (o "manager-action-cap-counts-manager-rows-only-below"))))
    (is (= "coordination attempt cap reached"
           (:error (o "manager-manifest-attempt-limit-overrides-default"))))
    (is (nil? (:manager-context (o "manager-not-called-without-candidates"))))
    (is (= (get-in (o "retry-priced-default-scope") [:result :decision-id])
           (get-in (o "conflict-consumes-no-uuid-then-next-call-gets-first-uuid")
                   [:then :result :decision-id])))))

(defn- old-decision
  "A decision stored before quotes existed."
  [verification cost]
  (cond-> (decision-row "retry" verification cost :executed true)
    (nil? cost) (dissoc "observed_cost_usd")))

(deftest stored-decision-carries-the-quote-of-its-selection
  (let [env (fresh-store)
        store (:store env)
        load-decisions #(get (store/load-manifest (:system store) store) "action_decisions")
        opts {:action-policy (assoc policy :prior-successes 1 :prior-failures 3
                                    :minimum-success-probability 0.5)
              :action-scope "node"}
        old (conj (vec (repeat 9 (old-decision "passed" 0.04))) (old-decision "failed" nil))
        context {:scope "node" :failure-type :transient}
        row (fn [verification cost]
              (assoc context :action :retry :verification verification :cost-usd cost))]
    (try
      (store/update! (:system store) store #((seed-decisions old) % nil))
      (call env opts [:transient [:retry :repair] nil])
      (let [entry (peek (load-decisions))
            quoted (get entry "quote")]
        (testing "old entries load, count as evidence and stay as they were"
          (is (= old (pop (load-decisions))))
          (is (= 10 (get entry "evidence_count"))))
        (testing "the quote describes the recorded selection"
          (is (= "retry" (get entry "action") (get quoted "selected_action")))
          (is (= (get entry "recorded_at") (get quoted "created_at")))
          (is (= {"outcome_count" 10 "priced_count" 9 "failed_count" 1
                  "failed_cost_coverage" 0.0}
                 (get quoted "evidence_coverage")))
          (is (= "stable" (get quoted "ranking_stability")))
          (is (= (get entry "expected_full_path_cost_usd")
                 (some #(when (= "retry" (get % "action")) (get % "expected_cost_usd"))
                       (get quoted "candidates"))))
          (is (not (contains? quoted "price_observation_id"))))
        (testing "it equals a quote built from the same rows and policy"
          (let [evidence (conj (vec (repeat 9 (row :passed 0.04))) (row :failed nil))
                candidates [(assoc context :action :retry :estimated-cost-usd 1.0)
                            (assoc context :action :repair :estimated-cost-usd 2.5)]]
            (is (= (quote/quote-document
                    (quote/build-quote evidence candidates (:action-policy opts)
                                       {:action :retry}
                                       {:created-at (get entry "recorded_at")}))
                   quoted))))
        (testing "a caller's price observation id is passed through"
          (call env (assoc opts :price-observation-id "prices-1")
                [:transient [:retry :repair] nil])
          (let [observed (get (peek (load-decisions)) "quote")]
            (is (= "prices-1" (get observed "price_observation_id")))
            (is (= (get quoted "inputs_digest") (get observed "inputs_digest"))
                "the unexecuted quoted entry added no evidence"))))
      (finally (fx/delete-tree! (:dir env))))))

(deftest a-refused-non-finite-policy-is-still-storable
  (let [env (fresh-store)]
    (try
      (let [{:keys [result error]}
            (call env {:action-policy (assoc policy :minimum-success-probability ##NaN)}
                  [:transient [:retry] nil])]
        (is (nil? error))
        (is (= :stop (:action result))))
      (finally (fx/delete-tree! (:dir env))))))
