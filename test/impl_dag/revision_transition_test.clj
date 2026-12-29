(ns impl-dag.revision-transition-test
  "Failure-to-next-revision transition against a real temporary RunStore."
  (:require [clojure.test :refer [deftest is testing]]
            [impl-dag.adaptive-fixtures :as fx]
            [impl-dag.continuation :as continuation]
            [impl-dag.revisions :as revisions]
            [impl-dag.run-store :as store]
            [impl-dag.runner :as runner]))

(def ^:private dag (fx/dag-of (fx/node "only" [])))
(def ^:private routing (fx/routing-for "only"))
(defn- with-plan [plan] (assoc-in dag ["nodes" 0 "implementation_plan"] plan))
(def ^:private repaired (with-plan "Repair plan"))

(defn- with-active [f]
  (fx/with-temp-dir
    (fn [dir]
      (let [s (store/run-store (fx/make-system) dir)]
        (f s (revisions/activate! (:system s) s (fx/reviewed dag routing) nil))))))

(defn- worker [node _ _]
  (if (= "Repair plan" (get node "implementation_plan"))
    {"artifacts" {}}
    (throw (ex-info "worker failed" {}))))

(defn- run-with! [s opts]
  (runner/run! (:system s) s
               (merge {:executor worker
                       :verifier (fn [& _] {"implemented" true "evidence" "ok" "issues" []})
                       :isolated? true :max-repairs 1
                       :verified-cost-ledger-reader (fn [_] [])
                       :on-progress (fn [& _])}
                      opts)))

(def ^:private modes [{:yolo? true} {:review-repairs? true} {}])

(defn- active-id [s] (revisions/active-id (store/load-manifest (:system s) s)))

(deftest rival-activation-during-proposal-is-refused
  (doseq [mode modes]
    (testing mode
      (with-active
        (fn [s parent]
          (let [proposer (fn [_ _ _]
                           (revisions/activate! (:system s) s (fx/reviewed (with-plan "Rival") routing parent) parent)
                           (assoc (fx/reviewed repaired routing parent) "parent" "stale"))]
            (is (= "active revision changed before repair activation"
                   (fx/thrown-message #(run-with! s (assoc mode :proposer proposer)))))
            (is (= (revisions/digest (with-plan "Rival") routing) (active-id s)))
            (is (not (contains? (store/load-manifest (:system s) s) "pending_repair")))))))))

(deftest foreign-parent-is-refused
  (doseq [mode modes]
    (testing mode
      (with-active
        (fn [s parent]
          (let [proposer (fn [_ _ _]
                           (assoc (fx/reviewed repaired routing parent) "parent" "stale"))]
            (is (= "repair proposal parent does not match active revision"
                   (fx/thrown-message #(run-with! s (assoc mode :proposer proposer)))))
            (is (= parent (active-id s)))))))))

(deftest forged-identity-is-refused
  (doseq [mode [{:yolo? true} {:review-repairs? true}]
          forged ["id" "digest"]]
    (testing [mode forged]
      (with-active
        (fn [s parent]
          (let [proposer (fn [_ _ _]
                           (assoc (fx/reviewed repaired routing parent) forged "forged"))]
            (is (= "repair proposal digest does not match its content"
                   (fx/thrown-message #(run-with! s (assoc mode :proposer proposer)))))
            (is (= parent (active-id s)))
            (is (not (contains? (store/load-manifest (:system s) s) "pending_repair")))))))))

(deftest unreviewed-proposal-is-refused-without-approval-mode
  (with-active
    (fn [s parent]
      (let [proposer (fn [_ _ _] {"dag" repaired "routing" routing})]
        (is (= "review decision must be accept"
               (fx/thrown-message #(run-with! s {:proposer proposer}))))
        (is (= parent (active-id s)))))))

(defn- backward-ids [manifest]
  (mapv #(get % "id") (get-in manifest ["directional_usage" "backward"])))

(deftest round-is-durable-before-proposal-work
  (with-active
    (fn [s _]
      (let [seen (atom nil)
            proposer (fn [event _ manifest]
                       (reset! seen {:event event
                                     :passed manifest
                                     :stored (store/load-manifest (:system s) s)})
                       nil)
            result (run-with! s {:yolo? true :proposer proposer})
            {:keys [event passed stored]} @seen
            key (get event "failure_key")]
        (is (string? key))
        (doseq [manifest [passed stored]]
          (is (= [key] (get manifest "failure_keys")))
          (is (= [key] (backward-ids manifest))))
        (is (= "failed" (get result "status")))
        (is (= 1 (get-in result ["manifest" "adaptive_repairs"])))))))

(defn- counting-proposer
  "Proposes the repaired documents and records each call."
  [calls]
  (fn [_ bundle _]
    (swap! calls inc)
    (fx/reviewed repaired routing (get bundle "id"))))

(deftest same-failure-is-not-repaired-twice
  (with-active
    (fn [s _]
      (let [calls (atom 0)
            result (run-with! s {:executor (fn [& _] (throw (ex-info "worker failed" {})))
                                 :yolo? true :max-repairs 3
                                 :proposer (counting-proposer calls)})]
        (is (= 1 @calls))
        (is (= "failed" (get result "status")))
        (is (= 2 (count (get-in result ["manifest" "revisions"]))))
        (is (= 1 (get-in result ["manifest" "adaptive_repairs"])))))))

(deftest zero-budget-stops-before-the-proposer
  (with-active
    (fn [s _]
      (let [calls (atom 0)
            result (run-with! s {:yolo? true :max-repairs 0
                                 :proposer (counting-proposer calls)})]
        (is (zero? @calls))
        (is (= "failed" (get result "status")))
        (is (= "backward_operator_limit_reached"
               (get-in result ["budget_stop" "reason"])))))))

(deftest non-capable-worker-is-never-repaired
  (with-active
    (fn [s _]
      (let [calls (atom 0)
            result (run-with! s {:yolo? true :isolated? false
                                 :proposer (counting-proposer calls)})]
        (is (zero? @calls))
        (is (= "failed" (get result "status")))
        (is (= [] (backward-ids (get result "manifest"))))))))

(def ^:private action-policy
  {:minimum-success-probability 0.65 :prior-successes 3 :prior-failures 1
   :actions {:repair {:estimated-cost-usd 1.0}}})

(deftest policy-selected-repair-binds-to-the-activated-revision
  (with-active
    (fn [s parent]
      (let [calls (atom 0)
            result (run-with! s {:yolo? true :action-policy action-policy
                                 :proposer (counting-proposer calls)})
            decisions (get-in result ["manifest" "action_decisions"])
            decision (first decisions)
            active (active-id s)]
        (is (= "done" (get result "status")))
        (is (= 1 @calls))
        (is (not= parent active))
        (is (= 1 (count decisions)))
        (is (= "repair" (get decision "action")))
        (is (= active (get decision "execution_id")))
        (is (= active (get decision "executed_revision_id")))
        (is (= "passed" (get decision "verification")))))))

(deftest policy-stop-does-not-call-the-proposer
  (with-active
    (fn [s _]
      (let [calls (atom 0)
            result (run-with! s {:yolo? true
                                 :action-policy (assoc action-policy :actions {})
                                 :proposer (counting-proposer calls)})]
        (is (= "failed" (get result "status")))
        (is (= "stop"(get-in result ["policy_stop" "action"])))
        (is (zero? @calls))))))

;; Direct transition tests: no executor.

(defn- context [s opts]
  {:system (:system s) :store s :opts (merge {:isolated? true :max-repairs 2} opts)})

(defn- failed [key]
  {"kind" "failed" "node_id" "only" "error" "boom" "failure_key" key})

(defn- next-revision! [s opts keys]
  (continuation/next-revision! (context s opts) (revisions/active-bundle (:system s) s) (mapv failed keys)))

(deftest next-revision-activates-an-authorized-proposal
  (with-active
    (fn [s _]
      (let [id (revisions/digest repaired routing)]
        (is (= {:status :activated :revision id}
               (next-revision! s {:yolo? true :proposer (counting-proposer (atom 0))} ["k1"])))
        (is (= id (active-id s)))))))

(deftest next-revision-waits-for-review
  (with-active
    (fn [s parent]
      (let [outcome (next-revision! s {:review-repairs? true
                                       :proposer (counting-proposer (atom 0))}
                                    ["k1"])
            pending (get (store/load-manifest (:system s) s) "pending_repair")]
        (is (= :awaiting-review (:status outcome)))
        (is (= pending (:pending-repair outcome)))
        (is (= "k1" (get pending "reservation_id")))
        (is (= parent (get pending "expected_parent")))
        (is (= parent (active-id s)))))))

(deftest next-revision-tries-later-failures-after-a-decline
  (with-active
    (fn [s _]
      (let [seen (atom [])
            proposer (fn [event bundle _]
                       (swap! seen conj (get event "failure_key"))
                       (when (= "k2" (get event "failure_key"))
                         (fx/reviewed repaired routing (get bundle "id"))))]
        (is (= :activated
               (:status (next-revision! s {:yolo? true :proposer proposer} ["k1" "k2"]))))
        (is (= ["k1" "k2"] @seen))))))

(deftest next-revision-refuses-a-rival-activation
  (with-active
    (fn [s parent]
      (let [proposer (fn [_ _ _]
                       (revisions/activate! (:system s) s (fx/reviewed (with-plan "Rival") routing parent) parent)
                       (fx/reviewed repaired routing parent))]
        (is (= "active revision changed before repair activation"
               (fx/thrown-message #(next-revision! s {:yolo? true :proposer proposer} ["k1"]))))))))

(deftest next-revision-resumes-a-selected-repair
  (with-active
    (fn [s parent]
      (store/update! (:system s) s #(assoc % "action_decisions"
                               [{"decision_id" "d1" "action" "repair" "revision_id" parent
                                 "node_id" "only" "failure_key" "k1"}]))
      (let [outcome (next-revision! s {:yolo? true :action-policy (assoc action-policy :actions {})
                                       :proposer (counting-proposer (atom 0))}
                                    ["k1"])
            decisions (get (store/load-manifest (:system s) s) "action_decisions")]
        (is (= :activated (:status outcome)))
        (is (= 1 (count decisions)))
        (is (= (active-id s) (get (first decisions) "execution_id")))))))

(deftest retry-decision-offers-repair-only-when-available
  (let [policy (assoc action-policy :actions {:retry {:estimated-cost-usd 3.0}
                                              :repair {:estimated-cost-usd 1.0}})]
    (doseq [[opts expected] [[{:proposer (fn [& _] nil)} :repair]
                             [{} :retry]]]
      (with-active
        (fn [s parent]
          (is (= expected
                 (:action (continuation/retry-decision!
                           (context s (assoc opts :action-policy policy)) parent "only" "k1")))))))))

(deftest next-revision-declines-without-a-proposer
  (with-active
    (fn [s _]
      (let [before (store/load-manifest (:system s) s)]
        (is (= {:status :declined} (next-revision! s {:yolo? true} ["k1"])))
        (is (= before (store/load-manifest (:system s) s)))))))

(deftest retry-decision-is-nil-without-a-policy
  (with-active
    (fn [s parent]
      (is (nil? (continuation/retry-decision! (context s {:proposer (fn [& _] nil)})
                                              parent "only" "k1")))
      (is (nil? (get (store/load-manifest (:system s) s) "action_decisions"))))))
