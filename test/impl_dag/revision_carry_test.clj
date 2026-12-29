(ns ^{:clj-kondo/config '{:lint-as {impl-dag.revision-carry-test/with-dir clojure.core/fn}}} impl-dag.revision-carry-test
  "Unchanged accepted nodes stay accepted when a new revision is activated."
  (:require [clojure.test :refer [deftest is testing]]
            [impl-dag.adaptive-fixtures :as fx]
            [impl-dag.auto-split :as auto]
            [impl-dag.redispatch-plan :as redispatch-plan]
            [impl-dag.revisions :as revisions]
            [impl-dag.run-store :as store]
            [impl-dag.runner :as runner]))

(defmacro ^:private with-dir [[sym] & body]
  `(fx/with-temp-dir (fn [~sym] ~@body)))

(defn- judgment-answers []
  {"answers" {"implemented" {"choice" "yes" "probability" 0.9}
              "bdd_tests" {"choice" "yes" "probability" 0.8}
              "missing_obligation" {"choice" "none" "probability" 0.7}}})

(defn- load-manifest [s]
  (store/load-manifest (:system s) s))

(defn- done-attempt!
  "Begin, write result.md in the attempt dir, finish done; returns the record.
  Local helper calling the system-first RunStore API directly."
  ([s node-id revision inputs] (done-attempt! s node-id revision inputs "out"))
  ([s node-id revision inputs payload]
   (let [attempt (store/begin-attempt! (:system s) s node-id revision inputs "model-a")]
     (fx/write-file! (str (store/attempt-dir s (get attempt "id")) "/result.md") payload)
     (store/finish-attempt! (:system s) s (get attempt "id") "done" {:artifacts {"result" "result.md"}})
     attempt)))

(deftest auto-split-does-not-rerun-an-unchanged-accepted-sibling
  (with-dir [dir]
    (let [s (store/run-store (fx/make-system) dir)
          dag (fx/dag-of (fx/node "wave3" []) (assoc (fx/node "wave4" []) "brief" "Implement the widget.\n- renders the widget\n- persists the widget" "writes" ["src"] "test_command" "t-w4"))
          _ (revisions/activate! (:system s) s (fx/reviewed dag (fx/routing-for "wave3" "wave4")) nil)
          dispatched (atom [])
          cfg {:max-splits 3 :max-split-depth 2 :max-redos 1
               :split-model "cheap-planner"
               :propose-fn (fn [_ request]
                             (let [node (get-in request ["evidence" "node"])]
                               {"children" [{"id" "wave4-a" "brief" "first" "writes" ["src"] "deps" [] "test_command" "t-a"}
                                            {"id" "wave4-b" "brief" "second" "writes" ["src"]
                                             "deps" ["wave4-a"] "test_command" "t-w4"}]
                                "usage" {"input_tokens" 1 "output_tokens" 1}
                                "model" "cheap-planner" "id" (get node "id")}))
               :review-fn (fn [_ _] {"decision" "accept" "reasons" []})
               :system {:decision-backends
                        {"judgment" (fn [_] (judgment-answers))}}}
          base-exec (fn [node _ out]
                      (swap! dispatched conj (get node "id"))
                      (when (= "wave4" (get node "id"))
                        (throw (ex-info "SWE task wave4 exited 1; gate test failed" {:retryable false})))
                      (fx/write-file! (str out "/result.md") (get node "id"))
                      {"artifacts" {"result" "result.md"} "metrics" {}})
          result (runner/run! (:system s) s
                              {:executor (auto/wrap-executor base-exec (:system s) s cfg)
                               :verifier (fn [& _] {"implemented" true "evidence" "ok" "issues" []})
                               :proposer (auto/make-proposer (:system s) s cfg)
                               :isolated? true :yolo? true :review-repairs? false
                               :max-repairs 3 :max-attempts 1
                               :on-progress (fn [& _])})
          manifest (load-manifest s)
          active (get manifest "active_revision")
          wave3-attempts (filter #(= "wave3" (get % "node_id")) (vals (get manifest "attempts")))
          original (first wave3-attempts)
          entry (last (get manifest "revisions"))]
      (is (= "done" (get result "status")))
      (is (= 1 (count (filter #{"wave3"} @dispatched))) "wave3 executed exactly once")
      (is (= 1 (count wave3-attempts)))
      (is (not= active (get original "revision_id")) "activation really changed revisions")
      (is (= {"wave3" (get original "id")} (get entry "carried")))
      (is (= (get original "id")
             (get-in (store/accepted-attempts (:system s) s active manifest) ["wave3" "id"]))
          "original attempt is accepted in the new revision")
      (is (= ["wave4" "wave4-a" "wave4-b"] (vec (remove #{"wave3"} @dispatched)))
          "split children ran")
      (is (contains? (set (store/check-integrity (:system s) s manifest)) (get original "id"))
          "integrity check passes and pins the carried attempt"))))

(defn- seeded-store [dir dag]
  (let [s (store/run-store (fx/make-system) dir)
        routing (apply fx/routing-for (map #(get % "id") (get dag "nodes")))
        parent (revisions/activate! (:system s) s (fx/reviewed dag routing) nil)
        a (done-attempt! s "A" parent {})
        _ (store/accept-attempt! (:system s) s (get a "id") parent {})
        inputs {"dependencies" {"A" (get a "id")}}
        b (done-attempt! s "B" parent inputs)
        _ (store/accept-attempt! (:system s) s (get b "id") parent inputs)]
    {:store s :parent parent :a a :b b}))

(defn- child-carry [s dag parent routing]
  (revisions/activate! (:system s) s (fx/reviewed dag routing parent) parent "forward")
  (let [manifest (load-manifest s)]
    (get (last (get manifest "revisions")) "carried")))

;; Characterisation: activation stores exactly the carry the pure plan predicts.
(deftest plan-before-activation-matches-stored-carry
  (with-dir [dir]
    (let [dag (fx/dag-of (fx/node "A" []) (fx/node "B" ["A"]))
          {:keys [store parent a]} (seeded-store dir dag)
          child (fx/reviewed (fx/dag-of (fx/node "A" [])
                                        (assoc (fx/node "B" ["A"]) "brief" "new")
                                        (fx/node "C" ["B"]))
                             (fx/routing-for "A" "B" "C")
                             parent)
          manifest (load-manifest store)
          plan (redispatch-plan/transition-plan manifest (revisions/active-entry manifest) child)
          _ (revisions/activate! (:system store) store child parent "forward")
          entry (last (get (load-manifest store) "revisions"))]
      (is (= {"A" (get a "id")} (:carried plan)))
      (is (= (:carried plan) (get entry "carried")))
      (is (= #{"id" "digest" "dag" "routing" "review" "parent" "activated_parent" "carried"}
             (set (keys entry)))))))

;; Characterisation: the persisted carried map lists a dependency before its
;; dependents, whatever order the DAG lists the nodes in.
(deftest persisted-carried-map-keeps-its-key-order
  (with-dir [dir]
    (let [dag (fx/dag-of (fx/node "B" ["A"]) (fx/node "A" []))
          {:keys [store parent]} (seeded-store dir dag)
          child-dag (update dag "nodes" conj (fx/node "C" []))
          carried (child-carry store child-dag parent (fx/routing-for "B" "A" "C"))]
      (is (= ["A" "B"] (vec (keys carried)))))))

;; Characterisation: carry does not read artifacts, the runner does.
(deftest carried-node-with-altered-artifact-is-redispatched
  (with-dir [dir]
    (let [dag (fx/dag-of (fx/node "A" []) (fx/node "B" ["A"]))
          {:keys [store parent a]} (seeded-store dir dag)
          child (fx/dag-of (fx/node "A" []) (fx/node "B" ["A"]) (fx/node "C" ["B"]))
          _ (child-carry store child parent (fx/routing-for "A" "B" "C"))
          _ (fx/write-file! (str (store/attempt-dir store (get a "id")) "/result.md") "altered")
          dispatched (atom [])
          result (runner/run! (:system store) store
                              {:executor (fn [node _ out]
                                           (swap! dispatched conj (get node "id"))
                                           (fx/write-file! (str out "/result.md") (get node "id"))
                                           {"artifacts" {"result" "result.md"} "metrics" {}})
                               :verifier (fn [& _] {"implemented" true "evidence" "ok" "issues" []})
                               :on-progress (fn [& _])})]
      (is (= ["A" "B" "C"] @dispatched))
      (is (= "done" (get result "status"))))))

(deftest bookkeeping-only-revision-only-reverifies
  (with-dir [dir]
    (let [dag (fx/dag-of (fx/node "A" []) (fx/node "B" ["A"]))
          {:keys [store parent]} (seeded-store dir dag)
          assessed (reduce #(assoc-in %1 ["decisions" %2 "assessment"] {"model" "gate"})
                           (fx/routing-for "A" "B")
                           ["A" "B"])
          _ (child-carry store dag parent assessed)
          dispatched (atom [])
          verifications (atom 0)
          result (runner/run! (:system store) store
                              {:executor (fn [node _ out]
                                           (swap! dispatched conj (get node "id"))
                                           (fx/write-file! (str out "/result.md") (get node "id"))
                                           {"artifacts" {"result" "result.md"} "metrics" {}})
                               :verifier (fn [& _]
                                           (swap! verifications inc)
                                           {"implemented" true "evidence" "ok" "issues" []})
                               :on-progress (fn [& _])})]
      (is (= [] @dispatched))
      (is (= 1 @verifications))
      (is (= "done" (get result "status"))))))

(deftest changed-nodes-and-their-dependents-are-not-carried
  (let [dag (fx/dag-of (fx/node "A" []) (fx/node "B" ["A"]))
        routing (fx/routing-for "A" "B")]
    (testing "unchanged dag carries everything"
      (with-dir [dir]
        (let [{:keys [store parent a b]} (seeded-store dir dag)
              child (fx/dag-of (fx/node "A" []) (fx/node "B" ["A"])
                               (fx/node "C" ["B"]))]
          (is (= {"A" (get a "id") "B" (get b "id")}
                 (child-carry store child parent (fx/routing-for "A" "B" "C")))))))
    (testing "changed brief on a leaf drops only that node"
      (with-dir [dir]
        (let [{:keys [store parent a]} (seeded-store dir dag)
              child (fx/dag-of (fx/node "A" []) (assoc (fx/node "B" ["A"]) "brief" "new"))]
          (is (= {"A" (get a "id")} (child-carry store child parent routing))))))
    (testing "changed brief on a root drops it and its dependents"
      (with-dir [dir]
        (let [{:keys [store parent]} (seeded-store dir dag)
              child (fx/dag-of (assoc (fx/node "A" []) "brief" "new") (fx/node "B" ["A"]))]
          (is (= {} (child-carry store child parent routing))))))
    (testing "changed dependency set is not carried"
      (with-dir [dir]
        (let [{:keys [store parent a]} (seeded-store dir dag)
              child (fx/dag-of (fx/node "A" []) (fx/node "X" []) (fx/node "B" ["A" "X"]))]
          (is (= {"A" (get a "id")}
                 (child-carry store child parent (fx/routing-for "A" "B" "X")))))))
    (testing "changed routing decision is not carried"
      (with-dir [dir]
        (let [{:keys [store parent]} (seeded-store dir dag)
              changed (assoc-in routing ["decisions" "A" "exec_model"] "other-model")]
          (is (= {} (child-carry store dag parent changed))))))))
