(ns ^{:clj-kondo/config '{:lint-as {impl-dag.breaking-gate-test/with-dir clojure.core/fn}}} impl-dag.breaking-gate-test
  "Candidate 3: the breaking gate.  Offline tests for the bounded pre-dispatch
  loop: node_action judgments drive route-cheap / refine-brief / split-node,
  splits reuse the auto-split propose machinery with the split_review
  question, accepted splits activate digest-bound revisions through
  impl-dag.revisions, every decision lands in the additive \"brief_decisions\"
  ledger, and every failure mode fails closed.  Every model and backend call
  is a fake."
  (:require [clojure.data.json :as json]
            [clojure.string :as str]
            [clojure.test :refer [deftest is]]
            [impl-dag.adaptive-fixtures :as fx]
            [impl-dag.auto-split :as auto]
            [impl-dag.breaking-gate :as gate]
            [impl-dag.brief-versions :as brief-versions]
            [impl-dag.model-ladder :as model-ladder]
            [impl-dag.revisions :as revisions]
            [impl-dag.run-store :as store]
            [impl-dag.split-lineage :as lineage]))

(def ^:private parent-brief
  "Implement the widget.\n- renders the widget\n- persists the widget")

(defn- base-dag []
  {"nodes" [{"id" "parent" "deps" [] "writes" ["src"] "brief" parent-brief
             "test_command" "t-parent"}
            {"id" "after" "deps" ["parent"] "writes" ["docs"] "brief" "document it"
             "test_command" "t-doc"}]})

(defn- halves
  "Generic fake planner: two children a -> b; b keeps the node's test_command."
  [node]
  (let [id (get node "id")]
    [{"id" (str id "-a") "brief" (str "first half of " id) "writes" (get node "writes")
      "deps" [] "test_command" "t-a"}
     {"id" (str id "-b") "brief" (str "second half of " id) "writes" (get node "writes")
      "deps" [(str id "-a")] "test_command" (get node "test_command")}]))

(defn- node-action-response [choice & {:keys [confidence rationale readiness-choice readiness-confidence retry-budget-choice retry-budget-confidence]}]
  {"answers" {"node_action" (cond-> {"choice" choice}
                              (some? confidence) (assoc "confidence" confidence)
                              (some? rationale) (assoc "rationale" rationale))
              "brief_readiness" (cond-> {"choice" (or readiness-choice "ready")}
                                  (some? readiness-confidence) (assoc "confidence" readiness-confidence)
                                  (nil? readiness-confidence) (assoc "confidence" 0.9))
              "retry_budget" (cond-> {"choice" (or retry-budget-choice "3")}
                               (some? retry-budget-confidence) (assoc "confidence" retry-budget-confidence)
                               (nil? retry-budget-confidence) (assoc "confidence" 0.9))}})

(defn- split-review-response [choice & {:keys [confidence rationale]}]
  {"answers" {"split_review" (cond-> {"choice" choice}
                               (some? confidence) (assoc "confidence" confidence)
                               (some? rationale) (assoc "rationale" rationale))}})

(defn- run-gate
  "Run the gate against a real temp store with fakes.  `respond` is a fn of
  [kind request] -> response for :node-action, :split-review and
  :child-exec-model asks.  Returns :summary :manifest :asks :proposals and
  the :store."
  [dir {:keys [respond propose route-fn feature-id no-backend? shard-size
               max-brief-revisions max-split-revisions assess-fn rephrase-fn
               low-confidence-policy confirm-fn confirm-threshold]
        :or {max-brief-revisions 2 max-split-revisions 2}}]
  (let [system (fx/make-system)
        _ (when feature-id
            (fx/write-file! (str dir "/feature.json") (json/write-str {"id" feature-id})))
        s (store/run-store system dir)
        dag (base-dag)
        routing (fx/routing-for "parent" "after")
        asks (atom [])
        proposals (atom [])
        backend (fn [request]
                  (swap! asks conj request)
                  (let [ids (set (keys (get request "questions")))]
                    (cond
                      (contains? ids "node_action") (respond :node-action request)
                      (contains? ids "split_review") (respond :split-review request)
                      (contains? ids "child_exec_model") (respond :child-exec-model request)
                      :else (throw (ex-info "unexpected question asked" {:ids ids})))))
        system (cond-> (fx/make-system)
                 (not no-backend?) (assoc :decision-backends {"judgment" backend}))
        default-assess (fn [_cfg _node _routing]
                         {"value" 0.85 "basis" "fake assess heuristic"
                          "usage" {"input_tokens" 1 "output_tokens" 1}
                          "model" "fake-assessor"})
        default-rephrase (let [counter (atom 0)]
                           (fn [_cfg _node _feedback _evidence]
                             (swap! counter inc)
                             {"brief" (str "Rephrased brief via default rephrase fn v" @counter)
                              "usage" {"input_tokens" 1 "output_tokens" 1}
                              "model" "default-rephrase"}))
        propose-fn (if propose
                     (fn [_ request]
                       (swap! proposals conj request)
                       (propose request))
                     (fn [_ request]
                       (swap! proposals conj request)
                       {"children" (halves (get-in request ["evidence" "node"]))
                        "usage" {"input_tokens" 1 "output_tokens" 1}
                        "model" "cheap-planner"}))
        summary (gate/run-gate! s system dag routing
                                (cond-> {:max-brief-revisions max-brief-revisions
                                         :max-split-revisions max-split-revisions
                                         :assess-fn (or assess-fn default-assess)
                                         :rephrase-fn (or rephrase-fn default-rephrase)
                                         :propose-fn propose-fn}
                                  route-fn (assoc :route-fn route-fn)
                                  low-confidence-policy (assoc :low-confidence-policy low-confidence-policy)
                                  confirm-fn (assoc :confirm-fn confirm-fn)
                                  confirm-threshold (assoc :confirm-threshold confirm-threshold)
                                  shard-size (assoc :shard-size shard-size)))]
    {:summary summary :store s :manifest (store/load-manifest (:system s) s)
     :asks @asks :proposals @proposals}))

(defmacro ^:private with-dir [[sym] & body]
  `(fx/with-temp-dir (fn [~sym] ~@body)))

(defn- decisions [manifest] (store/brief-decisions manifest))

;; ---------------------------------------------------------------------------

(deftest all-route-cheap-resolves-every-node-without-proposals
  (with-dir [dir]
    (let [{:keys [summary manifest proposals asks]}
          (run-gate dir {:feature-id "feat-gate-cheap"
                         :respond (fn [_ _] (node-action-response "route-cheap" :confidence 0.9))})]
      (is (= "gated" (get summary "status")))
      (is (empty? (get summary "unresolved")))
      (is (= ["parent" "after"] (get summary "resolved")))
      (is (empty? proposals) "no split is proposed on the cheap path")
      (is (= 2 (count asks)) "one node_action ask per node")
      (is (nil? (get manifest "active_revision")) "no revision is activated")
      (is (= 2 (count (decisions manifest))))
      (is (every? #(= "route-cheap" (get % "action")) (decisions manifest)))
      (is (every? #(some? (get % "draft_cost")) (decisions manifest))
          "every decision records the draft-cost figure of its iteration")
      (is (= "exec-0" (get-in (decisions manifest) [0 "evidence" "exec_model"]))
          "route-cheap records the eligible exec_model as evidence"))))

(deftest route-cheap-without-an-eligible-exec-model-fails-closed
  (with-dir [dir]
    (let [routing (update (fx/routing-for "parent" "after") "decisions"
                          #(update % "parent" dissoc "exec_model"))
          system (assoc (fx/make-system)
                        :decision-backends
                        {"judgment" (fn [_] (node-action-response "route-cheap" :confidence 0.9))})
          s (store/run-store system dir)
          assess-fn (fn [_cfg _node _routing]
                      {"value" 0.85 "basis" "fake assess"
                       "usage" {"input_tokens" 1 "output_tokens" 1}
                       "model" "fake-assessor"})
          summary (gate/run-gate! s system (base-dag) routing {:assess-fn assess-fn})]
      (is (= "unresolved" (get summary "status")))
      (is (= ["parent"] (mapv #(get % "node") (get summary "unresolved"))))
      (is (re-find #"exec_model" (get-in summary ["unresolved" 0 "reason"])))
      (is (= "unresolved" (get (first (decisions (store/load-manifest (:system s) s))) "status"))))))

(deftest refine-brief-replaces-brief-via-rephrase-fn-and-records-node-history
  (with-dir [dir]
    (let [responses (atom [(node-action-response "refine-brief" :confidence 0.8
                                                 :rationale "acceptance criteria are vague")
                           (node-action-response "route-cheap" :confidence 0.9)
                           (node-action-response "route-cheap" :confidence 0.9)])
          rephrase-calls (atom [])
          rephrase-fn (fn [_cfg _node feedback evidence]
                        (swap! rephrase-calls conj {:feedback feedback :evidence evidence})
                        {"brief" "Rephrased: implement the widget with clear acceptance criteria"
                         "usage" {"input_tokens" 10 "output_tokens" 5}
                         "model" "rephrase-model"})
          {:keys [summary manifest asks]}
          (run-gate dir {:feature-id "feat-gate-refine"
                         :respond (fn [_ _] (let [r (first @responses)] (swap! responses rest) r))
                         :rephrase-fn rephrase-fn})]
      (is (= "gated" (get summary "status")))
      (is (= 3 (count asks)) "the refine is re-asked once, then route-cheap; after is asked too")
      (is (= 1 (count @rephrase-calls)) "rephrase-fn called once")
      (is (= "acceptance criteria are vague" (:feedback (first @rephrase-calls)))
          "the clarity feedback is passed to rephrase-fn")
      (let [records (brief-versions/node-history-records manifest "parent")]
        (is (= 1 (count records)) "one refinement record (the initial brief is not stored in node_history)")
        (is (= "acceptance criteria are vague" (get (first records) "rationale"))
            "the clarity feedback is the record rationale")
        (is (str/includes? (get (first records) "text") "Rephrased: implement the widget")
            "the refined text is the rephrase output, not an append"))
      (is (nil? (get manifest "brief_versions"))
          "the Feature brief_versions chain is never created by node refinement")
      (is (= "refine-brief" (get (first (decisions manifest)) "action")))
      (is (= "resolved" (get (first (decisions manifest)) "status")))
      (is (= "rephrase-model" (get (first (decisions manifest)) "rewrite_model"))
          "the rewrite model is recorded in the decision entry"))))

(deftest refine-brief-cap-is-enforced
  (with-dir [dir]
    (let [{:keys [summary manifest asks]}
          (run-gate dir {:feature-id "feat-gate-refine-cap"
                         :respond (fn [_ _] (node-action-response "refine-brief" :confidence 0.8
                                                                  :rationale "still vague"))})]
      (is (= "unresolved" (get summary "status")))
      (is (= 6 (count asks)) "two brief revisions per node, then the cap stops it")
      (is (= ["parent" "after"] (mapv #(get % "node") (get summary "unresolved"))))
      (is (every? #(re-find #"brief revision limit" (get % "reason"))
                  (get summary "unresolved")))
      (is (nil? (get manifest "brief_versions"))
          "the Feature brief_versions chain is never created by node refinement")
      (is (= 2 (count (brief-versions/node-history-records manifest "parent")))
          "parent has 2 refinement records (cap = 2)")
      (is (= 2 (count (brief-versions/node-history-records manifest "after")))
          "after has 2 refinement records (cap = 2)"))))

(deftest refine-brief-without-feedback-fails-closed
  (with-dir [dir]
    (let [{:keys [summary manifest]}
          (run-gate dir {:feature-id "feat-gate-refine-blank"
                         :respond (fn [_ _] (node-action-response "refine-brief" :confidence 0.8))})]
      (is (= "unresolved" (get summary "status")))
      (is (every? #(re-find #"no clarity feedback" (get % "reason"))
                  (get summary "unresolved")))
      (is (nil? (get manifest "brief_versions"))
          "no Feature chain is created without feedback; nothing is invented"))))

(deftest split-review-revise-redoes-then-accept-activates-a-digest-bound-revision
  (with-dir [dir]
    (let [responses (atom [(node-action-response "split-node" :confidence 0.9)
                           (split-review-response "revise-split" :confidence 0.7
                                                  :rationale "child b brief is vague")
                           (split-review-response "accept-split" :confidence 0.8
                                                  :rationale "covers both obligations")
                           (node-action-response "route-cheap" :confidence 0.9)
                           (node-action-response "route-cheap" :confidence 0.9)
                           (node-action-response "route-cheap" :confidence 0.9)])
          {:keys [summary manifest proposals asks]}
          (run-gate dir {:feature-id "feat-gate-split"
                         :respond (fn [_ _] (let [r (first @responses)] (swap! responses rest) r))})]
      (is (= "gated" (get summary "status")))
      (is (= 2 (count proposals)) "the revise judgment feeds a redo proposal")
      (is (some #(str/includes? % "child b brief is vague")
                (get (second proposals) "feedback"))
          "the revision feedback reaches the proposer")
      (is (= 6 (count asks)) "split, two reviews, then one node_action per remaining node")
      (let [split (first (lineage/live-entries manifest))]
        (is (= 1 (count (lineage/live-entries manifest))))
        (is (= "breaking-gate" (get split "source")))
        (is (= ["renders the widget" "persists the widget"]
               (get-in split ["root" "obligations"])))
        (is (= (get split "id")
               (get (first (filter #(= "split-node" (get % "action")) (decisions manifest)))
                    "split_id"))))
      (let [active (get manifest "active_revision")]
        (is (some? active) "the accepted split activated a revision")
        (is (= 1 (count (get manifest "revisions"))))
        (let [[bundle _parsed] (revisions/checked-active manifest)]
          (is (= active (get bundle "id") (get bundle "digest")))
          (is (= ["after" "parent-a" "parent-b"]
                 (mapv #(get % "id") (get-in bundle ["dag" "nodes"]))))
          (is (= "accept" (get-in bundle ["review" "decision"])))
          (is (= "accept-split" (get-in bundle ["review" "breaking_gate" "split_review" "choice"])))
          (is (= active (get-in bundle ["review" "digest"]))
              "the review is digest-bound to the activated content")))
      (let [entry (first (filter #(= "split-node" (get % "action")) (decisions manifest)))]
        (is (some? entry))
        (is (= "resolved" (get entry "status")))
        (is (= (get manifest "active_revision") (get entry "revision"))
            "the decision record carries the activated revision digest")
        (is (= 0.2 (get entry "cost_before")))
        (is (< (Math/abs (- (get entry "cost_after") 0.3)) 1e-9))
        (is (true? (get entry "cost_increased"))
            "two cheap children cost more than the one parent")
        (is (= "covers both obligations" (get entry "justification"))
            "a cost-increasing revision carries the review rationale as evidence")))))

(deftest split-review-reject-leaves-the-node-unresolved-without-activation
  (with-dir [dir]
    (let [responses (atom [(node-action-response "split-node" :confidence 0.9)
                           (split-review-response "reject-split" :confidence 0.8
                                                  :rationale "one cohesive outcome")
                           (node-action-response "route-cheap" :confidence 0.9)])
          {:keys [summary manifest proposals]}
          (run-gate dir {:feature-id "feat-gate-reject"
                         :respond (fn [_ _] (let [r (first @responses)] (swap! responses rest) r))})]
      (is (= "unresolved" (get summary "status")))
      (is (= ["parent"] (mapv #(get % "node") (get summary "unresolved"))))
      (is (some #{"after"} (get summary "resolved")) "the remaining nodes are still gated")
      (is (= 1 (count proposals)) "a reject is not redone")
      (is (nil? (get manifest "active_revision")))
      (is (empty? (get manifest "revisions")))
      (let [entry (first (filter #(= "split-node" (get % "action")) (decisions manifest)))]
        (is (= "unresolved" (get entry "status")))
        (is (= {"choice" "reject-split" "confidence" 0.8 "rationale" "one cohesive outcome"}
               (get entry "split_review")))
        (is (nil? (get entry "revision")))))))

(deftest persistently-invalid-split-marks-the-node-unresolved
  (with-dir [dir]
    (let [{:keys [summary manifest proposals]}
          (run-gate dir {:feature-id "feat-gate-invalid"
                         :respond (fn [_ _] (node-action-response "split-node" :confidence 0.9))
                         :propose (fn [_] {"children" [] "usage" {}})})]
      (is (= "unresolved" (get summary "status")))
      (is (= 4 (count proposals)) "both nodes attempt a split, each redoing once, capped")
      (is (nil? (get manifest "active_revision"))))))

(deftest backend-unavailable-reports-every-node-unresolved-and-invents-nothing
  (with-dir [dir]
    (let [{:keys [summary manifest asks]}
          (run-gate dir {:no-backend? true
                         :respond (fn [_ _] (throw (ex-info "unused" {})))})]
      (is (= "unresolved" (get summary "status")))
      (is (= #{"parent" "after"} (set (map #(get % "node") (get summary "unresolved")))))
      (is (every? #(re-find #"not available" (get % "reason"))
                  (get summary "unresolved")))
      (is (empty? asks) "no question is attempted without an adapter")
      (is (empty? (decisions manifest)))
      (is (nil? (get manifest "active_revision")))
      (is (nil? (get manifest "brief_versions"))
          "no Feature chain is created without a backend"))))

(deftest malformed-answer-reports-the-node-unresolved-and-continues
  (with-dir [dir]
    (let [responses (atom [{"answers" {"node_action" {"choice" "replan"}}}
                           (node-action-response "route-cheap" :confidence 0.9)])
          {:keys [summary manifest asks]}
          (run-gate dir {:feature-id "feat-gate-malformed"
                         :respond (fn [_ _] (let [r (first @responses)] (swap! responses rest) r))})]
      (is (= "unresolved" (get summary "status")))
      (is (= ["parent"] (mapv #(get % "node") (get summary "unresolved"))))
      (is (re-find #"node_action" (get-in summary ["unresolved" 0 "reason"])))
      (is (= 2 (count asks)) "the second node is still asked")
      (is (some #{"after"} (get summary "resolved")))
      (is (nil? (get manifest "active_revision"))
          "an unparsable judgment never produces a revision"))))

(deftest repeated-low-confidence-judgments-stop-the-node
  (with-dir [dir]
    (let [{:keys [summary asks]}
          (run-gate dir {:feature-id "feat-gate-low-confidence"
                         :low-confidence-policy "defer"
                         :respond (fn [_ _] (node-action-response "route-cheap" :confidence 0.2))})]
      (is (= "unresolved" (get summary "status")))
      (is (= 4 (count asks)) "two low-confidence judgments per node before stopping")
      (is (every? #(re-find #"low-confidence" (get % "reason"))
                  (get summary "unresolved"))))))

(deftest route-fn-picks-each-childs-model-from-the-cheap-candidates
  (with-dir [dir]
    (let [backend-requests (atom [])
          respond (fn [kind request]
                    (case kind
                      :node-action (if (= "parent" (get-in request ["node" "id"]))
                                     (node-action-response "split-node" :confidence 0.9)
                                     (node-action-response "route-cheap" :confidence 0.9))
                      :split-review (split-review-response "accept-split" :confidence 0.8
                                                           :rationale "covers it")
                      :child-exec-model {"answers" {"child_exec_model" {"choice" "exec-1"
                                                                        "confidence" 0.7}}}))
          system (fx/make-system)
          _ (fx/write-file! (str dir "/feature.json") (json/write-str {"id" "feat-gate-route-fn"}))
          s (store/run-store system dir)
          dag (base-dag)
          routing (fx/routing-for "parent" "after")
          backend (fn [request]
                    (swap! backend-requests conj request)
                    (let [ids (set (keys (get request "questions")))]
                      (cond
                        (contains? ids "node_action") (respond :node-action request)
                        (contains? ids "split_review") (respond :split-review request)
                        (contains? ids "child_exec_model") (respond :child-exec-model request)
                        :else (throw (ex-info "unexpected question" {:ids ids})))))
          system (assoc (fx/make-system) :decision-backends {"judgment" backend})
          route-fn (auto/backend-route-fn system :judgment)
          assess-fn (fn [_cfg _node _routing]
                      {"value" 0.85 "basis" "fake assess"
                       "usage" {"input_tokens" 1 "output_tokens" 1}
                       "model" "fake-assessor"})
          summary (gate/run-gate! s system dag routing
                                  {:route-fn route-fn
                                   :assess-fn assess-fn
                                   :propose-fn (fn [_ request]
                                                 {"children" (halves (get-in request ["evidence" "node"]))
                                                  "usage" {"input_tokens" 1 "output_tokens" 1}
                                                  "model" "cheap-planner"})})
          manifest (store/load-manifest (:system s) s)
          [bundle _parsed] (revisions/checked-active manifest)
          child-asks (filter #(contains? (set (keys (get % "questions"))) "child_exec_model")
                             @backend-requests)]
      (is (= "gated" (get summary "status")))
      (is (= 2 (count child-asks)) "one model pick per child")
      (is (= "exec-1" (get-in (get bundle "routing") ["decisions" "parent-a" "exec_model"])))
      (is (= "exec-1" (get-in (get bundle "routing") ["decisions" "parent-b" "exec_model"]))))))

(deftest brief-decisions-ledger-is-durable-across-reopen
  (with-dir [dir]
    (let [{:keys [manifest store]}
          (run-gate dir {:feature-id "feat-gate-durable"
                         :respond (fn [_ _] (node-action-response "route-cheap" :confidence 0.9))})
          reopened (store/run-store (:system store) (:out-dir store))]
      (is (= (decisions manifest)
             (decisions (store/load-manifest (:system reopened) reopened)))
          "the additive ledger survives a store reopen (locked durable write)"))))

(deftest refine-brief-preserves-existing-feature-chain
  (with-dir [dir]
    (let [feature-chain (-> (brief-versions/new-chain "feat-chain-test" "Whole feature v1")
                            (brief-versions/append-version "Whole feature v2" "Feature-level rephrase"))
          responses (atom [(node-action-response "refine-brief" :confidence 0.8
                                                 :rationale "node clarity needed")
                           (node-action-response "route-cheap" :confidence 0.9)
                           (node-action-response "route-cheap" :confidence 0.9)])
          system (assoc (fx/make-system) :decision-backends
                        {"judgment" (fn [_] (let [r (first @responses)] (swap! responses rest) r))})
          s (store/run-store system dir)
          _ (store/update! (:system s) s #(assoc % "feature_id" "feat-chain-test"
                                     "brief_versions" feature-chain))
          dag (base-dag)
          assess-fn (fn [_cfg _node _routing]
                      {"value" 0.85 "basis" "fake assess"
                       "usage" {"input_tokens" 1 "output_tokens" 1}
                       "model" "fake-assessor"})
          rephrase-fn (fn [_cfg _node _feedback _evidence]
                        {"brief" "Rephrased: implement the widget with clear node clarity"
                         "usage" {"input_tokens" 1 "output_tokens" 1}
                         "model" "test-rephrase"})
          summary (gate/run-gate! s system dag (fx/routing-for "parent" "after")
                                  {:feature-id "feat-chain-test" :max-brief-revisions 2
                                   :assess-fn assess-fn
                                   :rephrase-fn rephrase-fn})
          after (store/load-manifest (:system s) s)]
      (is (= "gated" (get summary "status")))
      (is (= feature-chain (get after "brief_versions"))
          "the existing Feature brief_versions chain is preserved exactly")
      (is (= "Whole feature v2" (brief-versions/current-text (get after "brief_versions")))
          "the Feature chain current pointer is unchanged")
      (is (= 2 (brief-versions/current-version (get after "brief_versions")))
          "the Feature chain version is unchanged")
      (is (some? (brief-versions/node-history-records after "parent"))
          "node history is recorded separately")
      (is (nil? (brief-versions/node-history-records after "after"))
          "only the refined node has history"))))

(deftest refine-brief-blank-rewrite-leaves-node-unresolved
  (with-dir [dir]
    (let [rephrase-fn (fn [_cfg _node _feedback _evidence]
                        {"brief" ""
                         "usage" {"input_tokens" 1 "output_tokens" 1}
                         "model" "test-rephrase"})
          {:keys [summary manifest]}
          (run-gate dir {:feature-id "feat-gate-blank-rewrite"
                         :respond (fn [_ _] (node-action-response "refine-brief" :confidence 0.8
                                                                  :rationale "needs clarity"))
                         :rephrase-fn rephrase-fn})]
      (is (= "unresolved" (get summary "status")))
      (is (every? #(re-find #"rephrase returned blank" (get % "reason"))
                  (get summary "unresolved")))
      (is (nil? (get manifest "brief_versions"))
          "no Feature chain is created for a blank rewrite"))))

(deftest refine-brief-unchanged-rewrite-leaves-node-unresolved
  (with-dir [dir]
    (let [rephrase-fn (fn [_cfg node _feedback _evidence]
                        {"brief" (get node "brief")
                         "usage" {"input_tokens" 1 "output_tokens" 1}
                         "model" "test-rephrase"})
          {:keys [summary manifest]}
          (run-gate dir {:feature-id "feat-gate-unchanged-rewrite"
                         :respond (fn [_ _] (node-action-response "refine-brief" :confidence 0.8
                                                                  :rationale "needs clarity"))
                         :rephrase-fn rephrase-fn})]
      (is (= "unresolved" (get summary "status")))
      (is (every? #(re-find #"rephrase returned unchanged" (get % "reason"))
                  (get summary "unresolved")))
      (is (nil? (get manifest "brief_versions"))
          "no Feature chain is created for an unchanged rewrite"))))

(deftest refine-brief-cap-reached-while-threshold-still-failing-leaves-unresolved-with-last-readiness
  (with-dir [dir]
    (let [rephrase-fn (let [counter (atom 0)]
                        (fn [_cfg _node _feedback _evidence]
                          (swap! counter inc)
                          {"brief" (str "Rephrased brief v" @counter)
                           "usage" {"input_tokens" 1 "output_tokens" 1}
                           "model" "test-rephrase"}))
          {:keys [summary manifest]}
          (run-gate dir {:feature-id "feat-gate-cap-threshold"
                         :max-brief-revisions 4
                         :respond (fn [_ _] (node-action-response "refine-brief" :confidence 0.8
                                                                  :rationale "still needs clarity"
                                                                  :retry-budget-choice "5"))
                         :rephrase-fn rephrase-fn})]
      (is (= "unresolved" (get summary "status")))
      (is (= 10 (count (store/brief-decisions manifest)))
          "5 decisions per node (4 resolved + 1 unresolved cap) = 10 total")
      (let [parent-decisions (filter #(= "parent" (get % "node"))
                                     (store/brief-decisions manifest))]
        (is (= 5 (count parent-decisions)) "parent has 5 decisions (4 resolved refine + 1 unresolved cap)")
        (is (every? #(= "resolved" (get % "status")) (take 4 parent-decisions))
            "first 4 parent decisions are resolved")
        (is (= "unresolved" (get (last parent-decisions) "status"))
            "last parent decision is unresolved due to cap")))))

(deftest refine-brief-rephrase-fn-exception-leaves-node-unresolved
  (with-dir [dir]
    (let [rephrase-fn (fn [_cfg _node _feedback _evidence]
                        (throw (ex-info "rephrase router unavailable" {})))
          {:keys [summary]}
          (run-gate dir {:feature-id "feat-gate-rephrase-exception"
                         :respond (fn [_ _] (node-action-response "refine-brief" :confidence 0.8
                                                                  :rationale "needs clarity"))
                         :rephrase-fn rephrase-fn})]
      (is (= "unresolved" (get summary "status")))
      (is (every? #(re-find #"rephrase router" (get % "reason"))
                  (get summary "unresolved"))))))

;; ---------------------------------------------------------------------------
;; Breaking gate with child-count selector

(deftest gate-selector-picks-exact-count-and-passes-to-auto-split
  (with-dir [dir]
    (let [selector-calls (atom [])
          selector (fn [_cfg state]
                     (swap! selector-calls conj state)
                     4)
          backend (fn [request]
                    (let [qs (get request "questions")]
                      (cond
                        (contains? qs "node_action")
                        {"answers" {"node_action" {"choice" (if (= "parent" (get-in request ["node" "id"]))
                                                              "split-node" "route-cheap")
                                                   "confidence" 0.99}
                                    "brief_readiness" {"choice" "ready" "confidence" 0.9}}}
                        (contains? qs "split_review")
                        {"answers" {"split_review" {"choice" "accept-split" "confidence" 0.8
                                                    "rationale" "covers all obligations"}}}
                        :else
                        {"answers" {}})))
          system (assoc (fx/make-system) :decision-backends {"judgment" backend})
          s (store/run-store system dir)
          dag (base-dag)
          routing (fx/routing-for "parent" "after")
          assess-fn (fn [_cfg _node _routing]
                      {"value" 0.85 "basis" "fake assess"
                       "usage" {"input_tokens" 1 "output_tokens" 1}
                       "model" "fake-assessor"})
          summary (gate/run-gate! s system dag routing
                                  {:selector selector
                                   :assess-fn assess-fn
                                   :propose-fn (fn [_ request]
                                                 (let [_node (get-in request ["evidence" "node"])]
                                                   {"children" [{"id" "parent-a" "brief" "a" "writes" ["src/a.clj"] "deps" [] "test_command" "t-a"}
                                                                {"id" "parent-b" "brief" "b" "writes" ["src/b.clj"] "deps" ["parent-a"] "test_command" "t-b"}
                                                                {"id" "parent-c" "brief" "c" "writes" ["src/c.clj"] "deps" ["parent-b"] "test_command" "t-c"}
                                                                {"id" "parent-d" "brief" "d" "writes" ["src/d.clj"] "deps" ["parent-c"] "test_command" "t-parent"}]

                                                    "usage" {"input_tokens" 1 "output_tokens" 1}
                                                    "model" "cheap-planner"}))})]
      (is (= "gated" (get summary "status")))
      (is (= 1 (count @selector-calls)) "selector called once")
      (let [manifest (store/load-manifest (:system s) s)
            entry (first (filter #(= "split-node" (get % "action")) (store/brief-decisions manifest)))]
        (is (some? entry) "split-node decision recorded")
        (is (= "resolved" (get entry "status")) "split resolved")))))

(deftest gate-selector-stop-leaves-node-unresolved-without-proposal
  (with-dir [dir]
    (let [selector (fn [_ _] nil)  ;; stop
          backend (fn [_request]
                    {"answers" {"node_action" {"choice" "split-node" "confidence" 0.99}
                                "brief_readiness" {"choice" "ready" "confidence" 0.9}}})
          system (assoc (fx/make-system) :decision-backends {"judgment" backend})
          s (store/run-store system dir)
          dag (base-dag)
          routing (fx/routing-for "parent" "after")
          assess-fn (fn [_cfg _node _routing]
                      {"value" 0.85 "basis" "fake assess"
                       "usage" {"input_tokens" 1 "output_tokens" 1}
                       "model" "fake-assessor"})
          summary (gate/run-gate! s system dag routing
                                  {:selector selector
                                   :assess-fn assess-fn
                                   :propose-fn (fn [_ _]
                                                 (throw (ex-info "unexpected planner call" {})))})]
      (is (= "unresolved" (get summary "status")))
      (is (some #(= "parent" (get % "node")) (get summary "unresolved")))
      (is (nil? (get (store/load-manifest (:system s) s) "active_revision"))))))

(deftest gate-explicit-max-children-blocks-out-of-range-choice-before-planner
  (with-dir [dir]
    (let [selector-calls (atom [])
          selector (fn [_cfg state]
                     (swap! selector-calls conj state)
                     4)  ;; selector wants 4, but max-children is 3
          backend (fn [_request]
                    {"answers" {"node_action" {"choice" "split-node" "confidence" 0.99}
                                "brief_readiness" {"choice" "ready" "confidence" 0.9}}})
          system (assoc (fx/make-system) :decision-backends {"judgment" backend})
          s (store/run-store system dir)
          dag (base-dag)
          routing (fx/routing-for "parent" "after")
          propose-called (atom false)
          assess-fn (fn [_cfg _node _routing]
                      {"value" 0.85 "basis" "fake assess"
                       "usage" {"input_tokens" 1 "output_tokens" 1}
                       "model" "fake-assessor"})
          summary (gate/run-gate! s system dag routing
                                  {:max-children 3
                                   :selector selector
                                   :assess-fn assess-fn
                                   :propose-fn (fn [_ _]
                                                 (reset! propose-called true)
                                                 {"children" []})})]
      (is (= "unresolved" (get summary "status")))
      (is (false? @propose-called) "no planner call when selector chooses above ceiling")
      (is (nil? (get (store/load-manifest (:system s) s) "active_revision"))))))

(deftest gate-resolves-rewriter-and-assessor-from-the-routing-argument
  (with-dir [dir]
    (let [seen (atom nil)
          backend (fn [_] (node-action-response "route-cheap" :confidence 0.9))
          system (assoc (fx/make-system)
                        :decision-backends {"judgment" backend}
                        :fetch (fn [] ["exec-1"]) :env {})
          s (store/run-store system dir)]
      (gate/run-gate! s system (base-dag) (fx/routing-for "parent" "after")
                      {:assess-fn (fn [cfg _node _routing]
                                    (reset! seen cfg)
                                    {"value" 0.9 "basis" "b" "model" "m"
                                     "usage" {"input_tokens" 1 "output_tokens" 1}})})
      (is (= "exec-1" (:rephrase-model @seen)) "cheapest served model from the gate's routing argument")
      (is (= "exec-1" (:assess-model @seen)) "assessor follows the cheapest rewriter by default"))))

;; ---------------------------------------------------------------------------
;; Exhaustion ladder: retry budget, escalation, and exhaustion
;; ---------------------------------------------------------------------------

;; ---------------------------------------------------------------------------
;; exhaustion ladder

(defn- ladder-gate
  "Gate base-dag where `parent` keeps asking `parent-choice` and `after`
  routes cheap.  The router serves exec-0 (0.01 usd, parent) and exec-1
  (0.05 usd, after), so the ladder is [exec-0 exec-1].  With :parent-model
  \"exec-1\" the two nodes swap models and prices."
  [dir {:keys [parent-choice budget budget-confidence max-escalations split-model max-node-actions
               retries-per-tier parent-model parent-exec]}]
  (let [asks (atom [])
        rephrased (atom [])
        backend (fn [request]
                  (swap! asks conj request)
                  (if (= "parent" (get-in request ["node" "id"]))
                    (node-action-response parent-choice :confidence 0.9 :rationale "unclear"
                                          :readiness-choice "refine"
                                          :retry-budget-choice budget
                                          :retry-budget-confidence budget-confidence)
                    (node-action-response "route-cheap" :confidence 0.9)))
        system (assoc (fx/make-system)
                      :decision-backends {"judgment" backend}
                      :fetch (fn [] ["exec-0" "exec-1"]) :env {})
        s (store/run-store system dir)
        swap? (= "exec-1" parent-model)
        routing (-> (fx/routing-for "parent" "after")
                    (assoc-in ["decisions" "parent" "cost_estimate"] {"status" "estimated" "usd" 0.01 "basis" "t"})
                    (assoc-in ["decisions" "after" "cost_estimate"] {"status" "estimated" "usd" 0.05 "basis" "t"})
                    (cond-> swap?
                      (-> (assoc-in ["decisions" "parent" "exec_model"] "exec-1")
                          (assoc-in ["decisions" "parent" "cost_estimate" "usd"] 0.05)
                          (assoc-in ["decisions" "after" "exec_model"] "exec-0")
                          (assoc-in ["decisions" "after" "cost_estimate" "usd"] 0.01)))
                    (cond-> parent-exec
                      (-> (assoc-in ["decisions" "parent" "exec_model"] parent-exec)
                          (assoc "cheap_execution_candidates" ["exec-0"]))))
        counter (atom 0)
        summary (gate/run-gate! s system (base-dag) routing
                                (cond-> {:max-brief-revisions 20
                                         :assess-fn (fn [_ _ _] {"value" 0.9 "basis" "b" "model" "m"
                                                                 "usage" {"input_tokens" 1 "output_tokens" 1}})
                                         :rephrase-fn (fn [cfg _ _ _]
                                                        (swap! rephrased conj (:rephrase-model cfg))
                                                        {"brief" (str "Rephrased v" (swap! counter inc))
                                                         "usage" {"input_tokens" 1 "output_tokens" 1}
                                                         "model" (:rephrase-model cfg)})}
                                  (some? max-escalations) (assoc :max-escalations max-escalations)
                                  split-model (assoc :split-model split-model)
                                  (some? max-node-actions) (assoc :max-node-actions max-node-actions)
                                  (some? retries-per-tier) (assoc :retries-per-tier retries-per-tier)))
        manifest (store/load-manifest (:system s) s)]
    {:summary summary :manifest manifest :rephrased @rephrased
     :parent (filter #(= "parent" (get % "node")) (decisions manifest))}))

(deftest exhaustion-ladder-budget-is-honoured-then-escalates-and-exhausts
  (with-dir [dir]
    (let [{:keys [summary parent rephrased]} (ladder-gate dir {:parent-choice "refine-brief" :budget "3"})
          escalation (first (filter #(= "escalated" (get % "status")) parent))]
      (is (= "unresolved" (get summary "status")))
      (is (= 6 (count rephrased)) "3 retries at tier 0, 3 more at tier 1")
      (is (= ["exec-0" "exec-0" "exec-0" "exec-1" "exec-1" "exec-1"] rephrased)
          "the rewriter starts on the cheapest served model and moves up with the tier")
      (is (= {"escalated_from" "exec-0" "escalated_to" "exec-1" "tier" 1 "retries_used" 3 "previous_retry_budget" 3}
             (select-keys escalation ["escalated_from" "escalated_to" "tier" "retries_used" "previous_retry_budget"])))
      (is (= "exec-1" (get-in summary ["draft_routing" "decisions" "parent" "exec_model"])))
      (is (re-find #"retry budget exhausted at tier 1"
                   (get (first (filter #(= "parent" (get % "node")) (get summary "unresolved"))) "reason")))
      (is (= ["after"] (get summary "resolved"))))))

(deftest exhaustion-ladder-low-confidence-budget-falls-back-to-3
  (with-dir [dir]
    (let [{:keys [rephrased parent]} (ladder-gate dir {:parent-choice "refine-brief" :budget "5"
                                                       :budget-confidence 0.1 :max-escalations 0})]
      (is (= 3 (count rephrased)) "a budget below the confidence floor falls back to 3")
      (is (= 3 (some #(get % "retry_budget") parent))))))

(deftest exhaustion-ladder-invalid-budget-falls-back-to-3
  (with-dir [dir]
    (let [{:keys [rephrased summary]} (ladder-gate dir {:parent-choice "refine-brief" :budget "9"
                                                        :max-escalations 0})]
      (is (= 3 (count rephrased)) "an out-of-range budget answer is ignored, not fatal")
      (is (re-find #"retry budget exhausted at tier 0"
                   (get-in summary ["unresolved" 0 "reason"]))))))

(deftest fixed-retries-per-tier-overrides-laya-and-walks-cheapest-first
  (with-dir [dir]
    (let [{:keys [rephrased parent summary]}
          (ladder-gate dir {:parent-choice "refine-brief" :budget "3" :retries-per-tier 5})]
      (is (= (concat (repeat 5 "exec-0") (repeat 5 "exec-1")) rephrased)
          "5 rephrases on the cheapest tier, then 5 on the next")
      (is (every? #(= 5 %) (keep #(get % "retry_budget") parent)))
      (is (some #(= "escalated" (get % "status")) parent))
      (is (re-find #"retry budget exhausted at tier 1"
                   (get (first (filter #(= "parent" (get % "node")) (get summary "unresolved"))) "reason"))))))

(deftest fixed-retries-per-tier-keeps-an-explicit-action-cap
  (with-dir [dir]
    (let [{:keys [rephrased]} (ladder-gate dir {:parent-choice "refine-brief" :retries-per-tier 5
                                                :max-node-actions 3})]
      (is (< (count rephrased) 5)))))

(deftest exhaustion-ladder-max-escalations-0-never-escalates
  (with-dir [dir]
    (let [{:keys [parent rephrased]} (ladder-gate dir {:parent-choice "refine-brief" :budget "4"
                                                       :max-escalations 0})]
      (is (= 4 (count rephrased)))
      (is (not-any? #(= "escalated" (get % "status")) parent)))))

(deftest exhaustion-ladder-explicit-split-model-heads-the-ladder
  (with-dir [dir]
    (let [{:keys [rephrased parent]} (ladder-gate dir {:parent-choice "refine-brief" :budget "3"
                                                       :split-model "pinned-model"})]
      (is (= "pinned-model" (first rephrased)) "an explicit --split-model is tier 0")
      (is (= "exec-0" (get (first (filter #(= "escalated" (get % "status")) parent)) "escalated_to"))
          "escalation continues into the served cost-sorted models"))))

(deftest gate-escalation-never-lowers-exec-model
  (with-dir [dir]
    (let [{:keys [summary parent]} (ladder-gate dir {:parent-choice "refine-brief" :budget "3"
                                                     :split-model "pinned-model"
                                                     :parent-model "exec-1"})]
      (is (= "exec-1" (get (first (filter #(= "escalated" (get % "status")) parent)) "escalated_to"))
          "the rewriter moves up a tier; the node keeps its stronger model")
      (is (= "exec-1" (get-in summary ["draft_routing" "decisions" "parent" "exec_model"]))))))

(def ^:private escalated-estimate
  {"status" "unavailable" "usd" nil "reason" "model escalated"})

(defn- gate-escalation [result]
  (first (filter #(= "escalated" (get % "status")) (:parent result))))

(defn- parent-decision [result]
  (get-in result [:summary "draft_routing" "decisions" "parent"]))

(deftest gate-escalation-drops-the-old-models-estimate
  (with-dir [dir]
    (let [result (ladder-gate dir {:parent-choice "refine-brief" :budget "3"})]
      (is (= "exec-1" (get (parent-decision result) "exec_model")))
      (is (= escalated-estimate (get (parent-decision result) "cost_estimate"))))))

(deftest gate-escalation-keeps-a-node-on-the-pinned-model
  (with-dir [dir]
    (let [result (ladder-gate dir {:parent-choice "refine-brief" :budget "3"
                                   :split-model "exec-1" :parent-model "exec-1"})]
      (is (= "exec-1" (get (gate-escalation result) "escalated_to")))
      (is (= "exec-1" (get (parent-decision result) "exec_model")))
      (is (= 0.05 (get-in (parent-decision result) ["cost_estimate" "usd"]))
          "a node that keeps its model keeps its estimate"))))

(deftest gate-escalation-keeps-a-model-the-ladder-does-not-know
  (with-dir [dir]
    (let [result (ladder-gate dir {:parent-choice "refine-brief" :budget "3"
                                   :parent-exec "unlisted-model"})]
      (is (= "unlisted-model" (get (gate-escalation result) "escalated_to")))
      (is (= "unlisted-model" (get (parent-decision result) "exec_model"))))))

(deftest failed-node-escalation-never-returns-to-a-model-it-left
  (with-dir [dir]
    (let [system (assoc (fx/make-system) :env {} :fetch (fn [] ["exec-0" "exec-1"]))
          s (store/run-store system dir)
          routing (-> (fx/routing-for "a" "b")
                      (assoc-in ["decisions" "b" "cost_estimate" "usd"] 0.5)
                      (assoc "cheap_execution_candidates" ["exec-0"]))
          escalate (fn [r] (gate/escalate-failed-node!
                            s system {} (fx/dag-of (fx/node "a" []) (fx/node "b" [])) r
                            {"node_id" "a" "failure_key" "k"}))
          once (escalate routing)]
      (is (= "exec-1" (get-in once ["decisions" "a" "exec_model"])))
      (is (= escalated-estimate (get-in once ["decisions" "a" "cost_estimate"])))
      ;; exec-0 was left, and exec-1 is the top of the ladder.
      (is (nil? (escalate once))))))

(defn- price-memory-setup
  "Three served models, one node each: a=exec-1 (its only price), b=exec-0,
  d=exec-2."
  [dir]
  (let [system (assoc (fx/make-system) :env {} :fetch (fn [] ["exec-0" "exec-1" "exec-2"]))
        s (store/run-store system dir)
        node (fn [r id model usd]
               (-> r
                   (assoc-in ["decisions" id "exec_model"] model)
                   (assoc-in ["decisions" id "cost_estimate" "usd"] usd)))
        routing (-> (fx/routing-for "a" "b" "d")
                    (node "a" "exec-1" 0.5)
                    (node "b" "exec-0" 0.1)
                    (node "d" "exec-2" 2.0)
                    (assoc "cheap_execution_candidates" ["exec-1"]))
        dag (fx/dag-of (fx/node "a" []) (fx/node "b" []) (fx/node "d" []))]
    {:system system :store s :dag dag :routing routing
     :escalate (fn [r id]
                 (gate/escalate-failed-node! s system {} dag r
                                             {"node_id" id "failure_key" id}))}))

(deftest a-model-left-by-escalation-keeps-its-price-for-the-ladder
  (with-dir [dir]
    (let [{:keys [escalate routing]} (price-memory-setup dir)
          once (escalate routing "a")]
      (is (= "exec-2" (get-in once ["decisions" "a" "exec_model"])))
      (is (nil? (escalate once "d")) "exec-1 is cheaper than exec-2, not above it")
      (is (= "exec-1" (get-in (escalate once "b") ["decisions" "b" "exec_model"]))))))

(deftest gate-escalation-remembers-the-price-of-a-left-model
  (with-dir [dir]
    (let [{:keys [system store dag routing escalate]} (price-memory-setup dir)
          once (escalate routing "a")
          briefs (atom 0)
          backend (fn [_] (node-action-response "refine-brief" :confidence 0.9 :rationale "unclear"
                                                :readiness-choice "refine"))
          summary (gate/run-gate!
                   store (assoc system :decision-backends {"judgment" backend}) dag once
                   {:node-ids ["d"]
                    :retries-per-tier 1
                    :activate? false
                    :assess-fn (fn [_ _ _] {"value" 0.1 "basis" "low" "model" "m"})
                    :rephrase-fn (fn [_ _ _ _] {"brief" (str "rewritten " (swap! briefs inc))})})]
      (is (= "exec-2" (get-in summary ["draft_routing" "decisions" "d" "exec_model"]))))))

(deftest gate-only-escalation-writes-the-left-models-price
  (with-dir [dir]
    (let [{:keys [manifest]} (ladder-gate dir {:parent-choice "refine-brief" :budget "3"})]
      (is (= {"exec-0" 0.01} (get manifest "left_model_prices"))))))

(deftest a-left-model-keeps-its-lowest-price
  (with-dir [dir]
    (let [s (store/run-store (fx/make-system) dir)]
      (doseq [usd [0.5 0.9 0.3 0.7]]
        (#'gate/remember-price! (:system s) s {"exec_model" "x" "cost_estimate" {"usd" usd}} "y"))
      (is (= {"x" 0.3} (get (store/load-manifest (:system s) s) "left_model_prices"))))))

(deftest pinned-rewriter-exec-ladder-uses-left-prices
  (with-dir [dir]
    (let [{:keys [system store dag routing escalate]} (price-memory-setup dir)
          once (escalate routing "a")
          briefs (atom 0)
          backend (fn [_] (node-action-response "refine-brief" :confidence 0.9 :rationale "unclear"
                                                :readiness-choice "refine"))
          summary (gate/run-gate!
                   store (assoc system :decision-backends {"judgment" backend}) dag once
                   {:node-ids ["d"]
                    :split-model "exec-2"
                    :retries-per-tier 1
                    :activate? false
                    :assess-fn (fn [_ _ _] {"value" 0.1 "basis" "low" "model" "m"})
                    :rephrase-fn (fn [_ _ _ _] {"brief" (str "rewritten " (swap! briefs inc))})})]
      (is (= "exec-2" (get-in summary ["draft_routing" "decisions" "d" "exec_model"]))
          "exec-1 keeps its left price, so it ranks below exec-2"))))

(deftest node-failure-escalation-skips-a-left-model-that-now-ranks-above
  (with-dir [dir]
    (let [system (assoc (fx/make-system) :env {} :fetch (fn [] ["exec-0" "exec-1"]))
          s (store/run-store system dir)
          routing (-> (fx/routing-for "a" "b")
                      (assoc-in ["decisions" "b" "cost_estimate" "usd"] 0.5)
                      (assoc "cheap_execution_candidates" ["exec-0"]))
          escalate (fn [r] (gate/escalate-failed-node!
                            s system {} (fx/dag-of (fx/node "a" []) (fx/node "b" [])) r
                            {"node_id" "a" "failure_key" "k"}))
          once (escalate routing)]
      (is (= "exec-1" (get-in once ["decisions" "a" "exec_model"])))
      ;; A later estimate prices exec-1 below the price a left exec-0 at.
      (is (nil? (escalate (assoc-in once ["decisions" "b" "cost_estimate" "usd"] 0.05)))))))

(deftest gate-escalation-skips-the-elected-revisor
  (doseq [[options expected] [[{} "exec-1"]
                              [{:revisor-model ""} "exec-1"]
                              [{:revisor-model "exec-1"} "exec-2"]]]
    (with-dir [dir]
      (let [{:keys [system store dag routing]} (price-memory-setup dir)
            briefs (atom 0)
            backend (fn [_] (node-action-response "refine-brief" :confidence 0.9 :rationale "unclear"
                                                  :readiness-choice "refine"))
            summary (gate/run-gate!
                     store (assoc system :decision-backends {"judgment" backend}) dag routing
                     (merge options
                            {:node-ids ["b"]
                             :retries-per-tier 1
                             :max-escalations 1
                             :activate? false
                             :assess-fn (fn [_ _ _] {"value" 0.1 "basis" "low" "model" "m"})
                             :rephrase-fn (fn [_ _ _ _] {"brief" (str "rewritten " (swap! briefs inc))})}))]
        (is (= expected (get-in summary ["draft_routing" "decisions" "b" "exec_model"]))
            (pr-str options))))))

(deftest node-failure-escalation-skips-the-elected-revisor
  (doseq [[options expected] [[{} "exec-1"]
                              [{:revisor-model ""} "exec-1"]
                              [{:revisor-model "exec-1"} "exec-2"]]]
    (with-dir [dir]
      (let [{:keys [system store dag routing]} (price-memory-setup dir)
            moved (gate/escalate-failed-node! store system options dag routing
                                              {"node_id" "b" "failure_key" "k"})]
        (is (= expected (get-in moved ["decisions" "b" "exec_model"])) (pr-str options))))))

(deftest escalations-used-ignores-same-model-moves
  (let [move (fn [node from to] {"node" node "status" "escalated"
                                 "escalated_from" from "escalated_to" to})]
    (is (= 1 (gate/escalations-used [(move "n" "a" "a")
                                     (move "n" "a" "c")
                                     (move "other" "a" "c")
                                     {"node" "n" "status" "resolved"}]
                                    "n")))))

(deftest action-cap-bounds-retries-within-one-node
  (with-dir [dir]
    (let [{:keys [summary rephrased]} (ladder-gate dir {:parent-choice "refine-brief"
                                                        :budget "3" :max-node-actions 1})]
      (is (= 1 (get summary "asks")))
      (is (= 1 (count rephrased)))
      (is (= #{"parent" "after"} (set (map #(get % "node") (get summary "unresolved")))))
      (is (every? #(= "gate iteration limit exhausted" (get % "reason"))
                  (get summary "unresolved"))))))

(deftest resumed-exhausted-tier-does-not-spend-another-retry
  (with-dir [dir]
    (let [opts {:parent-choice "refine-brief" :budget "3" :max-escalations 0}
          first-run (ladder-gate dir opts)
          resumed (ladder-gate dir opts)]
      (is (= 3 (count (:rephrased first-run))))
      (is (empty? (:rephrased resumed)))
      (is (= "unresolved" (get-in resumed [:summary "status"])))
      (is (re-find #"retry budget exhausted at tier 0"
                   (get-in resumed [:summary "unresolved" 0 "reason"]))))))

(deftest router-system-prompts-are-non-blank
  ;; (def x "text""") makes "text" the docstring and binds x to "".
  (doseq [v [#'gate/assess-system-prompt #'gate/rephrase-system-prompt]]
    (is (string? @v))
    (is (re-find #"JSON object" @v) (str v " carries its prompt text, not an empty string"))))

(deftest rephrase-prompt-forbids-echoing-the-brief
  ;; Cheap rewriters echoed long briefs verbatim when the feedback was only a
  ;; low success probability (gate-r1 campaign, 2026-12-05).
  (is (re-find #"(?i)never\s+return\s+the\s+brief\s+unchanged" @#'gate/rephrase-system-prompt))
  (is (re-find #"(?i)acceptance\s+checks" @#'gate/rephrase-system-prompt)))

(deftest low-confidence-act-policy-rephrases-until-the-budget-then-stops
  (with-dir [dir]
    (let [{:keys [summary manifest]}
          (run-gate dir {:feature-id "feat-gate-low-confidence-act"
                         :max-brief-revisions 4
                         :assess-fn (fn [_ _ _] {"value" 0.4 "basis" "vague outcome"
                                                 "usage" {"input_tokens" 1 "output_tokens" 1}
                                                 "model" "fake-assessor"})
                         :respond (fn [_ _] (node-action-response "route-cheap" :confidence 0.2
                                                                  :readiness-choice "refine"
                                                                  :readiness-confidence 0.2))})
          entries (filter #(= "parent" (get % "node")) (decisions manifest))]
      (is (= "unresolved" (get summary "status")))
      (is (= 3 (count (filter #(and (get % "retry") (= "resolved" (get % "status"))) entries)))
          "three low-confidence rephrases are charged to the default budget")
      (is (every? #(get % "low_confidence") (filter #(get % "retry") entries)))
      (is (some #(re-find #"retry budget exhausted at tier 0" (str (get % "reason")))
                (get summary "unresolved"))
          "no served ladder model in the fixture, so the node stops instead of escalating"))))

;; ---------------------------------------------------------------------------
;; calibrated gate: a low-confidence judgment confirmed by a cheap judge model

(defn- low-conf-kev [_ _]
  (node-action-response "route-cheap" :confidence 0.3
                        :readiness-choice "ready" :readiness-confidence 0.3))

(defn- confirm-answer [choice p]
  (fn [_cfg _node _questions]
    {"answers" {"node_action" {"choice" choice "probability" p}}
     "usage" {"input_tokens" 1 "output_tokens" 1}
     "model" "fake-judge"}))

(defn- assess-low-until-rephrased
  "0.3 for an original brief, 0.85 once the brief has been rephrased."
  [_ node _]
  {"value" (if (str/starts-with? (or (get node "brief") "") "Rephrased") 0.85 0.3)
   "basis" "noisy"
   "usage" {"input_tokens" 1 "output_tokens" 1}
   "model" "fake-assessor"})

(deftest confirmed-route-cheap-below-success-threshold-rephrases-first
  (with-dir [dir]
    (let [{:keys [summary manifest]}
          (run-gate dir {:feature-id "feat-gate-confirm-low-p"
                         :assess-fn assess-low-until-rephrased
                         :respond low-conf-kev
                         :confirm-threshold 0.8
                         :confirm-fn (confirm-answer "route-cheap" 0.9)})
          ds (decisions manifest)]
      (is (= "gated" (get summary "status")))
      (is (some #(contains? % "rephrase_usage") ds)
          "a judge agreeing with route-cheap must not bypass a 0.3 success estimate")
      (is (every? #(<= 0.7 (get % "probability_success"))
                  (filter #(and (= "resolved" (get % "status"))
                                (not (contains? % "rephrase_usage")))
                          ds))))))

(deftest judge-recommended-split-breaks-a-low-success-node
  (with-dir [dir]
    (let [{:keys [summary proposals]}
          (run-gate dir {:feature-id "feat-gate-judge-split"
                         :assess-fn (fn [_ node _]
                                      {"value" (if (re-find #"half" (or (get node "brief") "")) 0.85 0.2)
                                       "basis" "too broad"
                                       "usage" {"input_tokens" 1 "output_tokens" 1}
                                       "model" "fake-assessor"})
                         :respond (fn [kind req]
                                    (if (= kind :split-review)
                                      (split-review-response "accept-split" :confidence 0.9)
                                      (low-conf-kev kind req)))
                         :confirm-threshold 0.8
                         :confirm-fn (fn [cfg node qs]
                                       ((confirm-answer (if (re-find #"half" (or (get node "brief") ""))
                                                          "route-cheap" "split-node") 0.9)
                                        cfg node qs))})]
      (is (seq proposals) "a confident judge split recommendation breaks the node")
      (is (= "gated" (get summary "status"))))))

(deftest exhausted-rephrases-fall-back-to-a-split
  (with-dir [dir]
    (let [{:keys [proposals]}
          (run-gate dir {:feature-id "feat-gate-rephrase-then-split"
                         :max-brief-revisions 1
                         :assess-fn (fn [_ node _]
                                      {"value" (if (re-find #"half" (or (get node "brief") "")) 0.85 0.2)
                                       "basis" "too broad"
                                       "usage" {"input_tokens" 1 "output_tokens" 1}
                                       "model" "fake-assessor"})
                         :respond (fn [kind req]
                                    (if (= kind :split-review)
                                      (split-review-response "accept-split" :confidence 0.9)
                                      (low-conf-kev kind req)))
                         :confirm-threshold 0.8
                         :confirm-fn (confirm-answer "route-cheap" 0.9)})]
      (is (seq proposals) "when rephrasing cannot lift probability_success the node is broken"))))

(deftest low-confidence-route-cheap-confirmed-by-judge-resolves
  (with-dir [dir]
    (let [{:keys [summary manifest]}
          (run-gate dir {:feature-id "feat-gate-confirm"
                         :assess-fn (fn [_ _ _] {"value" 0.85 "basis" "ok"
                                                 "usage" {"input_tokens" 1 "output_tokens" 1}
                                                 "model" "fake-assessor"})
                         :respond low-conf-kev
                         :confirm-threshold 0.8
                         :confirm-fn (confirm-answer "route-cheap" 0.9)})
          resolved (filter #(= "resolved" (get % "status")) (decisions manifest))]
      (is (= "gated" (get summary "status")))
      (is (= 2 (count resolved)))
      (is (every? #(= {"model" "fake-judge" "choice" "route-cheap" "probability" 0.9
                       "threshold" 0.8 "agrees" true}
                      (dissoc (get % "confirmation") "usage"))
                  resolved)))))

(deftest low-confidence-judge-disagreement-does-not-resolve
  (with-dir [dir]
    (let [{:keys [summary manifest]}
          (run-gate dir {:feature-id "feat-gate-confirm-disagree"
                         :assess-fn (fn [_ _ _] {"value" 0.3 "basis" "noisy"
                                                 "usage" {"input_tokens" 1 "output_tokens" 1}
                                                 "model" "fake-assessor"})
                         :respond low-conf-kev
                         :confirm-threshold 0.8
                         :confirm-fn (confirm-answer "refine-brief" 0.95)})]
      (is (= "unresolved" (get summary "status")))
      (is (some #(false? (get-in % ["confirmation" "agrees"])) (decisions manifest))))))

(deftest low-confidence-judge-below-threshold-does-not-resolve
  (with-dir [dir]
    (let [{:keys [summary]}
          (run-gate dir {:feature-id "feat-gate-confirm-weak"
                         :assess-fn (fn [_ _ _] {"value" 0.3 "basis" "noisy"
                                                 "usage" {"input_tokens" 1 "output_tokens" 1}
                                                 "model" "fake-assessor"})
                         :respond low-conf-kev
                         :confirm-threshold 0.8
                         :confirm-fn (confirm-answer "route-cheap" 0.7)})]
      (is (= "unresolved" (get summary "status"))))))

(deftest no-confirm-threshold-keeps-the-old-low-confidence-path
  (with-dir [dir]
    (let [called (atom 0)
          {:keys [summary]}
          (run-gate dir {:feature-id "feat-gate-confirm-off"
                         :assess-fn (fn [_ _ _] {"value" 0.3 "basis" "noisy"
                                                 "usage" {"input_tokens" 1 "output_tokens" 1}
                                                 "model" "fake-assessor"})
                         :respond low-conf-kev
                         :confirm-fn (fn [& _] (swap! called inc) nil)})]
      (is (= "unresolved" (get summary "status")))
      (is (zero? @called)))))

;; ---------------------------------------------------------------------------
;; next-action branches: `answer` is the first judgment on "parent"; every
;; later ask passes, so the first ledger entry shows the branch taken

(defn- run-branch [dir answer probability options]
  (let [feedbacks (atom [])
        first-ask? (atom true)
        result (run-gate
                dir
                (merge {:assess-fn (fn [_ node _]
                                     {"value" (if (= parent-brief (get node "brief")) probability 0.9)
                                      "basis" "too vague"
                                      "model" "fake-assessor"})
                        :rephrase-fn (fn [_ _ feedback _]
                                       (swap! feedbacks conj feedback)
                                       {"brief" "Rephrased brief" "model" "fake-rephrase"})
                        :respond (fn [kind request]
                                   (cond
                                     (= :split-review kind)
                                     (split-review-response "accept-split" :confidence 0.9)
                                     (and (= "parent" (get-in request ["node" "id"]))
                                          (compare-and-set! first-ask? true false))
                                     answer
                                     :else (node-action-response "route-cheap" :confidence 0.9)))}
                       options))]
    (assoc result
           :feedbacks @feedbacks
           :entries (filterv #(= "parent" (get % "node")) (decisions (:manifest result))))))

(def ^:private shortfall "Probability of success is 40%, below the 70% threshold: too vague")

(deftest confident-route-cheap-below-the-threshold-follows-brief-readiness
  (let [answer #(node-action-response "route-cheap" :confidence 0.9 :readiness-choice %)]
    (doseq [[response feedback]
            [[(assoc-in (answer "refine") ["answers" "brief_readiness" "rationale"] "name the file")
              "name the file"]
             [(answer "refine") "brief_readiness suggests refinement"]
             [(answer "ready") shortfall]]]
      (with-dir [dir]
        (let [{:keys [summary feedbacks proposals entries]} (run-branch dir response 0.4 {})]
          (is (= "gated" (get summary "status")))
          (is (= [feedback] feedbacks))
          (is (empty? proposals))
          (is (= [false true] (map #(get % "threshold_passed") entries))))))
    (with-dir [dir]
      (let [{:keys [feedbacks proposals entries]} (run-branch dir (answer "split") 0.4 {})]
        (is (= [1 []] [(count proposals) feedbacks]))
        (is (not (contains? (first entries) "low_confidence")))))))

(deftest low-confidence-with-a-passed-threshold-resolves-without-the-judge
  (with-dir [dir]
    (let [called (atom 0)
          {:keys [summary entries]}
          (run-branch dir (node-action-response "refine-brief" :confidence 0.2) 0.9
                      {:confirm-threshold 0.8
                       :confirm-fn (fn [& _] (swap! called inc) nil)})]
      (is (= "gated" (get summary "status")))
      (is (zero? @called))
      (is (= [["refine-brief" "resolved" true]]
             (map (juxt #(get % "action") #(get % "status") #(get % "low_confidence")) entries))))))

(deftest low-confidence-leaning-to-a-split-splits
  (doseq [answer [(node-action-response "split-node" :confidence 0.2)
                  (node-action-response "route-cheap" :confidence 0.2 :readiness-choice "split")]]
    (with-dir [dir]
      (let [{:keys [proposals feedbacks entries]} (run-branch dir answer 0.4 {})]
        (is (= [1 []] [(count proposals) feedbacks]))
        (is (true? (get (first entries) "low_confidence")))))))

(deftest low-confidence-rephrase-carries-the-rationale-and-the-shortfall
  (doseq [[rationale feedback] [["too broad" (str "too broad " shortfall)] [nil shortfall]]]
    (with-dir [dir]
      (is (= [feedback]
             (:feedbacks (run-branch dir (node-action-response "route-cheap" :confidence 0.2
                                                               :rationale rationale)
                                     0.4 {})))))))

(deftest a-failing-judge-never-confirms
  (with-dir [dir]
    (let [{:keys [feedbacks entries]}
          (run-branch dir (node-action-response "route-cheap" :confidence 0.2 :readiness-confidence 0.3) 0.9
                      {:confirm-threshold 0.8
                       :confirm-fn (fn [& _] (throw (ex-info "judge down" {})))})]
      (is (= 1 (count feedbacks)))
      (is (= [false "judge down"]
             (map #(get-in (first entries) ["confirmation" %]) ["agrees" "error"]))))))

(deftest a-missing-confidence-defers-once-then-asks-again
  (with-dir [dir]
    (let [{:keys [summary entries]} (run-branch dir (node-action-response "route-cheap") 0.9 {})]
      (is (= "gated" (get summary "status")))
      (is (= [["deferred" "low-confidence judgment"] ["resolved" nil]]
             (map (juxt #(get % "status") #(get % "reason")) entries))))))

(deftest an-invalid-assessment-leaves-the-node-unresolved-before-any-ask
  (with-dir [dir]
    (let [{:keys [entries asks]} (run-branch dir nil 7 {})]
      (is (= ["unresolved"] (map #(get % "status") entries)))
      (is (re-find #"invalid assessment for node parent" (get (first entries) "reason")))
      (is (not-any? #(= "parent" (get-in % ["node" "id"])) asks)))))

;; ---------------------------------------------------------------------------
;; price bands: seeded rewriter pick within the cheapest band

(defn- band-gate
  "Like ladder-gate, but the router serves exec-0 (0.0100), exec-2 (0.0105)
  and exec-1 (0.05): at a 10% band the ladder is [[exec-0 exec-2] [exec-1]]."
  [dir {:keys [budget max-escalations rephrase-model verifier]}]
  (let [rephrased (atom [])
        backend (fn [request]
                  (if (= "parent" (get-in request ["node" "id"]))
                    (node-action-response "refine-brief" :confidence 0.9 :rationale "unclear"
                                          :readiness-choice "refine" :retry-budget-choice budget)
                    (node-action-response "route-cheap" :confidence 0.9)))
        system (assoc (fx/make-system)
                      :decision-backends {"judgment" backend}
                      :fetch (fn [] ["exec-0" "exec-1" "exec-2"]) :env {})
        s (store/run-store system dir)
        dag (update (base-dag) "nodes" conj {"id" "side" "deps" [] "writes" ["other"]
                                             "brief" "side work" "test_command" "t-side"})
        routing (-> (fx/routing-for "parent" "after" "side")
                    (assoc-in ["decisions" "parent" "cost_estimate"] {"status" "estimated" "usd" 0.01 "basis" "t"})
                    (assoc-in ["decisions" "after" "cost_estimate"] {"status" "estimated" "usd" 0.05 "basis" "t"})
                    (assoc-in ["decisions" "side" "exec_model"] "exec-2")
                    (assoc-in ["decisions" "side" "cost_estimate"] {"status" "estimated" "usd" 0.0105 "basis" "t"})
                    (cond-> verifier (assoc "verification_model" verifier)))
        counter (atom 0)
        summary (gate/run-gate! s system dag routing
                                (cond-> {:max-brief-revisions 20
                                         :price-band 0.10
                                         :assess-fn (fn [_ _ _] {"value" 0.9 "basis" "b" "model" "m"
                                                                 "usage" {"input_tokens" 1 "output_tokens" 1}})
                                         :rephrase-fn (fn [cfg _ _ _]
                                                        (swap! rephrased conj (:rephrase-model cfg))
                                                        {"brief" (str "Rephrased v" (swap! counter inc))
                                                         "usage" {"input_tokens" 1 "output_tokens" 1}
                                                         "model" (:rephrase-model cfg)})}
                                  (some? max-escalations) (assoc :max-escalations max-escalations)
                                  rephrase-model (assoc :rephrase-model rephrase-model)))
        manifest (store/load-manifest (:system s) s)]
    {:summary summary :rephrased @rephrased :decisions (decisions manifest)}))

(deftest band-pick-is-recorded-and-within-the-cheapest-band
  (with-dir [dir]
    (let [{:keys [rephrased decisions]} (band-gate dir {:budget "3" :max-escalations 0})
          picks (keep #(get % "model_pick") decisions)]
      (is (= 3 (count rephrased)))
      (is (every? #{"exec-0" "exec-2"} rephrased) "tier 0 rewriter comes from the cheapest band")
      (is (seq picks))
      (is (every? #(= ["exec-0" "exec-2"] (get % "band")) picks))
      (is (every? #(= 0.1 (get % "band_pct")) picks))
      (is (every? #(integer? (get % "seed")) picks))
      (is (every? #(= "cost_estimate" (get % "price_source")) picks))
      (is (every? #(contains? #{"exec-0" "exec-2"} (get % "chosen")) picks)))))

(deftest confirm-judge-model-is-the-band-pick
  (let [tier-cfg @#'gate/tier-cfg
        base {:seed-salt "feat" :pinned-roles #{:confirm-model} :price-band 0.1
              :confirm-model "pinned-judge"}
        ;; tiers [a b] [c]
        ladder (model-ladder/build
                {:fetch (fn [] ["a" "b" "c"]) :env {}}
                {"verification_model" "verifier"
                 "decisions" {"1" {"exec_model" "a" "cost_estimate" {"usd" 0.1}}
                              "2" {"exec_model" "b" "cost_estimate" {"usd" 0.105}}
                              "3" {"exec_model" "c" "cost_estimate" {"usd" 0.2}}}}
                {:price-band 0.1})
        t0 (tier-cfg base ladder 0 "n" 0)
        t1 (tier-cfg base ladder 1 "n" 0)
        free (tier-cfg (assoc base :pinned-roles #{}) ladder 0 "n" 0)]
    (is (= "pinned-judge" (:confirm-model t0)) "an explicit judge pins tier 0")
    (is (= "c" (:confirm-model t1)) "escalation moves the judge to the next band")
    (is (contains? #{"a" "b"} (:confirm-model free)))
    (is (= (:rephrase-model free) (:confirm-model free)) "one seeded pick per node/tier/retry")))

(deftest band-pick-is-reproducible-for-the-same-seed
  (let [a (with-dir [dir] (:rephrased (band-gate dir {:budget "3" :max-escalations 0})))
        b (with-dir [dir] (:rephrased (band-gate dir {:budget "3" :max-escalations 0})))]
    (is (= a b))))

(deftest band-escalation-sets-exec-model-to-the-next-band-head
  (with-dir [dir]
    (let [{:keys [summary rephrased decisions]} (band-gate dir {:budget "3" :max-escalations 1})
          escalation (first (filter #(= "escalated" (get % "status")) decisions))]
      (is (= "exec-1" (get escalation "escalated_to")))
      (is (string? (get-in summary ["draft_routing" "decisions" "parent" "exec_model"])))
      (is (= "exec-1" (get-in summary ["draft_routing" "decisions" "parent" "exec_model"])))
      (is (= ["exec-1" "exec-1" "exec-1"] (subvec rephrased 3))))))

(deftest band-escalation-never-moves-exec-onto-the-verifier
  (with-dir [dir]
    (let [{:keys [summary decisions]} (band-gate dir {:budget "3" :max-escalations 1 :verifier "exec-1"})]
      (is (not-any? #(= "exec-1" (get % "escalated_to")) decisions))
      (is (not-any? #(= "verification_model must differ from every execution model" (get % "reason"))
                    decisions))
      (is (not= "exec-1" (get-in summary ["draft_routing" "decisions" "parent" "exec_model"]))))))

(deftest band-explicit-rephrase-model-pins-tier-zero
  (with-dir [dir]
    (let [{:keys [rephrased]} (band-gate dir {:budget "3" :max-escalations 0 :rephrase-model "pinned"})]
      (is (= ["pinned" "pinned" "pinned"] rephrased)))))

;; -------------------------------------------------------------------------
;; Parallel-shard tests
;; -------------------------------------------------------------------------

(deftest batch-nodes-partitions-into-shards
  (is (= [[1 2] [3 4] [5]] (gate/batch-nodes [1 2 3 4 5] 2)))
  (is (= [] (gate/batch-nodes [] 4)))
  (is (= [[1]] (gate/batch-nodes [1] 10))))

(deftest parallel-shard-processes-nodes-concurrently
  (with-dir [dir]
    (let [respond (fn [_ _] (node-action-response "route-cheap" :confidence 0.9))
          {:keys [summary]}
          (run-gate dir {:shard-size 2
                         :respond respond
                         :feature-id "feat-parallel-shard"})]
      (is (= "gated" (get summary "status")))
      (is (= ["parent" "after"] (get summary "resolved")))
      (is (contains? summary :parallelism))
      (is (contains? (:parallelism summary) :concurrent-batches))
      (is (contains? (:parallelism summary) :ms-elapsed)))))

(deftest run-gate-parallel!-returns-focused-metrics
  (with-dir [dir]
    (let [respond (fn [_ _] (node-action-response "route-cheap" :confidence 0.9))
          {:keys [summary]}
          (run-gate dir {:shard-size 2
                         :respond respond
                         :feature-id "feat-parallel-metrics"})]
      (is (contains? summary :parallelism))
      (is (contains? (:parallelism summary) :concurrent-batches))
      (is (contains? (:parallelism summary) :ms-elapsed)))))

(deftest shard-1-reproduces-the-serial-result
  (with-dir [dir]
    (let [serial (run-gate dir {:respond (fn [_ _] (node-action-response "route-cheap" :confidence 0.9))
                                :feature-id "feat-shard1-a"})
          sharded (run-gate dir {:shard-size 1
                                 :respond (fn [_ _] (node-action-response "route-cheap" :confidence 0.9))
                                 :feature-id "feat-shard1-b"})]
      (is (= (dissoc (:summary serial) :parallelism)
             (dissoc (:summary sharded) :parallelism)))
      (is (= (:asks serial) (:asks sharded))))))

(deftest shard-4-speeds-up-slow-asks
  (with-dir [dir]
    (let [respond (fn [_] (Thread/sleep 100)
                    (node-action-response "route-cheap" :confidence 0.9))
          system (assoc (fx/make-system)
                        :decision-backends {"judgment" respond})
          s (store/run-store system dir)
          dag {"nodes" (vec (for [i (range 4)]
                              {"id" (str "n" i) "deps" [] "writes" [(str "w" i)]
                               "brief" "do it" "test_command" (str "t" i)}))}
          routing {"dispatch_mode" "serial" "verification_model" "v"
                   "decisions" (into {} (for [i (range 4)]
                                          [(str "n" i) {"exec_model" (str "exec-" i)}]))}
          t0 (System/currentTimeMillis)
          summary (gate/run-gate! s system dag routing {:shard-size 4})
          elapsed (- (System/currentTimeMillis) t0)]
      (is (= "gated" (get summary "status")))
      (is (= ["n0" "n1" "n2" "n3"] (get summary "resolved")))
      (is (= 1 (:concurrent-batches (:parallelism summary)))
          "4 slow nodes at :shard-size 4 run as one batch")
      (is (< elapsed 250)
          (str "one 4-node shard beats the serial 4x100ms floor: " elapsed "ms")))))

(deftest shard-results-are-deterministic
  (with-dir [dir]
    (let [run-once (fn [n]
                     (:summary (run-gate dir {:shard-size 2
                                              :respond (fn [_ _] (node-action-response "route-cheap" :confidence 0.9))
                                              :feature-id (str "feat-det-" n)})))
          summaries (mapv #(dissoc (run-once %) :parallelism) (range 5))]
      (is (= 1 (count (distinct summaries)))
          "5 repeated shard runs produce identical output"))))

(deftest run-gate-parallel!-defaults-to-shard-4
  (with-dir [dir]
    (let [system (assoc (fx/make-system)
                        :decision-backends
                        {"judgment" (fn [_] (node-action-response "route-cheap" :confidence 0.9))})
          s (store/run-store system dir)
          dag {"nodes" (vec (for [i (range 5)]
                               {"id" (str "n" i) "deps" [] "writes" [(str "w" i)]
                                "brief" "do it" "test_command" (str "t" i)}))}
          routing {"dispatch_mode" "serial" "verification_model" "v"
                    "decisions" (into {} (for [i (range 5)]
                                           [(str "n" i) {"exec_model" (str "exec-" i)}]))}
          summary (gate/run-gate-parallel! s system dag routing {})]
      (is (= "gated" (get summary "status")))
      (is (= 2 (:concurrent-batches (:parallelism summary)))
          "5 nodes through a default shard-4 gate make 2 batches (4+1)"))))

(deftest max-node-actions-is-honored-across-a-shard
  (with-dir [dir]
    (let [system (assoc (fx/make-system)
                        :decision-backends
                        {"judgment" (fn [_] (node-action-response "route-cheap" :confidence 0.9))})
          s (store/run-store system dir)
          dag {"nodes" (vec (for [i (range 4)]
                              {"id" (str "n" i) "deps" [] "writes" [(str "w" i)]
                               "brief" "do it" "test_command" (str "t" i)}))}
          routing {"dispatch_mode" "serial" "verification_model" "v"
                   "decisions" (into {} (for [i (range 4)]
                                          [(str "n" i) {"exec_model" (str "exec-" i)}]))}
          summary (gate/run-gate! s system dag routing {:shard-size 4
                                                        :max-node-actions 2})]
      (is (= "unresolved" (get summary "status")))
      (is (= ["n0" "n1"] (get summary "resolved"))
          "the shard shrinks to the remaining budget instead of overrunning it")
      (is (= 2 (get summary "asks")))
      (is (= ["n2" "n3"] (mapv #(get % "node") (get summary "unresolved")))
          "the nodes past the cap are exhausted in queue order, unasked"))))

(defn- gate-over-http
  "Gate `parent` with the default chat functions.  `serve` maps [kind nth-call]
  to a reply content, a response map or a Throwable.  Returns the sleeps and
  the printed summary and manifest."
  [dir action serve options]
  (let [system (-> (fx/make-system)
                   (dissoc :gate-fns)
                   (assoc :decision-backends {"judgment" (fn [_] action)}))
        s (store/run-store system dir)
        calls (atom {})
        sleeps (atom [])
        http (fn [request]
               (let [prompt (get-in (json/read-str (:body request)) ["messages" 0 "content"])
                     kind (cond (str/includes? prompt "estimate the probability") :assess
                                (str/includes? prompt "strict judge") :confirm
                                :else :rephrase)
                     reply (serve kind (get (swap! calls update kind (fnil inc 0)) kind))]
                 (cond (instance? Throwable reply) (throw reply)
                       (:status reply) reply
                       :else {:status 200 :body (json/write-str {"choices" [{"message" {"content" (json/write-str reply)}}]})})))
        summary (gate/run-gate! s system (update (base-dag) "nodes" subvec 0 1)
                                (update-in (fx/routing-for "parent") ["decisions" "parent"] dissoc "assessment")
                                (merge {:assess-model "m" :rephrase-model "r" :http http
                                        :sleep-fn #(swap! sleeps conj %)} options))]
    {:summary summary :sleeps @sleeps
     :text (pr-str summary (store/load-manifest (:system s) s))}))

(deftest gate-chats-retry-and-resolve
  (with-dir [dir]
    (let [{:keys [summary sleeps]}
          (gate-over-http dir (node-action-response "route-cheap" :confidence 0.95)
                          (fn [_ n] (if (= n 1) {:status 503 :body ""} {"value" 0.9 "basis" "b"})) {})]
      (is (= ["parent"] (get summary "resolved")))
      (is (= [5000] sleeps)))))

(deftest gate-chat-failures-are-recorded-without-the-key
  (doseq [[broken action options]
          [[:assess (node-action-response "route-cheap" :confidence 0.95) {}]
           [:rephrase (node-action-response "refine-brief" :confidence 0.95 :rationale "vague") {}]
           [:confirm (node-action-response "route-cheap" :confidence 0.3)
            {:confirm-model "j" :confirm-threshold 0.8}]]]
    (with-dir [dir]
      (let [key "plain-key-value"
            {:keys [text]} (gate-over-http dir action
                                           (fn [kind _] (if (= kind broken) (ex-info (str "bad " key) {:header key})
                                                            {"value" 0.5 "basis" "b"}))
                                           (assoc options :api-key key))]
        (is (str/includes? text "split router request failed: bad [REDACTED]") (str broken))
        (is (not (str/includes? text key)) (str broken))))))
