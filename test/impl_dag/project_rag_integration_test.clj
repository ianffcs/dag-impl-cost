(ns impl-dag.project-rag-integration-test
  (:require [clojure.test :refer [deftest is]]
            [clojure.set :as set]
            [clojure.data.json :as json]
            [clojure.string :as str]
            [impl-dag.adaptive-fixtures :as fx]
            [impl-dag.auto-split :as auto]
            [impl-dag.breaking-gate :as gate]
            [impl-dag.budget-sizing :as budgets]
            [impl-dag.decision-backends :as backends]
            [impl-dag.questions :as questions]
            [impl-dag.run-store :as store]
            [impl-dag.system :as system]))

(defn- context-of [request]
  (let [state (or (get request "state") (:state request) request)]
    (some (fn [[key value]]
            (when (and (str/starts-with? (name key) "project_rag")
                       (map? value) (contains? value "status")) value)) state)))

(defn- seed-project! [root marker]
  (fx/write-file! (str root "/src/core.clj")
                  (str "(ns project.core)\n;; child_count max-children " marker
                       "\n{:api-key \"private-provider-canary\"}\n")))

(deftest production-construction-binds-root-refreshes-cache-and-bounds-state
  (fx/with-temp-dir
    (fn [root]
      (let [captured (atom [])
            adapter (fn [request] (swap! captured conj request) {"actual" true})
            _ (seed-project! root "source-before")
            sys (system/make-system {:env {"PWD" root} :budget-recommender adapter})
            request {"state" {"task" "child_count max-children"}
                     "questions" (questions/child-count 2 3)}]
        (is (ifn? (:project-rag-provider sys)))
        (is (= {"actual" true} (backends/recommend sys :judgment request)))
        (let [actual (last @captured) context (context-of actual)]
          (is (= "ok" (get context "status")))
          (is (seq (get context "snippets")))
          (is (str/includes? (pr-str context) "src/core.clj"))
          (is (not (str/includes? (pr-str actual) "private-provider-canary")))
          (is (= (get request "questions") (get actual "questions")))
          (is (<= (count (json/write-str actual)) (+ 8000 (count (json/write-str request)))))
          (is (not-any? #(and (map? %) (or (contains? % :index) (contains? % "index")
                                           (contains? % :chunks) (contains? % "chunks")))
                        (tree-seq coll? seq context))))
        (seed-project! root "source-after")
        (backends/recommend sys :judgment request)
        (let [context (context-of (last @captured))]
          (is (= "ok" (get context "status")))
          (is (str/includes? (pr-str context) "source-after"))
          (is (not (str/includes? (pr-str context) "source-before"))))))))

(deftest explicit-root-and-disabled-provider-preserve-constructor-contracts
  (fx/with-temp-dir
    (fn [a]
      (fx/with-temp-dir
        (fn [b]
          (seed-project! a "project-a")
          (seed-project! b "project-b")
          (let [captured (atom nil)
                adapter (fn [request] (reset! captured request) :response)
                sys (system/make-system {:env {"PWD" a} :project-root b :budget-recommender adapter})]
            (backends/recommend sys :judgment {"task" "child_count max-children"})
            (is (str/includes? (pr-str (context-of @captured)) "project-b"))
            (is (not (str/includes? (pr-str (context-of @captured)) "project-a")))
            (doseq [opts [{:env {}}
                          {:env {"PWD" a "IMPL_DAG_PROJECT_RAG" "off"}}
                          {:env {"PWD" a} :project-rag-provider nil}]]
              (let [sys (system/make-system (assoc opts :budget-recommender adapter))
                    request {:brief "legacy exact request"}]
                (is (identical? adapter (backends/backend-adapter sys :judgment)))
                (backends/recommend sys :judgment request)
                (is (= request @captured))))))))))

(defn- question-ids [request]
  (let [qs (get request "questions")]
    (if (map? qs) (set (keys qs)) (set (map #(get % "id") qs)))))

(deftest actual-gate-count-review-completion-and-budget-callers-receive-evidence
  (fx/with-temp-dir
    (fn [root]
      (seed-project! root "actual-caller-evidence")
      (let [requests (atom [])
            adapter (fn [request]
                      (swap! requests conj request)
                      (let [ids (question-ids request)]
                        (cond
                          (contains? request :ceilings)
                          {"forward_rounds" 2 "backward_rounds" 2 "forward_nodes" 8}
                          (contains? ids "node_action")
                          {"answers" {"node_action" {"choice" (if (= "parent" (get-in request ["node" "id"]))
                                                                 "split-node" "route-cheap") "confidence" 0.99}
                                      "brief_readiness" {"choice" "ready" "confidence" 0.95}}}
                          (contains? ids "child_count")
                          {"answers" {"child_count" {"choice" "2" "confidence" 0.99 "rationale" "two outcomes"}}}
                          (contains? ids "split_review")
                          {"answers" {"split_review" {"choice" "accept-split" "confidence" 0.99 "rationale" "covered"}}}
                          (contains? ids "dag_review")
                          {"answers" {"dag_review" {"choice" "accept" "confidence" 0.99}}}
                          (contains? ids "implemented")
                          {"answers" {"implemented" {"choice" "yes" "probability" 0.99}
                                      "bdd_tests" {"choice" "yes" "probability" 0.99}
                                      "missing_obligation" {"choice" "none" "probability" 0.99}}}
                          :else (throw (ex-info "Unexpected decision question" {:ids ids})))))
            sys (system/make-system {:env {"PWD" root} :budget-recommender adapter})
            s (store/run-store sys (str root "/run"))
            parent {"id" "parent" "deps" [] "writes" ["src"]
                    "brief" "Implement child_count max-children" "test_command" "check-parent"}
            children [{"id" "a" "deps" [] "writes" ["src/a"] "brief" "Implement child_count" "test_command" "check-a"}
                      {"id" "b" "deps" ["a"] "writes" ["src/b"] "brief" "Implement max-children" "test_command" "check-parent"}]
            routing (fx/routing-for "parent")
            summary (gate/run-gate! s sys {"task" "child_count max-children" "nodes" [parent]} routing
                                    {:selector (auto/default-selector sys :judgment)
                                     :route-fn (fn [_] (get-in routing ["decisions" "parent"]))
                                     :propose-fn (fn [_ _] {"children" children "model" "test-planner"})
                                     :assess-fn (fn [_cfg _node _routing]
                                                  {"value" 0.9 "basis" "test assessment"
                                                   "usage" {"input_tokens" 1 "output_tokens" 1}
                                                   "model" "test-assessor"})
                                     :assess-model "test-assessor"})]
        (is (= "gated" (get summary "status")))
        (let [entry (first (get (store/load-manifest sys s) "splits"))
              completion (auto/completion-check! sys s {:system sys :evidence-fn (fn [_] {"files" [] "tests" []})}
                                                 entry (last children) {})]
          (is (:passed? completion)))
        (let [sized (budgets/size-budgets {:brief "child_count max-children budgets"
                                          :ceilings {:forward-rounds 4 :backward-rounds 4 :forward-nodes 16}
                                          :recommend (backends/backend-adapter sys :judgment)})]
          (is (= "judgment" (:source sized))))
        (questions/ask sys :judgment
                       {"dag_review" {"type" "choice" "criteria" {"accept" "covered" "revise" "missing"}}}
                       {"task" "Review child_count max-children"})
        (let [asked (apply set/union #{} (map question-ids @requests))]
          (is (every? asked ["node_action" "child_count" "split_review" "implemented" "dag_review"])))
        (is (some #(contains? % :ceilings) @requests))
        (doseq [request @requests]
          (is (= "ok" (get (context-of request) "status"))
              (str "decision questions " (question-ids request))))))))
