(ns impl-dag.yolo-continuation-flow-test
  "End-to-end continuation through a gated backward YOLO revision."
  (:require [clojure.data.json :as json]
            [clojure.string :as str]
            [clojure.test :refer [deftest is]]
            [impl-dag.adaptive-fixtures :as fx]
            [impl-dag.continuation :as continuation]
            [impl-dag.run-store :as store]
            [impl-dag.runner :as runner]))

(defn- action [choice rationale]
  {"answers" {"node_action" (cond-> {"choice" choice "confidence" 0.95}
                              rationale (assoc "rationale" rationale))
              "brief_readiness" {"choice" "ready" "confidence" 0.95}}})

(deftest failed-worker-is-refined-gated-activated-and-independently-verified
  (fx/with-temp-dir
    (fn [dir]
      (let [feature-id "feature-yolo-continuation"
            _ (fx/write-file! (str dir "/feature.json")
                              (json/write-str {"id" feature-id "task" "Implement the observable result"}))
            requests (atom [])
            choices (atom [])
            responses (atom [(action "route-cheap" nil)
                             (action "refine-brief" "State the observable result in the output")
                             (action "route-cheap" nil)])
            backend (fn [request]
                      (swap! requests conj request)
                      (let [response (first @responses)]
                        (swap! choices conj (get-in response ["answers" "node_action" "choice"]))
                        (swap! responses rest)
                        response))
            system (assoc (fx/make-system) :decision-backends {"judgment" backend})
            run-store (store/run-store system dir)
            dag {"nodes" [{"id" "only" "deps" [] "writes" ["src/result.txt"]
                           "brief" "Implement the observable result"
                           "test_command" "sh test/result-gate.sh"}]}
            routing (fx/routing-for "only")
            prepared (continuation/prepare! system run-store dag routing {:yolo? true})
            initial-revision (:revision prepared)
            worker-calls (atom [])
            executor (with-meta
                       (fn [node _inputs attempt-dir]
                         (let [brief (get node "brief")]
                           (swap! worker-calls conj {"brief" brief})
                           (when (= 1 (count @worker-calls))
                             (throw (ex-info "test gate failed (exit 1)" {})))
                           (fx/write-file! (str attempt-dir "/result.txt") brief)
                           {"artifacts" {"result" "result.txt"} "metrics" {}}))
                       {:isolated true})
            verifier-calls (atom [])
            verifier (fn [bundle accepted attempt-dir]
                       (swap! verifier-calls conj {"revision" (get bundle "id")}
                              "accepted" (keys accepted))
                       (fx/write-file! (str attempt-dir "/verifier-ran.txt") "independent")
                       {"implemented" true "evidence" "independent output check passed"
                        "issues" []})
            proposer (continuation/make-proposer system run-store
                                                 {:max-brief-revisions 1}
                                                 nil)
            result (runner/run! system run-store
                                {:executor executor
                                 :verifier verifier
                                 :isolated? true
                                 :max-repairs 1
                                 :max-total-attempts 4
                                 :yolo? true
                                 :proposer proposer
                                 :on-progress (fn [& _])})
            manifest (get result "manifest")
            active (get manifest "active_revision")
            attempts (vals (get manifest "attempts"))
            worker-attempts (filter #(= "only" (get % "node_id")) attempts)
            failed (first (filter #(= "failed" (get % "state")) worker-attempts))
            succeeded (first (filter #(= "done" (get % "state")) worker-attempts))
            verification (get manifest "verification")
            verification-attempt (get-in manifest ["attempts" (get verification "attempt_id")])
            brief-chain (get manifest "brief_versions")]
        (is (= :ready (:status prepared)))
        (is (= "done" (get result "status")) (pr-str result))
        (is (= 2 (count @worker-calls)))
        (is (= "Implement the observable result" (get-in @worker-calls [0 "brief"])))
        (is (str/includes? (get-in @worker-calls [1 "brief"])
                           "State the observable result in the output"))
        (is (= ["route-cheap" "refine-brief" "route-cheap"] @choices))
        (is (= 3 (count @requests)))
        (is (= initial-revision (get-in manifest ["revisions" 0 "id"]))
            "the initial prepare revision remains in history")
        (is (= initial-revision (get-in manifest ["revisions" 1 "parent"]))
            "the retry revision points back to the initial active revision")
        (is (= active (get-in manifest ["revisions" 1 "id"])))
        (is (= 1 (count (get-in manifest ["directional_usage" "backward"])))
            "the failed attempt consumed exactly one backward round")
        (is (= 1 (get-in manifest ["directional_limits" "max_backward_rounds"])))
        (is (nil? brief-chain) "node refinement must not create a Feature chain")
        (is (= feature-id (get manifest "feature_id")))
        (is (= "State the observable result in the output"
               (get-in (first (filter #(= "only" (get % "node_id")) (get manifest "node_history")))
                       ["records" 0 "rationale"])))
        (is (= "failed" (get failed "state")) "the original worker failure remains recorded")
        (is (= "done" (get succeeded "state")) "the repaired worker attempt is recorded")
        (is (some #(and (= initial-revision (get % "revision_id"))
                        (= "test gate failed (exit 1)" (get % "error")))
                  (get manifest "diagnoses"))
            "the failure diagnosis remains attached to its original revision")
        (is (= active (get verification "revision_id")))
        (is (= "passed" (get verification "state")))
        (is (= "independent output check passed" (get verification "evidence")))
        (is (= "done" (get verification-attempt "state")))
        (is (= {"verdict" "verdict.json"} (get verification-attempt "artifacts")))
        (is (seq @verifier-calls))
        (is (empty? @responses))))))

(defn- run-failing-worker
  "Run node \"only\" with a judge that always accepts its brief; the worker
  throws while (fail? call-number) is true."
  ([dir fail?] (run-failing-worker dir fail? nil))
  ([dir fail? fallback]
   (let [system (assoc (fx/make-system)
                       :env {} :fetch (fn [] ["exec-0" "exec-1"])
                       :decision-backends {"judgment" (fn [_] (action "route-cheap" nil))})
         run-store (store/run-store system dir)
         dag {"nodes" [{"id" "only" "deps" [] "writes" ["src/result.txt"]
                        "brief" "Produce result" "test_command" "check-result"}
                       {"id" "after" "deps" ["only"] "writes" ["docs"]
                        "brief" "Document result" "test_command" "check-docs"}]}
         routing (assoc-in (fx/routing-for "only" "after")
                           ["decisions" "after" "cost_estimate" "usd"] 0.5)
         _ (continuation/prepare! system run-store dag routing {:yolo? true})
         calls (atom 0)
         models (atom [])
         executor (with-meta
                    (fn [node _ _]
                      (when (= "only" (get node "id"))
                        (let [n (swap! calls inc)]
                          (swap! models conj (get node "model"))
                          (when (fail? n)
                            (throw (ex-info (str "test failed assertion " n) {})))))
                      {"artifacts" {} "metrics" {}})
                    {:isolated true})
         result (runner/run! system run-store
                             {:executor executor
                              :verifier (fn [_ _ _] {"implemented" true "evidence" "output verified" "issues" []})
                              :isolated? true
                              :max-repairs 3
                              :max-total-attempts 10
                              :yolo? true
                              :proposer (continuation/make-proposer system run-store {} fallback)
                              :on-progress (fn [& _])})]
     {:result result :models @models})))

(deftest failed-worker-with-an-accepted-brief-finishes-on-the-next-model
  (fx/with-temp-dir
    (fn [dir]
      (let [{:keys [result models]} (run-failing-worker dir #(= 1 %))]
        (is (= "done" (get result "status")))
        (is (= ["exec-0" "exec-1"] models))
        (is (= 2 (count (get-in result ["manifest" "revisions"]))))))))

(deftest failed-worker-stops-after-the-top-model
  (fx/with-temp-dir
    (fn [dir]
      (let [{:keys [result models]} (run-failing-worker dir (constantly true))]
        (is (= "failed" (get result "status")))
        ;; A new assessment alone does not rerun the top model.
        (is (= ["exec-0" "exec-1"] models))))))

(deftest escalation-with-a-shared-model-never-moves-down-the-ladder
  (fx/with-temp-dir
    (fn [dir]
      (let [system (assoc (fx/make-system)
                          :env {} :fetch (fn [] ["exec-0" "exec-1"])
                          :decision-backends {"judgment" (fn [_] (action "route-cheap" nil))})
            run-store (store/run-store system dir)
            dag {"nodes" (mapv (fn [id] {"id" id "deps" [] "writes" [(str "src/" id ".txt")]
                                         "brief" (str "Produce " id) "test_command" (str "check-" id)})
                               ["a" "b" "c"])}
            routing (-> (fx/routing-for "a" "b" "c")
                        (assoc-in ["decisions" "b" "exec_model"] "exec-0")
                        (assoc-in ["decisions" "b" "cost_estimate" "usd"] 0.2)
                        (assoc-in ["decisions" "c" "exec_model"] "exec-1")
                        (assoc-in ["decisions" "c" "cost_estimate" "usd"] 0.5))
            _ (continuation/prepare! system run-store dag routing {:yolo? true})
            models (atom [])
            executor (with-meta
                       (fn [node _ _]
                         (when (= "a" (get node "id"))
                           (swap! models conj (get node "model"))
                           (throw (ex-info (str "test failed assertion " (count @models)) {})))
                         {"artifacts" {} "metrics" {}})
                       {:isolated true})
            thrown (try
                     (runner/run! system run-store
                                  {:executor executor
                                   :verifier (fn [_ _ _] {"implemented" true "evidence" "ok" "issues" []})
                                   :isolated? true
                                   :max-repairs 3
                                   :max-total-attempts 10
                                   :yolo? true
                                   :proposer (continuation/make-proposer system run-store {} nil)
                                   :on-progress (fn [& _])})
                     nil
                     (catch Exception e (ex-message e)))]
        (is (nil? thrown))
        (is (= ["exec-0" "exec-1"] @models))))))

(deftest split-fallback-is-reached-after-the-climb-ends
  (fx/with-temp-dir
    (fn [dir]
      (let [fallback-calls (atom 0)
            {:keys [models]} (run-failing-worker dir (constantly true)
                                                 (fn [& _] (swap! fallback-calls inc) nil))]
        (is (= ["exec-0" "exec-1"] models))
        (is (= 1 @fallback-calls))))))

(deftest verifier-rejection-escalates-routing-before-yolo-reexecution
  (doseq [eventually-passes? [true false]]
    (fx/with-temp-dir
      (fn [dir]
        (let [retry-asks (atom 0)
              system (assoc (fx/make-system)
                            :env {} :fetch (fn [] ["exec-0" "exec-1"])
                            :decision-backends
                            {"judgment"
                             (fn [request]
                               (let [retry? (and (get request "failure_evidence")
                                                 (= "only" (get-in request ["node" "id"])))
                                     refine? (and retry? (<= (swap! retry-asks inc) 3))]
                                 (action (if refine? "refine-brief" "route-cheap")
                                         (when refine? "Specify the missing observable result"))))})
              run-store (store/run-store system dir)
              dag {"nodes" [{"id" "only" "deps" [] "writes" ["src/result.txt"]
                             "brief" "Produce result" "test_command" "check-result"}
                            {"id" "after" "deps" ["only"] "writes" ["docs"]
                             "brief" "Document result" "test_command" "check-docs"}]}
              routing (assoc-in (fx/routing-for "only" "after")
                                ["decisions" "after" "cost_estimate" "usd"] 0.5)
              prepared (continuation/prepare! system run-store dag routing {:yolo? true})
              executor (with-meta
                         (fn [_ _ _] {"artifacts" {} "metrics" {}})
                         {:isolated true})
              verifier-calls (atom 0)
              verifier (fn [_ _ _]
                         (let [passed? (and (> (swap! verifier-calls inc) 1) eventually-passes?)]
                           {"implemented" passed? "evidence" (if passed? "output verified" "missing output")
                            "issues" (if passed? [] ["result is missing"])}))
              result (runner/run! system run-store
                                  {:executor executor :verifier verifier :isolated? true
                                   :max-repairs 1 :max-total-attempts 10 :yolo? true
                                   :proposer (continuation/make-proposer
                                              system run-store {:max-brief-revisions 5} nil)
                                   :on-progress (fn [& _])})
              manifest (get result "manifest")
              escalations (filter #(= "escalate" (get % "action"))
                                  (get manifest "brief_decisions"))
              attempts (filter #(= "only" (get % "node_id"))
                               (vals (get manifest "attempts")))]
          (is (= :ready (:status prepared)))
          (is (= (if eventually-passes? "done" "rejected") (get result "status")))
          (is (= 2 @verifier-calls))
          (is (= 1 (count escalations)))
          (is (= ["exec-0" "exec-1"]
                 ((juxt #(get % "escalated_from") #(get % "escalated_to"))
                  (first escalations))))
          (is (= #{"exec-0" "exec-1"} (set (map #(get % "model") attempts))))
          (is (= 2 (count (get manifest "revisions"))))
          (is (= (if eventually-passes? "passed" "rejected")
                 (get-in manifest ["verification" "state"])))
          (is (= (get manifest "active_revision")
                 (get-in manifest ["verification" "revision_id"]))))))))
