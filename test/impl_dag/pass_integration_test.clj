(ns impl-dag.pass-integration-test
  (:require [clojure.test :refer [deftest is]]
            [impl-dag.pass-controller :as controller]
            [impl-dag.run-store :as store]
            [impl-dag.scripted-agent :as fixtures]
            [impl-dag.system :as system]
            [observability.events :as events]))

(defn- setup []
  (let [sys (system/make-system)
        out (fixtures/temp-dir)
        run-store (store/run-store sys out)]
    (store/update! sys run-store #(assoc % "active_revision" "revision-1"))
    {:system sys :out out :store run-store}))

(deftest exhausted-retries-distill-and-reserve-a-new-markdown-version
  (let [{:keys [system store out]} (setup)
        versions (atom [])
        result (controller/run-pass!
                system store
                {:direction "forward" :nodes [{"id" "root" "deps" []}]
                 :settings {"root" {"model" "test-model" "retries" 0}}
                 :markdown {"forward" {"root" "# Original"}}
                 :outbox-dir (str out "/.observability")
                 :identity {:run-id "test-run" :user-id "test-user"}
                 :execute-node (fn [_ _ _ work]
                                 (swap! versions conj (get-in work ["inputs" "markdown_version"]))
                                 (when (= 1 (count @versions))
                                   (throw (ex-info "retry with better instructions" {})))
                                 {:state "done"})
                 :distill (fn [_ _ old]
                            (is (= "# Original" old))
                            {:markdown "# Revised"})
                 :verifier (fn [_] {:passed true})})
        pass (get-in (store/load-manifest system store) ["passes" (get result "pass_id")])]
    (is (true? (get result "verified")))
    (is (= 2 (count (set @versions))))
    (is (= "# Revised" (get-in pass ["markdown" "forward" "root" "content"])))
    (is (= 1 (count (get pass "distillations"))))))

(deftest forward-retry-verifier-and-replay-use-durable-contracts
  (let [{:keys [system out store]} (setup)
        nodes [{"id" "root" "deps" []} {"id" "leaf" "deps" ["root"]}]
        calls (atom [])
        first-root? (atom true)
        verify-calls (atom 0)
        opts {:direction "forward" :nodes nodes
        :settings {"revision_id" "revision-1" "max_forward_rounds" 1
                         "max_backward_rounds" 1 "max_attempts" 8
                         "settings" {"root" {"model" "root-model" "retries" 1}
                                     "leaf" {"model" "leaf-model" "retries" 0}}
                         "root" {"model" "root-model" "retries" 1}
                         "leaf" {"model" "leaf-model" "retries" 0}}
              :markdown {"forward" {"root" "# Root input" "leaf" "# Leaf input"}}
              :model "fallback" :workers 1 :outbox-dir (str out "/.observability")
              :identity {:run-id "run-1" :user-id "user-1"}
              :execute-node (fn [node _deps model work]
                              (let [id (get node "id")]
                                (swap! calls conj [id model (get work "id")])
                                (when (and (= id "root") (compare-and-set! first-root? true false))
                                  (throw (ex-info "transient" {})))
                                {:state "done" :markdown (str "# " id " result")
                                 :evidence [{"id" (str "ev-" id)}]}))
              :verifier (fn [outcomes]
                          (swap! verify-calls inc)
                          {:passed (= #{"root" "leaf"} (set (keys outcomes)))})}
        result (controller/run-pass! system store opts)
        pass-id (get result "pass_id")
        manifest (store/load-manifest system store)
        pass (get-in manifest ["passes" pass-id])
        first-outbox (events/read-events (:fs system) (str out "/.observability"))
        reopened (store/run-store system out)
        replay (controller/run-pass! system reopened opts)
        second-outbox (events/read-events (:fs system) (str out "/.observability"))]
    (is (true? (get result "verified")))
    (is (= 2 @verify-calls))
    (is (= ["root" "root" "leaf"] (mapv first @calls)))
    (is (= ["root-model" "root-model" "leaf-model"] (mapv second @calls)))
    (is (= 3 (count (set (map #(nth % 2) @calls)))) "each work invocation has a durable identity")
    (is (= 3 (count (get pass "attempts"))))
    (is (= 2 (count (get pass "nodes"))))
    (is (= 2 (count (get-in pass ["markdown" "forward"]))))
    (is (= (get result "pass_id") (get replay "pass_id")) "restart resumes the same pass")
    (is (= 3 (count @calls)) "completed nodes are not rerun after restart")
    (is (= (count first-outbox) (count second-outbox))
        "reconciliation is stable across replay")))

(deftest backward-visits-every-node-in-reverse-order-and-persists-missing-evidence
  (let [{:keys [system store]} (setup)
        nodes [{"id" "root" "deps" []} {"id" "middle" "deps" ["root"]}
               {"id" "leaf" "deps" ["middle"]}]
        visited (atom [])
        result (controller/run-pass!
                system store
                {:direction "backward" :nodes nodes
                 :settings {"revision_id" "revision-1" "max_forward_rounds" 1
                            "max_backward_rounds" 1 "max_attempts" 8
                            "settings" (into {} (map (fn [id] [id {"model" (str id "-diagnose") "retries" 0}])
                                                      ["root" "middle" "leaf"]))}
                 :markdown {"backward" (into {} (map (fn [id] [id (str "# " id)])
                                                      ["root" "middle" "leaf"]))}
                 :evidence-by-node {"leaf" [{"id" "leaf-evidence" "producer" "leaf"}]}
                 :model "fallback" :execute-node (fn [& _] (throw (AssertionError. "forward")))
                 :diagnose-node (fn [node evidence model _work]
                                  (swap! visited conj [(get node "id") model (count evidence)])
                                  {:state "done" :causes [(get node "id")]
                                   :markdown (str "# " (get node "id") " diagnosis")})})
        pass (get-in (store/load-manifest system store) ["passes" (get result "pass_id")])]
    (is (= ["leaf"] (mapv first @visited)))
    (is (= ["leaf-diagnose"] (mapv second @visited)))
    (is (= "done" (get-in result ["nodes" "leaf" "state"])))
    (is (= "missing_evidence" (get-in result ["nodes" "root" "state"])))
    (is (= 3 (count (get pass "nodes"))))))
