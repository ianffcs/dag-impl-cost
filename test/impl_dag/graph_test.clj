(ns impl-dag.graph-test
  (:require [clojure.test :refer [deftest is]]
            [impl-dag.graph :as graph]
            [impl-dag.adaptive-fixtures :as fx]
            [impl-dag.revisions :as revisions]
            [impl-dag.adaptive-cli :as adaptive-cli]
            [impl-dag.run-store :as store]
            [impl-dag.scripted-agent :as fixtures]
            [impl-dag.system :as system]))

(deftest launch-refuses-missing-or-unusable-verifier-before-pass-creation
  (doseq [verifier [nil false 42 "passed" :passed {} #{true} []]]
    (fx/with-temp-dir
      (fn [dir]
        (let [system (fx/make-system)
              run (store/run-store system dir)
              bundle (fx/reviewed (fx/dag-of (fx/node "a" [])) (fx/routing-for "a"))
              revision (get bundle "id")
              _ (store/update! system run #(assoc % "active_revision" revision "revisions" [bundle]))
              app {:system system :store run :out-dir dir}
              before (slurp (:manifest-path run))
              calls (atom 0)
              launched (try
                         (graph/launch-pass!
                          app {"direction" "forward" "revision_id" revision
                               "settings" {"a" {"forward" {"model" nil "retries" 0}}}}
                          {:system system :verifier verifier
                           :executor (fn [& _] (swap! calls inc) {:state "done"})})
                         (catch Exception e e))]
          ;; Join the baseline's future too: no asynchronous work may escape the test.
          (when (:future launched) (deref (:future launched) 5000 :timeout))
          (is (instance? clojure.lang.ExceptionInfo launched) (pr-str verifier))
          (is (zero? @calls))
          (is (= before (slurp (:manifest-path run)))))))))

(defn- setup []
  (let [sys (system/make-system)
        out (fixtures/temp-dir)
        run (store/run-store sys out)]
    {:system sys :out out :store run}))

(deftest state-and-node-are-derived-from-reviewed-run
  (let [{:keys [store out system]} (setup)
        dag {"task" "graph test" "nodes" [{"id" "a" "brief" "A" "deps" [] "writes" []}]}
        routing {"dispatch_mode" "serial" "verification_model" "verify"
                 "decisions" {"a" {"needs_plan" false "exec_model" "worker"
                                    "time_estimates" {"cost" 15 "fast" 5}
                                    "cost_estimate" {"status" "estimated" "usd" 1 "basis" "test"}}}}
        id (revisions/digest dag routing)
        revision {"id" id "digest" id "parent" nil "dag" dag "routing" routing
                  "review" {"decision" "accept" "digest" id}}
        _ (store/update! system store #(-> % (assoc "active_revision" id)
                                     (assoc "revisions" [revision])
                                     (assoc "accepted" {})))
        app (graph/application system out)]
    (is (= id (get (graph/state app) "revision_id")))
    (is (= "qwen-cli" (get-in (graph/state app) ["role_routes" "planner" "provider"])))
    (is (not (.contains (pr-str (graph/state app)) "credential")))
    (is (= "a" (get (graph/node app "a") "id")))
    (is (nil? (graph/node app "missing")))))

(deftest pass-requests-validate-snapshot-and-reject-stale-or-overlapping
  (let [{:keys [store out system]} (setup)
        dag {"task" "graph test" "nodes" [{"id" "a" "brief" "A" "deps" [] "writes" []}]}
        routing {"dispatch_mode" "serial" "verification_model" "verify"
                 "decisions" {"a" {"needs_plan" false "exec_model" "worker"
                                    "time_estimates" {"cost" 15 "fast" 5}
                                    "cost_estimate" {"status" "estimated" "usd" 1 "basis" "test"}}}}
        id (revisions/digest dag routing)
        revision {"id" id "digest" id "parent" nil "dag" dag "routing" routing
                  "review" {"decision" "accept" "digest" id}}
        _ (store/update! system store #(assoc % "active_revision" id "revisions" [revision]))
        app (graph/application system out)
        payload {"direction" "forward" "revision_id" id
                 "settings" {"a" {"forward" {"model" nil "retries" 2}}}}
        started (graph/start-pass! app payload)
        pass-id (get started "id")]
    (is (= "running" (get started "state")))
    (is (thrown-with-msg? clojure.lang.ExceptionInfo #"overlapping"
                          (graph/start-pass! app payload)))
    (let [dag2 (assoc dag "task" "other graph")
          id2 (revisions/digest dag2 routing)
          revision2 {"id" id2 "digest" id2 "parent" id "dag" dag2 "routing" routing
                     "review" {"decision" "accept" "digest" id2}}]
      (store/update! system store #(assoc % "active_revision" id2
                                   "revisions" (conj (get % "revisions") revision2))))
    (is (thrown-with-msg? clojure.lang.ExceptionInfo #"stale"
                          (graph/start-pass! app payload)))
    (is (= pass-id (get-in (store/load-manifest system store) ["passes" pass-id "id"])))
    (is (not= :timed-out (deref (future (store/with-owner system store (constantly :released)))
                                2000 :timed-out))
        "a rejected start-pass! releases the owner lock")))

(deftest settings-require-node-direction-model-and-integer-retries
  (let [{:keys [store out system]} (setup)
        dag {"task" "graph test" "nodes" [{"id" "a" "brief" "A" "deps" [] "writes" []}]}
        routing {"dispatch_mode" "serial" "verification_model" "verify"
                 "decisions" {"a" {"needs_plan" false "exec_model" "worker"
                                    "time_estimates" {"cost" 15 "fast" 5}
                                    "cost_estimate" {"status" "estimated" "usd" 1 "basis" "test"}}}}
        id (revisions/digest dag routing)
        revision {"id" id "digest" id "parent" nil "dag" dag "routing" routing
                  "review" {"decision" "accept" "digest" id}}
        _ (store/update! system store #(assoc % "active_revision" id "revisions" [revision]))
        app (graph/application system out)]
    (doseq [settings [{"unknown" {"forward" {"model" nil "retries" 1}}}
                      {"a" {"sideways" {"model" "m" "retries" 1}}}
                      {"a" {"forward" {"model" 42 "retries" 1}}}
                      {"a" {"forward" {"model" "m" "retries" 1.5}}}]]
      (is (thrown? clojure.lang.ExceptionInfo
                   (graph/start-pass! app {"direction" "forward" "revision_id" id
                                           "settings" settings}))))))

(deftest adaptive-graph-accepts-run-worker-and-verifier-options
  (is (= {"--out-dir" "/tmp/graph"
          "--executor-swe" false
          "--executor-argv" "[\"worker\"]"
          "--verifier-argv" "[\"verifier\"]"}
         (adaptive-cli/parse-graph-args ["--out-dir" "/tmp/graph"
                                        "--executor-argv" "[\"worker\"]"
                                        "--verifier-argv" "[\"verifier\"]"]))))


(deftest shared-launch-pass-runs-reviewed-work-asynchronously
  (let [{:keys [store out system]} (setup)
        dag {"task" "graph test" "nodes" [{"id" "a" "brief" "A" "deps" [] "writes" []}]}
        routing {"dispatch_mode" "serial" "verification_model" "verify"
                 "decisions" {"a" {"needs_plan" false "exec_model" "worker"
                                    "time_estimates" {"cost" 15 "fast" 5}
                                    "cost_estimate" {"status" "estimated" "usd" 1 "basis" "test"}}}}
        id (revisions/digest dag routing)
        revision {"id" id "digest" id "parent" nil "dag" dag "routing" routing
                  "review" {"decision" "accept" "digest" id}}
        _ (store/update! system store #(assoc % "active_revision" id "revisions" [revision]))
        app (graph/application system out)
        calls (atom [])
        launched (graph/launch-pass!
                  app {"direction" "forward" "revision_id" id
                       "settings" {"a" {"forward" {"model" nil "retries" 0}}}}
                  {:system system
                   :executor (fn [node _ model _]
                               (swap! calls conj [(get node "id") model])
                               {:state "done" :markdown "# done"})
                   :verifier (fn [_ _] {:passed true})
                   :distill (fn [_ _ markdown] {:markdown markdown})})]
    (is (= "running" (get-in launched [:record "state"])))
    (is (some? (:future launched)))
    (deref (:future launched) 5000 :timeout)
    (is (= [["a" "worker"]] @calls))
    (is (= "done" (get-in (store/load-manifest system store)
                          ["passes" (get-in launched [:record "id"]) "state"])))))
