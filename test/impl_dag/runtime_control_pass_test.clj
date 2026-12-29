(ns impl-dag.runtime-control-pass-test
  (:require [clojure.test :refer [deftest is]]
            [impl-dag.adaptive-fixtures :as fx]
            [impl-dag.pass-controller :as pass-controller]
            [impl-dag.revisions :as revisions]
            [impl-dag.run-store :as run-store]
            [impl-dag.runtime-control :as control]))

(deftest pass-pause-shares-runtime-control
  (fx/with-temp-dir
    (fn [dir]
      (let [release-a (promise)
            resume (promise)
            waiting (promise)
            entered-a (promise)
            entered-b (promise)
            verified (atom 0)
            system (assoc (fx/make-system)
                          :runtime-control-wait (fn [] (deliver waiting true) @resume))
            store (run-store/run-store system dir)
            bundle (fx/reviewed (fx/dag-of (fx/node "a" []) (fx/node "b" ["a"]))
                                (fx/routing-for "a" "b"))
            revision (revisions/activate! system store bundle nil)
            _ (run-store/update! system store #(assoc % "feature_id" "run-pass"))
            nodes (get-in bundle ["dag" "nodes"])
            options {:direction "forward" :nodes nodes
                     :settings {"revision_id" revision "direction" "forward"
                                "max_forward_rounds" 1 "max_backwards_rounds" 1
                                "max_attempts" 3
                                "settings" {"max_forward_rounds" 3 "max_backward_rounds" 2}}
                     :markdown {"forward" {"a" "A input" "b" "B input"}}
                     :model "verifier"
                     :execute-node (fn [node _input _model _work]
                                     (case (get node "id")
                                       "a" (do (deliver entered-a true) @release-a)
                                       "b" (deliver entered-b true))
                                     {:state "done"})
                     :diagnose-node (fn [_node _evidence _model _work] {:state "done"})
                     :verifier (fn [_outcomes] (swap! verified inc) {:passed true})}
            run (future
                 (run-store/with-owner system store
                   #(pass-controller/run-pass! system store options)))]
        (is (= true (deref entered-a 3000 :timeout)))
        (let [pass-id (->> (get (run-store/load-manifest system store) "passes") keys first)
              _ (is (string? pass-id))]
          (control/command! system dir
                            {"run_id" "run-pass" "revision_id" revision "command_id" "pause-1"
                             "expected_control_version" 0 "action" "pause"})
          (deliver release-a true)
          (is (= true (deref waiting 3000 :timeout)))
          (let [paused (run-store/load-manifest system store)]
            (is (= "running" (get-in paused ["passes" pass-id "state"])))
            (is (= :not-started (deref entered-b 50 :not-started)))
            (is (zero? @verified))
            (is (= "paused" (get (control/snapshot paused) "observed_state"))))
          (control/command! system dir
                            {"run_id" "run-pass" "revision_id" revision "command_id" "resume-1"
                             "expected_control_version" 1 "action" "resume"})
          (deliver resume true)
          (is (= true (deref entered-b 3000 :timeout)))
          (is (= pass-id (get (deref run 3000 {}) "pass_id")))
          (is (= 1 @verified))
          (is (= pass-id (->> (get (run-store/load-manifest system store) "passes") keys first))))))))

(deftest backward-resume-keeps-pass-identity
  (fx/with-temp-dir
    (fn [dir]
      (let [release-b (promise)
            resume (promise)
            waiting (promise)
            entered-b (promise)
            diagnosed (atom [])
            system (assoc (fx/make-system)
                          :runtime-control-wait (fn [] (deliver waiting true) @resume))
            store (run-store/run-store system dir)
            bundle (fx/reviewed (fx/dag-of (fx/node "a" []) (fx/node "b" ["a"]))
                                (fx/routing-for "a" "b"))
            revision (revisions/activate! system store bundle nil)
            _ (run-store/update! system store #(assoc % "feature_id" "run-pass"))
            nodes (get-in bundle ["dag" "nodes"])
            options {:direction "backward" :nodes nodes
                     :settings {"revision_id" revision "direction" "backward"
                                "max_attempts" 3 "settings" {"max_forward_rounds" 2
                                                             "max_backward_rounds" 3}}
                     :markdown {"backward" {"a" "A review" "b" "B review"}}
                     :model "verifier"
                     :evidence-by-node {"a" [{"id" "attempt-a"}] "b" [{"id" "attempt-b"}]}
                     :execute-node (fn [_ _ _ _] (throw (ex-info "wrong executor" {})))
                     :diagnose-node (fn [node _evidence _model _work]
                                      (swap! diagnosed conj (get node "id"))
                                      (when (= "b" (get node "id"))
                                        (deliver entered-b true)
                                        @release-b)
                                      {:state "done" :markdown (str "diagnosis " (get node "id"))})}
            run (future
                 (run-store/with-owner system store
                   #(pass-controller/run-pass! system store options)))]
        (is (= true (deref entered-b 3000 :timeout)))
        (let [before-manifest (run-store/load-manifest system store)
              pass-id (->> (get before-manifest "passes") keys first)
              before (get-in before-manifest ["passes" pass-id])
              before-usage (get before-manifest "directional_usage")]
          (control/command! system dir
                            {"run_id" "run-pass" "revision_id" revision "command_id" "pause-1"
                             "expected_control_version" 0 "action" "pause"})
          (deliver release-b true)
          (is (= true (deref waiting 3000 :timeout)))
          (let [paused (run-store/load-manifest system store)]
            (is (= "running" (get-in paused ["passes" pass-id "state"])))
            (is (= ["b"] @diagnosed))
            (is (= (get before "markdown") (get-in paused ["passes" pass-id "markdown"]))))
          (control/command! system dir
                            {"run_id" "run-pass" "revision_id" revision "command_id" "resume-1"
                             "expected_control_version" 1 "action" "resume"})
          (deliver resume true)
          (is (= pass-id (get (deref run 3000 {}) "pass_id")))
          (is (= ["b" "a"] @diagnosed))
          (let [after (run-store/load-manifest system store)]
            (is (= pass-id (->> (get after "passes") keys first)))
            (is (= before-usage (get after "directional_usage")))
            (is (= (get before "markdown") (get-in after ["passes" pass-id "markdown"])))))))))
