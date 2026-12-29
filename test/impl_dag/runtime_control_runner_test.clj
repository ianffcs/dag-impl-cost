(ns impl-dag.runtime-control-runner-test
  (:require [clojure.test :refer [deftest is]]
            [impl-dag.adaptive-fixtures :as fx]
            [impl-dag.revisions :as revisions]
            [impl-dag.run-store :as run-store]
            [impl-dag.runner :as runner]
            [impl-dag.runtime-control :as control]))

(deftest pause-drains-without-terminal
  (fx/with-temp-dir
    (fn [dir]
      (let [resume (promise)
            finish-a (promise)
            waiting (promise)
            entered-a (promise)
            entered-b (promise)
            system (assoc (fx/make-system)
                          :runtime-control-wait (fn [] (deliver waiting true) @resume))
            store (run-store/run-store system dir)
            bundle (fx/reviewed (fx/dag-of (fx/node "a" []) (fx/node "b" ["a"]))
                                (fx/routing-for "a" "b"))
            revision (revisions/activate! system store bundle nil)
            _ (run-store/update! system store #(assoc % "feature_id" "run-1"))
            run (future
                 (runner/run! system store
                              {:executor (fn [node _inputs _dir]
                                           (case (get node "id")
                                             "a" (do (deliver entered-a true) @finish-a
                                                     {"artifacts" {} "metrics" {}})
                                             "b" (do (deliver entered-b true) {"artifacts" {} "metrics" {}})))
                               :verifier (fn [_bundle _accepted _dir]
                                           {"implemented" true "evidence" "verified"})
                               :workers 1}))]
        (is (= true (deref entered-a 3000 :timeout)))
        (let [request {"run_id" "run-1" "revision_id" revision "command_id" "pause-1"
                       "expected_control_version" 0 "action" "pause"}]
          (control/command! system dir request))
        (is (= "draining" (get (control/snapshot (run-store/load-manifest system store))
                                "observed_state")))
        (is (= 0 (get (control/snapshot (run-store/load-manifest system store))
                      "acknowledged_version")))
        (deliver finish-a true)
        (is (= true (deref waiting 3000 :timeout)))
        (let [manifest (run-store/load-manifest system store)
              control-view (control/snapshot manifest)]
          (is (= "paused" (get control-view "observed_state")))
          (is (every? #(not= "running" (get % "state"))
                      (vals (get manifest "attempts"))))
          (is (= :not-started (deref entered-b 50 :not-started)))
          (is (contains? (get manifest "accepted") "a"))
          (is (not (realized? run))))
        (control/command! system dir
                          {"run_id" "run-1" "revision_id" revision "command_id" "resume-1"
                           "expected_control_version" 1 "action" "resume"})
        (deliver resume true)
        (is (= true (deref entered-b 3000 :timeout)))
        (is (= "done" (get (deref run 3000 {}) "status")))))))

(deftest resume-continues-pending-work
  (fx/with-temp-dir
    (fn [dir]
      (let [resume (promise)
            waiting (promise)
            executed-b (atom 0)
            verified (atom 0)
            system (assoc (fx/make-system)
                          :runtime-control-wait (fn [] (deliver waiting true) @resume))
            store (run-store/run-store system dir)
            bundle (fx/reviewed (fx/dag-of (fx/node "a" []) (fx/node "b" ["a"]))
                                (fx/routing-for "a" "b"))
            revision (revisions/activate! system store bundle nil)
            _ (run-store/update! system store #(assoc % "feature_id" "run-1"))
            attempt (let [a (run-store/begin-attempt! system store "a" revision {"dependencies" {}} "model-a")]
                    (fx/write-file! (str (run-store/attempt-dir store (get a "id")) "/result.md") "out")
                    (run-store/finish-attempt! system store (get a "id") "done" {:artifacts {"result" "result.md"}})
                    a)
            attempt-id (get attempt "id")
            accepted (run-store/accept-attempt! system store attempt-id revision {"dependencies" {}})
            _ (run-store/initialize-directional-limits! system store {:max-forward-rounds 3 :max-backward-rounds 2})
            before (select-keys (run-store/load-manifest system store) ["accepted" "directional_limits" "directional_usage"])
            _ (control/command! system dir
                                {"run_id" "run-1" "revision_id" revision "command_id" "pause-1"
                                 "expected_control_version" 0 "action" "pause"})
            run (future
                 (runner/run! system store
                              {:executor (fn [_node _inputs _dir]
                                           (swap! executed-b inc)
                                           {"artifacts" {} "metrics" {}})
                               :verifier (fn [_bundle _accepted _dir]
                                           (swap! verified inc)
                                           {"implemented" true "evidence" "verified"})
                               :workers 1}))]
        (is (= true (deref waiting 3000 :timeout)))
        (is (= accepted (get (run-store/load-manifest system store) "accepted")))
        (is (zero? @executed-b))
        (control/command! system dir
                          {"run_id" "run-1" "revision_id" revision "command_id" "resume-1"
                           "expected_control_version" 1 "action" "resume"})
        (deliver resume true)
        (is (= "done" (get (deref run 3000 {}) "status")))
        (let [after (run-store/load-manifest system store)]
          (is (= 1 @executed-b))
          (is (= 1 @verified))
          (is (= attempt-id (get-in after ["accepted" "a"])))
          (is (= (get before "directional_limits") (get after "directional_limits")))
          (is (= (get before "directional_usage") (get after "directional_usage"))))))))

(deftest pause-guards-all-paid-admission
  (fx/with-temp-dir
    (fn [dir]
      (let [system (fx/make-system)
            store (run-store/run-store system dir)
            bundle (fx/reviewed (fx/dag-of (fx/node "a" [])) (fx/routing-for "a"))
            revision (revisions/activate! system store bundle nil)
            _ (run-store/update! system store #(assoc % "feature_id" "run-1"))
            _ (control/command! system dir
                                {"run_id" "run-1" "revision_id" revision "command_id" "pause-1"
                                 "expected_control_version" 0 "action" "pause"})
            before (run-store/load-manifest system store)]
        (doseq [admission [#(run-store/begin-attempt! system store "a" revision {} "model"
                                                      {:stage "verify"})
                           #(run-store/reserve-pass-attempt! system store "forward" "res-1" "a"
                                                             revision {} "model" {:pass-id "pass-1"})
                           #(run-store/admit-backward-round! system store "repair-1" 2)
                           #(run-store/reserve-directional-round! system store "forward" "round-1")]]
          (is (thrown-with-msg? clojure.lang.ExceptionInfo #"paused" (admission))))
        (let [after (run-store/load-manifest system store)]
          (is (= {} (get after "attempts")))
          (is (= (get before "directional_usage") (get after "directional_usage")))
          (is (= (get before "adaptive_repairs") (get after "adaptive_repairs")))
          (is (= 0 (get-in after ["runtime_control" "acknowledged_version"]))))))))
