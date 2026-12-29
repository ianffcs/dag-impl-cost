(ns impl-dag.runtime-policy-test
  (:require [clojure.test :refer [deftest is]]
            [impl-dag.adaptive-fixtures :as fx]
            [impl-dag.revisions :as revisions]
            [impl-dag.run-store :as run-store]
            [impl-dag.runner :as runner]
            [impl-dag.runtime-control :as control]))

(deftest rate-applies-only-to-pending-work
  (fx/with-temp-dir
    (fn [dir]
      (let [resume (promise)
            waiting (promise)
            finish-a (promise)
            finish-b (promise)
            entered-a (promise)
            entered-b (promise)
            entered-c (promise)
            system (assoc (fx/make-system)
                          :runtime-control-wait (fn [] (deliver waiting true) @resume))
            store (run-store/run-store system dir)
            dag (fx/dag-of (fx/node "a" []) (fx/node "b" ["a"]) (fx/node "c" ["a"]))
            routing (assoc (fx/routing-for "a" "b" "c") "dispatch_mode" "parallel")
            bundle (fx/reviewed dag routing)
            revision (revisions/activate! system store bundle nil)
            _ (run-store/update! system store #(assoc % "feature_id" "run-1"))
            run (future
                 (runner/run! system store
                               {:executor (fn [node _inputs attempt-dir]
                                           (case (get node "id")
                                             "a" (do (deliver entered-a true)
                                                     (let [metrics @finish-a]
                                                       (fx/write-file! (str attempt-dir "/result.md") "a")
                                                       {"artifacts" {"result" "result.md"} "metrics" metrics}))
                                             "b" (do (deliver entered-b true)
                                                     (let [metrics @finish-b]
                                                       (fx/write-file! (str attempt-dir "/result.md") "b")
                                                       {"artifacts" {"result" "result.md"} "metrics" metrics}))
                                             "c" (do (deliver entered-c true)
                                                     {"artifacts" {} "metrics" {}})))
                               :verifier (fn [_bundle _accepted _dir]
                                           {"implemented" true "evidence" "verified"})
                               :workers 2}))]
        (is (= true (deref entered-a 3000 :timeout)))
        (control/command! system dir
                          {"run_id" "run-1" "revision_id" revision "command_id" "pause"
                           "expected_control_version" 0 "action" "pause"})
        (deliver finish-a {"cost_usd" 0.1})
        (is (= true (deref waiting 3000 :timeout)))
        (is (= "paused" (get (control/snapshot (run-store/load-manifest system store)) "observed_state")))
        (let [response (control/command! system dir
                                         {"run_id" "run-1" "revision_id" revision
                                          "command_id" "rate-1" "expected_control_version" 1
                                          "action" "configure_rate" "max_in_flight" 1})]
          (is (= 1 (get response "max_in_flight")))
          (is (= 1 (get-in (run-store/load-manifest system store)
                           ["runtime_control" "max_in_flight"]))))
        (control/command! system dir
                          {"run_id" "run-1" "revision_id" revision "command_id" "resume"
                           "expected_control_version" 2 "action" "resume"})
        (deliver resume true)
        (is (= true (deref entered-b 3000 :timeout)))
        (is (= :not-started (deref entered-c 100 :not-started))
            "one of the admitted nodes is still in flight, so no second pending node is admitted")
        (let [manifest (run-store/load-manifest system store)]
          (is (contains? (get manifest "accepted") "a"))
          (is (= "result.md" (get-in manifest ["attempts" (get-in manifest ["accepted" "a"]) "artifacts" "result"])))
          (is (= (get bundle "routing")
                 (get-in manifest ["revisions" (dec (count (get manifest "revisions"))) "routing"]))))
        (deliver finish-b {"cost_usd" 0.2})
        (is (= true (deref entered-c 3000 :timeout)))
        (is (= "done" (get (deref run 3000 {}) "status")))))))

(deftest rate-cannot-bypass-review
  (fx/with-temp-dir
    (fn [dir]
      (let [system (fx/make-system)
            store (run-store/run-store system dir)
            bundle (fx/reviewed (fx/dag-of (fx/node "a" [])) (fx/routing-for "a"))
            revision (revisions/activate! system store bundle nil)
            _ (run-store/update! system store #(assoc % "feature_id" "run-1"))
            before (run-store/load-manifest system store)
            request {"run_id" "run-1" "revision_id" revision "command_id" "rate-1"
                     "expected_control_version" 0 "action" "configure_rate" "max_in_flight" 1}]
        (is (thrown-with-msg? clojure.lang.ExceptionInfo #"invalid runtime control request"
                              (control/command! system dir (assoc request "max_in_flight" 0))))
        (is (thrown-with-msg? clojure.lang.ExceptionInfo #"only change while"
                              (control/command! system dir request)))
        (let [after (run-store/load-manifest system store)]
          (is (= (get before "active_revision") (get after "active_revision")))
          (is (= (get bundle "routing") (get-in after ["revisions" 0 "routing"])))
          (is (= (get before "accepted") (get after "accepted")))
          (is (nil? (get-in after ["runtime_control" "max_in_flight"]))))))))
