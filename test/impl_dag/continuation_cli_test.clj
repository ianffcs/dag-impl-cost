(ns impl-dag.continuation-cli-test
  (:require [clojure.test :refer [deftest is]]
            [impl-dag.adaptive-cli :as cli]
            [impl-dag.adaptive-fixtures :as fx]
            [impl-dag.auto-split :as split]
            [impl-dag.revisions :as revisions]
            [impl-dag.run-store :as store]
            [impl-dag.runner :as runner]))

(deftest yolo-prepares-and-wires-recovery-without-an-extra-split-flag
  (fx/with-temp-dir
    (fn [dir]
      (let [asked (atom 0)
            configs (atom [])
            dispatched (atom nil)
            system (assoc (fx/make-system)
                          :decision-backends
                          {"judgment" (fn [_]
                                    (swap! asked inc)
                                    {"answers" {"node_action" {"choice" "route-cheap"
                                                               "confidence" 0.9}
                                                "brief_readiness" {"choice" "ready" "confidence" 0.95}}})})
            s (store/run-store system dir)
            _ (revisions/activate! (:system s) s (fx/reviewed (fx/dag-of (fx/node "a" []))
                                                        (fx/routing-for "a")) nil)
            configure split/config]
        (with-redefs [split/config (fn [options]
                                    (swap! configs conj options)
                                    (configure options))
                      runner/run! (fn [_ _ options]
                                    (reset! dispatched options)
                                    {"status" "done"})]
          (is (= 0 (cli/command system ["run" "--out-dir" dir "--yolo"
                                        "--max-children" "5"
                                        "--executor-argv" "[\"/usr/bin/false\"]"
                                        "--verifier-argv" "[\"/usr/bin/false\"]"]))))
        (is (pos? @asked) "candidate gate runs before dispatch")
        (is (some #(= 5 (:max-children %)) @configs))
        (is (fn? (:proposer @dispatched)))
        (is (true? ((:repair-available? @dispatched))))
        (is (fn? (:repair-cost @dispatched)))
        (is (true? (:yolo? @dispatched)))))))

(deftest unavailable-decision-adapter-prevents-yolo-dispatch
  (fx/with-temp-dir
    (fn [dir]
      (let [system (fx/make-system)
            s (store/run-store system dir)
            dispatched (atom false)]
        (revisions/activate! (:system s) s (fx/reviewed (fx/dag-of (fx/node "a" []))
                                          (fx/routing-for "a")) nil)
        (with-redefs [runner/run! (fn [& _] (reset! dispatched true))]
          (is (thrown-with-msg? clojure.lang.ExceptionInfo #"continuation unresolved"
                               (cli/command system ["run" "--out-dir" dir "--yolo"
                                                    "--executor-argv" "[\"/usr/bin/false\"]"
                                                    "--verifier-argv" "[\"/usr/bin/false\"]"]))))
        (is (false? @dispatched))))))
