(ns impl-dag.passes-test
  (:require [clojure.test :refer [deftest is]]
            [impl-dag.passes :as passes]
            [impl-dag.run-store :as store]
            [impl-dag.scripted-agent :as test-fs]
            [impl-dag.system :as system]))

(defn- open-store []
  (store/run-store (system/make-system) (test-fs/temp-dir)))

(deftest pass-snapshots-settings-and-immutable-directional-markdown
  (let [s (open-store)
        first-pass (passes/start-pass! (:system s) s {:settings {"model" "luna" "max_nodes" 3}}
                                       {"forward" {"n1" "## first\n"}})
        id (get first-pass "id")]
    (passes/start-pass! (:system s) s {:settings {"model" "other" "max_nodes" 99}}
                        {"backward" {"n1" "diagnose\n"}})
    (is (= {"model" "luna" "max_nodes" 3}
           (get-in (store/load-manifest (:system s) s) ["passes" id "settings" "settings"])))
    (is (re-matches #"[0-9a-f]{64}"
                    (get-in (store/load-manifest (:system s) s) ["passes" id "markdown" "forward" "n1" "sha256"])))
    (is (thrown-with-msg? clojure.lang.ExceptionInfo #"immutable"
                          (passes/put-markdown! (:system s) s id "forward" "n1" "## changed\n")))))

(deftest reservations-and-identities-survive-restart-before-paid-attempt
  (let [s (open-store)
        p (passes/start-pass! (:system s) s {:settings {"max_attempts" 1 "max_forward_rounds" 1}}
                              {"forward" {"node" "input"}})
        pid (get p "id")
        reserved (passes/reserve-work! (:system s) s pid "forward" "node" "executor")
        aid (get reserved "id")
        reopened (store/run-store (:system s) (:out-dir s))]
    (is (= reserved (passes/reserve-work! (:system reopened) reopened pid "forward" "node" "executor")))
    (is (= aid (get-in (store/load-manifest (:system reopened) reopened)
                      ["passes" pid "attempts" (str pid ":forward:node") "id"])))
    (is (thrown-with-msg? clojure.lang.ExceptionInfo #"immutable"
                          (passes/put-markdown! (:system reopened) reopened pid "forward" "node" "later")))))

(deftest terminal-records-are-stable-for-reconciliation
  (let [s (open-store)
        p (passes/start-pass! (:system s) s {:settings {"max_attempts" 2 "max_forward_rounds" 2}}
                              {"forward" {"node" "input"}})
        pid (get p "id")
        work (passes/reserve-work! (:system s) s pid "forward" "node" "executor")
        terminal (passes/finish-work! (:system s) s pid work "failed" {:error "worker failed"})
        distillation (passes/record-distillation! (:system s) s pid "forward" "node" "summary" "done")
        reopened (store/run-store (:system s) (:out-dir s))]
    (is (= terminal (passes/node-record (:system reopened) reopened pid "node")))
    (is (= distillation (passes/distillation-record (:system reopened) reopened pid (get distillation "id"))))
    (is (= "failed" (get terminal "state")))
    (is (= "done" (get distillation "state")))))
