(ns impl-dag.swe-node-contract-test
  (:require [clojure.edn :as edn]
            [clojure.test :refer [deftest is]]
            [impl-dag.swe-wire :as swe]
            [impl-dag.swe-contract :as contract]))

(def cases-digest "764990a8845412be0495790d2df3fa987bd0bd6865817192fe4f2993a347f079")

(deftest cases-are-the-producers
  (is (= cases-digest (swe/text-hash (slurp "test/impl_dag/fixtures/swe_node/cases.edn")))))

(deftest shared-spec-corpus
  (let [data (edn/read-string (slurp "test/impl_dag/fixtures/swe_node/cases.edn"))]
    (is (seq (:cases data)))
    (doseq [[mode overrides drop-keys expected] (:cases data)]
      (let [spec (apply dissoc (merge (mode data) overrides) drop-keys)]
        (is (= expected (contract/validate-spec mode spec)))))))

(deftest versioned-specs-retain-receipt-identity
  (let [opts {:worktree-dir "/repo" :backend "kimi" :model-aliases {"editor" "kimi-a"}
              :timeout-seconds 300 :test-command "make test"}
        node {"id" "n1" "attempt_id" "a1" "revision_id" "r1"
              "brief" "edit a" "writes" ["a"] "model" "editor"}]
    (doseq [[mode build] [[:subagent swe/subagent-task-spec] [:http swe/http-task-spec]]]
      (let [base (build opts node)
            spec (#'swe/receipt-spec base node)]
        (is (= 1 (:version spec)))
        (is (nil? (contract/validate-spec mode spec)))
        (is (= (dissoc spec :version)
               (#'swe/receipt-spec (dissoc base :version) node)))))))
