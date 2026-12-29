(ns impl-dag.hashing-single-source-test
  (:require [clojure.java.io :as io]
            [clojure.string :as str]
            [clojure.test :refer [deftest is testing]]
            [impl-dag.role-election]))

(deftest text-digests-have-one-implementation
  (doseq [n ["single_task" "role_election" "price_snapshot" "decision_memory" "project_rag"
             "router_verifier" "routing_decisions" "omh_binding"]]
    (testing n
      (is (not (str/includes? (slurp (io/file "src/impl_dag" (str n ".clj"))) "MessageDigest"))))))

(deftest election-input-digest-is-unchanged
  (is (= "6d9eb45284090145dc16661b06abe01185a16a7dabba07c992a131bffa6b8114" (@#'impl-dag.role-election/input-digest {"b" 1 "a" "\u00e9"}))))