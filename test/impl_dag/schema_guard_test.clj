(ns impl-dag.schema-guard-test
  (:require [clojure.data.json :as json]
            [clojure.edn :as edn]
            [clojure.java.io :as io]
            [clojure.test :refer [deftest is testing]]
            [impl-dag.contract-versions :as versions]
            [impl-dag.contract-versions-test :as fixture]
            [impl-dag.decision-contract :as decision]
            [impl-dag.document :as document]
            [impl-dag.judgment :as judgment]
            [impl-dag.ledger :as ledger]
            [impl-dag.persisted-schema-test :refer [fixtures]]
            [impl-dag.questions :as questions]
            [impl-dag.run-store :as store]
            [impl-dag.scripted-agent :as fs]
            [impl-dag.single-task :as single]
            [impl-dag.swe-wire :as wire]
            [impl-dag.swe-contract :as contract]
            [impl-dag.system :as system]))

(deftest future-state-blocks-open-and-append
  (let [dir (fs/temp-dir) sys (system/make-system) root (io/file dir ".adaptive")
        manifest (io/file root "manifest.json")
        path (str (io/file dir "ledger.jsonl"))
        raw (slurp (str fixtures "manifest.json"))
        lines (slurp (str fixtures "ledger.jsonl"))]
    (.mkdirs root)
    (spit manifest raw)
    (spit path lines)
    (is (thrown-with-msg? clojure.lang.ExceptionInfo #"unsupported adaptive"
                          (store/run-store sys dir)))
    (is (not (.exists (io/file root "attempts"))))
    (is (= raw (slurp manifest)))
    (is (thrown-with-msg? clojure.lang.ExceptionInfo #"unsupported ledger schema.*:3"
                          (ledger/read-entries (:fs sys) path)))
    (is (thrown? clojure.lang.ExceptionInfo
                 (ledger/append-if-absent (:fs sys) path {"feature_id" "next"})))
    (is (= lines (slurp path)))
    (spit manifest "{\"schema_version\":1}\n")
    (is (= {"schema_version" 1} (store/load-manifest sys (store/run-store sys dir))))
    (is (= "{\"schema_version\":1}\n" (slurp manifest)))
    (spit path "{\"feature_id\":\"old\"}\n")
    (is (= [{"feature_id" "old"}] (ledger/read-entries (:fs sys) path)))))

(deftest headerless-and-versioned-files
  ;; At 38c1a0e each reader consumed these keys directly, without a header.
  (doseq [[kind old current] [[:dag fixture/dag document/validate-dag-document]
                              [:routing fixture/routing #(judgment/parse-routing % ["a"])]
                              [:review {"decision" "accept"} #(versions/check! :review %)]]]
    (testing (name kind)
      (is (some? (current old)))
      (let [v1 (binding [versions/*write-v1* true] (versions/emit kind old))
            wire (json/read-str (json/write-str v1))]
        (is (= 1 (get wire "version")))
        (is (= old (select-keys wire (keys old))))
        (is (some? (current wire)))
        (is (thrown? clojure.lang.ExceptionInfo (current (assoc wire "version" 2))))))))

(deftest pinned-result-roundtrip
  (let [record (get (first (json/read-str
                            (slurp "test/impl_dag/fixtures/contract_versions/results.json"))) "result")
        path (str (io/file (fs/temp-dir) "result.json"))]
    (is (= record (versions/check! :result record)))
    (#'single/write-json-atomic! path record)
    (let [legacy (json/read-str (slurp path))]
      (is (= "impl_dag_single_task/v1" (get legacy "schema_version")))
      (is (= "succeeded" (get-in legacy ["execution" "status"]))))))

(deftest swe-version-is-additive
  (let [examples (edn/read-string (slurp "test/impl_dag/fixtures/swe_node/cases.edn"))
        opts {:worktree-dir "/repo" :backend "kimi" :timeout-seconds 300 :test-command "make test"
              :model-aliases {"editor" "kimi-a"}}
        node {"id" "n1" "brief" "edit a" "writes" ["a"] "model" "editor"}]
    (doseq [[mode build] [[:http wire/http-task-spec] [:subagent wire/subagent-task-spec]]]
      (let [old (dissoc (mode examples) :version)
            new (build opts node)]
        (is (nil? (contract/validate-spec mode old)))
        (is (= 1 (:version new)))
        (is (= ["a"] (:target-files new)))
        (is (= "make test" (:test-cmd new)))
        (is (nil? (contract/validate-spec mode (dissoc new :version))))))))

(deftest decision-through-legacy-adapter
  (let [q {"criteria" {"run" "ok"}}
        request (decision/request "node_action" "compat" 5000 {"questions" {"q" q}})
        answer (decision/adapt request "old" "model" (constantly {"answers" {"q" "run"}}))]
    (is (decision/valid-result? request answer))
    (is (= "run" (get (questions/parse-answer "q" q (get-in answer ["action" "answers" "q"]))
                      "choice")))))
