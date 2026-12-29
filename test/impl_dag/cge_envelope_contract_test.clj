(ns impl-dag.cge-envelope-contract-test
  (:require [clojure.data.json :as json]
            [clojure.string :as str]
            [clojure.test :refer [deftest is testing]]
            [impl-dag.swe-wire :as swe]))

(def corpus-path "test/impl_dag/fixtures/cge_envelope/envelope-cases.json")
(def corpus-digest "36113a34cc50d8c1b554eca0ae539f73ec779636d31018dd525da82fcd0d4210")
(def cases (json/read-str (slurp corpus-path :encoding "UTF-8") :key-fn keyword))

(defn- processed [text]
  (let [opts {:worktree-dir "/work/repo" :test-command "make test" :backend "kimi"
              :model-aliases {"model-a" "kimi-a"} :timeout-seconds 300 :envelope text}
        node {"id" "n" "model" "model-a" "writes" ["a"] "brief" "change a"}]
    [#(:envelope (swe/subagent-task-spec opts node))
     #(:envelope (swe/http-task-spec opts node))
     #(#'swe/shared-index-envelope! (constantly {:stdout text :exit 0 :stderr ""})
                                   "." "target/no-index-for-fixture" "architecture" node)]))

(deftest corpus-is-the-producers
  (is (= corpus-digest (swe/text-hash (slurp corpus-path :encoding "UTF-8")))))

(deftest check-before-building-a-prompt
  (doseq [{:keys [Name Text Supplied Produced]} cases
          [run accept?] (map vector (processed Text) [Supplied Supplied Produced])]
    (testing Name
      (let [result (try {:envelope (run)} (catch Exception e {:error e}))]
        (if accept?
          (is (= Text (:envelope result)))
          (let [e (:error result)]
            (is (= :envelope-failed (:error-kind (ex-data e))))
            (is (not (str/includes? (str e (ex-data e)) "task: altered")))))))))
