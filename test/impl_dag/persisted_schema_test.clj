(ns impl-dag.persisted-schema-test
  (:require [clojure.string :as str]
            [clojure.test :refer [deftest is]]
            [impl-dag.persisted-schema :as schema]))

(def fixtures "test/impl_dag/fixtures/schema_guard/")

(deftest mixed-lines-and-future-manifest
  (let [read-file #(slurp (str fixtures %))]
    (is (= [true true false]
           (mapv #(schema/supported? :ledger (schema/decode %))
                 (str/split-lines (read-file "ledger.jsonl")))))
    (is (false? (schema/supported? :manifest (schema/decode (read-file "manifest.json")))))
    (is (false? (schema/supported? :manifest {})))
    (is (schema/supported? :manifest {"schema_version" 1}))
    (doseq [major [nil false "1" 1.0 2]]
      (is (false? (schema/supported? :ledger {"schema_version" major}))))
    (is (thrown? Exception (schema/decode "{}{}")))))
