(ns run-role-election-tests
  (:require [clojure.test :as t]
            [impl-dag.role-election-test]
            [impl-dag.role-election-entrypoints-test]))

(defn -main []
  (t/run-tests 'impl-dag.role-election-test
               'impl-dag.role-election-entrypoints-test))
