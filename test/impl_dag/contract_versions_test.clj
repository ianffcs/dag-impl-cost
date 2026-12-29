(ns impl-dag.contract-versions-test
  (:require [clojure.data.json :as json]
            [clojure.test :refer [deftest is]]
            [impl-dag.contract-versions :as versions]
            [impl-dag.document :as document]
            [impl-dag.judgment :as judgment]))

(def dag {"task" "build" "nodes" [{"id" "a" "brief" "edit" "deps" [] "writes" ["a"]}]})
(def routing {"dispatch_mode" "serial" "verification_model" "ver" "profile" "cost"
              "decisions" {"a" {"needs_plan" false "exec_model" "m"
                                "time_estimates" {"cost" 5 "fast" 5}
                                "cost_estimate" {"status" "estimated" "usd" 0.5 "basis" "t"}}}})

(defn- error [run]
  (try (run) nil (catch clojure.lang.ExceptionInfo e (:error-kind (ex-data e)))))

(deftest version-header
  (doseq [[kind data reader] [[:dag dag document/validate-dag-document]
                              [:routing routing #(judgment/parse-routing % ["a"])]
                              [:review {"decision" "accept"} #(versions/check! :review %)]]]
    (let [v1 (binding [versions/*write-v1* true] (versions/emit kind data))]
      (is (identical? data (versions/emit kind data)))
      (is (= (assoc data "version" 1) v1))
      (is (= data (versions/content kind v1)))
      (is (some? (reader data)))
      (is (some? (reader v1)))
      (doseq [v [2 0 false nil 1.0 "1"]]
        (is (= :unsupported-contract-version (error #(reader (assoc data "version" v)))))))))

(deftest result-schema
  (let [cases (json/read-str (slurp "test/impl_dag/fixtures/contract_versions/results.json"))]
    (is (= 7 (count cases)))
    (doseq [{:strs [ok result]} cases]
      (is (= (when-not ok :unsupported-contract-version)
             (error #(versions/check! :result result)))))))
