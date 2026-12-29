(ns impl-dag.args-test
  "OBS-12: argparse-equivalent option parsing."
  (:require [clojure.test :refer [deftest is testing]]
            [impl-dag.args :as cli-args]))

(def ^:private spec
  {"--profile" {:required true :choices ["cost" "fast"]} "--out-dir" {:required true} "--routing" {}})

(defn- error-text [args]
  (try (cli-args/parse "validate" spec args) nil
       (catch clojure.lang.ExceptionInfo e (ex-message e))))

(deftest missing-required-options-follow-declaration-order
  (testing "argparse names missing options in add_argument order, not sorted"
    (is (= "impl-dag validate: error: the following arguments are required: --profile, --out-dir"
           (error-text [])))
    (is (= "impl-dag validate: error: the following arguments are required: --out-dir"
           (error-text ["--profile" "cost"])))))

(deftest parse-accepts-complete-arguments
  (is (= {"--profile" "cost" "--out-dir" "/run"}
         (cli-args/parse "validate" spec ["--profile=cost" "--out-dir" "/run"])))
  (is (re-find #"invalid choice: 'bogus'" (error-text ["--profile" "bogus" "--out-dir" "/run"]))))
