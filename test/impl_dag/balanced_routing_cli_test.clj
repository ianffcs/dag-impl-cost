(ns impl-dag.balanced-routing-cli-test
  (:require [clojure.test :refer [deftest is]]
            [clojure.data.json :as j]
            [impl-dag.balanced-routing :as b]
            [impl-dag.cli :as cli]))

(deftest score-command-matches-score-models
  (let [ms ["p/a" "p/b"]
        x {:jobs {:one ms} :pricing {} :model_stats {}}
        want {"one" (b/score-models {:models ms :pricing {} :model-stats {}})}]
    (is (= (str (j/write-str want) "\n")
           (with-in-str (j/write-str x) (with-out-str (b/command ["score"])))))))

(deftest score-command-rejects-bad-json
  (doseq [s ["{" "{}" (j/write-str {:jobs {:one "model"}})
             (j/write-str {:jobs {:one [1]}}) (j/write-str {:jobs {} :pricing []})]]
    (is (= 2 (with-in-str s (b/command ["score"]))))))

(deftest cli-dispatches-balanced-routing
  (is (= 'impl-dag.balanced-routing/command (cli/commands "balanced-routing")))
  (is (re-find #"balanced-routing" cli/usage)))
