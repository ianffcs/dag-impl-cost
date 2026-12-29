(ns impl-dag.palette-test
  (:require [clojure.string :as str]
            [clojure.test :refer [deftest is]]
            [impl-dag.palette :as palette]))

(deftest palette-covers-every-watch-status-word
  (doseq [status ["done" "running" "failed" "blocked" "pending"]]
    (is (contains? palette/tokens (palette/status-token status)) status))
  (is (every? #(contains? palette/status-tokens %) ["done" "running" "failed" "blocked" "pending"]))
  (is (nil? (palette/status-token "interrupted"))))

(deftest palette-css-matches-the-result-page-colours
  (let [css (palette/css-classes [:status/done :status/failed :status/running
                                  :status/blocked :status/pending])]
    (is (str/includes? css ".done{color:#8fe2a2}"))
    (is (str/includes? css ".failed{color:#ff9c9f}"))
    (is (str/includes? css ".running{color:#ffd48b}"))
    (is (str/includes? css ".blocked{color:#c9a0ff}"))
    (is (str/includes? css ".pending{color:#8a94a6}"))))

(deftest palette-styles-downgrade-through-colour-profiles
  (doseq [profile [:true-color :ansi256 :ansi :ascii]]
    (is (some? (palette/style-for :status/done profile)) profile))
  (is (= {:type :rgb :r 143 :g 226 :b 162}
         (:fg (palette/style-for :status/done :true-color))))
  (is (nil? (:fg (palette/style-for :status/done :ascii)))
      "the ascii profile strips colour")
  (is (= :ansi256 (:type (:fg (palette/style-for :status/done :ansi256))))))
