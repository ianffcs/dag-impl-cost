(ns impl-dag.review-start-pass-test
  (:require [clojure.test :refer [deftest is]]
            [impl-dag.adaptive-cli :as cli]
            [impl-dag.review :as review]))

(deftest review-receives-the-pass-starter
  (let [seen (atom nil)]
    (with-redefs [review/command (fn [& args] (reset! seen args) 0)]
      (is (= 0 (cli/command {:env {}} ["review" "--out-dir" "/run"]))))
    (is (= "/run" (get (second @seen) "--out-dir")))
    (is (= cli/start-review-pass! (nth @seen 2 nil)))))