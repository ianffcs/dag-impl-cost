(ns observability.compose-ports-test
  (:require [clojure.test :refer [deftest is]]
            [clojure.string :as str]))

(deftest compose-ports-loopback-only
  (let [mappings (->> (slurp "compose.yaml")
                      (re-seq #"(?m)^\s+- \"([0-9.:]+)\"\s*$")
                      (map second))]
    (is (= 3 (count mappings)))
    (doseq [m mappings]
      (is (str/starts-with? m "127.0.0.1:")))))
