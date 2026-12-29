(ns impl-dag.run-history-test
  (:require [clojure.test :refer [deftest is]]
            [clojure.data.json :as json]
            [clojure.java.io :as io]
            [impl-dag.run-history :as history]
            [impl-dag.ledger :as ledger]
            [observability.filesystem :as filesystem]))

(deftest ledger-source-matches-summary
  (let [fs (filesystem/real-filesystem)
        path (str (System/getProperty "java.io.tmpdir") "/run-history-ledger-" (random-uuid))
        entry {"feature_id" "fixture" "project" "p"
               "model_bets" [{"model" "m" "outcome" "good" "weight" 2
                              "duration_seconds" 12 "cost_usd" 0.1}]}]
    (try
      (spit path (json/write-str entry))
      (let [entries (ledger/read-entries fs path)
            expected (get (ledger/summarize entries) "models")]
        (doseq [source [(history/ledger-adapter fs path)
                        (history/ledger-entries-adapter entries)]]
          (is (= expected (history/model-stats [source] {})))
          (is (= expected (history/model-stats [source] {"project" "p"})))
          (is (= {} (history/model-stats [source] {"project" "other"})))))
      (finally (.delete (io/file path))))))

(deftest router-log-streaming-cases
  (let [dir (str (System/getProperty "java.io.tmpdir") "/run-history-test-" (random-uuid))
        path (str dir "/router.jsonl")]
    (.mkdirs (io/file dir))
    (try
      (spit path (str "{\"msg\":\"chat_completion\",\"model\":\"m\",\"status\":200,\"latency_ms\":10}\n"
                      "{\"msg\":\"chat_completion\",\"model\":\"m\",\"status\":500,\"latency_ms\":30}\n"
                      "{\"msg\":\"chat_completion\",\"model\":\"n\",\"status\":200}\n"
                      "not-json\n"))
      (let [stats (history/model-stats [(history/router-log-adapter path)] {})]
        (is (= 2 (get-in stats ["m" "router_requests"])))
        (is (= 0.5 (get-in stats ["m" "router_failure_rate"])))
        (is (= 20.0 (get-in stats ["m" "router_median_latency_ms"])))
        (is (= 1 (get-in stats ["n" "router_requests"])))
        (is (= 1 (::history/invalid-json-lines (meta stats))))
        (is (nil? (get stats "invalid-json"))))
      (spit path "")
      (is (= {} (history/model-stats [(history/router-log-adapter path)] {})))
      (is (= {} (history/model-stats [(history/router-log-adapter (str path ".missing"))] {})))
      (finally (doseq [f (reverse (file-seq (io/file dir)))] (.delete f))))))

(deftest router-log-respects-project
  (let [path (str (System/getProperty "java.io.tmpdir") "/run-history-project-" (random-uuid))]
    (try
      (spit path (str "{\"msg\":\"chat_completion\",\"project\":\"alpha\",\"model\":\"m\",\"status\":200}\n"
                      "{\"msg\":\"chat_completion\",\"project\":\"beta\",\"model\":\"m\",\"status\":500}\n"))
      (let [stats (history/model-stats [(history/router-log-adapter path)] {"project" "alpha"})]
        (is (= 1 (get-in stats ["m" "router_requests"])))
        (is (= 0.0 (get-in stats ["m" "router_failure_rate"]))))
      (finally (.delete (io/file path))))))
