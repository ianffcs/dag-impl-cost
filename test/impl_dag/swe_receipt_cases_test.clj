(ns impl-dag.swe-receipt-cases-test
  (:require [clojure.edn :as edn]
            [clojure.test :refer [deftest is testing]]
            [impl-dag.swe-wire :as swe]))

(def cases (edn/read-string (slurp "test/resources/execution-receipt-cases.edn")))

(def cases-digest "e4e90f9b727b6c27f382077bcd64baa19194775d216904d6a83dc13ed816a88a")

(deftest cases-are-the-producers
  (is (= cases-digest (swe/text-hash (slurp "test/resources/execution-receipt-cases.edn")))))

(deftest receipt-cases-file-is-not-empty
  (is (<= 4 (count cases))))

(deftest receipt-id-matches-swe-golden-cases
  (doseq [{:keys [input name receipt-id]} cases]
    (testing (str name)
      (is (= receipt-id (swe/execution-receipt-id (assoc input :identity (:request input))))))))

(deftest swe-producer-scope-cases
  (let [root (.toFile (java.nio.file.Files/createTempDirectory
                       "swe-receipts" (make-array java.nio.file.attribute.FileAttribute 0)))
        {:keys [input scope-cases]} (first cases)]
    (try
      (is (seq scope-cases))
      (doseq [mode [:http :subagent]
              [label targets changed accepted?] scope-cases]
        (testing (str mode " " label)
          (let [body (-> input (dissoc :request)
                         (assoc :mode mode :identity (:request input) :schema "swe-execution-receipt/v1"
                                :scope {:targets targets :changed changed :violations []}
                                :artifacts (mapv #(hash-map :path % :state :deleted) (distinct changed))))
                receipt (assoc body :receipt-id (swe/execution-receipt-id body))
                valid? (try (swe/validate-execution-receipt!
                             receipt (:request input) mode targets (get-in input [:gate :command]) root)
                            true (catch clojure.lang.ExceptionInfo _ false))]
            (is (= accepted? valid?)))))
      (finally (.delete root)))))
