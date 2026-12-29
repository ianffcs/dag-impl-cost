(ns impl-dag.redaction-stores-test
  (:require [clojure.string :as str]
            [clojure.test :refer [deftest is testing]]
            [impl-dag.decision-memory :as memory]
            [impl-dag.project-rag]
            [impl-dag.redaction-test :as shapes]))

(def rag @#'impl-dag.project-rag/redact-credentials)

(deftest stores-remove-every-shape
  (doseq [[f redact] {"decision-memory" memory/redact-credentials "project-rag" rag}
          [k [text secret]] shapes/secrets]
    (testing (str f " " k)
      (is (not (str/includes? (redact (str "before " text)) secret))))))

(deftest project-rag-keeps-line-numbers
  (doseq [[k [text _]] shapes/secrets]
    (testing k
      (let [source (str "one\n" text "\ntwo\nthree\n")]
        (is (= (count (re-seq #"\n" source)) (count (re-seq #"\n" (rag source)))))))))