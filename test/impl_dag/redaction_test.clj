(ns impl-dag.redaction-test
  (:require [clojure.string :as str]
            [clojure.test :refer [deftest is testing]]
            [impl-dag.auto-split :as auto-split]
            [impl-dag.router-verifier :as router-verifier]))

(defn- run-of [n c] (apply str (repeat n c)))
(defn- pem-line [edge kind] (str "-----" edge " " kind "PRIVATE KEY-----"))

(def secrets
  {"aws" [(str "AKIA" (run-of 16 "Q")) "AKIA"]
   "github" [(str "ghp_" (run-of 36 "a")) "aaaa"]
   "jwt" [(str "eyJ" (run-of 12 "b") "." (run-of 12 "c") "." (run-of 12 "d")) "cccc"]
   "pem" [(str (pem-line "BEGIN" "") "\n" (run-of 24 "E") "\n" (pem-line "END" "")) "EEEE"]
   "cut pem" [(str (pem-line "BEGIN" "RSA ") "\n" (run-of 24 "F")) "FFFF"]
   "basic" [(str "Authorization: Basic " (run-of 24 "g")) "gggg"]
   "bearer" [(str "Bearer " (run-of 24 "h")) "hhhh"]
   "sk" [(str "sk-" "proj-" (run-of 24 "i")) "iiii"]
   "json" [(str "{\"api_key\": \"" (run-of 12 "j") "\"}") "jjjj"]})

(deftest every-shape-is-removed
  (doseq [[f redact] {"auto-split" (fn [api-key text] (#'auto-split/clean {:api-key api-key} 4000 text))
                      "router-verifier" router-verifier/redact}
          [k [text secret]] secrets]
    (testing (str f " " k)
      (let [out (redact nil (str "before " text " after"))]
        (is (not (str/includes? out secret)))
        (is (str/includes? out "[REDACTED]"))
        (is (str/starts-with? out "before "))))))

(deftest ordinary-text-is-unchanged
  (doseq [text ["a basic internationalization step" "src/impl_dag/token_count.clj"
                (str "sha256:" (run-of 64 "a")) "glm-5.3-flash-di" "used 120 tokens"]]
    (is (= text (router-verifier/redact nil text)))))