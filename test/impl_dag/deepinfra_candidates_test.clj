(ns impl-dag.deepinfra-candidates-test
  "OBS-12: the `deepinfra-candidates` command tests — pure logic and
  end-to-end through the injected system.

  Tests mirror the Python oracle contracts in
  test/fixtures/python-contracts/model_catalog.json."
  (:require [clojure.data.json :as json]
            [clojure.test :refer [deftest is testing]]
            [impl-dag.cli :as cli]
            [impl-dag.deepinfra-candidates :as dc]
            [impl-dag.system :as system]
            [observability.fakes :as fakes]))

;; ---------------------------------------------------------------------------
;; deepinfra-models helper
;; ---------------------------------------------------------------------------

(deftest deepinfra-models-helper
  (testing "deepinfra-models returns sorted eligible models"
    (let [pricing {"gemma-4-31b-it" {"provider" "deepinfra"}
                   "glm-5-3" {"provider" "deepinfra"}
                   "kimi-k3-deepinfra" {}
                   "other" {"provider" "openai"}}
          result (dc/deepinfra-models (vec (keys pricing)) pricing)]
      (is (= ["gemma-4-31b-it" "glm-5-3" "kimi-k3-deepinfra"] result)))))

(deftest deepinfra-models-id-contains-deepinfra
  (testing "deepinfra-models includes models whose id contains deepinfra"
    (let [pricing {"kimi-k3-deepinfra" {"provider" "openai"}
                   "gemma-4-31b-it" {"provider" "deepinfra"}}
          result (dc/deepinfra-models (vec (keys pricing)) pricing)]
      (is (= ["gemma-4-31b-it" "kimi-k3-deepinfra"] result)))))

(deftest deepinfra-models-empty-when-none-eligible
  (testing "deepinfra-models returns empty when no models are eligible"
    (let [pricing {"model-a" {"provider" "openai"}
                   "model-b" {"provider" "azure"}}
          result (dc/deepinfra-models (vec (keys pricing)) pricing)]
      (is (= [] result)))))

(deftest deepinfra-models-case-insensitive-provider
  (testing "deepinfra-models provider check is case-insensitive"
    (let [pricing {"model-a" {"provider" "DeepInfra"}}
          result (dc/deepinfra-models ["model-a"] pricing)]
      (is (= ["model-a"] result)))))

;; ---------------------------------------------------------------------------
;; End-to-end command tests
;; ---------------------------------------------------------------------------

(defn- with-deepinfra-run
  "Build a system over a fake fs containing pricing.json, with a fake fetch.
  Writes pricing.json to the default location (the project root)."
  [{:keys [pricing fetch env]}]
  (let [fs (:filesystem (fakes/fake-filesystem))
        _ (when pricing
            (.write-atomic! fs "/tmp/pricing.json"
                            (json/write-str pricing)))
        system (system/make-system {:env (merge {"IMPL_DAG_PRICING" "/tmp/pricing.json"}
                                                (or env {}))
                                    :fs fs
                                    :fetch (or fetch (fn [] (vec (keys pricing))))})]
    system))

(defn- run-deepinfra
  "Run the deepinfra-candidates command and return {:code :out :err}."
  [system & args]
  (let [out (java.io.StringWriter.)
        err (java.io.StringWriter.)]
    {:code (binding [*out* out *err* err]
             (cli/main (into ["deepinfra-candidates"] args) system))
     :out (str out)
     :err (str err)}))

(deftest candidates-are-live-deepinfra-ids-sorted
  (testing "deepinfra-candidates returns sorted live DeepInfra IDs"
    (let [pricing {"gemma-4-31b-it" {"provider" "deepinfra"}
                   "glm-5-3" {"provider" "deepinfra"}
                   "kimi-k3-deepinfra" {}
                   "other" {"provider" "openai"}}
          system (with-deepinfra-run {:pricing pricing})
          result (run-deepinfra system)]
      (is (zero? (:code result)))
      (let [data (json/read-str (:out result))]
        (is (= ["gemma-4-31b-it" "glm-5-3" "kimi-k3-deepinfra"]
               (get data "candidates")))))))

(deftest fewer-than-two-candidates-is-an-error
  (testing "deepinfra-candidates errors with fewer than 2 candidates"
    (let [pricing {"gemma-4-31b-it" {"provider" "deepinfra"}}
          system (with-deepinfra-run {:pricing pricing})
          result (run-deepinfra system)]
      (is (= 2 (:code result)))
      (is (.contains (:err result)
                     "Need at least two distinct DeepInfra models for execution and independent verification")))))

(deftest zero-candidates-is-an-error
  (testing "deepinfra-candidates errors with zero candidates"
    (let [pricing {"other" {"provider" "openai"}}
          system (with-deepinfra-run {:pricing pricing})
          result (run-deepinfra system)]
      (is (= 2 (:code result)))
      (is (.contains (:err result) "Need at least two")))))

(deftest deepinfra-candidates-command-resolves
  (testing "the deepinfra-candidates command is in the command table"
    (is (contains? cli/commands "deepinfra-candidates"))
    (is (= 'impl-dag.deepinfra-candidates/command
           (get cli/commands "deepinfra-candidates")))))

(deftest deepinfra-candidates-with-pricing-id-contains-deepinfra
  (testing "deepinfra-candidates includes models whose id contains deepinfra even without provider marking"
    (let [pricing {"kimi-k3-deepinfra" {"provider" "openai"}
                   "gemma-4-31b-it" {"provider" "deepinfra"}
                   "glm-5-3" {"provider" "deepinfra"}}
          system (with-deepinfra-run {:pricing pricing})
          result (run-deepinfra system)]
      (is (zero? (:code result)))
      (let [data (json/read-str (:out result))]
        (is (= 3 (count (get data "candidates"))))
        (is (some #(= "kimi-k3-deepinfra" %) (get data "candidates")))))))

(deftest deepinfra-candidates-missing-pricing-file
  (testing "deepinfra-candidates with missing pricing.json returns empty candidates"
    (let [fs (:filesystem (fakes/fake-filesystem))
          system (system/make-system {:env {}
                                      :fs fs
                                      :fetch (fn [] ["gemma-4-31b-it"])})
          result (run-deepinfra system)]
      (is (= 2 (:code result)))
      (is (.contains (:err result) "Need at least two")))))