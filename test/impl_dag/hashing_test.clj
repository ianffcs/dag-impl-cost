(ns impl-dag.hashing-test
  (:require [clojure.string :as str]
            [clojure.test :refer [are deftest is]]
            [impl-dag.hashing :as hashing]
            [impl-dag.omh-binding :as binding]
            [impl-dag.price-snapshot :as prices]
            [impl-dag.routing-decisions]))

(deftest known-answers
  (are [text hex] (= hex (hashing/sha256-hex text))
    "" "e3b0c44298fc1c149afbf4c8996fb92427ae41e4649b934ca495991b7852b855"
    "abc" "ba7816bf8f01cfea414140de5dae2223b00361a396177a9cb410ff61f20015ad"
    "\u00e9" "4a99557e4033c3539de2eb65472017cad5f9557f7a0625a09f1c3f6e2ba69c4c"))

(deftest stored-digests-are-unchanged
  (is (= "7e18f737311b2dc3b2f269dd78396b0351f14fb66efa879f768cb23181883c78"
         (@#'impl-dag.routing-decisions/model-fingerprint ["b" "a" "a"])))
  (is (str/ends-with? (binding/binding-path "/omh" "s")
                      "043a718774c572bd8a25adbeb1bfcd5c0256ae11cecf9f9c3f925d0e52beaf89.json"))
  (is (= "bc1a16ab3422dfe11391ab73720d09c2fc7ba6d2447a44cf40a02ef22134efe7"
         (prices/fingerprint [{"id" "m" "provider" "p" "upstream_model" "\u00e9/x" "status" "ok" "unit" "usd"
                               "input_per_million" 0.5 "output_per_million" 1.25}]))))
