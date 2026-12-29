(ns impl-dag.price-snapshot-test
 (:require [clojure.test :refer [deftest is]] [clojure.data.json :as json]
           [impl-dag.price-snapshot :as snapshot]
           [impl-dag.cost :as cost]
           [impl-dag.routing-decisions :as routing]
           [observability.io :as io]))
(def fixture (json/read-str (slurp "test/fixtures/pricing/snapshot.json")))
(deftest shared-go-fixture
 (is (= (get fixture "fingerprint") (snapshot/fingerprint (get fixture "models"))))
 (let [p (snapshot/pricing fixture 1700000010)]
  (is (= 0 (get-in p ["a" "input_per_million"])))
  (is (not (contains? p "b")))))
(deftest rejects-stale-tampered-and-malformed
 (doseq [s [(assoc fixture "fingerprint" "bad") (assoc fixture "expires_at" 1700000000)
            (assoc fixture "generated_at" 1700001000)
            (assoc-in fixture ["models" 0 "input_per_million"] -1)
            (assoc-in fixture ["models" 0 "input_per_million"] nil)]]
  (is (thrown? Exception (snapshot/pricing s 1700000010)))))

(deftest special-identity-and-rate-bits
 (let [models (assoc-in (get fixture "models") [0 "upstream_model"] "angle<unicode-λ")]
  (is (string? (snapshot/fingerprint models)))))

(deftest authoritative-port-and-stale-prices
 (let [clock (reify io/Clock (now [_] (java.time.Instant/ofEpochSecond 1700000010)))
       system {:clock clock :fetch-pricing (constantly fixture)}
       prices (cost/system-pricing-table system)
       changed (assoc fixture "fingerprint" "tampered")]
  (is (= 0 (get-in prices ["a" "input_per_million"])))
  (is (= (get fixture "fingerprint") (:price-fingerprint (meta prices))))
  (is (= {} (cost/system-pricing-table (assoc system :fetch-pricing (constantly changed)))))
  (is (= 1 (count
         (routing/stale-inputs {"price_fingerprint" "old"} {"price_fingerprint" "new"}))))))

(deftest pricing-keeps-a-published-cached-rate
 (let [with-rate (fn [cached]
                   (let [models [{"id" "m" "provider" "p" "upstream_model" "u" "status" "priced"
                                  "unit" "USD_PER_MILLION_TOKENS" "input_per_million" 1.0
                                  "output_per_million" 2.0 "cached_input_per_million" cached}]]
                     (get (snapshot/pricing {"schema_version" "model_price_snapshot/v1" "authority" "router-config"
                                             "generated_at" 100 "expires_at" 200 "models" models
                                             "fingerprint" (snapshot/fingerprint models)} 150) "m")))]
  (is (= 0.1 (get (with-rate 0.1) "cached_input_per_million")))
  (is (not (contains? (with-rate nil) "cached_input_per_million")))))
