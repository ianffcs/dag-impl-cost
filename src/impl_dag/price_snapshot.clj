(ns impl-dag.price-snapshot
  "Pure model_price_snapshot/v1 validation shared with Small Router."
  (:require [clojure.data.json :as json]
            [impl-dag.hashing :refer [sha256-hex]]))
(defn- rate-string [v]
  (when (some? v) (format "%016x" (Double/doubleToLongBits (double v)))))
(defn fingerprint [models]
  (let [rows (mapv (fn [m] [(get m "id") (get m "provider") (get m "upstream_model")
                             (get m "status") (get m "unit")
                             (rate-string (get m "input_per_million"))
                             (rate-string (get m "output_per_million"))
                             (rate-string (get m "cached_input_per_million"))]) models)]
    (sha256-hex (json/write-str rows :escape-slash false :escape-unicode false))))
(defn- valid-rate? [v] (and (number? v) (Double/isFinite (double v)) (not (neg? v))))
(defn pricing [snapshot now-seconds]
  (let [models (get snapshot "models") generated (get snapshot "generated_at") expires (get snapshot "expires_at")
        ids (mapv #(get % "id") models)]
    (when-not (and (= "model_price_snapshot/v1" (get snapshot "schema_version"))
                   (= "router-config" (get snapshot "authority"))
                   (integer? generated) (integer? expires) (<= generated (+ now-seconds 30))
                   (< now-seconds expires) (< generated expires) (<= (- expires generated) 300)
                   (vector? models) (= ids (vec (sort (distinct ids))))
                   (every? (fn [m]
                             (and (every? #(and (string? %) (not (empty? %)))
                                          (map m ["id" "provider" "upstream_model"]))
                                  (case (get m "status")
                                    "unknown" (and (= "" (get m "unit"))
                                                   (every? nil? (map m ["input_per_million" "output_per_million" "cached_input_per_million"])))
                                    "priced" (and (= "USD_PER_MILLION_TOKENS" (get m "unit"))
                                                  (valid-rate? (get m "input_per_million"))
                                                  (valid-rate? (get m "output_per_million"))
                                                  (or (nil? (get m "cached_input_per_million"))
                                                      (valid-rate? (get m "cached_input_per_million"))))
                                    false))) models)
                   (= (get snapshot "fingerprint") (fingerprint models)))
      (throw (ex-info "invalid or stale pricing snapshot" {})))
    (into {} (for [m models :when (= "priced" (get m "status"))
                   :let [cached (get m "cached_input_per_million")]]
               [(get m "id") (cond-> {"input_per_million" (get m "input_per_million")
                              "output_per_million" (get m "output_per_million")
                              "provider" (get m "provider")
                              "price_source" "router-config" "price_fingerprint" (get snapshot "fingerprint")}
                             (some? cached) (assoc "cached_input_per_million" cached))]))))
