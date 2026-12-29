(ns observability.boundary
  "OBS-02: Validation and coercion boundary for the observability subsystem.

  Pure functions that decode external data (JSON with snake_case or
  kebab-case keys) into Clojure values, and validate values against
  Malli schemas.  These functions never throw on invalid input;
  they return a result map with :ok? true/false."
  (:require [clojure.string :as str]
            [malli.core :as m]
            [malli.error :as me]
            [malli.transform :as mt]))

;; ---------------------------------------------------------------------------
;; Decoder transformer
;; ---------------------------------------------------------------------------

;; Converts snake_case keys to kebab-case keywords (e.g. \"run_id\" → :run-id).
;; Also accepts kebab-case keys directly.
;;
;; The string-transformer handles string-to-type coercion for built-in
;; types including :uuid, :keyword, :boolean, and inst? (ISO-8601 → Date).
(defn- snake->kebab-key
  "Convert a snake_case or kebab-case string key to a kebab-case keyword."
  [k]
  (-> (name k)
      (clojure.string/replace #"_" "-")
      keyword))

(def decode-transformer
  (mt/transformer
   (mt/key-transformer {:decode snake->kebab-key})
   mt/json-transformer
   mt/string-transformer))

;; ---------------------------------------------------------------------------
;; Public API
;; ---------------------------------------------------------------------------

(defn decode
  "Decode and validate `data` against Malli `schema`.

  Coerces string keys (snake_case or kebab-case) to kebab-case keywords,
  and transforms JSON string types to Clojure types (uuid, inst, keyword).

  Returns {:ok? true :value <decoded-value>} on success, or
          {:ok? false :errors <humanized-error-map>} on failure.
  Never throws."
  [schema data]
  (let [decoder (m/decoder schema decode-transformer)]
    (try
      (let [result (decoder data)]
        (if (m/validate schema result)
          {:ok? true :value result}
          (let [explanation (me/humanize (m/explain schema result))]
            {:ok? false :errors explanation})))
      (catch Exception e
        {:ok? false :errors {:decode-error (.getMessage e)}}))))

(defn validate
  "Validate `value` against Malli `schema` without decoding/coercion.

  Returns {:ok? true :value value} on success, or
          {:ok? false :errors <humanized-error-map>} on failure.
  Never throws."
  [schema value]
  (if (m/validate schema value)
    {:ok? true :value value}
    (let [explanation (me/humanize (m/explain schema value))]
      {:ok? false :errors explanation})))
