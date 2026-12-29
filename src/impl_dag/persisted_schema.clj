(ns impl-dag.persisted-schema
  "Version gate for durable JSON. Only the ledger predates its header."
  (:require [clojure.data.json :as json]
            [clojure.string :as str]))

(defn supported? [kind record]
  (and (map? record)
       (or (= 1 (get record "schema_version"))
           (and (= :ledger kind) (not (contains? record "schema_version"))))))

(defn decode [text]
  (json/read-str (str/trimr text) :extra-data-fn json/on-extra-throw))
