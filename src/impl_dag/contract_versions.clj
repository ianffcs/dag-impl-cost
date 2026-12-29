(ns impl-dag.contract-versions
  "File envelope versions. A v1 header changes no execution content."
  (:require [impl-dag.errors :as errors]))

(def ^:dynamic *write-v1* false)
(def result-schema "impl_dag_single_task/v1")

(defn check! [kind value]
  (when (if (= kind :result)
          (not= result-schema (get value "schema_version"))
          (and (map? value) (contains? value "version") (not= 1 (get value "version"))))
    (errors/throw-error (str "Unsupported " (name kind) " contract version")
                        {:error-kind :unsupported-contract-version :contract kind}))
  value)

(defn content [kind value]
  (check! kind value)
  (if (map? value) (dissoc value "version") value))

(defn emit [kind value]
  (check! kind value)
  (if (and *write-v1* (map? value))
    (assoc value "version" 1)
    value))
