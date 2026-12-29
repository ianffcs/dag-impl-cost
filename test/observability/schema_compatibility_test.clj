(ns observability.schema-compatibility-test
  "OBS-04: Avro schema compatibility tests.

  Parses every .avsc file from classpath, verifies valid Avro schema,
  checks BACKWARD compatibility with itself, and tests evolution rules."
  (:require [clojure.java.io :as io]
            [clojure.test :refer [deftest is testing]]
            [clojure.string :as str])
  (:import [org.apache.avro Schema SchemaCompatibility
            SchemaCompatibility$SchemaCompatibilityType]
           [java.io File]))

;; ---------------------------------------------------------------------------
;; Helpers
;; ---------------------------------------------------------------------------

(defn find-avro-schemas
  "Find all .avsc files on the classpath under resources/avro/."
  []
  (let [avro-dir (io/resource "avro")]
    (when avro-dir
      (file-seq (io/file avro-dir)))))

(defn avro-schema-files
  "Return all .avsc files found on the classpath."
  []
  (filter #(and (.isFile ^File %) (.endsWith (.getName ^File %) ".avsc"))
          (find-avro-schemas)))

(defn parse-schema
  "Parse an .avsc file into an Avro Schema object."
  [^File f]
  (Schema/parse f))

(defn v1-schemas
  "Return all v1 schema files."
  []
  (filter #(str/includes? (.getPath ^File %) "/v1/") (avro-schema-files)))

;; ---------------------------------------------------------------------------
;; Schema parsing
;; ---------------------------------------------------------------------------

(deftest all-avsc-files-parse
  (testing "every .avsc file on the classpath parses as valid Avro schema"
    (let [files (avro-schema-files)]
      (is (pos? (count files)) "at least one .avsc file should exist")
      (doseq [f files]
        (testing (str "parsing " (.getName f))
          (is (instance? Schema (parse-schema f))
              (str (.getName f) " should parse as valid Avro schema")))))))

;; ---------------------------------------------------------------------------
;; Self-compatibility
;; ---------------------------------------------------------------------------

(deftest v1-schemas-self-compatible
  (testing "each v1 schema is BACKWARD-compatible with itself"
    (doseq [f (v1-schemas)]
      (let [schema (parse-schema f)
            result (SchemaCompatibility/checkReaderWriterCompatibility schema schema)]
        (is (= SchemaCompatibility$SchemaCompatibilityType/COMPATIBLE
               (.getType result))
            (str (.getName f) " should be BACKWARD-compatible with itself"))))))

;; ---------------------------------------------------------------------------
;; Evolution: adding nullable field with default → compatible
;; ---------------------------------------------------------------------------

(deftest add-nullable-field-with-default-is-compatible
  (testing "adding a nullable field with default is BACKWARD compatible"
    (let [original-str "{ \"type\": \"record\", \"name\": \"TestRecord\", \"namespace\": \"observability.v1.test\", \"fields\": [{\"name\": \"id\", \"type\": \"string\"}] }"
          evolved-str  "{ \"type\": \"record\", \"name\": \"TestRecord\", \"namespace\": \"observability.v1.test\", \"fields\": [{\"name\": \"id\", \"type\": \"string\"}, {\"name\": \"label\", \"type\": [\"null\", \"string\"], \"default\": null}] }"
          original (Schema/parse original-str)
          evolved  (Schema/parse evolved-str)
          result   (SchemaCompatibility/checkReaderWriterCompatibility original evolved)]
      (is (= SchemaCompatibility$SchemaCompatibilityType/COMPATIBLE
             (.getType result))
          "adding nullable field with default should be BACKWARD compatible"))))

;; ---------------------------------------------------------------------------
;; Evolution: removing required field → incompatible
;; ---------------------------------------------------------------------------

(deftest remove-required-field-is-incompatible
  (testing "removing a required field is BACKWARD incompatible"
    (let [original-str "{ \"type\": \"record\", \"name\": \"TestRecord\", \"namespace\": \"observability.v1.test\", \"fields\": [{\"name\": \"id\", \"type\": \"string\"}, {\"name\": \"name\", \"type\": \"string\"}] }"
          evolved-str  "{ \"type\": \"record\", \"name\": \"TestRecord\", \"namespace\": \"observability.v1.test\", \"fields\": [{\"name\": \"id\", \"type\": \"string\"}] }"
          original (Schema/parse original-str)
          evolved  (Schema/parse evolved-str)
          result   (SchemaCompatibility/checkReaderWriterCompatibility original evolved)]
      (is (= SchemaCompatibility$SchemaCompatibilityType/INCOMPATIBLE
             (.getType result))
          "removing a required field should be BACKWARD incompatible"))))
