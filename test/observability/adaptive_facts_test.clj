(ns observability.adaptive-facts-test
  (:require [clojure.test :refer [deftest is]]
            [impl-dag.adaptive-facts :as facts]
            [observability.publisher :as publisher]))

(deftest terminal-pass-records-map-to-avro
  (let [pass {"pass_id" "pass-1" "revision_id" "rev-1" "node_id" "node-a"
              "direction" "forward" "status" "done" "markdown_version" "sha256:abc"
              "occurred_at" "2026-11-19T12:00:00Z"}
        fact (first (facts/terminal-facts [pass]))
        schema (publisher/load-avro-schema :run-lifecycle)
        record (publisher/map-outbox-line-to-generic-record
                  {:schema-version 1
                   :event-id (java.util.UUID/randomUUID)
                   :fact-key (:fact-key fact)
                   :event-type (:event-type fact)
                   :run-id "run-1"
                   :user-id "user-1"
                   :occurred-at (java.util.Date.)
                   :sequence-number 1
                   :payload (:payload fact)}
                  schema :run-lifecycle)]
    (is (= "done" (.get record "status")))
    (is (= (get-in fact [:payload "attributes"]) (.get record "attributes")))))
