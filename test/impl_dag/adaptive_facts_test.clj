(ns impl-dag.adaptive-facts-test
  (:require [clojure.test :refer [deftest is testing]]
            [impl-dag.adaptive-facts :as facts]
            [observability.fakes :as fakes]
            [observability.events :as events]))

(deftest terminal-pass-records-map-to-run-lifecycle-facts
  (let [pass {"pass_id" "pass-1" "revision_id" "rev-1" "node_id" "node-a"
              "direction" "forward" "status" "done" "markdown_version" "sha256:abc"
              "occurred_at" "2026-11-19T12:00:00Z"}
        mapped (facts/terminal-facts [pass])
        fact (first mapped)]
    (is (= 1 (count mapped)))
    (is (= "node:pass:completed" (:event-type fact)))
    (is (= "node:pass:pass-1:rev-1:node-a:forward" (:fact-key fact)))
    (is (= "2026-11-19T12:00:00Z" (:occurred-at fact)))
    (is (= "done" (get-in fact [:payload "status"])))
    (is (= {"pass_id" "pass-1" "revision_id" "rev-1" "node_id" "node-a"
            "direction" "forward" "markdown_version" "sha256:abc"}
           (get-in fact [:payload "attributes"])))
    (is (= :run-lifecycle (events/classify-event-type (:event-type fact))))))

(deftest terminal-distillation-records-have-distinct-stable-fact-keys
  (let [base {"pass_id" "pass-1" "revision_id" "rev-1" "node_id" "node-a"
              "direction" "backward" "status" "done" "markdown_version" 3
              "occurred_at" "2026-11-19T12:00:00Z"}
        distill (assoc base "distillation_id" "distill-7")
        mapped (facts/terminal-facts [base distill])
        [pass-fact distill-fact] mapped]
    (testing "each durable terminal kind keeps its run-lifecycle event type"
      (is (= ["node:pass:completed" "node:distill:completed"]
             (mapv :event-type mapped))))
    (is (= "node:pass:pass-1:rev-1:node-a:backward"
           (:fact-key pass-fact)))
    (is (= "node:distill:pass-1:rev-1:node-a:backward:distill-7"
           (:fact-key distill-fact)))
    (is (not= (:fact-key pass-fact) (:fact-key distill-fact)))
    (is (= "3" (get-in distill-fact [:payload "attributes" "markdown_version"])))
    (is (= "distill-7" (get-in distill-fact [:payload "attributes" "distillation_id"])))
    (is (= mapped (facts/terminal-facts [base distill])))))

(deftest terminal-fact-mapping-ignores-nonterminal-or-incomplete-records
  (is (empty? (facts/terminal-facts
               [{"pass_id" "p" "revision_id" "r" "node_id" "n" "direction" "forward"
                 "status" "running" "markdown_version" 1 "occurred_at" "2026-11-19T12:00:00Z"}
                {"pass_id" "p" "node_id" "n" "direction" "forward" "status" "done"
                 "markdown_version" 1 "occurred_at" "2026-11-19T12:00:00Z"}]))))

(deftest durable-pass-snapshot-projects-pass-and-distillation-terminals
  (let [pass {"id" "pass-1"
              "markdown" {"forward" {"node-a" {"version_id" "markdown-v1"}}}
              "nodes" {"node-a" {"direction" "forward" "state" "done"
                                 "finished_at" "2026-11-19T12:00:00Z"}}
              "distillations" {"distill-1" {"direction" "forward" "node_id" "node-a"
                                             "state" "done" "created_at" "2026-11-19T12:01:00Z"}}}]
    (is (= [{"pass_id" "pass-1" "revision_id" "rev-1" "node_id" "node-a"
             "direction" "forward" "status" "done" "markdown_version" "markdown-v1"
             "occurred_at" "2026-11-19T12:00:00Z"}
            {"pass_id" "pass-1" "revision_id" "rev-1" "node_id" "node-a"
             "direction" "forward" "status" "done" "markdown_version" "markdown-v1"
             "occurred_at" "2026-11-19T12:01:00Z" "distillation_id" "distill-1"}]
           (facts/pass-terminal-records pass "rev-1")))))

(deftest durable-terminal-reconciliation-uses-existing-outbox-deduplication
  (let [fs (:filesystem (fakes/fake-filesystem))
        system {:fs fs :clock nil}
        options {:outbox-dir "/tmp/adaptive-terminal-facts"
                 :identity {:run-id "run-1" :user-id "user-1"}}
        pass {"id" "pass-1"
              "markdown" {"forward" {"node-a" {"version_id" "v1"}}}
              "nodes" {"node-a" {"direction" "forward" "state" "done"
                                 "finished_at" "2026-11-19T12:00:00Z"}}}
        first-write (facts/reconcile-pass! system options pass "rev-1")
        second-write (facts/reconcile-pass! system options pass "rev-1")]
    (is (= 1 (count first-write)))
    (is (empty? second-write))
    (is (= "run-1" (get (first first-write) "run_id")))
    (is (= "node:pass:completed" (get (first first-write) "event_type")))))
