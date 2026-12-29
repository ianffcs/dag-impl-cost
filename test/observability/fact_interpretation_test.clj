(ns observability.fact-interpretation-test
  "DEEP-1: the meaning of outbox facts, read from lines the real impl-dag
  producers write.  The emit helpers are shared with the adapter tests."
  (:require [clojure.data.json :as json]
            [clojure.string :as str]
            [clojure.test :refer [deftest is]]
            [impl-dag.adaptive-facts :as adaptive-facts]
            [impl-dag.observability :as obs]
            [impl-dag.run-lifecycle :as run-lifecycle]
            [observability.events :as events]
            [observability.fact-interpretation :as interpretation]
            [observability.fakes :as fakes]
            [observability.filesystem :as filesystem])
  (:import [java.nio.file Files]
           [java.nio.file.attribute FileAttribute]
           [java.time Instant]))

(def ^:private fs (filesystem/real-filesystem))

(defn new-run
  "A run writing to its own <dir>/.observability outbox."
  []
  {:dir (str (Files/createTempDirectory "fact-interpretation-" (make-array FileAttribute 0)))
   :run-id (str (random-uuid))})

(defn- outbox-dir [run] (str (:dir run) "/.observability"))

(defn- at-clock [iso] {:clock (:clock (fakes/fake-clock (Instant/parse iso)))})

(defn- feature [run]
  {"id" "feat-1" "run_id" (:run-id run) "user_id" "user-1" "outbox_dir" (outbox-dir run)})

(defn emit-run-status! [run iso status]
  (run-lifecycle/set-run-status-with-events!
   (at-clock iso) fs (outbox-dir run) (feature run) status {}))

(defn emit-node-facts!
  "node n1 started and completed, node n2 failed."
  [run]
  (let [dir (outbox-dir run)]
    (obs/emit-node-event fs dir "feat-1" "n1" (:run-id run) "user-1" "started"
                         {"node_id" "n1" "model" "m"})
    (run-lifecycle/emit-node-completed! (at-clock "2026-01-01T00:00:10Z") fs dir (feature run)
                                        "n1" {:model "m" :duration-seconds 1.0})
    (run-lifecycle/emit-node-failed! (at-clock "2026-01-01T00:00:10Z") fs (feature run)
                                     "n2" {:model "m" :error "x" :out-dir dir})))

(defn emit-pass! [run iso status]
  (adaptive-facts/reconcile-terminal-facts!
   (assoc (at-clock iso) :fs fs)
   {:outbox-dir (outbox-dir run) :identity {:run-id (:run-id run) :user-id "user-1"}}
   [{"pass_id" "p1" "revision_id" "rev-1" "node_id" "n1" "direction" "forward"
     "status" status "markdown_version" "sha256:abc" "occurred_at" iso}]))

(defn emit-attempts!
  "Node n1: attempt a1 failed at 0.07 USD, then a2 was accepted at 0.05 USD."
  [run]
  (let [attempt (fn [id state cost accepted-at]
                  {"id" id "node_id" "n1" "revision_id" "rev-1" "model" "m" "stage" "exec"
                   "state" state "started_at" "2026-01-01T00:00:00Z"
                   "finished_at" "2026-01-01T00:00:01Z" "accepted_at" accepted-at
                   "metrics" {"actual_cost_usd" cost "duration_seconds" 1.0}})]
    (adaptive-facts/reconcile!
     {:fs fs}
     {:outbox-dir (outbox-dir run) :identity {:run-id (:run-id run) :user-id "user-1"}}
     {"feature_id" "feat-1" "accepted" {"n1" "a2"}
      "attempts" {"a1" (attempt "a1" "failed" 0.07 nil)
                  "a2" (attempt "a2" "done" 0.05 "2026-01-01T00:00:02Z")}})))

(defn facts
  "The run's outbox as [topic decoded-line] pairs, in file order."
  [run]
  (for [line (str/split-lines (slurp (str (outbox-dir run) "/outbox.jsonl")))
        :let [{:keys [ok? value]} (events/validate-outbox-line (json/read-str line :key-fn keyword))]]
    (do (assert ok? line)
        [(events/classify-event-type (:event-type value)) value])))

(defn- interpreted [run k]
  (for [[topic line] (facts run)
        :let [fact (interpretation/interpret topic line)]
        :when (contains? fact k)]
    [(:event-type line) (k fact)]))

(deftest run-facts-have-a-phase-and-other-facts-do-not-test
  (let [run (new-run)]
    (doseq [status ["running" "done" "failed" "cancelled" "interrupted"]]
      (emit-run-status! run "2026-01-01T00:00:00Z" status))
    (emit-node-facts! run)
    (emit-pass! run "2026-01-01T00:00:10Z" "failed")
    (is (= [["run:feat-1:started" "started"] ["run:feat-1:completed" "completed"]
            ["run:feat-1:failed" "failed"] ["run:feat-1:cancelled" nil]
            ["run:feat-1:interrupted" nil] ["node:feat-1:n1:started" nil]
            ["node:feat-1:n1:completed" nil] ["node:feat-1:n2:failed" nil]
            ["node:pass:completed" nil]]
           (interpreted run :status)))
    (is (nil? (interpretation/run-phase "run:created" "created")))))

(deftest adaptive-usage-names-its-attempt-test
  (let [run (new-run)]
    (emit-attempts! run)
    (is (= [["stage-metric:feat-1:n1:a1:exec" "a1"] ["stage-metric:feat-1:n1:a2:exec" "a2"]]
           (filter #(str/starts-with? (first %) "stage-metric:")
                   (interpreted run :attempt-id))))))

(deftest legacy-usage-has-no-attempt-test
  (let [run (new-run)
        payload (merge (zipmap obs/stage-metric-fields (repeat nil))
                       {"node_id" "n1" "stage" "exec"})
        emit! (partial obs/emit-stage-metric-event fs (outbox-dir run) "feat-1" "n1"
                       (:run-id run) "user-1" "exec" payload)]
    (emit!)
    (emit! 2)
    (is (= [["stage-metric:feat-1:n1:exec" nil] ["stage-metric:feat-1:n1:exec:attempt-2" nil]]
           (interpreted run :attempt-id)))))

(deftest explicit-pointer-wins-test
  (is (= "p1" (interpretation/usage-attempt-id "stage-metric:feat-1:n1:a1:exec" "n1" "exec" "p1"))))
