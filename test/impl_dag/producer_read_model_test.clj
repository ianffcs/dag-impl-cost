(ns impl-dag.producer-read-model-test
  "P05/C03: the disposable DataScript producer read model — built solely by
  replaying OutboxLine facts, used by adaptive-facts reconciliation for
  fact-existence queries.  The outbox remains the only fact authority."
  (:require [clojure.test :refer [deftest is testing]]
            [impl-dag.adaptive-facts :as facts]
            [impl-dag.producer-read-model :as read-model]
            [observability.events :as events]
            [observability.filesystem :as filesystem])
  (:import [java.nio.file Files]
           [java.nio.file.attribute FileAttribute]
           [java.util UUID]))

;; ---------------------------------------------------------------------------
;; Helpers
;; ---------------------------------------------------------------------------

(defn- temp-dir []
  (str (Files/createTempDirectory "producer-rm-test-" (make-array FileAttribute 0))))

(defn- emit!
  "Emit one outbox fact through the real emission path."
  [fs dir run-id event-type fact-key payload]
  (events/emit-event fs (str dir "/.observability") event-type run-id
                     "user-1" fact-key payload nil))

(defn- outbox-events [fs dir]
  (events/read-events fs (str dir "/.observability")))

(defn- manifest
  "One-attempt adaptive manifest (exec stage, done) that reconciles to the
  node-started, attempt-started, and attempt-finished facts."
  [attempt-id revision-id node-id]
  {"feature_id" "feat-rm"
   "attempts" {attempt-id {"id" attempt-id
                           "node_id" node-id
                           "revision_id" revision-id
                           "model" "m1"
                           "stage" "exec"
                           "state" "done"
                           "started_at" "2026-11-20T10:00:00Z"
                           "finished_at" "2026-11-20T10:00:10Z"
                           "metrics" {"duration_seconds" 1.0}}}})

;; ---------------------------------------------------------------------------
;; P05-B1: build/rebuild queries match direct outbox replay
;; ---------------------------------------------------------------------------

(deftest read-model-build-matches-direct-outbox-replay
  (testing "P05-B1: the golden run/stage/attempt/verification outbox replays
            into an index returning identical fact identity/type/run/node info"
    (let [dir (temp-dir)
          fs (filesystem/real-filesystem)
          run-id (str (UUID/randomUUID))
          outbox (str dir "/.observability")]
      (emit! fs dir run-id "run:golden:started" "run:golden:started"
             {:feature_id "golden" :status "running"})
      (emit! fs dir run-id "stage-metric:golden:n1:exec" "stage-metric:golden:n1:exec"
             {:node_id "n1" :stage "exec" :model "m1" :duration_seconds 1.0
              :wall_seconds 1.0 :status "success"})
      (emit! fs dir run-id "attempt:rev1:att1:started" "attempt:rev1:att1:started"
             {:revision_id "rev1" :attempt_id "att1" :node_id "n1" :model "m1"})
      (emit! fs dir run-id "attempt:rev1:att1:finished" "attempt:rev1:att1:finished"
             {:revision_id "rev1" :attempt_id "att1" :node_id "n1" :model "m1"
              :state "done"})
      (emit! fs dir run-id "verification:rev1:att1:passed" "verification:rev1:att1:passed"
             {:revision_id "rev1" :attempt_id "att1" :evidence "ok"})
      (let [direct (outbox-events fs dir)
            conn (read-model/build! fs outbox)]
        (is (= direct (read-model/fact-events conn))
            "indexed events carry the same identity as the direct replay")
        (is (= (set (map #(get % "fact_key") direct)) (read-model/fact-keys conn)))
        (is (= {:event-type "attempt:rev1:att1:started"
                :run-id run-id
                :node-id "n1"}
               (read-model/fact-info conn "attempt:rev1:att1:started")))
        (is (nil? (read-model/fact-info conn "attempt:rev1:missing:started"))
            "unknown keys query nil")
        (testing "a rebuild after deletion converges on the same index"
          (let [rebuilt (read-model/build! fs outbox)]
            (is (= (read-model/fact-events conn) (read-model/fact-events rebuilt)))))))))

;; ---------------------------------------------------------------------------
;; P05-B2: reconciliation consults the index — only missing facts are emitted
;; ---------------------------------------------------------------------------

(def ^:private rm-attempt-id "att-rm-1")
(def ^:private rm-revision-id "rev-rm-1")
(def ^:private rm-node-id "n1")
(def ^:private started-key "attempt:rev-rm-1:att-rm-1:started")
(def ^:private finished-key "attempt:rev-rm-1:att-rm-1:finished")

(deftest reconcile-consults-read-model-for-fact-existence
  (testing "P05-B2: facts the index knows are not re-emitted; missing facts
            are emitted once with their deterministic ids"
    (let [;; the index was built from an outbox that already contains the
          ;; attempt-started fact
          dir-a (temp-dir)
          fs (filesystem/real-filesystem)
          run-id (str (UUID/randomUUID))
          _ (emit! fs dir-a run-id started-key started-key
                   {:revision_id rm-revision-id :attempt_id rm-attempt-id
                    :node_id rm-node-id :model "m1"})
          conn (read-model/build! fs (str dir-a "/.observability"))
          ;; the live outbox lacks the started fact
          dir-b (temp-dir)
          _ (facts/reconcile! {:fs fs :clock nil}
                              {:outbox-dir (str dir-b "/.observability")
                               :identity {:run-id run-id :user-id "user-1"}
                               :read-model conn}
                              (manifest rm-attempt-id rm-revision-id rm-node-id))
          b-events (outbox-events fs dir-b)
          b-keys (set (map #(get % "fact_key") b-events))]
      (is (not (contains? b-keys started-key))
          "the fact the index knows is NOT re-emitted into the live outbox")
      (is (contains? b-keys finished-key)
          "the missing fact is emitted")
      (is (contains? b-keys (str "node:" rm-revision-id ":" rm-node-id ":started")))
      (let [finished (first (filter #(= finished-key (get % "fact_key")) b-events))]
        (is (= (events/deterministic-event-id finished-key)
               (UUID/fromString (get finished "event_id")))
            "deterministic event ids are unchanged"))
      (testing "the index was maintained with the emitted facts"
        (is (contains? (read-model/fact-keys conn) finished-key))))))

;; ---------------------------------------------------------------------------
;; P05-B3: stale/deleted index rebuild converges with no outbox effect
;; ---------------------------------------------------------------------------

(deftest stale-or-deleted-index-rebuild-converges-without-outbox-effect
  (testing "P05-B3: reconciling against a maintained, rebuilt, or empty index
            never changes the outbox"
    (let [dir (temp-dir)
          fs (filesystem/real-filesystem)
          run-id (str (UUID/randomUUID))
          outbox (str dir "/.observability")
          opts {:outbox-dir outbox :identity {:run-id run-id :user-id "user-1"}}
          manifest-v (manifest rm-attempt-id rm-revision-id rm-node-id)
          _ (facts/reconcile! {:fs fs :clock nil} opts manifest-v)
          baseline (slurp (str outbox "/outbox.jsonl"))
          ;; reconcile again with a maintanined index: nothing new
          conn (read-model/build! fs outbox)
          _ (facts/reconcile! {:fs fs :clock nil} (assoc opts :read-model conn) manifest-v)
          after-maintained (slurp (str outbox "/outbox.jsonl"))
          ;; delete the index (fresh empty conn = stale), rebuild, reconcile
          _ (facts/reconcile! {:fs fs :clock nil}
                              (assoc opts :read-model (read-model/empty-conn))
                              manifest-v)
          rebuilt (read-model/build! fs outbox)
          _ (facts/reconcile! {:fs fs :clock nil}
                              (assoc opts :read-model rebuilt)
                              manifest-v)
          after-rebuilt (slurp (str outbox "/outbox.jsonl"))]
      (is (= baseline after-maintained))
      (is (= baseline after-rebuilt)
          "stale or rebuilt indexes converge: the durable outbox is unchanged")
      (is (= 4 (count (outbox-events fs dir)))
          "exactly the four reconciled facts exist, once"))))
