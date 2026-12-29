(ns observability.accounting-test
  "OBS-08/C01: direct Accounting state tests.

  The Kafka Streams adapter (`observability.streams`) only converts Avro facts
  and stores state; every snapshot rule — node, run, and User-hour — is owned
  by the pure `observability.accounting` folds tested here. These tests derive
  each snapshot directly on plain maps; `observability.streams-test` proves the
  topology produces the same values."
  (:require [clojure.test :refer [deftest is testing]]
            [observability.accounting :as accounting]))

;; ---------------------------------------------------------------------------
;; Test helpers
;; ---------------------------------------------------------------------------

(defn- ms
  "Parse an ISO-8601 instant to epoch millis."
  [iso]
  (accounting/parse-instant-ms iso))

(defn- usage
  "Build a usage domain event. `attempt-id` nil means a pointer-less legacy fact."
  [event-id node-id attempt-id iso gross execution wall]
  {:kind "usage"
   :event-id event-id
   :attempt-id attempt-id
   :node-id node-id
   :run-id "run-1"
   :user-id "user-1"
   :gross gross
   :estimated gross
   :actual gross
   :execution execution
   :wall wall
   :occurred-at (ms iso)})

(defn- attempt
  "Build an attempt disposition domain event."
  [event-id node-id attempt-id iso seq status]
  {:kind "attempt"
   :event-id event-id
   :attempt-id attempt-id
   :node-id node-id
   :run-id "run-1"
   :user-id "user-1"
   :status status
   :revision "rev-1"
   :occurred-at (ms iso)
   :seq seq})

(defn- lifecycle
  "Build a run-lifecycle domain event."
  [status iso]
  {:kind "lifecycle" :status status :occurred-at (ms iso)})

(defn- node-state
  "Fold domain events into one node's accounting state."
  [& events]
  (accounting/apply-events (accounting/empty-state) events))

;; ---------------------------------------------------------------------------
;; P01-B1: run snapshot
;; ---------------------------------------------------------------------------

(deftest run-snapshot-sums-nodes-and-uses-lifecycle-wall
  (testing "P01-B1: run metrics sum node snapshots; Elapsed wall = completion - start"
    (let [state-a (node-state (usage "u-a" "node-a" "att-a"
                                     "2025-01-15T10:00:01Z" 0.05 10.0 10.0)
                              (attempt "e-a" "node-a" "att-a"
                                       "2025-01-15T10:00:00Z" 1 "accepted"))
          state-b (node-state (usage "u-b" "node-b" "att-b"
                                     "2025-01-15T10:00:02Z" 0.03 5.0 5.0)
                              (attempt "e-b" "node-b" "att-b"
                                       "2025-01-15T10:00:00Z" 1 "accepted"))
          m-a (accounting/node-metrics state-a)
          m-b (accounting/node-metrics state-b)
          run-with-lifecycle (accounting/run-metrics
                              (-> (accounting/empty-run-state)
                                  (accounting/apply-run-node "node-a" m-a)
                                  (accounting/apply-run-node "node-b" m-b)
                                  (accounting/apply-lifecycle
                                   (lifecycle "started" "2025-01-15T10:00:00Z"))
                                  (accounting/apply-lifecycle
                                   (lifecycle "completed" "2025-01-15T10:00:40Z"))))
          run-without-lifecycle (accounting/run-metrics
                                 (-> (accounting/empty-run-state)
                                     (accounting/apply-run-node "node-a" m-a)
                                     (accounting/apply-run-node "node-b" m-b)))]
      (is (= 0.08 (:gross run-with-lifecycle)))
      (is (= 0.08 (:accepted run-with-lifecycle)))
      (is (= 15.0 (:execution run-with-lifecycle)))
      (is (= 40.0 (:wall run-with-lifecycle))
          "Elapsed run wall time is lifecycle completion minus start")
      (is (= 10.0 (:wall run-without-lifecycle))
          "without lifecycle the run wall is the max node wall"))))

(deftest run-snapshot-replacement-never-double-counts
  (testing "re-emission replaces a node's entry instead of adding to it"
    (let [m-a (accounting/node-metrics
               (node-state (usage "u-a" "node-a" "att-a"
                                  "2025-01-15T10:00:01Z" 0.05 10.0 10.0)
                           (attempt "e-a" "node-a" "att-a"
                                    "2025-01-15T10:00:00Z" 1 "accepted")))
          m-b (accounting/node-metrics
               (node-state (usage "u-b" "node-b" "att-b"
                                  "2025-01-15T10:00:02Z" 0.03 5.0 5.0)
                           (attempt "e-b" "node-b" "att-b"
                                    "2025-01-15T10:00:00Z" 1 "accepted")))
          re-emitted (accounting/run-metrics
                      (-> (accounting/empty-run-state)
                          (accounting/apply-run-node "node-a" m-a)
                          ;; node-a re-emitted with brand-new metrics: replace.
                          (accounting/apply-run-node "node-a" m-b)))]
      (is (= 0.03 (:gross re-emitted)))
      (is (= 0.03 (:accepted re-emitted)))
      (is (= 5.0 (:wall re-emitted))))))

;; ---------------------------------------------------------------------------
;; P01-B2: User-hour snapshot
;; ---------------------------------------------------------------------------

(deftest user-hour-snapshot-sums-per-original-hour-with-max-wall
  (testing "P01-B2: per-node replacement hour maps fold once per original hour"
    (let [h10 "2025-01-15T10:00:00Z"
          h11 "2025-01-15T11:00:00Z"
          state-a (node-state (usage "u-a1" "node-a" "att-a"
                                     "2025-01-15T10:05:00Z" 0.05 10.0 10.0)
                              (usage "u-a2" "node-a" "att-a"
                                     "2025-01-15T10:09:00Z" 0.02 4.0 4.0)
                              (attempt "e-a" "node-a" "att-a"
                                       "2025-01-15T10:06:00Z" 1 "accepted"))
          state-b (node-state (usage "u-b1" "node-b" "att-b"
                                     "2025-01-15T10:07:00Z" 0.03 5.0 5.0)
                              (usage "u-b2" "node-b" "att-b"
                                     "2025-01-15T11:02:00Z" 0.02 3.0 3.0)
                              (attempt "e-b" "node-b" "att-b"
                                       "2025-01-15T10:08:00Z" 1 "accepted"))
          ;; Round 1: node-a had emitted only its first usage hour.
          round-1 (accounting/user-hour-metrics
                   {"node-a" {h10 {:gross 0.05 :accepted 0.05 :estimated 0.05
                                   :actual 0.05 :execution 10.0 :wall 10.0}}
                    "node-b" {h10 {:gross 0.03 :accepted 0.03 :estimated 0.03
                                   :actual 0.03 :execution 5.0 :wall 5.0}
                              h11 {:gross 0.02 :accepted 0.02 :estimated 0.02
                                   :actual 0.02 :execution 3.0 :wall 3.0}}})
          ;; Round 2: node-a REPLACED its hour map after its second usage.
          round-2 (accounting/user-hour-metrics
                   {"node-a" (accounting/hour-metrics state-a)
                    "node-b" (accounting/hour-metrics state-b)})]
      (is (= 0.08 (get-in round-1 [h10 :gross])))
      (is (= 10.0 (get-in round-1 [h10 :wall])) "wall is the maximum")
      (is (= 0.02 (get-in round-1 [h11 :gross])))
      ;; Re-emission replaced node-a's entry: 0.07 + 0.03, never double-counted.
      (is (= 0.10 (get-in round-2 [h10 :gross])))
      (is (= 0.10 (get-in round-2 [h10 :accepted])))
      (is (= 10.0 (get-in round-2 [h10 :wall])))
      (is (= 0.02 (get-in round-2 [h11 :gross])))
      (is (= 3.0 (get-in round-2 [h11 :wall]))))))

;; ---------------------------------------------------------------------------
;; P01-B3: accepted spend follows the same head/latest rules everywhere
;; ---------------------------------------------------------------------------

(deftest accepted-spend-follows-head-and-latest-disposition-in-every-snapshot
  (testing "P01-B3: pointered and pointer-less contributions agree at node, run, hour"
    (let [legacy (usage "u-legacy" "node-1" nil
                        "2025-01-15T10:01:00Z" 0.05 10.0 10.0)
          pointed (usage "u-point" "node-1" "att-a"
                         "2025-01-15T10:02:00Z" 0.04 8.0 8.0)
          accept-a (attempt "e-1" "node-1" "att-a"
                            "2025-01-15T10:03:00Z" 1 "accepted")
          reject-a (attempt "e-2" "node-1" "att-a"
                            "2025-01-15T10:04:00Z" 2 "rejected")
          ;; Phase 1: att-a is the accepted head; latest disposition accepted.
          state-1 (accounting/apply-events (accounting/empty-state)
                                           [legacy pointed accept-a])
          node-1 (accounting/node-metrics state-1)
          hours-1 (accounting/hour-metrics state-1)
          run-1 (accounting/run-metrics
                 (accounting/apply-run-node (accounting/empty-run-state)
                                            "node-1" node-1))
          ;; Phase 2: att-a rejected — head cleared; latest disposition rejected.
          state-2 (accounting/apply-event state-1 reject-a)
          node-2 (accounting/node-metrics state-2)
          hours-2 (accounting/hour-metrics state-2)
          run-2 (accounting/run-metrics
                 (accounting/apply-run-node (accounting/empty-run-state)
                                            "node-1" node-2))]
      (is (= 0.09 (:accepted node-1))
          "pointered counts (att-a is head); pointer-less counts (latest accepted)")
      (is (= 0.09 (:accepted run-1)))
      (is (= 0.09 (reduce + 0.0 (map :accepted (vals hours-1)))))
      (is (= 0.0 (:accepted node-2))
          "head cleared and latest disposition rejected: neither contribution counts")
      (is (= 0.0 (:accepted run-2)))
      (is (= 0.0 (reduce + 0.0 (map :accepted (vals hours-2)))))
      ;; A rejection of a DIFFERENT (non-head) attempt leaves the head intact:
      ;; the pointered att-a contribution still counts. The pointer-less legacy
      ;; contribution follows the LATEST disposition rule, and the att-b
      ;; rejection is now the latest disposition, so the legacy 0.05 stops
      ;; counting — the documented fallback, unchanged by this refactor.
      (let [state-3 (accounting/apply-events (accounting/empty-state)
                                             [legacy pointed accept-a
                                              (attempt "e-3" "node-1" "att-b"
                                                       "2025-01-15T10:05:00Z" 3
                                                       "rejected")])
            node-3 (accounting/node-metrics state-3)]
        (is (= 0.04 (:accepted node-3))
            "head preserved (pointered counts); legacy fallback follows the latest disposition")))))

;; ---------------------------------------------------------------------------
;; Identity: usage facts carry node/user identity in the domain state
;; ---------------------------------------------------------------------------

(deftest usage-stamps-node-identity-into-state
  (testing "usage events carry user/node identity so the adapter stops patching it"
    (let [state (accounting/apply-event (accounting/empty-state)
                                        (usage "u-1" "node-9" "att-a"
                                               "2025-01-15T10:00:00Z" 0.01 1.0 1.0))]
      (is (= "user-1" (:user-id state)))
      (is (= "node-9" (:node-id state)))))
  (testing "identity is preserved across disposition events"
    (let [state (accounting/apply-events (accounting/empty-state)
                                         [(usage "u-1" "node-9" "att-a"
                                                 "2025-01-15T10:00:00Z" 0.01 1.0 1.0)
                                          (attempt "e-1" "node-9" "att-a"
                                                   "2025-01-15T10:00:01Z" 1 "accepted")])]
      (is (= "user-1" (:user-id state)))
      (is (= "node-9" (:node-id state))))))
