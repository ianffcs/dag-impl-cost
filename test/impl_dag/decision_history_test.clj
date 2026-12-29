(ns impl-dag.decision-history-test
  "Offline tests for the decision-history retrieval module: mode switching,
  question-type filtering, action-space compatibility, lexical ranking,
  pending exclusion, shadow wire compatibility, and compact state builders.

  All tests use an in-memory fake filesystem and fake clock/UUID generators
  so they are deterministic and hermetic."
  (:require [clojure.test :refer [deftest is testing]]
            [clojure.data.json :as json]
            [impl-dag.decision-history :as dh]
            [impl-dag.decision-memory :as dm]
            [observability.fakes :as fakes]
            [observability.io :as obs-io])
  (:import [java.time Instant]))

;; ---------------------------------------------------------------------------
;; Test fixtures
;; ---------------------------------------------------------------------------

(defn- make-fixtures
  "Create a fresh injected environment for each test."
  []
  (let [clock-state (atom (Instant/parse "2026-12-11T10:00:00Z"))
        clock (reify obs-io/Clock
                (now [_] @clock-state))
        uuids (fakes/fake-uuids)
        fs-state (atom {:files {} :dirs #{} :locks #{} :appends #{} :mtimes {} :tick 0})
        fs (reify obs-io/FileSystem
             (mkdirs! [_ path]
               (swap! fs-state update :dirs conj path)
               path)
             (write-atomic! [_ path content]
               (swap! fs-state (fn [s]
                                 (let [tick (inc (:tick s))]
                                   (-> s
                                       (assoc :tick tick)
                                       (assoc-in [:files path] content)
                                       (update :writes conj path)
                                       (assoc-in [:mtimes path] tick)))))
               path)
             (read-file [_ path]
               (get-in @fs-state [:files path]))
             (exists? [_ path]
               (let [s @fs-state]
                 (or (contains? (:files s) path)
                     (contains? (:dirs s) path))))
             (delete! [_ path]
               (let [existed (contains? (:files @fs-state) path)]
                 (swap! fs-state (fn [s]
                                   (-> s
                                       (update :files dissoc path)
                                       (update :mtimes dissoc path))))
                 existed))
             (last-modified [_ path]
               (get-in @fs-state [:mtimes path] 0))
             (append-line! [_ path line]
               (swap! fs-state (fn [s]
                                 (let [tick (inc (:tick s))]
                                   (-> s
                                       (assoc :tick tick)
                                       (update-in [:files path] (fnil str "") (str line "\n"))
                                       (update :appends conj path)
                                       (assoc-in [:mtimes path] tick)))))
               path)
             (acquire-lock! [_ path]
               (let [[old _] (swap-vals! fs-state (fn [s]
                                                     (if (contains? (:locks s) path)
                                                       s
                                                       (update s :locks conj path))))]
                 (when-not (contains? (:locks old) path) {:path path})))
             (release-lock! [_ handle]
               (when handle
                 (swap! fs-state update :locks disj (:path handle)))
               nil)
             (list-dir [_ path]
               (let [s @fs-state
                     prefix (str path "/")]
                 (when (contains? (:dirs s) path)
                   (let [dirs (atom #{})
                         files (atom #{})]
                     (doseq [d (:dirs s)]
                       (when (.startsWith d prefix)
                         (let [rest (.substring d (count prefix))
                               slash (.indexOf rest "/")]
                           (if (neg? slash)
                             (swap! dirs conj rest)
                             (swap! dirs conj (.substring rest 0 slash))))))
                     (doseq [f (keys (:files s))]
                       (when (.startsWith f prefix)
                         (let [rest (.substring f (count prefix))]
                           (when-not (.contains rest "/")
                             (swap! files conj rest)))))
                     {:dirs (vec (sort @dirs))
                      :files (vec (sort @files))})))))
        sample-request {"brief" "Implement login feature"
                        "brief-id" "login-001"
                        "questions" {"node_action" {"type" "choice"
                                                     "criteria" {"route-cheap" "Route to cheap model"
                                                                  "refine-brief" "Refine the brief"
                                                                  "split-node" "Split into children"}}}
                        "ceilings" {"forward_rounds" 2 "backward_rounds" 2}
                        "prompt" "Estimate scope for login feature"
                        "run_id" "run-abc-123"
                        "revision_id" "rev-1"}
        sample-response {"forward_rounds" 2
                         "backward_rounds" 1
                         "forward_nodes" 3
                         "decisions" {"node-1" {"needs_plan" false "exec_model" "model-a"
                                                "time_estimates" {"cost" 15 "fast" 5}
                                                "cost_estimate" {"status" "estimated" "usd" 0.5
                                                                 "basis" "test"}}}}]
    {:clock clock :uuids uuids :fs fs :fs-state fs-state
     :sample-request sample-request :sample-response sample-response}))

(defn- open-store
  "Open a test decision-memory store."
  [{:keys [fs]} root]
  (dm/open-store fs root))

(defn- close-store [store]
  (dm/close-store store))

;; ---------------------------------------------------------------------------
;; Mode tests
;; ---------------------------------------------------------------------------

(deftest configured-mode-defaults-to-off
  (testing "unset env selects off"
    (is (= "off" (dh/configured-mode {})))
    (is (= "off" (dh/configured-mode {"OTHER_VAR" "value"}))))
  (testing "blank env selects off"
    (is (= "off" (dh/configured-mode {"IMPL_DAG_DECISION_HISTORY_MODE" ""}))))
  (testing "explicit selection"
    (is (= "record" (dh/configured-mode {"IMPL_DAG_DECISION_HISTORY_MODE" "record"})))
    (is (= "shadow" (dh/configured-mode {"IMPL_DAG_DECISION_HISTORY_MODE" "shadow"})))
    (is (= "on" (dh/configured-mode {"IMPL_DAG_DECISION_HISTORY_MODE" "on"}))))
  (testing "unknown modes are rejected"
    (is (thrown? clojure.lang.ExceptionInfo
          (dh/configured-mode {"IMPL_DAG_DECISION_HISTORY_MODE" "invalid"})))))

(deftest enabled-and-retrieving-predicates
  (testing "off is not enabled and not retrieving"
    (is (false? (dh/enabled? "off")))
    (is (false? (dh/retrieving? "off"))))
  (testing "record is enabled but not retrieving"
    (is (true? (dh/enabled? "record")))
    (is (false? (dh/retrieving? "record"))))
  (testing "shadow is enabled and retrieving"
    (is (true? (dh/enabled? "shadow")))
    (is (true? (dh/retrieving? "shadow"))))
  (testing "on is enabled and retrieving"
    (is (true? (dh/enabled? "on")))
    (is (true? (dh/retrieving? "on")))))

;; ---------------------------------------------------------------------------
;; Question-type filtering
;; ---------------------------------------------------------------------------

(deftest matching-question-ids-filters-by-type
  (let [case-data {"question-ids" ["node_action" "brief_readiness" "retry_budget"]}]
    (is (= ["node_action"] (dh/matching-question-ids case-data :node_action)))
    (is (= ["brief_readiness"] (dh/matching-question-ids case-data :brief_readiness)))
    (is (= ["retry_budget"] (dh/matching-question-ids case-data :retry_budget)))
    (is (empty? (dh/matching-question-ids case-data :child_count)))
    (is (empty? (dh/matching-question-ids case-data :split_review)))))

(deftest matching-question-ids-handles-parent-completion
  (let [case-data {"question-ids" ["implemented" "bdd_tests" "missing_obligation"]}]
    ;; parent_completion matches all three sub-questions
    (is (= ["implemented" "bdd_tests" "missing_obligation"]
           (dh/matching-question-ids case-data :parent_completion)))))

(deftest matching-question-ids-returns-empty-for-missing
  (is (empty? (dh/matching-question-ids {} :node_action)))
  (is (empty? (dh/matching-question-ids {"question-ids" []} :node_action))))

;; ---------------------------------------------------------------------------
;; Action-space compatibility
;; ---------------------------------------------------------------------------

(deftest compatible-action-space-checks-criteria-subset
  (let [case {"question-ids" ["node_action" "brief_readiness"]
              "request" {"questions"
                         {"node_action" {"type" "choice"
                                         "criteria" {"route-cheap" "Route" "refine-brief" "Refine"}}
                          "brief_readiness" {"type" "choice"
                                             "criteria" {"ready" "Ready" "refine" "Refine"}}}}}]
    (is (true? (dh/compatible-action-space? case #{"route-cheap" "refine-brief" "ready" "refine" "split-node"})))
    (is (true? (dh/compatible-action-space? case #{"route-cheap" "refine-brief" "ready" "refine"})))
    (is (false? (dh/compatible-action-space? case #{"route-cheap" "refine-brief"})))
    (is (false? (dh/compatible-action-space? case #{"route-cheap" "refine-brief" "split-node"})))
    (is (true? (dh/compatible-action-space? case "node_action" #{"route-cheap" "refine-brief" "split-node"})))
    (is (false? (dh/compatible-action-space? case "node_action" #{"ready" "refine"})))))

(deftest compatible-action-space-with-empty-questions
  (is (true? (dh/compatible-action-space? {"question-ids" []} #{"any"})))
  (is (true? (dh/compatible-action-space? {} #{"any"}))))

;; ---------------------------------------------------------------------------
;; Retrieval: positive case
;; ---------------------------------------------------------------------------

(deftest retrieve-returns-verified-cases-matching-question-type
  (let [{:keys [fs clock uuids]} (make-fixtures)
        root "/tmp/dh-retrieve-positive"
        store (open-store {:fs fs} root)]
    ;; Record and settle a node_action case
    (let [req {"brief" "Implement login"
               "questions" {"node_action" {"type" "choice"
                                            "criteria" {"route-cheap" "Route"
                                                         "refine-brief" "Refine"
                                                         "split-node" "Split"}}}}
          resp {"choice" "route-cheap" "confidence" 0.95}
          case-id (dm/record-decision! store req :judgment resp clock uuids)]
      (dm/settle-decision! store case-id "verified"
                           {"actual_outcome" "success"} clock {:gold-label "correct"}))
    ;; Record and settle a brief_readiness case (should not match node_action)
    (let [req {"brief" "Review wording"
               "questions" {"brief_readiness" {"type" "choice"
                                                "criteria" {"ready" "Ready"
                                                             "refine" "Refine"
                                                             "split" "Split"}}}}
          resp {"choice" "ready" "confidence" 0.90}
          case-id (dm/record-decision! store req :judgment resp clock uuids)]
      (dm/settle-decision! store case-id "verified"
                           {"actual_outcome" "success"} clock))
    ;; Retrieve node_action cases
    (let [result (dh/retrieve store :node_action "Implement login"
                              #{"route-cheap" "refine-brief" "split-node"})]
      (is (= 1 (get result "count")))
      (is (= 1 (count (get result "cases"))))
      (is (= "route-cheap" (get-in (first (get result "cases")) ["decision" "choice"])))
      (is (= "verified" (get-in (first (get result "cases")) ["provenance" "status"])))
      (is (= "correct" (get-in (first (get result "cases")) ["gold-label"]))))
    (close-store store)))

;; ---------------------------------------------------------------------------
;; Retrieval: negative case (no matching)
;; ---------------------------------------------------------------------------

(deftest retrieve-returns-empty-when-no-matching-cases
  (let [{:keys [fs clock uuids]} (make-fixtures)
        root "/tmp/dh-retrieve-negative"
        store (open-store {:fs fs} root)]
    ;; Record a split_review case
    (let [req {"brief" "Split feature"
               "questions" {"split_review" {"type" "choice"
                                             "criteria" {"accept-split" "Accept"
                                                          "revise-split" "Revise"
                                                          "reject-split" "Reject"}}}}
          resp {"choice" "accept-split" "confidence" 0.85}
          case-id (dm/record-decision! store req :judgment resp clock uuids)]
      (dm/settle-decision! store case-id "verified" {"actual_outcome" "success"} clock))
    ;; Retrieve node_action cases — should be empty
    (let [result (dh/retrieve store :node_action "Split feature"
                              #{"route-cheap" "refine-brief"})]
      (is (= 0 (get result "count")))
      (is (empty? (get result "cases"))))
    (close-store store)))

;; ---------------------------------------------------------------------------
;; Pending exclusion
;; ---------------------------------------------------------------------------

(deftest pending-cases-are-excluded-from-retrieval
  (let [{:keys [fs clock uuids]} (make-fixtures)
        root "/tmp/dh-pending-exclude"
        store (open-store {:fs fs} root)]
    ;; Record a pending (unsettled) node_action case
    (let [req {"brief" "Pending feature"
               "questions" {"node_action" {"type" "choice"
                                            "criteria" {"route-cheap" "Route"
                                                         "refine-brief" "Refine"}}}}
          resp {"choice" "route-cheap" "confidence" 0.90}
          _ (dm/record-decision! store req :judgment resp clock uuids)]
      nil)
    ;; Record and settle another node_action case
    (let [req {"brief" "Settled feature"
               "questions" {"node_action" {"type" "choice"
                                            "criteria" {"route-cheap" "Route"
                                                         "refine-brief" "Refine"}}}}
          resp {"choice" "refine-brief" "confidence" 0.80}
          case-id (dm/record-decision! store req :judgment resp clock uuids)]
      (dm/settle-decision! store case-id "verified" {"actual_outcome" "success"} clock))
    ;; Retrieve — should only return the settled case
    (let [result (dh/retrieve store :node_action "feature" #{"route-cheap" "refine-brief"})]
      (is (= 1 (get result "count")))
      (is (= "refine-brief" (get-in (first (get result "cases")) ["decision" "choice"]))))
    (close-store store)))

;; ---------------------------------------------------------------------------
;; Shadow mode wire compatibility
;; ---------------------------------------------------------------------------

(deftest shadow-retrieve-returns-ids-without-modifying-request
  (let [{:keys [fs clock uuids]} (make-fixtures)
        root "/tmp/dh-shadow"
        store (open-store {:fs fs} root)]
    ;; Record and settle a node_action case
    (let [req {"brief" "Shadow test"
               "questions" {"node_action" {"type" "choice"
                                            "criteria" {"route-cheap" "Route"}}}}
          resp {"choice" "route-cheap" "confidence" 0.90}
          case-id (dm/record-decision! store req :judgment resp clock uuids)]
      (dm/settle-decision! store case-id "verified" {"actual_outcome" "success"} clock))
    ;; Shadow retrieve
    (let [request {"brief" "Shadow test"
                   "questions" {"node_action" {"type" "choice"
                                                "criteria" {"route-cheap" "Route"}}}}
          result (dh/shadow-retrieve store :node_action "Shadow test"
                                     #{"route-cheap" "refine-brief"} request)]
      ;; Original request is unchanged
      (is (= request (:request result)))
      ;; Retrieved IDs are present
      (is (= 1 (count (:retrieved-ids result))))
      (is (= 1 (:total-matching result)))
      (is (string? (first (:retrieved-ids result)))))
    (close-store store)))

;; ---------------------------------------------------------------------------
;; retrieve-and-inject mode switching
;; ---------------------------------------------------------------------------

(deftest retrieve-and-inject-off-mode-returns-request-unchanged
  (let [{:keys [fs]} (make-fixtures)
        root "/tmp/dh-mode-off"
        store (open-store {:fs fs} root)]
    (let [request {"brief" "test" "questions" {"node_action" {}}}
          result (dh/retrieve-and-inject store {"IMPL_DAG_DECISION_HISTORY_MODE" "off"}
                                          :node_action "test" #{"route-cheap" "refine-brief"} request)]
      (is (= request (:request result)))
      (is (empty? (:retrieved-ids result)))
      (is (= "off" (:mode result))))
    (close-store store)))

(deftest retrieve-and-inject-record-mode-returns-request-unchanged
  (let [{:keys [fs]} (make-fixtures)
        root "/tmp/dh-mode-record"
        store (open-store {:fs fs} root)]
    (let [request {"brief" "test" "questions" {"node_action" {}}}
          result (dh/retrieve-and-inject store {"IMPL_DAG_DECISION_HISTORY_MODE" "record"}
                                          :node_action "test" #{"route-cheap" "refine-brief"} request)]
      (is (= request (:request result)))
      (is (empty? (:retrieved-ids result)))
      (is (= "record" (:mode result))))
    (close-store store)))

(deftest retrieve-and-inject-shadow-mode-logs-ids-without-injecting
  (let [{:keys [fs clock uuids]} (make-fixtures)
        root "/tmp/dh-mode-shadow"
        store (open-store {:fs fs} root)]
    ;; Record a settled case
    (let [req {"brief" "Shadow mode test"
               "questions" {"node_action" {"type" "choice"
                                            "criteria" {"route-cheap" "Route"}}}}
          resp {"choice" "route-cheap" "confidence" 0.95}
          case-id (dm/record-decision! store req :judgment resp clock uuids)]
      (dm/settle-decision! store case-id "verified" {"actual_outcome" "success"} clock))
    ;; Shadow retrieve
    (let [request {"brief" "Shadow mode test"
                   "questions" {"node_action" {"type" "choice"
                                                "criteria" {"route-cheap" "Route"}}}}
          result (dh/retrieve-and-inject store {"IMPL_DAG_DECISION_HISTORY_MODE" "shadow"}
                                          :node_action "Shadow mode test"
                                          #{"route-cheap" "refine-brief"} request)]
      ;; Request is unchanged
      (is (= request (:request result)))
      ;; IDs are logged
      (is (= 1 (count (:retrieved-ids result))))
      (is (= "shadow" (:mode result))))
    (close-store store)))

(deftest retrieve-and-inject-on-mode-injects-history
  (let [{:keys [fs clock uuids]} (make-fixtures)
        root "/tmp/dh-mode-on"
        store (open-store {:fs fs} root)]
    ;; Record a settled case
    (let [req {"brief" "Active mode test"
               "questions" {"node_action" {"type" "choice"
                                            "criteria" {"route-cheap" "Route"
                                                         "refine-brief" "Refine"}}}}
          resp {"choice" "route-cheap" "confidence" 0.95}
          case-id (dm/record-decision! store req :judgment resp clock uuids)]
      (dm/settle-decision! store case-id "verified" {"actual_outcome" "success"} clock))
    ;; Retrieve and inject
    (let [request {"brief" "Active mode test"
                   "state" {"node" "node-1"}
                   "questions" {"node_action" {"type" "choice"
                                                "criteria" {"route-cheap" "Route"
                                                             "refine-brief" "Refine"}}}}
          result (dh/retrieve-and-inject store {"IMPL_DAG_DECISION_HISTORY_MODE" "on"}
                                          :node_action "Active mode test"
                                          #{"route-cheap" "refine-brief"} request)]
      ;; Request has decision_history injected
      (is (not= request (:request result)))
      (is (some? (get-in (:request result) ["state" "decision_history"])))
      (is (= 1 (get-in (:request result) ["state" "decision_history" "count"])))
      (is (= 1 (count (:retrieved-ids result))))
      (is (= "on" (:mode result))))
    (close-store store)))

;; ---------------------------------------------------------------------------
;; Compact decision-state builders
;; ---------------------------------------------------------------------------

(deftest node-action-state-builds-compact-state
  (let [request {"brief" "Login feature"
                 "ceilings" {"forward_rounds" 2}
                 "state" {"node" "node-1" "revision" "rev-1" "retry_count" 0}}
        history [{"case-id" "abc" "decision" {"choice" "route-cheap"}
                  "outcome" "verified" "similarity" 0.85}]
        state (dh/node-action-state request history)]
    (is (= "Login feature" (get state "brief")))
    (is (= {"forward_rounds" 2} (get state "ceilings")))
    (is (= "node-1" (get state "node")))
    (is (= "rev-1" (get state "revision")))
    (is (= 0 (get state "retry_count")))
    (is (= 1 (count (get state "prior_node_action_decisions"))))
    (is (= "abc" (get-in state ["prior_node_action_decisions" 0 "case-id"])))))

(deftest split-review-state-builds-compact-state
  (let [request {"state" {"parent" "parent-1" "children" ["child-a" "child-b"]}}
        history []
        state (dh/split-review-state request history)]
    (is (= "parent-1" (get state "parent")))
    (is (= ["child-a" "child-b"] (get state "children")))
    (is (empty? (get state "prior_split_review_decisions")))))

(deftest brief-readiness-state-builds-compact-state
  (let [request {"brief" "Test brief" "ceilings" {"forward_rounds" 3}}
        history []
        state (dh/brief-readiness-state request history)]
    (is (= "Test brief" (get state "brief")))
    (is (= {"forward_rounds" 3} (get state "ceilings")))
    (is (empty? (get state "prior_brief_readiness_decisions")))))

(deftest child-count-state-builds-compact-state
  (let [request {"brief" "Split test" "state" {"limits" [2 8]}}
        history [{"case-id" "def" "decision" {"choice" "4"}
                  "outcome" "reviewed" "similarity" 0.75}]
        state (dh/child-count-state request history)]
    (is (= "Split test" (get state "brief")))
    (is (= [2 8] (get state "limits")))
    (is (= 1 (count (get state "prior_child_count_decisions"))))
    (is (= "def" (get-in state ["prior_child_count_decisions" 0 "case-id"])))))

(deftest retry-budget-state-builds-compact-state
  (let [request {"brief" "Retry test" "state" {"retry_count" 2}}
        history []
        state (dh/retry-budget-state request history)]
    (is (= "Retry test" (get state "brief")))
    (is (= 2 (get state "retry_count")))
    (is (empty? (get state "prior_retry_budget_decisions")))))

(deftest parent-completion-state-builds-compact-state
  (let [request {"brief" "Completion test"
                 "questions" {"obligations" ["test_coverage" "docs"]}}
        history []
        state (dh/parent-completion-state request history)]
    (is (= "Completion test" (get state "brief")))
    (is (= ["test_coverage" "docs"] (get state "obligations")))
    (is (empty? (get state "prior_parent_completion_decisions")))))

(deftest build-compact-state-dispatches-by-question-type
  (let [request {"brief" "test" "state" {"node" "n1"}}
        history []
        node-action (dh/build-compact-state :node_action request history)
        split-review (dh/build-compact-state :split_review request history)
        unknown (dh/build-compact-state :unknown request history)]
    (is (= "test" (get node-action "brief")))
    (is (= "n1" (get node-action "node")))
    (is (contains? split-review "parent"))
    (is (= "unknown question type" (get unknown "error")))))

;; ---------------------------------------------------------------------------
;; inject-history
;; ---------------------------------------------------------------------------

(deftest inject-history-adds-to-state
  (let [request {"brief" "test" "state" {"node" "n1"}}
        history {"cases" [{"case-id" "abc" "similarity" 0.9}]
                 "count" 1}
        augmented (dh/inject-history request history)]
    ;; Original top-level fields preserved
    (is (= "test" (get augmented "brief")))
    ;; Original state fields preserved
    (is (= "n1" (get-in augmented ["state" "node"])))
    ;; decision_history injected into state
    (is (= 1 (get-in augmented ["state" "decision_history" "count"])))
    (is (= "abc" (get-in augmented ["state" "decision_history" "cases" 0 "case-id"])))))

(deftest inject-history-handles-missing-state
  (let [request {"brief" "test"}
        history {"cases" [{"case-id" "abc"}] "count" 1}
        augmented (dh/inject-history request history)]
    ;; No state key — creates a new state with decision_history
    (is (= "test" (get augmented "brief")))
    (is (= "abc" (get-in augmented ["state" "decision_history" "cases" 0 "case-id"])))))

(deftest inject-history-handles-keyword-state
  (let [request {:brief "test" :state {:node "n1"}}
        history {"cases" [{"case-id" "abc"}] "count" 1}
        augmented (dh/inject-history request history)]
    ;; Original keyword fields preserved
    (is (= "test" (:brief augmented)))
    (is (= "n1" (get-in augmented [:state :node])))
    ;; decision_history injected into keyword state (as string key)
    (is (= 1 (get-in augmented [:state "decision_history" "count"])))))

;; ---------------------------------------------------------------------------
;; Retrieval with nil store
;; ---------------------------------------------------------------------------

(deftest retrieve-returns-nil-when-store-nil
  (is (nil? (dh/retrieve nil :node_action "test" #{"route-cheap" "refine-brief"}))))

(deftest retrieve-and-inject-with-nil-store
  (let [request {"brief" "test"}
        result (dh/retrieve-and-inject nil {"IMPL_DAG_DECISION_HISTORY_MODE" "on"}
                                        :node_action "test" #{"route-cheap" "refine-brief"} request)]
    (is (= request (:request result)))
    (is (empty? (:retrieved-ids result)))
    (is (= "on" (:mode result)))))

;; ---------------------------------------------------------------------------
;; top-k mixture
;; ---------------------------------------------------------------------------

(deftest top-k-mixes-successful-and-failed-cases
  (let [successful {"case-id" "s1" "status" "verified"
                     "request" {"brief" "test"}
                     "prediction" {"choice" "route-cheap"}
                     "settlement" {"outcome" "verified"
                                   "observed" {"actual_outcome" "success"}
                                   "gold_label" "correct"}
                     "backend" "judgment" "timestamp" "2026-01-01"}
        failed {"case-id" "f1" "status" "reviewed"
                "request" {"brief" "test"}
                "prediction" {"choice" "refine-brief"}
                "settlement" {"outcome" "reviewed"
                              "observed" {"actual_outcome" "wrong"}
                              "gold_label" "should_have_been_route"}
                "backend" "judgment" "timestamp" "2026-01-01"}
        result (dh/top-k-cases [successful failed] "test" {:successful 1 :failed 1})]
    (is (= 2 (count result)))
    (is (= #{"s1" "f1"} (set (map #(get % "case-id") result))))
    (is (= "route-cheap" (get-in (first (filter #(= "s1" (get % "case-id")) result)) ["decision" "choice"])))
    (is (= "refine-brief" (get-in (first (filter #(= "f1" (get % "case-id")) result)) ["decision" "choice"])))
    (is (= "correct" (get-in (first (filter #(= "s1" (get % "case-id")) result)) ["gold-label"])))))

(deftest retrieve-enforces-criteria-and-answer-type-compatibility
  (let [{:keys [fs clock uuids]} (make-fixtures)
        root "/tmp/dh-question-contract"
        store (open-store {:fs fs} root)
        request {"brief" "Compatible actions"
                 "run_id" "run-old"
                 "questions" {"node_action" {"type" "choice"
                                              "criteria" {"route-cheap" "Route"
                                                           "refine-brief" "Refine"}}}}
        case-id (dm/record-decision! store request :judgment
                                     {"choice" "route-cheap"} clock uuids)]
    (dm/settle-decision! store case-id "verified" {"actual_outcome" "success"} clock)
    (is (= 1 (get (dh/retrieve store :node_action "Compatible"
                               #{"route-cheap" "refine-brief" "split-node"}
                               :answer-type "choice") "count")))
    (is (= 0 (get (dh/retrieve store :node_action "Compatible"
                               #{"route-cheap" "split-node"}
                               :answer-type "choice") "count")))
    (is (= 0 (get (dh/retrieve store :node_action "Compatible"
                               #{"route-cheap" "refine-brief"}
                               :answer-type "size") "count")))
    (close-store store)))

(deftest retrieve-excludes-future-and-requested-lineage
  (let [{:keys [fs clock uuids]} (make-fixtures)
        root "/tmp/dh-temporal-lineage"
        store (open-store {:fs fs} root)
        request {"brief" "Historical routing"
                 "run_id" "run-old"
                 "revision_id" "revision-old"
                 "questions" {"node_action" {"type" "choice"
                                              "criteria" {"route-cheap" "Route"
                                                           "refine-brief" "Refine"}}}}
        case-id (dm/record-decision! store request :judgment
                                     {"choice" "route-cheap"} clock uuids)
        actions #{"route-cheap" "refine-brief"}]
    (dm/settle-decision! store case-id "verified" {"actual_outcome" "success"} clock)
    (is (= 0 (get (dh/retrieve store :node_action "Historical" actions
                               :as-of "2026-12-11T09:00:00Z") "count")))
    (is (= 1 (get (dh/retrieve store :node_action "Historical" actions
                               :as-of "2026-12-11T10:00:01Z") "count")))
    (is (= 0 (get (dh/retrieve store :node_action "Historical" actions
                               :exclude-correlation {"run-id" "run-old"}) "count")))
    (is (= 0 (get (dh/retrieve store :node_action "Historical" actions
                               :exclude-correlation {"revision-id" "revision-old"}) "count")))
    (is (= 1 (get (dh/retrieve store :node_action "Historical" actions
                               :exclude-correlation {"run-id" "run-other"}) "count")))
    (close-store store)))

(deftest bounded-history-enforces-envelope-and-reports-omissions
  (let [cases (vec (for [index (range 20)]
                     {"case-id" (str "case-" index)
                      "similarity" (/ index 20.0)
                      "decision" {"evidence" (apply str (repeat 900 "x"))}}))
        bounded (dh/bounded-history {"cases" cases "count" 20})]
    (is (<= (count (json/write-str bounded)) dh/max-history-chars))
    (is (pos? (get bounded "omitted_case_count" 0)))
    (is (true? (get bounded "history_truncated")))
    (is (= (mapv #(get % "case-id") (get bounded "cases"))
           (get bounded "retrieved_case_ids")))
    (is (= 20 (get bounded "count")))))

(deftest compact-state-preserves-exact-question-contracts
  (let [questions {"node_action" {"type" "choice"
                                  "criteria" {"route-cheap" "Route"
                                               "refine-brief" "Refine"
                                               "split-node" "Split"}}}
        state (dh/node-action-state {"brief" "Exact criteria"
                                     "state" {"node" "node-1"}
                                     "questions" questions} [])]
    (is (= questions (get state "questions")))
    (is (= ["refine-brief" "route-cheap" "split-node"]
           (get-in state ["action_spaces" "node_action"])))
    (is (= "choice" (get-in state ["answer_types" "node_action"])))))

(deftest prepare-request-handles-multiple-questions-without-splitting
  (let [{:keys [fs clock uuids]} (make-fixtures)
        root "/tmp/dh-multi-question"
        store (open-store {:fs fs} root)
        historical {"brief" "Multi question routing"
                    "questions" {"node_action" {"type" "choice"
                                                 "criteria" {"route-cheap" "Route"
                                                              "refine-brief" "Refine"}}}}
        case-id (dm/record-decision! store historical :judgment
                                     {"choice" "route-cheap"} clock uuids)
        request {"brief" "Multi question routing"
                 "questions" {"node_action" {"type" "choice"
                                              "criteria" {"route-cheap" "Route"
                                                           "refine-brief" "Refine"}}
                              "split_review" {"type" "choice"
                                              "criteria" {"accept-split" "Accept"
                                                           "revise-split" "Revise"}}}}]
    (dm/settle-decision! store case-id "verified" {"actual_outcome" "success"} clock)
    (let [prepared (dh/prepare-request store {"IMPL_DAG_DECISION_HISTORY_MODE" "on"} request)
          history (get-in prepared [:request "state" "decision_history"])]
      (is (= request (dissoc (:request prepared) "state")))
      (is (= 1 (get history "count")))
      (is (= "node_action" (get-in history ["cases" 0 "question-id"])))
      (is (= ["refine-brief" "route-cheap"]
             (get-in history ["cases" 0 "action_space"])))
      (is (= (get request "questions") (get-in prepared [:request "questions"]))))
    (close-store store)))

(deftest configured-top-k-is-bounded-and-explicit
  (is (= 1 (dh/configured-top-k {"IMPL_DAG_DECISION_HISTORY_TOP_K" "1"})))
  (is (= 10 (dh/configured-top-k {"IMPL_DAG_DECISION_HISTORY_TOP_K" "10"})))
  (doseq [invalid ["0" "11" "not-a-number"]]
    (is (thrown? clojure.lang.ExceptionInfo
          (dh/configured-top-k {"IMPL_DAG_DECISION_HISTORY_TOP_K" invalid})))))
