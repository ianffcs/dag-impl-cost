(ns impl-dag.continuation-test
  (:require [clojure.string :as str]
            [clojure.test :refer [deftest is]]
            [impl-dag.adaptive-fixtures :as fx]
            [impl-dag.continuation :as continuation]
            [impl-dag.revisions :as revisions]
            [impl-dag.run-store :as store]))

(defn- dag []
  {"nodes" [{"id" "a" "deps" [] "writes" ["src/a.clj"]
             "brief" "Implement A" "test_command" "clojure -M:test"}
            {"id" "b" "deps" ["a"] "writes" ["src/b.clj"]
             "brief" "Implement B" "test_command" "clojure -M:test"}]})

(defn- action [choice rationale]
  {"answers" {"node_action" (cond-> {"choice" choice "confidence" 0.95}
                              rationale (assoc "rationale" rationale))}})

(defn- action-with-readiness [choice rationale]
  {"answers" {"node_action" (cond-> {"choice" choice "confidence" 0.95}
                              rationale (assoc "rationale" rationale))
              "brief_readiness" {"choice" "ready" "confidence" 0.95}}})

;; Like action but with brief_readiness set to refine so the threshold
;; check routes to refine-brief! instead of resolving.
(defn- action-refine-readiness [choice rationale]
  {"answers" {"node_action" (cond-> {"choice" choice "confidence" 0.95}
                              rationale (assoc "rationale" rationale))
              "brief_readiness" {"choice" "refine" "confidence" 0.95}}})

(defn- backend-system [responses]
  (let [responses (atom responses)
        requests (atom [])
        backend (fn [request]
                  (swap! requests conj request)
                  (let [response (first @responses)]
                    (swap! responses rest)
                    response))]
    [(assoc (fx/make-system) :decision-backends {"judgment" backend}) requests]))

(defn- backend-system-no-gate-fns [responses]
  (let [responses (atom responses)
        requests (atom [])
        backend (fn [request]
                  (swap! requests conj request)
                  (let [response (first @responses)]
                    (swap! responses rest)
                    response))]
    [(assoc (dissoc (fx/make-system) :gate-fns) :decision-backends {"judgment" backend}) requests]))

(defn- done-attempt!
  "Begin, write result.md in the attempt dir, finish done; returns the record.
  Local replacement for the legacy fixture helper, on the system-first API."
  [run-store node-id revision inputs]
  (let [system (:system run-store)
        attempt (store/begin-attempt! system run-store node-id revision inputs "model-a")]
    (fx/write-file! (str (store/attempt-dir run-store (get attempt "id")) "/result.md") "out")
    (store/finish-attempt! system run-store (get attempt "id") "done"
                           {:artifacts {"result" "result.md"}})
    attempt))

(deftest prepare-gates-refines-and-activates-yolo-candidate
  (fx/with-temp-dir
   (fn [dir]
     (let [[system _] (backend-system [(action-with-readiness "refine-brief" "state observable output")
                                       (action-with-readiness "route-cheap" nil)
                                       (action-with-readiness "refine-brief" "make B boundary explicit")
                                       (action-with-readiness "route-cheap" nil)])
           run-store (store/run-store system dir)
           original (dag)
           routing (fx/routing-for "a" "b")
           result (continuation/prepare! system run-store original routing {:yolo? true})
           manifest (store/load-manifest (:system run-store) run-store)]
       (is (= :ready (:status result)))
       (is (not= original (:dag result)))
       (is (= (:revision result) (get manifest "active_revision")))
       (is (= {"kind" "yolo" "digest" (:revision result)}
              (get-in manifest ["revisions" 0 "authorization"])))
       (is (re-find #"Implement B" (get-in result [:dag "nodes" 1 "brief"]))
           "refining A does not replace B's source brief")
       (is (not (str/includes? (get-in result [:dag "nodes" 1 "brief"])
                               "state observable output")))
       (is (= (:revision result) (get-in result [:bundle "digest"]))
           "the activated candidate is bound to its content digest")))))

(deftest prepare-resumes-an-existing-digest-without-reactivation
  (fx/with-temp-dir
   (fn [dir]
     (let [original (dag)
           routing (fx/routing-for "a" "b")
           ;; Pre-populate routing with assessments so ensure-assessment! is a no-op
           routing (update-in routing ["decisions" "a"]
                             assoc "assessment"
                             {"probability_success" {"value" 0.9 "basis" "pre-seeded"}
                              "brief_sha" (hash "Implement A")
                              "model" "pre-seeded"})
           routing (update-in routing ["decisions" "b"]
                             assoc "assessment"
                             {"probability_success" {"value" 0.9 "basis" "pre-seeded"}
                              "brief_sha" (hash "Implement B")
                              "model" "pre-seeded"})
           system0 (fx/make-system)
           run-store (store/run-store system0 dir)
           initial (revisions/authorize-yolo original routing nil)
           _ (revisions/activate! (:system run-store) run-store initial nil "forward" nil nil {:yolo? true})
           revision-count (count (get (store/load-manifest (:system run-store) run-store) "revisions"))
           [system _] (backend-system-no-gate-fns [(action-with-readiness "route-cheap" nil)
                                       (action-with-readiness "route-cheap" nil)])
           ;; Keep the same system instance captured by RunStore's IO boundary.
           system (assoc system :fs (:fs system0))
           result (continuation/prepare! system run-store original routing
                                        {:yolo? true
                                         :assess-fn (fn [_cfg _node _routing]
                                                     {"value" 0.9 "basis" "test assessment"
                                                      "usage" {"input_tokens" 1 "output_tokens" 1}
                                                      "model" "test"})
                                         :rephrase-fn (fn [_cfg _node _feedback _evidence]
                                                        {"brief" "Rephrased brief"
                                                         "usage" {"input_tokens" 1 "output_tokens" 1}
                                                         "model" "test"})})]
       (is (= :ready (:status result)))
       (is (some? (:revision result)) "a revision is returned")
       (is (= revision-count (count (get (store/load-manifest (:system run-store) run-store) "revisions"))))))))

(deftest yolo-prepare-over-an-ungated-revision-keeps-finished-nodes
  (fx/with-temp-dir
   (fn [dir]
     (let [original (dag)
           routing (fx/routing-for "a" "b")
           system0 (fx/make-system)
           run-store (store/run-store system0 dir)
           parent (revisions/activate! (:system run-store) run-store (revisions/authorize-yolo original routing nil)
                                       nil "forward" nil nil {:yolo? true})
           a (done-attempt! run-store "a" parent {})
           _ (store/accept-attempt! (:system run-store) run-store (get a "id") parent {})
           inputs {"dependencies" {"a" (get a "id")}}
           b (done-attempt! run-store "b" parent inputs)
           _ (store/accept-attempt! (:system run-store) run-store (get b "id") parent inputs)
           [system _] (backend-system [(action-with-readiness "route-cheap" nil)
                                       (action-with-readiness "route-cheap" nil)])
           system (assoc system :fs (:fs system0))
           result (continuation/prepare! system run-store original routing {:yolo? true})
           entry (last (get (store/load-manifest (:system run-store) run-store) "revisions"))]
       (is (= :ready (:status result)))
       (is (not= parent (:revision result)) "the assessed candidate is a new revision")
       (is (= (:revision result) (get entry "id")))
       (is (= {"a" (get a "id") "b" (get b "id")} (get entry "carried")))))))

(deftest prepare-bypasses-gate-for-fresh-verification-of-the-same-active-digest
  (fx/with-temp-dir
   (fn [dir]
     (let [original (dag)
           routing (fx/routing-for "a" "b")
           system0 (fx/make-system)
           run-store (store/run-store system0 dir)
           initial (revisions/authorize-yolo original routing nil)
           revision (revisions/activate! (:system run-store) run-store initial nil "forward" nil nil {:yolo? true})
           _ (store/update! (:system run-store) run-store
                            #(-> %
                                 (assoc-in ["attempts" "verify-1"]
                                           {"id" "verify-1" "stage" "verify" "state" "done"
                                            "revision_id" revision "artifacts" {}})
                                 (assoc "verification"
                                        {"state" "passed" "attempt_id" "verify-1"
                                         "revision_id" revision "accepted" {}})))
           [system requests] (backend-system [])
           system (assoc system :fs (:fs system0))
           result (with-redefs [store/verification-fresh? (constantly true)]
                    (continuation/prepare! system run-store original routing {:yolo? true}))]
       (is (= :ready (:status result)))
       (is (= :fresh-verification (:bypass-reason result)))
       (is (empty? @requests) "a verified active digest is resumed without another paid gate")
       (is (= revision (:revision result)))))))

(deftest unresolved-recovery-gate-does-not-fall-through-to-split-fallback
  (fx/with-temp-dir
   (fn [dir]
     (let [[system requests] (backend-system [(action "refine-brief" "clarify output")])
           run-store (store/run-store system dir)
           dag (dag)
           routing (fx/routing-for "a" "b")
           bundle (fx/reviewed dag routing)
           fallback-calls (atom 0)
           fallback (fn [& _] (swap! fallback-calls inc) {"unexpected" true})
           event {"node_id" "a" "kind" "failed" "error" "test failed assertion"}
           result (continuation/propose system run-store event bundle
                                        {:max-brief-revisions 0} fallback)]
       (is (nil? result))
       (is (zero? @fallback-calls))
       (is (= 1 (count @requests)))
       (is (= event (get (first @requests) "failure_evidence"))
           "failure evidence reaches the gate even when its judgment is unresolved")))))

(deftest recovery-gates-only-the-failed-node-and-falls-back-only-after-a-gated-noop
  (fx/with-temp-dir
   (fn [dir]
     (let [[system requests] (backend-system [(action-with-readiness "route-cheap" nil)
                                              (action-with-readiness "route-cheap" nil)
                                              (action-with-readiness "route-cheap" nil)
                                              (action-with-readiness "route-cheap" nil)])
           run-store (store/run-store system dir)
           dag (dag)
           routing (fx/routing-for "a" "b")
           ;; Pre-populate routing with assessments so ensure-assessment! is a no-op
           routing (update-in routing ["decisions" "a"]
                             assoc "assessment"
                             {"probability_success" {"value" 0.9 "basis" "pre-seeded"}
                              "brief_sha" (hash "Implement A")
                              "model" "pre-seeded"})
           routing (update-in routing ["decisions" "b"]
                             assoc "assessment"
                             {"probability_success" {"value" 0.9 "basis" "pre-seeded"}
                              "brief_sha" (hash "Implement B")
                              "model" "pre-seeded"})
           bundle (fx/reviewed dag routing)
           fallback (fn [_event bundle _manifest]
                      {"dag" {"nodes" [{"id" "a1" "deps" [] "writes" ["src/a.clj"]
                                        "brief" "First" "test_command" "clojure -M:test"}
                                       {"id" "a2" "deps" ["a1"] "writes" ["src/a.clj"]
                                        "brief" "Second" "test_command" "clojure -M:test"}
                                       {"id" "b" "deps" ["a2"] "writes" ["src/b.clj"]
                                        "brief" "Implement B" "test_command" "clojure -M:test"}]}
                       "routing" (fx/routing-for "a1" "a2" "b")
                       "parent" (get bundle "id")})
           event {"node_id" "a" "kind" "failed" "error" "test failed assertion"
                  "missing_obligation" "result is rendered"}
           result (continuation/propose system run-store event bundle {} fallback)
           request (first @requests)
           payload (get request "failure_evidence")]
       (is (= "breaking-gate-fallback" (get result "proposal_source")))
       (is (= ["a1" "a2" "b"] (mapv #(get % "id") (get-in result ["dag" "nodes"]))))
       (is (= "a" (get-in request ["node" "id"]))
           "gate scope is restricted to the failed node")
       (is (= "result is rendered" (get payload "missing_obligation")))))))

(defn- assessed [routing id brief]
  (assoc-in routing ["decisions" id "assessment"]
            {"probability_success" {"value" 0.9 "basis" "pre-seeded"}
             "brief_sha" (hash brief)
             "model" "pre-seeded"}))

(defn- failed-a-recovery
  "Propose a recovery for failed node \"a\" whose brief the judge accepts.  The
  router serves exec-0 and exec-1 in different price bands."
  [dir {:keys [assessed? cfg exec-a verifier]}]
  (let [[system _] (backend-system [(action-with-readiness "route-cheap" nil)])
        system (assoc system :env {} :fetch (fn [] ["exec-0" "exec-1"]))
        run-store (store/run-store system dir)
        routing (cond-> (assoc-in (fx/routing-for "a" "b")
                                  ["decisions" "b" "cost_estimate" "usd"] 0.5)
                  assessed? (-> (assessed "a" "Implement A") (assessed "b" "Implement B"))
                  exec-a (assoc-in ["decisions" "a" "exec_model"] exec-a)
                  ;; exec-1 stays routable while no node executes on it.
                  verifier (-> (assoc "verification_model" verifier
                                      "cheap_execution_candidates" [verifier])
                               (assoc-in ["decisions" "b" "exec_model"] "exec-0")))
        bundle (fx/reviewed (dag) routing)
        fallback-calls (atom 0)
        proposal (continuation/propose
                  system run-store
                  {"node_id" "a" "kind" "failed" "error" "test failed assertion" "failure_key" "a-key"}
                  bundle (or cfg {})
                  (fn [& _] (swap! fallback-calls inc) nil))]
    {:proposal proposal :routing routing :fallback-calls @fallback-calls
     :ledger (store/brief-decisions (store/load-manifest (:system run-store) run-store))}))

(defn- escalations [ledger]
  (filter #(= "escalate" (get % "action")) ledger))

(deftest accepted-brief-escalates-the-failed-node-before-splitting
  (fx/with-temp-dir
   (fn [dir]
     (let [{:keys [proposal routing fallback-calls ledger]} (failed-a-recovery dir {:assessed? true})]
       (is (= "model-escalation" (get proposal "proposal_source")))
       (is (= "exec-1" (get-in proposal ["routing" "decisions" "a" "exec_model"])))
       (is (= (get-in routing ["decisions" "b"]) (get-in proposal ["routing" "decisions" "b"])))
       (is (zero? fallback-calls))
       (is (= [{"node" "a" "action" "escalate" "status" "escalated" "source" "node-failure"
                "failure_key" "a-key" "escalated_from" "exec-0" "escalated_to" "exec-1"
                "reason" "node failed with an accepted brief"}]
              (vec (escalations ledger)))
           "one entry, with no tier")))))

(deftest new-assessment-alone-does-not-rerun-the-same-model
  (fx/with-temp-dir
   (fn [dir]
     (let [{:keys [proposal]} (failed-a-recovery dir {})]
       (is (= "model-escalation" (get proposal "proposal_source")))
       (is (= "exec-1" (get-in proposal ["routing" "decisions" "a" "exec_model"])))))))

(deftest node-failure-escalation-bounds-fall-through-to-the-split-fallback
  (doseq [[label opts] {"escalation disabled" {:cfg {:max-escalations 0}}
                        "already on the top band" {:exec-a "exec-1"}
                        "next model is the verifier" {:verifier "exec-1"}}]
    (fx/with-temp-dir
     (fn [dir]
       (let [{:keys [proposal fallback-calls ledger]}
             (failed-a-recovery dir (assoc opts :assessed? true))]
         (is (nil? proposal) label)
         (is (= 1 fallback-calls) label)
         (is (empty? (escalations ledger)) label))))))

(defn- recover-a
  "Propose a recovery for node \"a\" that failed with `error`; `kind` is the
  error_kind recorded on its failed attempt, if any."
  [dir responses error kind]
  (let [[system _] (backend-system responses)
        system (assoc system :env {} :fetch (fn [] ["exec-0" "exec-1"]))
        run-store (store/run-store system dir)
        routing (-> (assoc-in (fx/routing-for "a" "b")
                              ["decisions" "b" "cost_estimate" "usd"] 0.5)
                    (assessed "a" "Implement A")
                    (assessed "b" "Implement B"))
        _ (store/update! (:system run-store) run-store
                         #(assoc-in % ["attempts" "a-1"]
                                    (cond-> {"id" "a-1" "node_id" "a" "state" "failed" "error" error}
                                      kind (assoc "error_kind" kind))))
        proposal (continuation/propose
                  system run-store
                  {"node_id" "a" "kind" "failed" "error" error "failure_key" "a-key"}
                  (fx/reviewed (dag) routing) {} nil)]
    {:proposal proposal
     :ledger (store/brief-decisions (store/load-manifest (:system run-store) run-store))}))

(def ^:private accept [(action-with-readiness "route-cheap" nil)])

(deftest infrastructure-failures-do-not-escalate
  (doseq [[error kind] [["worker exited 127: sh: foo: command not found" nil]
                        ["worker timed out" nil]
                        ["worker failed to start: exit 1 from execve" nil]
                        ["worker executable not found (exit 1)" nil]
                        ["isolation unavailable: bwrap exited 1" nil]
                        ["cannot execute isolated worker: pipe to exited process" nil]
                        ["SWE subagent exited 1" "provider/billing"]
                        ["SWE subagent exited 1" "provider-billing"]
                        ["SWE subagent exited 1" "envelope-failed"]
                        ["SWE task a exited 137; see result.md" "dispatcher-crashed"]]]
    (fx/with-temp-dir
     (fn [dir]
       (let [{:keys [proposal ledger]} (recover-a dir accept error kind)]
         (is (nil? proposal) (str error " " kind))
         (is (empty? (escalations ledger)) (str error " " kind)))))))

(deftest capability-failures-still-escalate
  (doseq [[error kind] [["SWE subagent exited 1" "gate-failed"]
                        ["SWE subagent exited 1" "completion-check"]
                        ["SWE subagent exited 1: Scope violations: docs/x" "undeclared-write"]
                        ["SWE task a exited 1; see result.md" "attempts-exhausted"]
                        ["SWE task a exited 1; see result.md" "scope-violation"]
                        ["test failed assertion: expected 500" nil]
                        ["worker exited 1: AssertionError: expected HTTP 500, got HTTP 200" nil]
                        ["worker exited 1: FAIL rate-limited-client-test expected 3 got 2" nil]
                        ["worker exited 1: HTTP 502 Bad Gateway" nil]
                        ["worker exited 1: rate limit exceeded" nil]
                        ["worker exited 1: sh: foo: command not found, exited 127" nil]
                        ["test failed assertion in billing-invoice-test" nil]
                        ["worker exited 1: make: worker exited 127: foo" nil]]]
    (fx/with-temp-dir
     (fn [dir]
       (let [{:keys [proposal]} (recover-a dir accept error kind)]
         (is (= "model-escalation" (get proposal "proposal_source")) (str error " " kind)))))))

(deftest unresolved-gate-does-not-escalate
  (fx/with-temp-dir
   (fn [dir]
     (let [{:keys [proposal ledger]} (recover-a dir [{"answers" {}}] "test failed assertion" nil)]
       (is (nil? proposal))
       (is (some #(= "unresolved" (get % "status")) ledger))
       (is (empty? (escalations ledger)))))))

(deftest gate-that-changed-the-node-does-not-escalate
  (fx/with-temp-dir
   (fn [dir]
     (let [{:keys [proposal ledger]}
           (recover-a dir [(action-with-readiness "refine-brief" "make it observable")
                           (action-with-readiness "route-cheap" nil)]
                      "test failed assertion" nil)]
       (is (= "breaking-gate" (get proposal "proposal_source")))
       (is (= "exec-0" (get-in proposal ["routing" "decisions" "a" "exec_model"])))
       (is (empty? (escalations ledger)))))))

(deftest escalation-only-verification-proposal-passes-the-same-identity-guard
  (fx/with-temp-dir
   (fn [dir]
     (let [[system _] (backend-system [(action-with-readiness "refine-brief" "make it observable")
                                       (action-with-readiness "route-cheap" nil)
                                       (action-with-readiness "route-cheap" nil)])
           system (assoc system :env {} :fetch (fn [] ["exec-0" "exec-1"]))
           run-store (store/run-store system dir)
           routing (-> (assoc-in (fx/routing-for "a" "b")
                                 ["decisions" "b" "cost_estimate" "usd"] 0.5)
                       (assessed "a" "Implement A")
                       (assessed "b" "Implement B"))
           bundle (fx/reviewed (dag) routing)
           ;; A rewrite that changes nothing is invalid, so the gate escalates.
           proposal (continuation/propose
                     system run-store
                     {"kind" "verification_rejected"
                      "verdict" {"implemented" false "evidence" "missing output" "issues" ["output absent"]}
                      "failure_key" "verify-key"}
                     bundle
                     {:rephrase-fn (fn [_ node _ _] {"brief" (get node "brief") "model" "fixture"})}
                     nil)]
       (is (= "breaking-gate" (get proposal "proposal_source")))
       (is (= (dag) (get proposal "dag")) "only routing changes")
       (is (= "exec-1" (get-in proposal ["routing" "decisions" "a" "exec_model"])))))))

(deftest dag-level-and-verifier-changes-are-not-the-same-work
  (let [dag (dag)
        routing (fx/routing-for "a" "b")
        same? (fn [draft-dag draft-routing]
                (#'continuation/same-work? dag routing draft-dag draft-routing))]
    (is (true? (same? dag (assoc-in routing ["decisions" "a" "cost_estimate" "usd"] 9.0))))
    (is (false? (same? (assoc dag "task" "another task") routing)))
    (is (false? (same? dag (assoc routing "verification_model" "another-verifier"))))))

(deftest verification-rejection-gates-the-full-dag-with-verdict-and-never-splits-randomly
  (fx/with-temp-dir
   (fn [dir]
     (let [[system requests] (backend-system [(action-with-readiness "refine-brief" "make result observable")
                                              (action-with-readiness "route-cheap" nil)
                                              (action-with-readiness "route-cheap" nil)])
           run-store (store/run-store system dir)
           dag (dag)
           routing (fx/routing-for "a" "b")
           bundle (fx/reviewed dag routing)
           fallback-calls (atom 0)
           event {"kind" "verification_rejected"
                  "verdict" {"implemented" false "evidence" "missing output" "issues" ["output absent"]}
                  "failure_key" "verify-key"}
           proposal (continuation/propose system run-store event bundle {}
                                          (fn [& _] (swap! fallback-calls inc)))]
       (is (= "breaking-gate" (get proposal "proposal_source")))
       (is (not= (revisions/digest dag routing)
                 (revisions/digest (get proposal "dag") (get proposal "routing"))))
       (is (= 3 (count @requests)) "a refinement is re-asked before both nodes resolve")
       (is (every? #(= (get event "verdict")
                       (get-in % ["failure_evidence" "verdict"]))
                   @requests)
           "each node judgment receives the verification evidence")
       (is (zero? @fallback-calls) "verification failures do not invoke a node split fallback")))))

(deftest verification-rejection-with-only-new-bookkeeping-proposes-nothing
  (fx/with-temp-dir
   (fn [dir]
     (let [[system requests] (backend-system [(action-with-readiness "route-cheap" nil)
                                              (action-with-readiness "route-cheap" nil)])
           run-store (store/run-store system dir)
           bundle (fx/reviewed (dag) (fx/routing-for "a" "b"))
           fallback-calls (atom 0)
           event {"kind" "verification_rejected"
                  "verdict" {"implemented" false "evidence" "missing output" "issues" ["output absent"]}
                  "failure_key" "verify-key"}
           proposal (continuation/propose system run-store event bundle {}
                                          (fn [& _] (swap! fallback-calls inc)))]
       (is (nil? proposal))
       (is (= 2 (count @requests)) "both nodes were gated")
       (is (zero? @fallback-calls))))))

(deftest non-splittable-failure-does-not-invoke-gate-or-fallback
  (fx/with-temp-dir
   (fn [dir]
     (let [[system requests] (backend-system [])
           run-store (store/run-store system dir)
           dag (dag)
           bundle (fx/reviewed dag (fx/routing-for "a" "b"))
           fallback-calls (atom 0)
           result (continuation/propose system run-store
                                        {"node_id" "a" "kind" "failed" "error" "authentication denied"}
                                        bundle {} (fn [& _] (swap! fallback-calls inc)))]
       (is (nil? result))
       (is (empty? @requests))
       (is (zero? @fallback-calls))))))

(deftest low-confidence-split-review-stays-unresolved-and-does-not-activate
  (fx/with-temp-dir
   (fn [dir]
     (let [system0 (fx/make-system)
           requests (atom [])
           backend (fn [request]
                     (swap! requests conj request)
                     (if (contains? (get request "questions") "node_action")
                       (action-with-readiness "split-node" nil)
                       {"answers" {"split_review" {"choice" "accept-split"
                                                    "confidence" 0.1
                                                    "rationale" "uncertain"}}}))
           system (assoc system0 :decision-backends {"judgment" backend})
           run-store (store/run-store system dir)
           result (continuation/prepare!
                   system run-store (dag) (fx/routing-for "a" "b")
                   {:yolo? true
                    :propose-fn (fn [_ _request]
                                  {"children" [{"id" "a1" "brief" "First part" "writes" ["src/a.clj"]
                                                "deps" [] "test_command" "clojure -M:test"}
                                               {"id" "a2" "brief" "Second part" "writes" ["src/a.clj"]
                                                "deps" ["a1"] "test_command" "clojure -M:test"}]})})]
       (is (= :unresolved (:status result)))
       (is (nil? (get (store/load-manifest (:system run-store) run-store) "active_revision"))
           "low-confidence split acceptance cannot activate a candidate")
       (is (= "split-node" (get-in (store/brief-decisions (store/load-manifest (:system run-store) run-store))
                                   [0 "action"])))
       (is (some #(= "choice" (get-in % ["questions" "split_review" "type"])) @requests))))))

(deftest missing-confidence-on-node-judgment-fails-closed
  (fx/with-temp-dir
   (fn [dir]
     (let [system (assoc (fx/make-system)
                         :decision-backends
                         {"judgment" (fn [_] {"answers" {"node_action" {"choice" "route-cheap"}
                                  "brief_readiness" {"choice" "ready" "confidence" 0.95}}})})
           run-store (store/run-store system dir)
           result (continuation/prepare! system run-store (dag) (fx/routing-for "a" "b")
                                         {:yolo? true})]
       (is (= :unresolved (:status result)))
       (is (nil? (get (store/load-manifest (:system run-store) run-store) "active_revision")))
       (is (= "repeated low-confidence judgments"
              (get-in result [:unresolved 0 "reason"])))))))

(deftest low-confidence-fallback-child-prevents-returning-repair-candidate
  (fx/with-temp-dir
   (fn [dir]
     (let [calls (atom 0)
           system (assoc (fx/make-system)
                         :decision-backends
                         {"judgment" (fn [_]
                                   (if (= 1 (swap! calls inc))
                                     (action-refine-readiness "route-cheap" nil)
                                     {"answers" {"node_action" {"choice" "route-cheap"}
                                                 "brief_readiness" {"choice" "ready" "confidence" 0.95}}}))})
           run-store (store/run-store system dir)
           dag (dag)
           routing (fx/routing-for "a" "b")
           bundle (fx/reviewed dag routing)
           fallback (fn [_event parent-bundle _manifest]
                      {"dag" {"nodes" [{"id" "a1" "deps" [] "writes" ["src/a.clj"]
                                        "brief" "First" "test_command" "clojure -M:test"}
                                       {"id" "a2" "deps" ["a1"] "writes" ["src/a.clj"]
                                        "brief" "Second" "test_command" "clojure -M:test"}
                                       {"id" "b" "deps" ["a2"] "writes" ["src/b.clj"]
                                        "brief" "Implement B" "test_command" "clojure -M:test"}]}
                       "routing" (fx/routing-for "a1" "a2" "b")
                       "parent" (get parent-bundle "id")})
           event {"node_id" "a" "kind" "failed" "error" "test failed assertion"}
           proposal (continuation/propose system run-store event bundle {:max-brief-revisions 2} fallback)]
       (is (nil? proposal))
       (is (= 3 @calls) "the first fallback child is retried at low confidence then blocks the candidate")
       (is (= "unresolved"
              (get (last (store/brief-decisions (store/load-manifest (:system run-store) run-store))) "status")))
       (is (nil? (get (store/load-manifest (:system run-store) run-store) "active_revision")))))))

;; ---------------------------------------------------------------------------
;; Continuation and dispatch policy

(deftest authorize-names-each-refusal
  (is (nil? (continuation/authorize {:yolo? true :auto-split? true})))
  (is (nil? (continuation/authorize {:review-repairs? true :auto-split? true})))
  (is (nil? (continuation/authorize {})))
  (is (= :conflicting-authorization
         (:reason (continuation/authorize {:yolo? true :review-repairs? true}))))
  (is (= :missing-authorization
         (:reason (continuation/authorize {:auto-split? true}))))
  (let [stop (continuation/authorize {:yolo? true :auto-split? true :swe? true :repair-safe? false})]
    (is (= :stop (:status stop)))
    (is (= :unsafe-executor (:reason stop)))
    (is (str/includes? (:message stop) "--swe-mode http")))
  (is (nil? (continuation/authorize {:yolo? true :auto-split? true :swe? true :repair-safe? true}))))

(defn- policy-of [opts]
  (fx/with-temp-dir
    (fn [dir]
      (let [system (fx/make-system)
            s (store/run-store system dir)]
        (continuation/policy system s (merge {:executor (fn [& _] :ran)} opts))))))

(deftest policy-composes-queued-proposals-before-recovery
  (let [queued [{"dag" "first"} {"dag" "second"}]
        p (policy-of {:proposals ["p1" "p2"]
                      :read-proposal {"p1" (first queued) "p2" (second queued)}})]
    (is (= :ok (:status p)))
    (is (true? ((:repair-available? p))))
    (is (= (first queued) ((:proposer p) {} {} {})))
    (is (= (second queued) ((:proposer p) {} {} {})))
    (is (nil? ((:proposer p) {} {} {})))
    (is (false? ((:repair-available? p))))
    (is (= 2 (:max-repairs p)))))

(deftest policy-is-the-same-for-isolated-and-repair-safe-workers
  (let [isolated (policy-of {:proposals ["p"] :read-proposal {"p" {"dag" 1}}})
        safe (policy-of {:proposals ["p"] :read-proposal {"p" {"dag" 1}}
                         :swe? true :repair-safe? true})]
    (is (= (dissoc isolated :executor :proposer :repair-available? :repair-cost)
           (dissoc safe :executor :proposer :repair-available? :repair-cost)))
    (is (= ((:proposer isolated) {} {} {}) ((:proposer safe) {} {} {})))))

(defn- with-active-policy
  "Call (f policy manifest parent-id) with node \"a\" as the active revision."
  [opts f]
  (fx/with-temp-dir
    (fn [dir]
      (let [system (fx/make-system)
            s (store/run-store system dir)
            parent (revisions/activate! (:system s) s (fx/reviewed (fx/dag-of (fx/node "a" []))
                                                       (fx/routing-for "a")) nil)]
        (f (continuation/policy system s (merge {:executor (fn [& _] :ran)} opts))
           (store/load-manifest (:system s) s)
           parent)))))

(defn- rewrite-of-a [parent]
  {"dag" (fx/dag-of (assoc (fx/node "a" []) "brief" "new"))
   "routing" (fx/routing-for "a")
   "parent" parent})

(deftest queued-proposal-is-priced-without-being-consumed
  (let [reads (atom 0)
        document (atom nil)]
    (with-active-policy
      {:proposals ["p"] :read-proposal (fn [_] (swap! reads inc) @document)}
      (fn [p manifest parent]
        (reset! document (rewrite-of-a parent))
        (is (fn? (:repair-cost p)))
        (when-let [repair-cost (:repair-cost p)]
          (is (= {:redispatch-cost-usd 0.1 :redispatched ["a"]} (repair-cost manifest)))
          (is (= {:redispatch-cost-usd 0.1 :redispatched ["a"]} (repair-cost manifest)))
          (is (= @document ((:proposer p) {} {} {})))
          (is (= 1 @reads) "the document priced is the document proposed"))))))

(deftest unpriceable-proposal-falls-back
  (let [price (fn [opts]
                (with-active-policy
                  opts
                  (fn [p manifest _]
                    (is (fn? (:repair-cost p)))
                    (when-let [repair-cost (:repair-cost p)]
                      (repair-cost manifest)))))
        queued (fn [document] {:proposals ["p"] :read-proposal (constantly document)})]
    (is (nil? (price {})) "empty queue")
    (is (nil? (price (queued (rewrite-of-a "another-revision")))) "wrong parent")
    (is (nil? (price (queued (dissoc (rewrite-of-a nil) "parent" "routing")))) "invalid content")
    (is (nil? (price (queued (-> (rewrite-of-a nil)
                                 (dissoc "parent")
                                 (assoc "dag" (fx/dag-of (fx/node "a" ["nope"])))))))
        "fully priced but with an unknown dependency")
    (with-active-policy
      {:proposals ["p"] :read-proposal (fn [_] (throw (ex-info "unreadable" {})))}
      (fn [p manifest _]
        (is (fn? (:repair-cost p)))
        (when-let [repair-cost (:repair-cost p)]
          (is (nil? (repair-cost manifest)) "read error")
          (is (thrown-with-msg? clojure.lang.ExceptionInfo #"unreadable"
                                ((:proposer p) {} {} {}))
              "the proposer still reports the real error"))))))

(deftest queued-proposal-repeating-history-is-not-priced
  (fx/with-temp-dir
    (fn [dir]
      (let [system (fx/make-system)
            s (store/run-store system dir)
            bundle (fx/reviewed (fx/dag-of (fx/node "a" []) (fx/node "b" ["a"]) (fx/node "c" ["b"]))
                                (fx/routing-for "a" "b" "c"))
            parent (revisions/activate! (:system s) s bundle nil)
            document {"dag" (get bundle "dag") "routing" (get bundle "routing") "parent" parent}
            p (continuation/policy system s {:executor (fn [& _] :ran)
                                             :proposals ["p"]
                                             :read-proposal (constantly document)})
            manifest (assoc (store/load-manifest (:system s) s)
                            "accepted" {"a" "a1"}
                            "attempts" {"a1" {"node_id" "a" "state" "done"
                                              "inputs" {"dependencies" {}}}
                                        "b1" {"node_id" "b" "revision_id" parent "stage" "exec"
                                              "state" "failed" "inputs" {"dependencies" {"a" "a1"}}}})]
        (is (nil? ((:repair-cost p) manifest)))))))

(deftest policy-stops-instead-of-dispatching-unsafe-work
  (let [p (policy-of {:yolo? true :split-cfg {:max-splits 3} :swe? true})]
    (is (= :stop (:status p)))
    (is (= :unsafe-executor (:reason p)))))

(deftest policy-uses-split-budget-and-wraps-executor
  (let [p (policy-of {:yolo? true :split-cfg {:max-splits 4}})]
    (is (= :ok (:status p)))
    (is (= 4 (:max-repairs p)))
    (is (true? ((:repair-available? p))))
    (is (= 7 (:max-repairs (policy-of {:yolo? true :split-cfg {:max-splits 4} :max-repairs 7}))))))

(deftest stop-reason-never-reads-like-acceptance
  (is (nil? (continuation/stop-reason {"status" "done" "manifest" {}})))
  (is (= :budget-exhausted
         (continuation/stop-reason {"status" "failed" "budget_stop" {"reason" "x"} "manifest" {}})))
  (is (= :policy-stop
         (continuation/stop-reason {"status" "failed" "policy_stop" {"action" "stop"} "manifest" {}})))
  (is (= :cancelled (continuation/stop-reason {"status" "interrupted" "manifest" {}})))
  (is (= :awaiting-review (continuation/stop-reason {"status" "awaiting_repair_review" "manifest" {}})))
  (is (= :stale (continuation/stop-reason {"status" "stale" "manifest" {}})))
  (is (= :missing-judgment
         (continuation/stop-reason
          {"status" "failed"
           "manifest" {"attempts" {"x" {"state" "failed"
                                        "error" "completion check unavailable for a: no adapter"}}}})))
  (is (= :failed (continuation/stop-reason {"status" "failed" "manifest" {}}))))

(deftest swe-continuation-requires-capability-before-attempts
  (doseq [approval [{:review-repairs? true} {:yolo? true}]]
    (let [request (merge {:swe? true :auto-split? true :repair-safe? false} approval)]
      (is (nil? (continuation/authorize (assoc request :recovery-capability :attempt-receipt))))
      (is (= :unsafe-executor (:reason (continuation/authorize request))))
      (is (= :unsafe-executor
             (:reason (continuation/authorize (assoc request :recovery-capability :unknown))))))))

(defn- attempt [node state started & [error kind]]
  (cond-> {"node_id" node "state" state "revision_id" "r2" "started_at" started}
    error (assoc "error" error)
    kind (assoc "error_kind" kind)))

(deftest missing-judgment-describes-only-the-current-failure
  (let [unavailable "completion check unavailable for a: no adapter"
        reason (fn [& attempts]
                 (continuation/stop-reason
                  {"status" "failed"
                   "manifest" {"active_revision" "r2"
                               "attempts" (zipmap (map str (range)) attempts)}}))]
    (doseq [kind ["completion-unavailable" nil]]
      (is (= :failed (reason (attempt "a" "failed" "2026-01-01T00:00:00Z" unavailable kind)
                             (attempt "a" "done" "2026-01-01T00:01:00Z")
                             (attempt "b" "failed" "2026-01-01T00:02:00Z" "tests failed" "gate-failed")))
          "the node finished later")
      (is (= :failed (reason (assoc (attempt "a" "failed" "2026-01-01T00:00:00Z" unavailable kind)
                                    "revision_id" "r1")
                             (attempt "b" "failed" "2026-01-01T00:02:00Z" "tests failed" "gate-failed")))
          "the plan was replaced")
      (is (= :missing-judgment
             (reason (attempt "b" "done" "2026-01-01T00:00:00Z")
                     (attempt "a" "failed" "2026-01-01T00:01:00Z" unavailable kind)))
          "the node is still unjudged"))
    (is (= :failed (reason (attempt "a" "failed" "2026-01-01T00:00:00Z"
                                    "gate failed: expected \"completion check unavailable\"" "gate-failed")))
        "the kind wins over quoted text")))
