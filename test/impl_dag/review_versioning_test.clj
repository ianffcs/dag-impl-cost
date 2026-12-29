(ns impl-dag.review-versioning-test
  "Candidate 5: per-node review versioning.  Approvals bind per node —
  refining one node re-opens only that node's approval instead of voiding the
  review of the whole DAG.  dag-review.json gains an additive
  \"node_approvals\" map (node-id -> digest/decision/confidence/rationale)
  whose per-node digest covers the node's brief plus its route decision.
  Every existing review key (decision, confidence, rationale, the
  whole-document digest binding) is preserved: a whole-document accept still
  approves every node, and legacy review documents without the per-node map
  behave exactly as before."
  (:require [clojure.data.json :as json]
            [clojure.java.io :as io]
            [clojure.string :as str]
            [clojure.test :refer [deftest is testing]]
            [impl-dag.adaptive-fixtures :as fx]
            [impl-dag.review :as review]
            [impl-dag.revisions :as revisions]
            [impl-dag.routing-decisions :as rd]
            [impl-dag.run :as run]
            [impl-dag.run-store :as store]
            [impl-dag.scripted-agent :as sa]
            [impl-dag.system :as system]
            [impl-dag.validate :as validate]))

;; ---------------------------------------------------------------------------
;; Per-node content digest
;; ---------------------------------------------------------------------------

(deftest per-node-digest-binds-brief-and-route-decision
  (let [dag (fx/dag-of (fx/node "a" []) (fx/node "b" ["a"]))
        routing (fx/routing-for "a" "b")
        node-a (first (get dag "nodes"))
        decision-a (get-in routing ["decisions" "a"])
        d0 (revisions/node-content-digest node-a decision-a)]
    (is (= d0 (revisions/node-content-digest node-a decision-a)) "stable across calls")
    (is (not= d0 (revisions/node-content-digest (assoc node-a "brief" "rephrased") decision-a))
        "rephrasing the node's brief re-opens the node")
    (is (not= d0 (revisions/node-content-digest node-a (assoc decision-a "exec_model" "other")))
        "changing the node's route decision re-opens the node")
    (is (not= d0 (revisions/node-content-digest (assoc node-a "writes" ["src/x"]) decision-a))
        "changing the node's write scope re-opens the node")
    (is (= #{"a" "b"} (set (keys (revisions/node-content-digests dag routing))))
        "every DAG node gets a digest paired with its routing decision")))

;; Characterisation: stored node_approvals hold these hashes, so the bytes
;; behind them must not move.
(deftest node-content-digest-bytes-are-stable
  (let [node (fx/node "a" [])
        decision (get-in (fx/routing-for "a") ["decisions" "a"])
        d0 (revisions/node-content-digest node decision)]
    (is (= "b502c506a6ee8035b0f2faa2d3637276172d0013e8dc892471ec923ad8696c7b" d0))
    (is (not= d0 (revisions/node-content-digest node (assoc-in decision ["cost_estimate" "usd"] 0.2)))
        "a changed estimate needs re-approval")
    (is (not= d0 (revisions/node-content-digest node (assoc decision "assessment" {"model" "m"})))
        "an added assessment needs re-approval")))

;; ---------------------------------------------------------------------------
;; Freshness: per-node approvals participate the whole-document way
;; ---------------------------------------------------------------------------

(defn- accepting-review
  "A review document approving `dag`/`routing`, with the additive per-node
  approval map (decision/confidence/rationale filled like a recorded review)."
  ([dag routing] (accepting-review dag routing dag))
  ([dag routing approved-dag]
   (let [node-approvals (into {}
                              (for [node (get approved-dag "nodes")
                                    :let [id (get node "id")]]
                                [id {"digest" (revisions/node-content-digest
                                               node (get-in routing ["decisions" id]))
                                     "decision" "accept"
                                     "confidence" "high"
                                     "rationale" "reviewed"}]))]
     {"decision" "accept"
      "confidence" "high"
      "rationale" "reviewed"
      "digest" (revisions/digest dag routing)
      "node_approvals" node-approvals})))

(deftest per-node-approvals-survive-a-revision-that-leaves-nodes-untouched
  (let [dag-v1 (fx/dag-of (fx/node "a" []) (fx/node "b" ["a"]))
        routing (fx/routing-for "a" "b")
        dag-v2 (assoc-in dag-v1 ["nodes" 1 "brief"] "brief b, refined")
        digest-v2 (revisions/digest dag-v2 routing)
        review-v1 (accepting-review dag-v1 routing)]
    (testing "a whole-document accept approves every node"
      (is (nil? (rd/approval-problem review-v1 (revisions/digest dag-v1 routing) dag-v1 routing))))
    (testing "a changed node re-opens only that node's approval"
      (let [problem (rd/approval-problem review-v1 digest-v2 dag-v2 routing)]
        (is (some? problem))
        (is (str/includes? problem "approval is stale"))
        (is (str/includes? problem "node(s): b"))
        (is (not (str/includes? problem "node(s): a, b"))
            "node a's approval was not voided")
        (is (not (str/includes? problem "node(s): a;"))
            "node a's approval was not voided")))
    (testing "a route change on one node re-opens only that node"
      (let [routing-v2 (assoc-in routing ["decisions" "a" "exec_model"] "exec-9")
            problem (rd/approval-problem review-v1 (revisions/digest dag-v1 routing-v2)
                                         dag-v1 routing-v2)]
        (is (str/includes? problem "node(s): a"))
        (is (not (str/includes? problem "node(s): b")))))
    (testing "after re-approving only node b, the review is fresh again"
      (let [review-v2 (accepting-review dag-v1 routing dag-v2)]
        (is (nil? (rd/approval-problem review-v2 digest-v2 dag-v2 routing)))))
    (testing "a node missing from the approval map is stale"
      (let [problem (rd/approval-problem (update review-v1 "node_approvals" dissoc "a")
                                         digest-v2 dag-v2 routing)]
        (is (some? problem))
        (is (str/includes? problem "node(s): a"))))
    (testing "a per-node non-accept decision is stale"
      (let [problem (rd/approval-problem (assoc-in review-v1 ["node_approvals" "a" "decision"] "reject")
                                         digest-v2 dag-v2 routing)]
        (is (some? problem))
        (is (str/includes? problem "node(s): a"))))
    (testing "approvals recorded for removed nodes are ignored"
      (let [dag-a-only (fx/dag-of (fx/node "a" []))
            problem (rd/approval-problem review-v1 (revisions/digest dag-a-only routing)
                                         dag-a-only routing)]
        (is (nil? problem) "node a's recorded approval carries; b's record is moot")))))

(deftest reviews-without-the-per-node-map-bind-the-whole-document
  (let [dag {"nodes" []}
        digest (revisions/digest dag {})
        stale {"decision" "accept" "digest" "deadbeef"}
        expected-legacy (str "dag-review.json approval is stale: it approves digest deadbeef"
                             " but the current DAG/routing digest is " digest
                             "; obtain a fresh approval after model, backend, or routing changes")]
    (testing "the 2-arity call is unchanged"
      (is (nil? (rd/approval-problem {"decision" "accept" "digest" digest} digest)))
      (is (= expected-legacy (rd/approval-problem stale digest))))
    (testing "supplying documents does not change legacy documents"
      (is (= expected-legacy (rd/approval-problem stale digest dag {}))
          "a legacy review without the per-node map fails whole-document, byte-for-byte")
      (is (= (rd/approval-problem stale digest) (rd/approval-problem stale digest dag {}))))
    (testing "a review without a whole-document digest approves nothing (the Python oracle accepts it)"
      (doseq [problem [(rd/approval-problem {"decision" "accept"} digest)
                       (rd/approval-problem {"decision" "accept"} digest dag {})
                       (rd/approval-problem {"decision" "accept" "node_approvals" {"ghost" {"digest" "x"}}}
                                            digest dag {})]]
        (is (str/includes? (str problem) "does not name the digest it approves"))))))

;; ---------------------------------------------------------------------------
;; Revision bundles: the additive map rides the review document
;; ---------------------------------------------------------------------------

(deftest build-bundle-preserves-additive-node-approvals
  (let [dag (fx/dag-of (fx/node "a" []))
        routing (fx/routing-for "a")
        review (accepting-review dag routing)
        bundle (revisions/build-bundle dag routing review nil)]
    (is (= (revisions/digest dag routing) (get bundle "id"))
        "the whole-document bundle identity is unchanged")
    (is (= (get review "node_approvals") (get-in bundle ["review" "node_approvals"]))
        "the per-node map is stored in the review document alongside the digest binding")
    (is (= "accept" (get-in bundle ["review" "decision"])))
    (is (thrown-with-msg? clojure.lang.ExceptionInfo #"review digest does not match"
                          (revisions/build-bundle dag routing
                                                  (assoc review "digest" "deadbeef") nil))
        "a wrong whole-document digest still fails exactly as before")))

;; ---------------------------------------------------------------------------
;; The validate gate
;; ---------------------------------------------------------------------------

(defn- invoke-validate [system args]
  (try {:exit (validate/run system args)}
       (catch clojure.lang.ExceptionInfo e {:error (ex-message e)})))

(deftest validate-honors-per-node-approvals
  (fx/with-temp-dir
    (fn [dir]
      (let [dag-v1 (fx/dag-of (fx/node "a" []) (fx/node "b" ["a"]))
            dag-v2 (assoc-in dag-v1 ["nodes" 1 "brief"] "brief b, refined")
            routing (fx/routing-for "a" "b")
            sys (system/make-system {:env {} :fetch (fn [] ["exec-0" "exec-1" "verifier"])})
            write! (fn [dag review]
                     (spit (io/file dir "dag.json") (json/write-str dag))
                     (spit (io/file dir "routing.json") (json/write-str routing))
                     (spit (io/file dir "dag-review.json") (json/write-str review)))
            validate! #(invoke-validate sys ["--out-dir" dir "--routing" (str dir "/routing.json")])]
        (testing "a fully approved revision validates"
          (write! dag-v1 (accepting-review dag-v1 routing))
          (is (= 0 (:exit (validate!))) "v1 approved"))
        (testing "refining node b with only v1 approvals re-opens node b alone"
          (write! dag-v2 (accepting-review dag-v1 routing))
          (let [r (validate!)]
            (is (str/includes? (:error r) "node(s): b"))
            (is (not (str/includes? (:error r) "node(s): a, b")))))
        (testing "re-approving only node b validates again"
          (write! dag-v2 (accepting-review dag-v1 routing dag-v2))
          (is (= 0 (:exit (validate!)))))
        (testing "a whole-document accept approves every node"
          (write! dag-v2 (assoc (accepting-review dag-v1 routing) "node_approvals" {}
                                "digest" (revisions/digest dag-v2 routing)))
          (is (= 0 (:exit (validate!)))))
        (testing "legacy documents keep failing whole-document"
          (write! dag-v2 {"decision" "accept" "digest" (revisions/digest dag-v1 routing)})
          (let [r (validate!)]
            (is (str/includes? (:error r) "approval is stale"))
            (is (str/includes? (:error r) "fresh approval after model, backend, or routing changes"))))))))

;; ---------------------------------------------------------------------------
;; The run gate
;; ---------------------------------------------------------------------------

(defn- invoke-run [system argv]
  (let [out (java.io.StringWriter.) err (java.io.StringWriter.)]
    (binding [*out* out *err* err]
      (try {:exit (run/command (sa/in-worktree system argv) argv)}
           (catch clojure.lang.ExceptionInfo e {:error (ex-message e)})))))

(defn- run-system [agent env]
  (assoc (system/make-system {:env env :fetch (fn [] sa/default-models)}) :agent agent))

(defn- run-args [dir]
  ["--profile" "cost" "--out-dir" dir "--routing" "routing.json"])

(deftest run-honors-per-node-approvals
  (let [dir (sa/build-out-dir! (sa/temp-dir))
        read! #(json/read-str (slurp (io/file dir %)))
        dag-v1 (read! "dag.json")
        routing (read! "routing.json")
        dag-v2 (assoc-in dag-v1 ["nodes" 1 "brief"] "brief b, refined")
        approvals-for (fn [dag]
                        (into {}
                              (for [node (get dag "nodes")
                                    :let [id (get node "id")]]
                                [id {"digest" (revisions/node-content-digest
                                               node (get-in routing ["decisions" id]))
                                     "decision" "accept"}])))
        write-review! (fn [approvals]
                        (spit (io/file dir "dag-review.json")
                              (json/write-str {"decision" "accept"
                                               ;; whole-document binding from v1: stale under v2
                                               "digest" (revisions/digest dag-v1 routing)
                                               "node_approvals" approvals})))]
    (testing "a changed node re-opens only that node's approval at dispatch time"
      (spit (io/file dir "dag.json") (json/write-str dag-v2))
      (write-review! (approvals-for dag-v1))
      (let [r (invoke-run (run-system (:agent (sa/scripted-agent)) {}) (run-args dir))]
        (is (str/includes? (:error r) "node(s): b"))
        (is (not (str/includes? (:error r) "node(s): a, b")))))
    (testing "re-approving only node b lets the run proceed"
      (write-review! (approvals-for dag-v2))
      (let [r (invoke-run (run-system (:agent (sa/scripted-agent)) {}) (run-args dir))]
        (is (= 0 (:exit r)) (str r))))))

;; ---------------------------------------------------------------------------
;; Activation records per-node approvals at approval time
;; ---------------------------------------------------------------------------

(deftest activation-records-per-node-approvals-alongside-the-digest-binding
  (fx/with-temp-dir
    (fn [dir]
      (let [out-dir (str dir "/out")
            dag-v1 (fx/dag-of (fx/node "a" []) (fx/node "b" ["a"]))
            routing (fx/routing-for "a" "b")
            digest-v1 (revisions/digest dag-v1 routing)
            system (fx/make-system)
            store (store/run-store system out-dir)
            review-path (str out-dir "/dag-review.json")
            _ (spit (io/file review-path)
                    (json/write-str {"decision" "accept" "confidence" "high" "rationale" "looks good"
                                     "digest" digest-v1}))
            activated (@#'review/activate-draft! system {"--out-dir" out-dir} store
                                                 {:dag dag-v1 :routing routing :parent nil :pending nil})
            manifest (store/load-manifest system store)
            entry (first (get manifest "revisions"))
            recorded (get entry "review")
            on-disk (json/read-str (slurp (io/file review-path)))]
        (is (= digest-v1 activated))
        (testing "every existing review key is preserved"
          (is (= "accept" (get recorded "decision")))
          (is (= digest-v1 (get recorded "digest")) "the whole-document binding is untouched")
          (is (= "high" (get recorded "confidence")))
          (is (= "looks good" (get recorded "rationale"))))
        (testing "per-node approvals are recorded at approval time"
          (is (= #{"a" "b"} (set (keys (get recorded "node_approvals")))))
          (is (= (revisions/node-content-digest (first (get dag-v1 "nodes"))
                                                (get-in routing ["decisions" "a"]))
                 (get-in recorded ["node_approvals" "a" "digest"])))
          (is (= "accept" (get-in recorded ["node_approvals" "a" "decision"])))
          (is (= "high" (get-in recorded ["node_approvals" "a" "confidence"])))
          (is (= "looks good" (get-in recorded ["node_approvals" "a" "rationale"]))))
        (testing "the on-disk approval document carries the same additive map"
          (is (= (get recorded "node_approvals") (get on-disk "node_approvals")))
          (is (= digest-v1 (get on-disk "digest"))))
        (testing "the recorded approvals carry across a revision touching only node b"
          (let [dag-v2 (assoc-in dag-v1 ["nodes" 1 "brief"] "brief b, refined")
                problem (rd/approval-problem on-disk (revisions/digest dag-v2 routing) dag-v2 routing)]
            (is (some? problem))
            (is (str/includes? problem "node(s): b"))
            (is (not (str/includes? problem "node(s): a, b")))))))))

(deftest activation-without-review-still-fails
  (fx/with-temp-dir
    (fn [dir]
      (let [out-dir (str dir "/out")
            dag (fx/dag-of (fx/node "a" []))
            routing (fx/routing-for "a")
            system (fx/make-system)
            store (store/run-store system out-dir)]
        (is (thrown-with-msg? clojure.lang.ExceptionInfo
                              #"approval requires a matching accepted review"
                              (@#'review/activate-draft! system {"--out-dir" out-dir} store
                                                         {:dag dag :routing routing :parent nil :pending nil})))))))
