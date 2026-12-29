(ns impl-dag.brief-versions-test
  "Candidate 1: the brief is a versioned document.

  The append-only Brief version chain per Feature run: version list plus
  current pointer, durable as the additive \"brief_versions\" manifest key,
  and budgets bound to the versioned brief identity."
  (:require [clojure.test :refer [deftest is testing]]
            [impl-dag.brief-versions :as brief-versions]
            [impl-dag.budget-sizing :as budget-sizing]))

(def ^:private ceilings {:forward-rounds 8 :backward-rounds 8 :forward-nodes 64})

(deftest new-chain-freezes-v1
  (let [chain (brief-versions/new-chain "feat-1" "build the thing")]
    (is (= 1 (brief-versions/current-version chain)))
    (is (= "build the thing" (brief-versions/current-text chain)))
    (is (= {"version" 1 "text" "build the thing" "rationale" nil}
           (brief-versions/current-entry chain)))
    (is (= "feat-1" (brief-versions/chain-feature-id chain))))

  (testing "v1 text must be non-blank"
    (is (thrown? clojure.lang.ExceptionInfo (brief-versions/new-chain "feat-1" "   ")))))

(deftest append-version-is-append-only-and-bumps-the-pointer
  (let [v1 (brief-versions/new-chain "feat-1" "build it")
        v2 (brief-versions/append-version v1 "build it well" "Judgment: sharpen the scope")
        v3 (brief-versions/append-version v2 "build it well, with tests")]
    (is (= 3 (brief-versions/current-version v3)))
    (is (= "build it well, with tests" (brief-versions/current-text v3)))
    (is (= [{"version" 1 "text" "build it" "rationale" nil}
            {"version" 2 "text" "build it well" "rationale" "Judgment: sharpen the scope"}
            {"version" 3 "text" "build it well, with tests" "rationale" nil}]
           (brief-versions/versions v3))
        "earlier versions are never rewritten (append-only)")
    (is (= 1 (brief-versions/current-version v1)) "the prior chain value is untouched")
    (is (= 2 (brief-versions/current-version v2)))))

(deftest append-version-rejects-blank-duplicate-and-non-string-rationale
  (let [chain (brief-versions/new-chain "feat-1" "build it")]
    (is (thrown? clojure.lang.ExceptionInfo (brief-versions/append-version chain ""))
        "blank text is not a version")
    (is (thrown? clojure.lang.ExceptionInfo (brief-versions/append-version chain "build it"))
        "the current text is not a rephrase")
    (is (thrown? clojure.lang.ExceptionInfo (brief-versions/append-version chain "new" 42))
        "a Judgment rationale must be a string")))

(deftest chain-round-trips-as-an-additive-manifest-key
  (let [chain (-> (brief-versions/new-chain "feat-1" "v1 text")
                  (brief-versions/append-version "v2 text" "why"))
        manifest (brief-versions/to-manifest {"schema_version" 1 "feature_id" "feat-1"} chain)]
    (is (= chain (brief-versions/from-manifest manifest))
        "the chain survives manifest persistence")
    (is (= {"schema_version" 1 "feature_id" "feat-1" "brief_versions" chain} manifest)
        "to-manifest only adds the one additive key")
    (is (nil? (brief-versions/from-manifest {"schema_version" 1}))
        "a run without the key predates versioning"))

  (testing "a malformed chain is a hard error, never planned against"
    (is (thrown? clojure.lang.ExceptionInfo
                 (brief-versions/from-manifest {"brief_versions" {"current" 9 "versions" []}})))
    (is (thrown? clojure.lang.ExceptionInfo
                 (brief-versions/from-manifest {"brief_versions" "nope"})))))

(deftest budgets-bind-to-the-versioned-brief-identity
  (let [seen (atom nil)
        sized (budget-sizing/size-budgets
               {:brief "v2 text" :ceilings ceilings :brief-version 2
                :recommend (fn [request] (reset! seen request) nil)})]
    (is (= 2 (:brief-version sized))
        "the sized budgets carry the brief version they were derived for")
    (is (= 2 (:brief-version @seen))
        "the recommender sees the brief version alongside the brief-id")
    (is (= (budget-sizing/brief-id "v2 text") (:brief-id sized))
        "brief-id remains the exact-brief digest (A3: digest unchanged)")
    (is (= {:brief "v2 text"
            :brief-id (budget-sizing/brief-id "v2 text")
            :ceilings {"forward_rounds" 8 "backward_rounds" 8 "forward_nodes" 64}
            :prompt (budget-sizing/recommendation-prompt "v2 text" ceilings)
            :brief-version 2}
           @seen)
        "the recommender request carries brief, brief-id, ceilings, prompt and version")))

(deftest budgets-stay-byte-compatible-without-a-version
  (let [sized (budget-sizing/size-budgets {:brief "text" :ceilings ceilings})]
    (is (= {:forward-rounds 2 :backward-rounds 2 :forward-node-cap 64
            :brief-id (budget-sizing/brief-id "text") :source "default"}
           sized)
        "no :brief-version key appears on the pre-versioning path")
    (is (= #{:forward-rounds :backward-rounds :forward-node-cap :brief-id :source}
           (set (keys sized)))
        "the sized budget key set is unchanged"))
  (is (thrown? clojure.lang.ExceptionInfo
               (budget-sizing/size-budgets {:brief "text" :ceilings ceilings :brief-version 0}))
      "a brief version is a positive integer"))

;; ---------------------------------------------------------------------------
;; Node history — per-node refinement records, independent of the Feature
;; brief_versions chain.
;; ---------------------------------------------------------------------------

(deftest new-node-history-creates-a-first-record
  (let [hist (brief-versions/new-node-history "node-1" "do the thing")]
    (is (= "node-1" (get hist "node_id")))
    (is (= [{"version" 1 "text" "do the thing" "rationale" nil}]
           (get hist "records"))))
  (is (thrown? clojure.lang.ExceptionInfo
               (brief-versions/new-node-history "node-1" "   "))
      "blank text is rejected"))

(deftest append-node-refinement-adds-to-existing-history
  (let [m1 (brief-versions/append-node-refinement {} "node-1" "v1 text")
        m2 (brief-versions/append-node-refinement m1 "node-1" "v2 text" "clearer scope")]
    (is (= [{"version" 1 "text" "v1 text" "rationale" nil}
            {"version" 2 "text" "v2 text" "rationale" "clearer scope"}]
           (brief-versions/node-history-records m2 "node-1"))
        "records are appended in order")
    (is (nil? (brief-versions/node-history-records m2 "node-2"))
        "absent node has no history")))

(deftest append-node-refinement-creates-entry-on-first-call
  (let [m (brief-versions/append-node-refinement {} "node-1" "first text" "initial")]
    (is (= [{"version" 1 "text" "first text" "rationale" "initial"}]
           (brief-versions/node-history-records m "node-1")))))

(deftest append-node-refinement-rejects-blank-text
  (is (thrown? clojure.lang.ExceptionInfo
               (brief-versions/append-node-refinement {} "node-1" ""))
      "blank text is rejected")
  (is (thrown? clojure.lang.ExceptionInfo
               (brief-versions/append-node-refinement {} "node-1" "   "))
      "whitespace-only text is rejected"))

(deftest append-node-refinement-rejects-non-string-rationale
  (is (thrown? clojure.lang.ExceptionInfo
               (brief-versions/append-node-refinement {} "node-1" "text" 42))
      "non-string rationale is rejected"))

(deftest node-history-is-distinct-per-node
  (let [m (-> {}
             (brief-versions/append-node-refinement "node-1" "n1 v1")
             (brief-versions/append-node-refinement "node-2" "n2 v1" "n2 rationale")
             (brief-versions/append-node-refinement "node-1" "n1 v2"))]
    (is (= [{"version" 1 "text" "n1 v1" "rationale" nil}
            {"version" 2 "text" "n1 v2" "rationale" nil}]
           (brief-versions/node-history-records m "node-1")))
    (is (= [{"version" 1 "text" "n2 v1" "rationale" "n2 rationale"}]
           (brief-versions/node-history-records m "node-2")))))

(deftest current-node-text-returns-latest-text
  (let [m (-> {}
             (brief-versions/append-node-refinement "node-1" "v1")
             (brief-versions/append-node-refinement "node-1" "v2" "refined"))]
    (is (= "v2" (brief-versions/current-node-text m "node-1")))
    (is (nil? (brief-versions/current-node-text m "node-2")))))

(deftest node-history-does-not-affect-feature-chain
  (let [m (brief-versions/append-node-refinement {} "node-1" "refined text")]
    (is (nil? (get m "brief_versions"))
        "node_history does not create a brief_versions key")
    (is (some? (get m "node_history"))
        "node_history key is present")))

(deftest absent-node-history-is-valid
  (is (nil? (brief-versions/node-history-records {} "node-1"))
      "absent history returns nil")
  (is (nil? (brief-versions/current-node-text {} "node-1"))
      "absent history returns nil for current text"))
