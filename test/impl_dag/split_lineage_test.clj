(ns impl-dag.split-lineage-test
  "Unit tests for the split-lineage ledger: recording, activation checks,
  live-entry filtering, lineage depth, inherited root, and completion entry."
  (:require [clojure.test :refer [deftest is]]
            [impl-dag.adaptive-fixtures :as fx]
            [impl-dag.auto-split :as auto]
            [impl-dag.questions :as questions]
            [impl-dag.revisions :as revisions]
            [impl-dag.run-store :as store]
            [impl-dag.split-lineage :as sl]))

;; ---------------------------------------------------------------------------
;; Helpers

(defn- base-manifest
  "A minimal manifest with one active revision whose DAG contains parent + child."
  ([dag]
   (base-manifest dag "parent" "child"))
  ([dag parent-id child-id]
   (let [routing (fx/routing-for parent-id child-id)
         bundle (fx/reviewed dag routing)]
     {"schema_version" 1
      "active_revision" (get bundle "id")
      "revisions" [(assoc (get bundle "verified") "activated_parent" nil
                          "carried" {})]
      "splits" []})))

(defn- manifest-with-revision
  "Manifest whose active revision DAG contains `node-ids`."
  [& node-ids]
  (let [nodes (mapv (fn [id] {"id" id "deps" (if (= id (first node-ids)) [] [(first node-ids)])
                               "writes" [] "brief" (str "brief " id)})
                    node-ids)
        dag {"nodes" nodes}]
    (base-manifest dag (first node-ids) (second node-ids))))

(defn- store-with-manifest
  "Create a temp store and write a manifest into it. Returns [system store]."
  [manifest]
  (let [system (fx/make-system)
        dir (fx/temp-dir)
        s (store/run-store system dir)]
    (store/update! system s (fn [_] manifest))
    [system s]))

(defn- entry
  "Build a split-lineage entry with defaults."
  [& {:keys [id source parent children final root revision-parent status]
      :or {id "e1" source "breaking-gate" parent "parent" children ["child-a" "child-b"]
           final "child-b" root {"id" "parent" "brief" "root brief" "writes" ["src"]
                                  "test_command" "t-parent" "obligations" ["do X" "do Y"]}
           revision-parent "rev-1" status "proposed"}}]
  (cond-> {"id" id "source" source "parent" parent "children" children
           "final" final "root" root "revision_parent" revision-parent}
    status (assoc "status" status)))

(defn- activated-revision
  "A revision whose DAG's nodes contain `child-ids` and NOT `parent-id`."
  [rev-id _parent-id child-ids & [activated-parent]]
  {"id" rev-id "activated_parent" (or activated-parent "rev-0")
   "dag" {"nodes" (concat
                   (mapv (fn [cid] {"id" cid "deps" [] "writes" [] "brief" (str "brief " cid)})
                         child-ids))}
   "routing" {} "review" {} "parent" (or activated-parent "rev-0") "carried" {}})

;; ---------------------------------------------------------------------------
;; Tests

(deftest record!-appends-entry
  (let [m (manifest-with-revision "parent" "child")
        [system s] (store-with-manifest m)
        e (entry)
        returned (sl/record! system s e)
        manifest (store/load-manifest system s)]
    (is (= e returned) "returns the entry")
    (is (= [e] (get manifest "splits")) "entry is in splits")))

(deftest record!-idempotent-identical-key
  (let [m (manifest-with-revision "parent" "child")
        [system s] (store-with-manifest m)
        e (entry)
        _ (sl/record! system s e)
        returned (sl/record! system s e)
        manifest (store/load-manifest system s)]
    (is (= e returned) "returns the existing entry")
    (is (= 1 (count (get manifest "splits"))) "only one entry after duplicate")))

(deftest record!-different-source-adds-separate-entry
  (let [m (manifest-with-revision "parent" "child")
        [system s] (store-with-manifest m)
        e1 (entry :id "e1" :source "breaking-gate")
        e2 (entry :id "e2" :source "recovery")
        _ (sl/record! system s e1)
        _ (sl/record! system s e2)
        manifest (store/load-manifest system s)]
    (is (= 2 (count (get manifest "splits")))
        "different source yields separate entry")))

(deftest record-outcome!-appends-refused-entry
  (let [m (manifest-with-revision "parent" "child")
        [system s] (store-with-manifest m)
        e (entry :status "refused")
        returned (sl/record-outcome! system s e)
        manifest (store/load-manifest system s)]
    (is (= e returned))
    (is (= "refused" (get (first (get manifest "splits")) "status")))))

(deftest record-outcome!-appends-rejected-entry
  (let [m (manifest-with-revision "parent" "child")
        [system s] (store-with-manifest m)
        e (entry :status "rejected")
        returned (sl/record-outcome! system s e)
        manifest (store/load-manifest system s)]
    (is (= e returned))
    (is (= "rejected" (get (first (get manifest "splits")) "status")))))

(deftest activated?-true-when-revision-matches
  (let [m (assoc (manifest-with-revision "parent" "child")
                 "revisions" [(activated-revision "rev-1" "parent" ["child-a" "child-b"])])
        e (entry :revision-parent "rev-0")]
    (is (true? (sl/activated? m e))
        "entry is activated when a revision has activated_parent = rev-0 and DAG contains children")))

(deftest activated?-false-when-no-matching-revision
  (let [m (manifest-with-revision "parent" "child")
        e (entry :revision-parent "rev-0")]
    ;; manifest has rev-0 (from manifest-with-revision) but its activated_parent is nil
    (is (false? (sl/activated? m e))
        "not activated when no revision has activated_parent = rev-0")))

(deftest activated?-false-when-revision-dag-still-contains-parent
  (let [m (assoc (manifest-with-revision "parent" "child")
                 "revisions" [{"id" "rev-1" "activated_parent" "rev-0"
                               "dag" {"nodes" [{"id" "parent" "deps" [] "writes" [] "brief" "p"}
                                               {"id" "child-a" "deps" [] "writes" [] "brief" "a"}
                                               {"id" "child-b" "deps" [] "writes" [] "brief" "b"}]}
                               "routing" {} "review" {} "parent" "rev-0" "carried" {}}])
        e (entry :revision-parent "rev-0")]
    (is (false? (sl/activated? m e))
        "not activated when the revision DAG still contains the parent")))

(deftest live-entries-excludes-non-activated
  (let [m (assoc (manifest-with-revision "parent" "child")
                 "revisions" [(activated-revision "rev-1" "parent" ["child-a" "child-b"])])
        live (entry :id "e1" :revision-parent "rev-0" :status "proposed")
        dead (entry :id "e2" :revision-parent "other" :status "proposed")
        [system s] (store-with-manifest m)]
    (sl/record! system s live)
    (sl/record! system s dead)
    (let [result (sl/live-entries (store/load-manifest system s))]
      (is (= 1 (count result)))
      (is (= "e1" (get (first result) "id"))))))

(deftest live-entries-excludes-refused-and-rejected
  (let [m (assoc (manifest-with-revision "parent" "child")
                 "revisions" [(activated-revision "rev-1" "parent" ["child-a" "child-b"])])
        [system s] (store-with-manifest m)]
    (sl/record! system s (entry :id "e1" :revision-parent "rev-0" :status "proposed"))
    (sl/record-outcome! system s (entry :id "e2" :revision-parent "rev-0" :status "refused"))
    (sl/record-outcome! system s (entry :id "e3" :revision-parent "rev-0" :status "rejected"))
    (let [result (sl/live-entries (store/load-manifest system s))]
      (is (= 1 (count result)))
      (is (= "e1" (get (first result) "id"))))))

(deftest lineage-depth-counts-live-entries-only
  (let [m (assoc (manifest-with-revision "parent" "child")
                 "revisions" [(activated-revision "rev-1" "parent" ["child-a" "child-b"])
                              (activated-revision "rev-2" "child-a" ["grand-a" "grand-b"] "rev-1")])
        [system s] (store-with-manifest m)]
    ;; e1: parent -> child-a,child-b  (depth 1 for child-a)
    ;; e2: child-a -> grand-a,grand-b (depth 2 for grand-a)
    (sl/record! system s (entry :id "e1" :revision-parent "rev-0" :parent "parent"
                          :children ["child-a" "child-b"] :final "child-b"))
    (sl/record! system s (entry :id "e2" :revision-parent "rev-1" :parent "child-a"
                          :children ["grand-a" "grand-b"] :final "grand-b"))
    (let [manifest (store/load-manifest system s)]
      (is (= 1 (sl/lineage-depth manifest "child-a")))
      (is (= 2 (sl/lineage-depth manifest "grand-a")))
      (is (= 0 (sl/lineage-depth manifest "parent")) "parent has no split ancestor"))))

(deftest lineage-depth-ignores-non-activated-entry
  (let [m (manifest-with-revision "parent" "child")
        [system s] (store-with-manifest m)]
    (sl/record-outcome! system s (entry :id "e1" :revision-parent "rev-0" :parent "parent"
                                  :children ["child-a" "child-b"] :final "child-b"
                                  :status "refused"))
    (let [manifest (store/load-manifest system s)]
      (is (= 0 (sl/lineage-depth manifest "child-a"))
          "refused entry does not contribute to depth"))))

(deftest inherited-root-returns-original-root
  (let [m (assoc (manifest-with-revision "parent" "child")
                 "revisions" [(activated-revision "rev-1" "parent" ["child-a" "child-b"])
                              (activated-revision "rev-2" "child-a" ["grand-a" "grand-b"] "rev-1")])
        root-obligations {"id" "parent" "brief" "root brief" "writes" ["src"]
                           "test_command" "t-parent" "obligations" ["do X"]}
        [system s] (store-with-manifest m)]
    (sl/record! system s (entry :id "e1" :revision-parent "rev-0" :parent "parent"
                          :children ["child-a" "child-b"] :final "child-b"
                          :root root-obligations))
    (sl/record! system s (entry :id "e2" :revision-parent "rev-1" :parent "child-a"
                          :children ["grand-a" "grand-b"] :final "grand-b"
                          :root root-obligations))
    (let [manifest (store/load-manifest system s)
          node {"id" "grand-b" "brief" "grand b" "writes" ["src"] "test_command" "t-grand"}]
      (is (= root-obligations (sl/inherited-root manifest node))
          "inherited root is the original root, not re-derived from grand-b"))))

(deftest inherited-root-returns-node-when-no-split
  (let [m (manifest-with-revision "parent" "child")
        node {"id" "parent" "brief" "parent brief" "writes" ["src"]
              "test_command" "t-parent" "obligations" ["do X"]}]
    (is (= node (sl/inherited-root m node))
        "no split → returns the node itself")))

(deftest completion-entry-returns-latest-live-entry-matching-final
  (let [m (assoc (manifest-with-revision "parent" "child")
                 "revisions" [(activated-revision "rev-1" "parent" ["child-a" "child-b"])]
                 "active_revision" "rev-1")
        [system s] (store-with-manifest m)]
    (sl/record! system s (entry :id "e1" :revision-parent "rev-0" :parent "parent"
                          :children ["child-a" "child-b"] :final "child-b"))
    (let [manifest (store/load-manifest system s)]
      (is (= "e1" (get (sl/completion-entry manifest "child-b") "id"))
          "finds the entry whose final = child-b"))))

(deftest completion-entry-nil-when-active-dag-lacks-node
  (let [m (manifest-with-revision "parent" "child")  ;; DAG has parent, child
        [system s] (store-with-manifest m)]
    (sl/record! system s (entry :id "e1" :revision-parent "rev-0" :parent "parent"
                          :children ["child-a" "child-b"] :final "child-b"))
    (let [manifest (store/load-manifest system s)]
      (is (nil? (sl/completion-entry manifest "nonexistent"))
          "nil when node not in active DAG"))))

(deftest completion-entry-nil-when-entry-is-not-live
  (let [m (assoc (manifest-with-revision "parent" "child")
                 "revisions" [(activated-revision "rev-1" "parent" ["child-a" "child-b"])]
                 "active_revision" "rev-1")
        [system s] (store-with-manifest m)]
    (sl/record-outcome! system s (entry :id "e1" :revision-parent "rev-0" :parent "parent"
                                  :children ["child-a" "child-b"] :final "child-b"
                                  :status "refused"))
    (let [manifest (store/load-manifest system s)]
      (is (nil? (sl/completion-entry manifest "child-b"))
          "refused entry is not a completion entry"))))

(deftest ledger-update!-mutates-entry
  (let [m (manifest-with-revision "parent" "child")
        [system s] (store-with-manifest m)
        e (entry :id "e1")
        _ (sl/record! system s e)]
    (sl/ledger-update! system s "e1" #(assoc % "status" "activated"))
    (let [manifest (store/load-manifest system s)]
      (is (= "activated" (get (first (get manifest "splits")) "status"))))))

(deftest splits-returns-vector
  (let [m (manifest-with-revision "parent" "child")
        [system s] (store-with-manifest m)
        e (entry)
        _ (sl/record! system s e)]
    (is (= [e] (sl/splits (store/load-manifest system s))))))

(deftest summary-includes-source-and-activated
  (let [m (assoc (manifest-with-revision "parent" "child")
                 "revisions" [(activated-revision "rev-1" "parent" ["child-a" "child-b"])])
        [system s] (store-with-manifest m)
        e (entry :id "e1" :revision-parent "rev-0" :source "breaking-gate"
                  :parent "parent" :children ["child-a" "child-b"] :final "child-b"
                  :root {"id" "parent"} :revision-parent "rev-0"
                  :status "proposed" :model "m" :review {"decision" "accept"}
                  :routing_source "parent" :usage {"tokens" 100}
                  :reason nil :completion_checks nil :completed nil)
        _ (sl/record! system s e)
        summary (sl/summary (store/load-manifest system s))]
    (is (= 1 (count summary)))
    (let [s (first summary)]
      (is (= "e1" (get s "id")))
      (is (= "breaking-gate" (get s "source")))
      (is (contains? s "activated"))
      (is (true? (get s "activated"))))))

(deftest resume-reloads-manifest-and-entry-is-still-live
  (let [m (assoc (manifest-with-revision "parent" "child")
                 "revisions" [(activated-revision "rev-1" "parent" ["child-a" "child-b"])]
                 "active_revision" "rev-1")
        system (fx/make-system)
        dir (fx/temp-dir)
        s1 (store/run-store system dir)]
    ;; Write the custom manifest before recording
    (store/update! system s1 (fn [_] m))
    (sl/record! system s1 (entry :id "e1" :revision-parent "rev-0"))
    ;; Simulate resume: close and reopen the store
    (let [s2 (store/run-store system dir)
          manifest (store/load-manifest system s2)]
      (is (= 1 (count (sl/live-entries manifest)))
          "entry is still live on resume")
      (is (= "e1" (get (first (sl/live-entries manifest)) "id"))))))
;; ---------------------------------------------------------------------------
;; Acceptance: real activation through impl-dag.revisions

(def ^:private root-brief "Build it.\n- renders the widget\n- persists the widget")

(defn- parent-dag []
  {"nodes" [{"id" "parent" "deps" [] "writes" ["src"] "brief" root-brief "test_command" "t"}]})

(defn- split-dag []
  {"nodes" [{"id" "parent-a" "deps" [] "writes" ["src"] "brief" "a" "test_command" "t-a"}
            {"id" "parent-b" "deps" ["parent-a"] "writes" ["src"] "brief" "b" "test_command" "t"}
            {"id" "parent-c" "deps" ["parent-b"] "writes" ["src"] "brief" "c" "test_command" "t"}]})

(defn- gate-entry [head]
  {"source" "breaking-gate" "parent" "parent"
   "children" ["parent-a" "parent-b" "parent-c"] "final" "parent-c"
   "root" (sl/inherited-root {} (first (get (parent-dag) "nodes")))
   "revision_parent" head})

(defn- started-store [dir]
  (let [system (fx/make-system)
        s (store/run-store system dir)]
    (revisions/activate! system s (fx/reviewed (parent-dag) (fx/routing-for "parent")) nil)
    [system s]))

(defn- judgment-cfg [requests answer]
  {:system {:decision-backends
            {"judgment" (fn [request] (swap! requests conj request) answer)}}})

(defn- answers [implemented missing]
  {"answers" {"implemented" {"choice" implemented "probability" 0.9}
              "bdd_tests" {"choice" "yes" "probability" 0.9}
              "missing_obligation" {"choice" missing "probability" 0.9}}})

(defn- exec-ok [_ _ _] {"artifacts" {} "metrics" {}})

(deftest gate-split-final-child-gets-exactly-one-completion-check-against-root
  (fx/with-temp-dir
   (fn [dir]
     (let [[system s] (started-store dir)
           head (get (store/load-manifest system s) "active_revision")
           recorded (sl/record! system s (gate-entry head))
           _ (revisions/activate! system s (fx/reviewed (split-dag)
                                                 (fx/routing-for "parent-a" "parent-b" "parent-c")
                                                 head)
                                  head)
           requests (atom [])
           exec (auto/wrap-executor exec-ok system s (judgment-cfg requests (answers "yes" "none")))
           manifest (store/load-manifest system s)]
       (is (sl/activated? manifest recorded))
       (is (= 1 (sl/lineage-depth manifest "parent-b")))
       (exec {"id" "parent-a"} {} dir)
       (exec {"id" "parent-b"} {} dir)
       (is (empty? @requests) "non-final children are not completion-checked")
       (exec {"id" "parent-c"} {} dir)
       (is (= 1 (count @requests)) "the final child is checked once")
       (is (= (questions/parent-completion-wire ["renders the widget" "persists the widget"])
              (get-in (first @requests) ["questions"]))
           "checked against the original root obligations")
       (let [entry (first (sl/live-entries (store/load-manifest system s)))]
         (is (= "breaking-gate" (get entry "source")))
         (is (= "passed" (get-in entry ["completion_checks" 0 "status"]))))))))

(deftest gate-split-failed-completion-fails-the-final-child-with-missing-obligation
  (fx/with-temp-dir
   (fn [dir]
     (let [[system s] (started-store dir)
           head (get (store/load-manifest system s) "active_revision")
           _ (sl/record! system s (gate-entry head))
           _ (revisions/activate! system s (fx/reviewed (split-dag)
                                                 (fx/routing-for "parent-a" "parent-b" "parent-c")
                                                 head)
                                  head)
           exec (auto/wrap-executor exec-ok system s (judgment-cfg (atom []) (answers "no" "persists the widget")))
           thrown (try (exec {"id" "parent-c"} {} dir) nil
                       (catch clojure.lang.ExceptionInfo e e))]
       (is (some? thrown))
       (is (= "persists the widget" (:missing-obligation (ex-data thrown))))))))

(deftest failed-activation-leaves-no-live-entry-no-check-and-no-depth
  (fx/with-temp-dir
   (fn [dir]
     (let [[system s] (started-store dir)
           head (get (store/load-manifest system s) "active_revision")
           recorded (sl/record! system s (gate-entry head))
           _ (try (revisions/activate! system s (fx/reviewed (split-dag)
                                                      (fx/routing-for "parent-a" "parent-b" "parent-c")
                                                      "stale-parent")
                                       "stale-parent")
                  (catch Exception _ nil))
           requests (atom [])
           exec (auto/wrap-executor exec-ok system s (judgment-cfg requests (answers "yes" "none")))
           manifest (store/load-manifest system s)]
       (is (= 1 (count (sl/splits manifest))) "the proposal is still recorded")
       (is (false? (sl/activated? manifest recorded)))
       (is (empty? (sl/live-entries manifest)))
       (is (zero? (sl/lineage-depth manifest "parent-c")))
       (is (nil? (sl/completion-entry manifest "parent-c")))
       (exec {"id" "parent-c"} {} dir)
       (is (empty? @requests) "no completion check for an unactivated split")))))

(deftest gate-reruns-on-the-same-failure-record-one-entry
  (fx/with-temp-dir
   (fn [dir]
     (let [[system s] (started-store dir)
           head (get (store/load-manifest system s) "active_revision")
           a (sl/record! system s (gate-entry head))
           b (sl/record! system s (gate-entry head))]
       (is (= (get a "id") (get b "id")))
       (is (= "proposed" (get a "status")))
       (is (= 1 (count (sl/splits (store/load-manifest system s)))))))))

(deftest nested-split-of-final-child-keeps-original-root-obligations
  (let [m {"revisions" [{"id" "r1" "activated_parent" "r0"
                         "dag" {"nodes" [{"id" "p-a"} {"id" "p-b"}]}}]
           "splits" [{"id" "s0" "source" "recovery" "parent" "p" "children" ["p-a" "p-b"]
                      "final" "p-b" "revision_parent" "r0" "status" "proposed"
                      "root" {"id" "p" "obligations" ["one" "two"]}}]}]
    (is (= ["one" "two"] (get (sl/inherited-root m {"id" "p-b" "brief" "- other"}) "obligations")))
    (is (= ["other"] (get (sl/inherited-root m {"id" "p-a" "brief" "- other"}) "obligations"))
        "a non-final child is its own root")))
