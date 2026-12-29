(ns impl-dag.watch-test
  "Read-only live watch of a run owned by another process (pure charm
  update/render functions plus a real, untouched out dir)."
  (:require [charm.ansi.width :as w]
            [charm.message :as msg]
            [clojure.java.io :as jio]
            [clojure.string :as str]
            [clojure.test :refer [deftest is]]
            [impl-dag.graph :as graph]
            [impl-dag.review :as review]
            [impl-dag.revisions :as revisions]
            [impl-dag.multiverse-ui :as ui]
            [impl-dag.run-store :as store]
            [impl-dag.scripted-agent :as fixtures]
            [impl-dag.system :as system]))

(defn- routing [& ids]
  {"dispatch_mode" "serial" "verification_model" "audit"
   "decisions" (into {} (for [id ids]
                          [id {"needs_plan" false "exec_model" "worker"
                               "time_estimates" {"cost" 5 "fast" 5}
                               "cost_estimate" {"status" "estimated" "usd" 0.1 "basis" "t"}}]))})

(def dag1 {"task" "watch" "nodes" [{"id" "parent" "brief" "p" "deps" [] "writes" ["src"]}
                                    {"id" "after" "brief" "a" "deps" ["parent"] "writes" []}]})
(def dag2 {"task" "watch" "nodes" [{"id" "parent-a" "brief" "a" "deps" [] "writes" ["src"]}
                                    {"id" "parent-b" "brief" "b" "deps" ["parent-a"] "writes" ["src"]}
                                    {"id" "after" "brief" "a" "deps" ["parent-b"] "writes" []}]})

(defn- bundle [dag r parent]
  (let [id (revisions/digest dag r)]
    {"id" id "digest" id "parent" parent "dag" dag "routing" r
     "authorization" {"kind" "yolo" "digest" id}}))

(def rev1 (bundle dag1 (routing "parent" "after") nil))
(def rev2 (bundle dag2 (routing "parent-a" "parent-b" "after") (get rev1 "id")))

(def split-entry
  {"id" "s1" "parent" "parent" "status" "proposed" "children" ["parent-a" "parent-b"]
   "model" "cheap" "routing_source" "parent" "revision_parent" (get rev1 "id")
   "max_splits" 3 "max_depth" 2
   "review" {"decision" "accept" "reasons" ["scopes ok"]}
   "completion_checks" [{"status" "passed"
                         "questions" [{"id" "implemented" "question" "Is the widget implemented?"}]
                         "answers" {"implemented" {"choice" "yes" "probability" 0.9}}}]})

(def manifest1
  {"active_revision" (get rev1 "id") "revisions" [rev1] "accepted" {}
   "attempts" {"00000000-0000-4000-8000-000000000001" {"id" "00000000-0000-4000-8000-000000000001" "node_id" "parent" "state" "failed" "started_at" "1"}}})

(def manifest2
  (assoc manifest1 "active_revision" (get rev2 "id") "revisions" [rev1 rev2]
         "splits" [split-entry]
         "attempts" {"00000000-0000-4000-8000-000000000001" {"id" "00000000-0000-4000-8000-000000000001" "node_id" "parent" "state" "failed" "started_at" "1"}
                     "00000000-0000-4000-8000-000000000002" {"id" "00000000-0000-4000-8000-000000000002" "node_id" "parent-a" "state" "done" "started_at" "2"}
                     "00000000-0000-4000-8000-000000000003" {"id" "00000000-0000-4000-8000-000000000003" "node_id" "parent-b" "state" "running" "started_at" "3"}}
         "accepted" {"parent-a" "00000000-0000-4000-8000-000000000002"}))

(defn- state-for [manifest-atom]
  (let [read #(deref manifest-atom)]
    {:model (review/watch-model (read) "parent") :status :review :watch-read read}))

(deftest refresh-picks-up-revision-where-children-replace-failed-parent
  (let [m (atom manifest1)
        state (state-for m)
        before (ui/render (:model state))]
    (is (str/includes? before "WATCH (READ-ONLY)"))
    (is (str/includes? before "{failed}"))
    (is (str/includes? before "{blocked}"))
    (reset! m manifest2)
    (let [[next _] (review/update-review state {:type :watch-tick})
          model (:model next)
          out (ui/render (ui/update-ui model (msg/key-press "9")))]
      (is (= (get rev2 "id") (:revision-id model)))
      (is (= ["parent-a" "parent-b" "after"] (vec (sort-by {"parent-a" 0 "parent-b" 1 "after" 2} (:ids model)))))
      (is (= "done" (ui/watch-status model "parent-a")))
      (is (= "running" (ui/watch-status model "parent-b")))
      (is (= "pending" (ui/watch-status model "after")))
      (is (str/includes? (ui/render model) "split of parent"))
      (is (str/includes? (ui/render model) "d1/2 splits 1/3"))
      (is (str/includes? out "split | parent → parent-a,parent-b | proposed")))))

(deftest external-control-refresh-preserves-view
  (let [manifest (atom manifest2)
        state (state-for manifest)
        view (assoc (:model state) :selected "parent-b" :collapsed #{"parent-a"}
                    :view-tab :cost :zoom 1.5 :node-offset 2 :detail-offset 3)
        state (assoc state :model view)
        states [{"requested_state" "paused" "observed_state" "running"
                 "control_version" 1 "acknowledged_version" 0}
                {"requested_state" "paused" "observed_state" "draining"
                 "control_version" 1 "acknowledged_version" 0}
                {"requested_state" "paused" "observed_state" "paused"
                 "control_version" 1 "acknowledged_version" 1}
                {"requested_state" "running" "observed_state" "paused"
                 "control_version" 2 "acknowledged_version" 1}
                {"requested_state" "running" "observed_state" "running"
                 "control_version" 2 "acknowledged_version" 2}]
        labels ["pause requested" "draining" "paused" "resume requested" "running"]]
    (loop [state state, pairs (seq (map vector states labels))]
      (when-let [[control label] (first pairs)]
        (swap! manifest assoc "runtime_control" control)
        (let [[updated _] (review/update-review state {:type :watch-tick})
              model (:model updated)
              rendered (ui/render model)]
          (is (= "parent-b" (:selected model)))
          (is (= #{"parent-a"} (:collapsed model)))
          (is (= :cost (:view-tab model)))
          (is (= 1.5 (:zoom model)))
          (is (= 2 (:node-offset model)))
          (is (= 3 (:detail-offset model)))
          (is (str/includes? rendered label))
          (is (= :review (:status updated)))
          (recur updated (next pairs)))))))

(deftest unreadable-watch-refresh-keeps-control-snapshot-as-stale
  (let [model (assoc (review/watch-model manifest2 "parent")
                     :runtime-control {"requested_state" "paused"
                                       "observed_state" "paused"
                                       "control_version" 1
                                       "acknowledged_version" 1})
        state {:model model :status :review :watch-read (fn [] (throw (ex-info "offline" {})))}
        [updated _] (review/update-review state {:type :watch-tick})
        rendered (ui/render (:model updated))]
    (is (= (:runtime-control model) (:runtime-control (:model updated))))
    (is (str/includes? rendered "control status may be stale"))))

(deftest details-panel-shows-review-verdict-and-judgment-questions
  (let [model (review/watch-model manifest2 "parent-b")
        text (ui/render model)]
    (is (str/includes? text "Cheap review: accept"))
    (is (str/includes? text "Judgment completion check: passed"))
    (is (str/includes? text "Q implemented: Is the widget implemented?"))
    (is (str/includes? text "A implemented:"))))

(deftest paid-and-approval-keys-do-nothing-in-watch-mode
  (let [state (state-for (atom manifest2))]
    (doseq [k ["a" "f" "b" "r" "R" "c" "B" "M"]]
      (let [[next cmd] (review/update-review state (msg/key-press k))]
        (is (nil? cmd) k)
        (is (= (:model state) (:model next)) k)
        (is (= :review (:status next)) k)
        (is (str/includes? (str (:message next)) "read-only") k)))
    (let [[next _] (review/update-review state (msg/key-press :down))]
      (is (some? next)))))

(deftest watch-never-writes-the-out-dir
  (let [sys (system/make-system)
        out (fixtures/temp-dir)
        s (store/run-store sys out)
        _ (store/update! sys s #(merge % manifest2))
        snapshot (fn [] (into {} (for [f (file-seq (jio/file out)) :when (.isFile f)]
                                   [(.getPath f) [(.lastModified f) (slurp f)]])))
        before (snapshot)
        read-manifest #(#'review/read-only-manifest sys out)
        state {:model (review/watch-model (read-manifest) "parent") :status :review
               :watch-read read-manifest}]
    (review/update-review state {:type :watch-tick})
    (review/update-review state (msg/key-press "a"))
    (review/update-review state (msg/key-press "f"))
    (is (= before (snapshot)))
    (is (nil? (review/watch-model {} "x")))))

(deftest browser-graph-state-shows-split-children-after-revision-change
  (let [sys (system/make-system)
        out (fixtures/temp-dir)
        s (store/run-store sys out)
        app (graph/application sys out)]
    (store/update! sys s #(merge % manifest1))
    (is (= ["parent" "after"] (mapv #(get % "id") (get-in (graph/state app) ["dag" "nodes"]))))
    (store/update! sys s #(merge % manifest2))
    (let [state (graph/state app)]
      (is (= (get rev2 "id") (get state "revision_id")))
      (is (= ["parent-a" "parent-b" "after"] (mapv #(get % "id") (get-in state ["dag" "nodes"])))))))

;; ---------------------------------------------------------------------------
;; Styled lines, palette and the terminal adapter

(defn- all-segments
  "Every [token text] span anywhere in a (nested) frame structure."
  [coll]
  (filter (fn [x] (and (vector? x) (= 2 (count x)) (keyword? (first x))))
          (tree-seq sequential? seq coll)))

(deftest run-status-words-are-palette-spans-in-the-frame
  (let [frame (ui/render-lines (review/watch-model manifest1 "parent"))
        segs (all-segments (:center frame))]
    (is (some #{[:status/failed "failed"]} segs)
        "the failed node is shown as failed")
    (is (some #{[:status/blocked "blocked"]} segs)))
  (let [frame (ui/render-lines (review/watch-model manifest2 "parent-a"))
        segs (all-segments (:center frame))]
    (is (some #(and (= :status/blocked (first %))
                    (str/includes? (second %) "⑂split of parent"))
              segs)
        "the split badge is a blocked-colour span"))
  (let [frame (ui/render-lines (review/watch-model manifest2 "parent-b"))
        segs (all-segments (:right frame))]
    (is (some #{[:node/id "parent-b"]} segs))
    (is (some #{[:status/running "running"]} segs))))

(deftest watch-footer-and-banner-derive-from-keymap-and-palette
  (let [model (review/watch-model manifest2 "parent")
        plain (ui/render model)
        frame (ui/render-lines model)]
    (is (str/includes? plain "approve/run keys disabled"))
    (is (str/includes? plain "refresh 1s"))
    (is (some #{[:mode/read-only "WATCH (READ-ONLY)"]} (:header frame)))))

(deftest terminal-render-colours-the-watch-frame
  (let [model (review/watch-model manifest2 "parent")
        terminal (ui/render-terminal model :true-color)]
    (is (re-find #"\u001b\[[0-9;]+m" terminal)
        "ANSI escapes are emitted")
    (is (str/includes? (w/strip-ansi terminal) "{running}")
        "stripped terminal output still shows the status text"))
  (let [tall (assoc (review/watch-model manifest2 "parent") :height 100)]
    (is (= (ui/render tall) (ui/render-terminal tall :ascii))
        "the :ascii profile degrades to the plain frame")))

(deftest detail-pane-scrolls-through-the-viewport-in-terminal-render
  ;; a tall selected node windows the right pane; scrolling exposes the
  ;; lines the plain (unwindowed) frame shows in full
  (let [model (assoc (review/watch-model manifest2 "parent") :height 12 :detail-offset 10)
        stripped (w/strip-ansi (ui/render-terminal model :true-color))]
    (is (str/includes? stripped "Writes: src")
        "the scrolled-to region of the detail pane is visible")
    (is (not (str/includes? stripped "Node: parent-a [f*]"))
        "the top of the detail pane is windowed away")))

(deftest watch-cost-tab-projects-the-manifest-attempts
  (let [manifest (-> manifest2
                     (assoc "feature_id" "feat-w")
                     (assoc-in ["attempts" "00000000-0000-4000-8000-000000000002" "model"] "cheap")
                     (assoc-in ["attempts" "00000000-0000-4000-8000-000000000002" "started_at"] "2026-12-01T00:00:00Z")
                     (assoc-in ["attempts" "00000000-0000-4000-8000-000000000002" "metrics"]
                               {"duration_seconds" 1 "input_tokens" 1000000 "output_tokens" 1000000}))
        inputs {:prices {"cheap" {"input_per_million" 0.1 "output_per_million" 0.2}
                         "premium" {"input_per_million" 1.0 "output_per_million" 2.0}}
                :premium-model "premium"}
        model (review/watch-model manifest "parent-a" inputs)
        center (fn [m] (str/join "\n" (map #(if (string? %) % (pr-str %))
                                           (flatten (:center (ui/render-lines m))))))]
    (is (= [["feat-w" "parent"] ["feat-w" "parent-a"]]
           (mapv (juxt :idea :node) (:cost-projection model))))
    (is (str/includes? (center (assoc model :view-tab :cost)) "Cost: feat-w / parent-a"))
    (is (str/includes? (center (assoc model :view-tab :cost)) "avoided +$2.7000"))
    (is (= inputs (:cost-inputs (review/watch-refresh model (constantly manifest))))
        "refresh keeps the pricing inputs")
    (is (= [:missing-cost :missing-cost]
           (mapv #(get-in % [:repricing :unpriced 0 :reason]) (:cost-projection (review/watch-model manifest2 "parent"))))
        "finished attempts without usage are listed unpriced, never guessed")))

(deftest watch-state-wires-configured-pricing-into-the-cost-tab
  (let [out (fixtures/temp-dir)
        prices (jio/file out "prices.json")
        _ (spit prices "{\"cheap\":{\"input_per_million\":0.1,\"output_per_million\":0.2},\"premium\":{\"input_per_million\":1.0,\"output_per_million\":2.0}}")
        sys (system/make-system {:env {"IMPL_DAG_PRICING" (str prices)
                                       "IMPL_DAG_PREMIUM_MODEL" "premium"}
                                 :fetch-pricing nil})
        attempt "00000000-0000-4000-8000-000000000002"
        manifest (-> manifest2
                     (assoc "feature_id" "feat-w")
                     (assoc-in ["attempts" attempt "model"] "cheap")
                     (assoc-in ["attempts" attempt "started_at"] "2026-12-01T00:00:00Z")
                     (assoc-in ["attempts" attempt "metrics"]
                               {"duration_seconds" 1 "input_tokens" 1000000 "output_tokens" 1000000}))
        s (store/run-store sys out)
        _ (store/update! sys s #(merge % manifest))
        model (:model (#'review/watch-state sys out {"--node" "parent-a"}))
        center (fn [m] (str/join "\n" (map #(if (string? %) % (pr-str %))
                                           (flatten (:center (ui/render-lines m))))))]
    (is (= "premium" (get-in model [:cost-inputs :premium-model])))
    (is (= 0.1 (get-in model [:cost-inputs :prices "cheap" "input_per_million"]))
        "watch mode reads the configured pricing table, not an empty map")
    (is (str/includes? (center (assoc model :view-tab :cost)) "avoided +$2.7000"))
    (is (= (:cost-projection model)
           (:cost-projection (#'review/selected-model model "parent")))
        "moving the selection keeps the projection")))
