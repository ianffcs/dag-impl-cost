(ns impl-dag.multiverse-ui
  "Pure rendering and keyboard state transitions for DAG Multiverse review.

  View functions return styled lines: plain strings mixed with semantic
  spans such as [:status/failed \"failed\"] or [:node/id \"root\"].  The
  frame seam (render-lines -> adapter) turns those into bytes: the plain
  adapter concatenates text (byte-identical to the historical output, used
  by --print, non-TTY and tests), the terminal adapter maps tokens through
  impl-dag.palette and measures/clips with charm.ansi.width."
  (:require [charm.components.viewport :as vp]
            [charm.ansi.width :as w]
            [charm.message :as msg]
            [charm.style.color :as color]
            [charm.style.core :as style]
            [clojure.data.json :as json]
            [clojure.string :as str]
            [impl-dag.cost-view :as cost-view]
            [impl-dag.judgment :as judgment]
            [impl-dag.multiverse :as multiverse]
            [impl-dag.palette :as palette]
            [impl-dag.split-lineage :as sl])
  (:import [org.jline.utils AttributedString]))

(def tabs [:graph :multiverse :tensor :paths :cost :tests :security :proofs :runs])
(def graph-modes [:acc :tree :dag :heat :sigma])
(def control-keys ["exploration" "cost_weight" "time_weight" "energy_weight"])

;; ---------------------------------------------------------------------------
;; Styled lines
;;
;; A segment is a string or [token text].  A line is a (possibly nested)
;; sequential of segments and flattens to one row.  A block is a sequential
;; whose elements are lines or nested blocks; vectors are read as lines,
;; other sequentials as nested blocks.

(defn- segment?
  "A semantic span: [token text]."
  [x]
  (and (vector? x) (= 2 (count x)) (keyword? (first x))))

(defn- flatten-line
  "Flatten a line (with nested segment groups) into a flat row of segments."
  [line]
  (into []
        (comp (remove nil?)
              (mapcat (fn [x]
                        (cond
                          (segment? x) [x]
                          (string? x) [x]
                          (sequential? x) (flatten-line x)
                          :else [(str x)]))))
        line))

(defn- line
  "Build one flat line of segments from mixed parts."
  [& xs]
  (flatten-line xs))

(defn- block-lines
  "Flatten a block into a vector of lines, preserving row boundaries.
  Vectors count as lines, other sequentials as nested blocks.  Nil elements
  stay as blank rows, matching the historical renderer (nil formatted as
  an empty pane row rather than being dropped)."
  [block]
  (into [] (mapcat (fn [x]
                     (cond
                       (nil? x) [[]]
                       (segment? x) [[x]]
                       (string? x) [[x]]
                       (vector? x) [(flatten-line x)]
                       (sequential? x) (block-lines x)
                       :else [[(str x)]])))
        block))

(defn- segment-text
  [seg]
  (if (segment? seg) (second seg) (str seg)))

(defn- status-span
  "Colour span for a run-status word from watch-status."
  [status]
  (when-let [token (palette/status-token status)]
    [token status]))

(defn- value-span
  "Colour span for a rendered numeric value; \"unavailable\" is its own token."
  [text]
  (if (= "unavailable" text)
    [:value/unavailable text]
    [:value/estimated text]))

;; ---------------------------------------------------------------------------
;; Model navigation (pure)

(defn- node-id [node] (get node "id"))

(defn node-index [model]
  (into {} (map (fn [node] [(node-id node) node])) (get-in model [:multiverse "nodes"])))

(defn visible-ids [model]
  (let [collapsed (set (:collapsed model))
        hidden (set (mapcat (fn [id]
                              (rest (multiverse/descendants
                                     (get-in model [:multiverse-topology]) id)))
                            collapsed))]
    (filterv (complement hidden) (get-in model [:multiverse-topology :ordered]))))

(defn- selected-index [model]
  (let [id (:selected model)]
    (first (keep-indexed #(when (= id %2) %1) (get-in model [:multiverse-topology :ordered])))))

(defn- select [model id]
  (if-not id
    model
    (let [node (get-in model [:dag-nodes id])
          decision (get-in model [:routing "decisions" id])]
      (assoc model :selected id :node node :detail-offset 0
             :planner-model (or (:planner-model-override model) (judgment/plan-model decision))
             :cost-estimate (judgment/cost-estimate decision)))))

(defn- ensure-visible [model]
  (let [visible (visible-ids model)
        index (first (keep-indexed #(when (= (:selected model) %2) %1) visible))
        height (max 3 (- (:height model 24) 14))
        offset (max 0 (min (or (:node-offset model) 0) (max 0 (- (count visible) height))))
        offset (cond (< index offset) index
                     (>= index (+ offset height)) (inc (- index height))
                     :else offset)]
    (assoc model :node-offset offset)))

(defn- move [model delta]
  (let [ids (get-in model [:multiverse-topology :ordered])
        index (or (selected-index model) 0)]
    (ensure-visible (select model (nth ids (mod (+ index delta) (count ids)))))))

(defn- math-abs [n] (if (neg? n) (- n) n))

(defn- related [model relation]
  (let [selected (:selected model)
        ids (if (= relation :parents)
              (get-in model [:dag-nodes selected "deps"])
              (get-in model [:multiverse-topology :children selected]))
        ordered (get-in model [:multiverse-topology :ordered])
        index (or (selected-index model) 0)]
    (first (sort-by (fn [id] (math-abs (- (.indexOf ^java.util.List ordered id) index))) ids))))

(defn- adjust-control [model delta]
  (let [key (nth control-keys (:control-focus model 0))]
    (update-in model [:controls key]
               (fn [value]
                 (let [next (+ (double (or value (get multiverse/default-controls key))) delta)]
                   (max 0.0 (min 2.0 next)))))))

;; ---------------------------------------------------------------------------
;; Keymap: one table drives dispatch, the watch read-only gate, and the footer.

(def keymap
  "Bindings as data.  Each entry: :keys (event specs), :action, :contexts
  (:nav :review :modal), :watch? (allowed in read-only watch mode),
  :paid?/:group (footer gate note), :footer/:watch-footer (footer labels).
  The travel label lives on :move-up; its sibling arrows share it."
  [;; navigation — allowed in review and watch
   {:keys ["up" "k"] :action :move-up :contexts #{:nav} :watch? true
    :footer "↑↓/hjkl travel" :watch-footer "↑↓/hjkl travel"}
   {:keys ["down" "j"] :action :move-down :contexts #{:nav} :watch? true}
   {:keys ["left" "h"] :action :to-parent :contexts #{:nav} :watch? true}
   {:keys ["right" "l"] :action :to-child :contexts #{:nav} :watch? true}
   {:keys [" "] :action :fold :contexts #{:nav} :watch? true
    :footer "Space fold" :watch-footer "Space fold"}
   {:keys ["m"] :action :fold :contexts #{:nav} :watch? true}
   {:keys [:+] :action :zoom-in :contexts #{:nav} :watch? true}
   {:keys [:-] :action :zoom-out :contexts #{:nav} :watch? true}
   {:keys ["v"] :action :cycle-graph-mode :contexts #{:nav} :watch? true :footer "v view"}
   {:keys ["["] :action :control-prev :contexts #{:nav} :watch? true}
   {:keys ["]"] :action :control-next :contexts #{:nav} :watch? true}
   {:keys [","] :action :control-dec :contexts #{:nav} :watch? true}
   {:keys ["."] :action :control-inc :contexts #{:nav} :watch? true}
   {:keys ["?"] :action :toggle-help :contexts #{:nav} :watch? true}
   {:keys ["1" "2" "3" "4" "5" "6" "7" "8" "9"] :action :tab :contexts #{:nav} :watch? true
    :footer "1-9 tabs" :watch-footer "1-9 tabs"}
   {:keys [:page-up :pageup] :action :page-up :contexts #{:nav} :watch? true}
   {:keys [:page-down :pagedown] :action :page-down :contexts #{:nav} :watch? true}
   {:keys [:wheel-up] :action :wheel-up :contexts #{:nav} :watch? true}
   {:keys [:wheel-down] :action :wheel-down :contexts #{:nav} :watch? true}
   ;; pseudo entries: watch footer content, no keys
   {:action :tick :watch-footer "refresh 1s"}
   {:action :paid-note :watch-footer ::paid-note}
   ;; review-only actions
   {:keys ["M"] :action :pick-model :contexts #{:review} :footer "M models"}
   {:keys ["r"] :action :reevaluate :contexts #{:review} :footer "r re-evaluate"}
   {:keys ["R"] :action :replan :contexts #{:review} :footer "R replan"}
   {:keys ["B"] :action :add-alternative :contexts #{:review} :footer "B bifurcate"}
   {:keys ["f"] :action :forward :contexts #{:review} :paid? true :group "run" :footer "f forward"}
   {:keys ["b"] :action :backward :contexts #{:review} :paid? true :group "run" :footer "b backward"}
   {:keys ["a"] :action :approve :contexts #{:review} :paid? true :group "approve" :footer "a approve"}
   {:keys ["x"] :action :reject :contexts #{:review}}
   ;; modal-context keys: handled by the modal states in review/update-review,
   ;; listed here so the watch gate and footer see a single source of truth
   {:keys ["c"] :action :modal-accept :contexts #{:modal}}
   {:keys ["d"] :action :modal-discard :contexts #{:modal}}
   {:keys ["q" "ctrl+c"] :action :quit :contexts #{:review :nav} :watch? true
    :footer "q quit" :watch-footer "q quit"}])

(defn- binding-match?
  [event spec]
  (cond
    (msg/key-press? event) (msg/key-match? event spec)
    (msg/mouse? event) (= (:action event) spec)
    :else false))

(defn match-binding
  "The keymap entry handling `event`, or nil when nothing is bound."
  [event]
  (first (filter #(some (fn [spec] (binding-match? event spec)) (:keys %)) keymap)))

(declare scroll-detail)

(defn- apply-navigation [model action event]
  (case action
    :move-up (move model -1)
    :move-down (move model 1)
    :to-parent (ensure-visible (select model (related model :parents)))
    :to-child (ensure-visible (select model (related model :children)))
    :fold (update model :collapsed (fn [collapsed]
                                     (let [collapsed (set collapsed) id (:selected model)]
                                       (if (collapsed id) (disj collapsed id) (conj collapsed id)))))
    :zoom-in (update model :zoom #(min 2.0 (+ (or % 1.0) 0.25)))
    :zoom-out (update model :zoom #(max 0.5 (- (or % 1.0) 0.25)))
    :cycle-graph-mode (update model :graph-mode #(nth graph-modes (mod (inc (.indexOf ^java.util.List graph-modes %))
                                                                      (count graph-modes))))
    :control-prev (update model :control-focus #(mod (dec (or % 0)) (count control-keys)))
    :control-next (update model :control-focus #(mod (inc (or % 0)) (count control-keys)))
    :control-dec (adjust-control model -0.05)
    :control-inc (adjust-control model 0.05)
    :toggle-help (update model :help? not)
    :tab (assoc model :view-tab (nth tabs (dec (Integer/parseInt (str (:key event))))))
    :page-up (scroll-detail model :page-up)
    :page-down (scroll-detail model :page-down)
    :wheel-up (scroll-detail model :wheel-up)
    :wheel-down (scroll-detail model :wheel-down)
    nil))

(defn update-ui
  "Return an updated model for a navigation/view event, or nil if unhandled."
  [model event]
  (cond
    (msg/window-size? event)
    ;; A resize can make both pane viewports smaller.  Re-clamp the graph
    ;; offset and restart the detail viewport so a previously scrolled frame
    ;; cannot leave the selected node or detail content off-screen.
    (-> model
        (assoc :height (:height event) :width (:width event) :detail-offset 0)
        ensure-visible)
    (msg/left-click? event)
    (let [ids (visible-ids model)
          index (+ (or (:node-offset model) 0) (- (:y event) 2))]
      (when (<= 0 index (dec (count ids)))
        (ensure-visible (select model (nth ids index)))))
    :else
    (when-let [binding (match-binding event)]
      (when (contains? (:contexts binding) :nav)
        (apply-navigation model (:action binding) event)))))

;; ---------------------------------------------------------------------------
;; Values and watch-mode derivations

(defn- fmt [value digits]
  (if (number? value) (format (str "%." digits "f") (double value)) "?"))

(defn- probability-text [p]
  (if (number? (get p "value"))
    (str (fmt (get p "value") 2) " " (get p "source")
         (when (pos? (get p "sample_size" 0)) (str ", n=" (get p "sample_size"))))
    "unavailable"))

(defn tensor-text [tensor]
  ["T = [Ps " (value-span (probability-text (get tensor "P_s")))
   " | Pv " (value-span (probability-text (get tensor "P_v")))
   " | c " (if (number? (get-in tensor ["c" "usd"]))
             ["$" (value-span (fmt (get-in tensor ["c" "usd"]) 4)) " est"]
             [:value/unavailable "unavailable"])
   " | e " (if (number? (get-in tensor ["e" "kwh"]))
             [(value-span (str (fmt (get-in tensor ["e" "kwh"]) 5) " kWh est"))]
             [:value/unavailable "unavailable"])
   " | t " (fmt (get-in tensor ["t" "cost"]) 0) "m/" (fmt (get-in tensor ["t" "fast"]) 0) "m"
   " | σ " (fmt (get-in tensor ["sigma" "value"]) 3) "]"])

(defn- compact-tensor [tensor]
  ["P=" (value-span (fmt (get-in tensor ["P_s" "value"]) 2))
   " $" (value-span (fmt (get-in tensor ["c" "usd"]) 3))
   " E=" (value-span (fmt (get-in tensor ["e" "kwh"]) 4))
   " t=" (value-span (fmt (get-in tensor ["t" "cost"]) 0)) "m"])

;; ---------------------------------------------------------------------------
;; Watch mode (read-only): status, split lineage, review / judgment-model evidence

(defn- live-splits [model]
  (let [manifest (:manifest model {})]
    (filter #(sl/activated? manifest %) (:splits model))))

(defn- split-of-child [model id]
  (some #(when (some #{id} (get % "children")) %) (live-splits model)))

(defn- split-depth [model id]
  (loop [id id depth 0]
    (if-let [entry (split-of-child model id)]
      (recur (get entry "parent") (inc depth))
      depth)))

(defn- split-budget [model]
  (let [limit (some #(get % "max_splits") (reverse (:splits model)))]
    (str (count (live-splits model)) (when limit (str "/" limit)))))

(defn watch-status
  "pending/running/done/failed/blocked for `id`, derived only from the
  durable manifest and the active DAG."
  [model id]
  (let [statuses (multiverse/node-statuses (:manifest model))
        nodes (:dag-nodes model)
        bad? #{"failed" "interrupted" "cancelled"}
        upstream-failed? (fn upstream-failed? [seen node-id]
                           (or (bad? (get statuses node-id))
                               (and (not (seen node-id))
                                    (some #(upstream-failed? (conj seen node-id) %)
                                          (get-in nodes [node-id "deps"])))))
        status (get statuses id)]
    (cond (= "done" status) "done"
          (= "running" status) "running"
          (bad? status) "failed"
          (some #(upstream-failed? #{id} %) (get-in nodes [id "deps"])) "blocked"
          :else "pending")))

(defn- split-badge [model id]
  (when-let [entry (split-of-child model id)]
    (str " ⑂split of " (get entry "parent")
         " rev " (subs (str (or (get entry "revision") "?")) 0 (min 8 (count (str (or (get entry "revision") "?")))))
         " d" (split-depth model id) "/" (or (get entry "max_depth") "?")
         " splits " (split-budget model))))

(defn- split-lines [model]
  (when (and (:watch? model) (seq (live-splits model)))
    (cons "Splits (failed parent → replacement frontier)"
          (map (fn [e]
                 (str "  " (get e "parent") " ⑂ rev " (or (get e "revision") "?")
                      " → " (str/join ", " (get e "children"))))
               (live-splits model)))))

(defn- watch-detail-lines [model]
  (when (:watch? model)
    (when-let [entry (split-of-child model (:selected model))]
      (concat
       [(str "Split: " (get entry "parent") " → " (str/join ", " (get entry "children"))
             " | model " (get entry "model") " | routing from " (get entry "routing_source"))
        (str "Cheap review: " (get-in entry ["review" "decision"] "—")
             (when-let [r (seq (get-in entry ["review" "reasons"]))] (str " | " (str/join "; " r))))]
       (mapcat (fn [c]
                 (concat [(str "Judgment completion check: " (get c "status"))]
                         (map #(str "  Q " (get % "id") ": " (get % "question")) (get c "questions"))
                         (map (fn [[k v]] (str "  A " k ": " (json/write-str v))) (get c "answers"))
                         (map #(str "  ! " %) (get c "reasons"))))
               (get entry "completion_checks"))))))

(defn- split-event-lines [model]
  (map (fn [e]
         (str "split | " (get e "parent") " → " (str/join "," (get e "children"))
              " | " (get e "status") " | " (get e "model")
              " | review " (get-in e ["review" "decision"] "—")))
       (:splits model)))

(defn- node-line [model id]
  (let [node (get (node-index model) id)
        selected (= id (:selected model))
        collapsed (contains? (set (:collapsed model)) id)
        marker (if selected "▶" (if collapsed "▸" "▼"))
        direction (if (= "backward" (get node "direction")) "b" "f")
        status (when (:watch? model) (watch-status model id))]
    [marker " [" direction (when selected "*") "] " [:node/id id]
     (when status
       [" {" (status-span status) "}"
        (when-let [badge (split-badge model id)] [:status/blocked badge])])
     (when collapsed (str " [" (get node "signature") "]"))
     " ↓" (str (dec (get node "subtree_nodes" 1)))
     " " (compact-tensor (get node "accumulated"))]))

(defn- graph-lines [model]
  (let [visible (set (visible-ids model))
        offset (or (:node-offset model) 0)
        height (max 3 (- (:height model 24) 14))
        ids (subvec (vec (visible-ids model)) offset (min (count visible) (+ offset height)))
        by-id (node-index model)]
    (concat
     [(str "DAG Multiverse — " (name (:graph-mode model :acc))
           " | zoom " (fmt (:zoom model 1.0) 2) "x | " (count visible) " visible")]
     (when (pos? offset) ["… earlier nodes …"])
     (map (fn [id]
            (let [depth (some #(when (some #{id} (get % "nodes")) (get % "index"))
                              (get-in model [:multiverse-topology :layers]))
                  deps (get (get by-id id) "deps" [])]
              (line (apply str (repeat depth "  "))
                    (node-line model id)
                    (when (seq deps) (str " ← " (str/join "," deps))))))
          ids)
     (when (< (+ offset (count ids)) (count visible)) ["… later nodes …"])
     (split-lines model))))

(defn- summary-lines [model]
  (let [summary (get-in model [:multiverse "summary"])
        selected (get (node-index model) (:selected model))
        accumulated (get selected "accumulated")]
    ["Multiverse / Path Summary"
     (str "Nodes " (get summary "nodes") " (f:" (get summary "forward") ", b:" (get summary "backward") ")")
     (str "Paths " (get summary "paths_shown") "/" (get summary "paths") " shown; pruned " (get summary "paths_pruned"))
     (str "Subtree " (get accumulated "nodes") " nodes | " (get selected "signature"))
     (tensor-text accumulated)
     ""
     "Controls ([/] select, ,/. adjust)"
     (map (fn [index key]
            (str (if (= index (:control-focus model 0)) "▶ " "  ") key " "
                 (fmt (get (:controls model) key (get multiverse/default-controls key)) 2)))
          (range (count control-keys)) control-keys)]))

(defn- path-lines [model]
  (let [paths (get-in model [:multiverse "paths"])]
    (concat [(str "Pareto Paths: " (get paths "shown") " shown / " (get paths "total")
                  " total / " (get paths "pruned") " pruned")
             "Score = normalized cost/time/energy + exploration × -log(Ps); incomplete paths have no score"]
            (map (fn [path]
                   (line "#" (get path "rank") " [" (get path "signature") "] "
                         (compact-tensor (get path "tensor"))
                         " score=" (fmt (get path "score") 3)
                         (when-not (get path "complete") " incomplete")))
                 (get-in paths ["paths"])))))

(defn- selected-lines [model]
  (let [node (get (node-index model) (:selected model))
        raw (get-in model [:dag-nodes (:selected model)])
        decision (get-in model [:routing "decisions" (:selected model)])]
    [(line "Node: " [:node/id (:selected model)] " [" (if (= "backward" (get node "direction")) "b" "f")
           (when (:selected model) "*") "]")
     (str "Status: " (get node "status" "planned") " | signature " (get node "signature"))
     (when (get node "actual")
       (line "Measured: " [:value/measured (str (fmt (get-in node ["actual" "minutes"]) 2) "m / $"
                                                (fmt (get-in node ["actual" "cost_usd"]) 4))]))
     (when (:watch? model)
       (line "Run status: " (status-span (watch-status model (:selected model)))))
     (watch-detail-lines model)
     (str "Depends: " (str/join ", " (get node "deps" [])))
     (str "Writes: " (str/join ", " (get node "writes" [])))
     (str "Plan: " (or (judgment/plan-model decision) "—") " | Exec: " (or (judgment/exec-model decision) "—"))
     (str "Evaluation: " (get-in model [:evaluation-models (:selected model)]
                                 (or (judgment/plan-model decision) "—")))
     "Node-local tensor" (tensor-text (get node "tensor"))
     "Accumulated tensor TΣ (P^ is modelled; not a child-P product)"
     (tensor-text (get node "accumulated"))
     "Contribution (per child)"
     (map #(line "  " (get % "id") " [" (get % "signature") "] "
                 (compact-tensor (get % "accumulated")))
          (get node "contributions" []))
     "Brief" (seq (str/split-lines (get raw "brief" "")))
     (map (fn [[role route]]
            (str "Agent " role ": " (get route "provider") "/" (get route "model")))
          (:role-routes model))
     (when (= :plan-proposal (:status model))
       (concat ["--- current ---"]
               (seq (str/split-lines (or (:plan-before model) "(none)")))
               ["--- proposed ---"]
               (seq (str/split-lines (or (:plan-after model) "(empty)")))))]))

(defn- manifest-lines [model kind]
  (let [manifest (:manifest model {})
        attempts (vals (get manifest "attempts" {}))
        verification (get manifest "verification" {})]
    (case kind
      :tests (if (seq (get verification "checks"))
               (map #(str (get % "kind") " | " (get % "command") " | exit " (get % "exit_code")
                          " | " (get % "observed")) (get verification "checks"))
               ["No observed test checks. Planned checks remain in node briefs."])
      :security (concat ["Write scopes and isolation are declarations until observed by the runner."]
                        (map #(str (get % "id") " | writes " (str/join "," (get % "writes" [])))
                             (get-in model [:multiverse "nodes"])))
      :proofs [(str "Verification: " (get verification "state" "unavailable"))
               "Only linked verification/proof evidence is shown; no proof is inferred from a label."]
      :runs (concat
             (if (seq attempts)
               (map #(str (get % "node_id") " | " (get % "state") " | " (get % "model")
                          " | " (get % "id")) attempts)
               ["No attempts yet."])
             (split-event-lines model))
      [])))

;; :cost-projection is a vector of impl-dag.avoided-projection rows; the selected
;; node's row is rendered by the same projection that writes todo.org.
(defn- selected-cost-lines [model]
  (cost-view/cost-lines (some #(when (= (:selected model) (:node %)) %)
                              (:cost-projection model))))

(defn- center-lines [model]
  (case (:view-tab model :graph)
    :graph (graph-lines model)
    :multiverse (concat (graph-lines model) [""] (path-lines model))
    :tensor (selected-lines model)
    :paths (path-lines model)
    :cost (concat ["Cost Space / Online Update"
                   "Estimated and actual values remain separate. Kalman update requires Q/R and observations."]
                  (selected-cost-lines model)
                  [""]
                  (path-lines model))
    (:tests :security :proofs :runs) (manifest-lines model (:view-tab model))
    (graph-lines model)))

;; ---------------------------------------------------------------------------
;; Detail pane scrolling (charm viewport over the selected-node lines)

(defn- detail-height [model]
  (max 3 (- (:height model 24) 8)))

(defn- detail-viewport [model]
  (let [content (str/join "\n" (map #(apply str (map segment-text %))
                                    (block-lines (selected-lines model))))]
    (vp/viewport content :height (detail-height model) :y-offset (:detail-offset model 0))))

(defn- scroll-detail [model direction]
  (let [viewport (detail-viewport model)]
    (assoc model :detail-offset
           (:y-offset (case direction
                        :page-up (vp/scroll-page-up viewport)
                        :page-down (vp/scroll-page-down viewport)
                        :wheel-up (vp/scroll-up viewport 3)
                        :wheel-down (vp/scroll-down viewport 3))))))

;; ---------------------------------------------------------------------------
;; Frame: header, tabs, footer, modal — all as styled lines

(defn- runtime-control-span [control]
  (let [requested (get control "requested_state" "running")
        observed (get control "observed_state" "running")
        version (get control "control_version" 0)
        acknowledged (get control "acknowledged_version" 0)
        [label token] (cond
                        (= "draining" observed) ["draining" :status/blocked]
                        (and (= "paused" requested) (< acknowledged version))
                        ["pause requested" :status/pending]
                        (and (= "running" requested) (< acknowledged version))
                        ["resume requested" :status/pending]
                        (= "paused" observed) ["paused" :mode/read-only]
                        :else ["running" :status/running])]
    [token label]))

(defn- header-line [model]
  (line "f* multiverse — DAG Planner · " (get-in model [:dag "task"] "review")
        " | mode " (name (:status model :review))
        " | digest " (subs (:digest model "") 0 (min 12 (count (:digest model ""))))
        (when (:watch? model)
          [" | " [:mode/read-only "WATCH (READ-ONLY)"] " rev " (:revision-id model "?")
           " | runtime " (runtime-control-span (:runtime-control model))])))

(defn- tabs-line [model]
  (line "Views"
        (map (fn [index tab]
               [" [" (if (= tab (:view-tab model :graph))
                       [:tab/active (str (inc index) " " (name tab))]
                       (str (inc index) " " (name tab)))
                "]"])
             (range (count tabs)) tabs)))

(defn- paid-note
  "Footer note for watch mode: which paid action groups the gate disables."
  []
  (let [paid-groups (set (keep :group (filter :paid? keymap)))]
    (str (str/join "/" (filter paid-groups ["approve" "run"])) " keys disabled")))

(defn- footer-entries [watch?]
  (keep (fn [binding]
          (when-let [label (if watch? (:watch-footer binding) (:footer binding))]
            (let [label (if (= ::paid-note label) (paid-note) label)]
              (if (:paid? binding) [:action/paid label] label))))
        keymap))

(defn- footer-line [model]
  (line (when (:watch? model) "watch (read-only): ")
        (interpose " · " (footer-entries (:watch? model)))
        (when (:watch? model) [" · " [:mode/read-only "controls via OMH session"]])
        (when (:review-status model) (str " | review " (:review-status model)))
        (when (:draft-path model) (str " | draft " (:draft-path model)))
        (when (:message model) (str " | " (:message model)))))

(defn- modal-lines [model]
  (case (:status model)
    :model-picker
    (let [field (nth ["exec_model" "plan_model" "evaluation"] (:picker-field model 0))
          candidates (vec (:candidates model))]
      (concat
       [(str "MODEL PICKER · " (:selected model) " · " field
             " | ←/→ field · ↑↓ model · Enter choose · Esc close")]
       (map-indexed (fn [index candidate]
                      (str (if (= index (:picker-index model 0)) "▶ " "  ") candidate))
                    candidates)))
    :evaluation-proposal
    ["RE-EVALUATION PROPOSAL · c accept · d discard"
     (str "CURRENT: " (json/write-str (:evaluation-before model)))
     (str "PROPOSED: " (json/write-str (:evaluation-after model)))]
    :confirm-reevaluate
    [(line [:action/paid "Re-evaluate this node with its selected evaluation model? c confirms paid inference"]
           " · Esc cancels")]
    :confirm-replan
    [(line [:action/paid "Replan this node with its planner model? c confirms paid inference"]
           " · Esc cancels")]
    :confirm-forward
    [(line [:action/paid "Start the reviewed forward implementation pass? c confirms paid work"]
           " · Esc cancels")]
    :confirm-backward
    [(line [:action/paid "Start the reviewed backward revision/test pass? c confirms paid work"]
           " · Esc cancels")]
    nil))

(defn render-lines
  "The frame as data: header, tabs, the three pane blocks (left/center/right,
  each a block of styled lines), layout hints, footer, help and modal lines.
  Adapters turn this into plain or terminal output."
  [model]
  (let [width (max 40 (:width model 120))]
    {:header (header-line model)
     :tabs (tabs-line model)
     :left (summary-lines model)
     :center (center-lines model)
     :right (selected-lines model)
     :narrow? (< width 110)
     :width width
     :height (:height model 24)
     :detail-offset (:detail-offset model 0)
     :footer (footer-line model)
     :help (when (:help? model)
             "Weights: [/] choose, ,/. adjust. Zoom +/-. T=[Ps,Pv,c,e,t,σ]; estimates are labeled by source.")
     :modal (modal-lines model)}))

;; ---------------------------------------------------------------------------
;; Adapters: the seam between what the view says and how it is drawn

(defn- plain-fit
  "Clip to width and pad, exactly as the historical renderer did."
  [line width]
  (let [line (str line)
        clipped (if (> (count line) width) (str (subs line 0 (max 0 (dec width))) "…") line)]
    (str clipped (apply str (repeat (max 0 (- width (count clipped))) " ")))))

(defn- plain-ops []
  (let [render-line #(apply str (map segment-text %))]
    {:render-line render-line
     :fit plain-fit
     :slice-right (fn [right rw _model]
                    (mapv #(plain-fit (render-line %) rw) right))}))

(defn- truncate-ansi
  "charm.ansi.width/truncate keeps only the plain text of the retained
  prefix; this version re-emits the escape codes for the kept cells, so
  clipped styled lines stay coloured instead of leaking nothing."
  [line width]
  (if (<= (w/string-width line) width)
    line
    (let [attr (AttributedString/fromAnsi line)]
      (str (.toAnsi ^AttributedString (w/column-sub-sequence attr 0 (max 0 (dec width)))) "…"))))

(defn- terminal-ops [profile]
  (let [render-segment (fn [seg]
                         (if (segment? seg)
                           (style/render (palette/style-for (first seg) profile) (second seg))
                           (str seg)))
        render-line #(apply str (map render-segment %))
        fit (fn [line width]
              (w/pad-right (truncate-ansi line width) width))]
    {:render-line render-line
     :fit fit
     :slice-right (fn [right rw model]
                    (let [lines (mapv #(fit (render-line %) rw) right)
                          ;; window the pane, but never pad past its content:
                          ;; column height stays max-of-content like the plain layout
                          height (min (detail-height model) (count lines))
                          viewport (vp/viewport (str/join "\n" lines)
                                                :height height
                                                :y-offset (:detail-offset model 0))]
                      (str/split-lines (vp/viewport-view viewport))))}))

(defn- layout-columns [ops frame]
  (let [left-lines (block-lines (:left frame))
        center-lines (block-lines (:center frame))
        right-lines (block-lines (:right frame))
        width (:width frame)
        lw (if (seq left-lines) (min 34 (quot width 5)) 0)
        rw (min 58 (quot width 3))
        cw (max 20 (- width lw rw 4))
        left-rendered (mapv (:render-line ops) left-lines)
        center-rendered (mapv (:render-line ops) center-lines)
        right-rendered ((:slice-right ops) right-lines rw frame)
        fit (:fit ops)
        height (max (count left-rendered) (count center-rendered) (count right-rendered))]
    (map (fn [index]
           (str (when (pos? lw) (fit (get left-rendered index "") lw)) " │ "
                (fit (get center-rendered index "") cw) " │ "
                (fit (get right-rendered index "") rw)))
         (range height))))

(defn- layout-narrow [ops frame]
  (let [lines (mapcat block-lines [(:left frame) [""] (:center frame) [""] (:right frame)])]
    (mapv (:render-line ops) lines)))

(defn- frame->string [ops frame]
  (let [body (if (:narrow? frame)
               (layout-narrow ops frame)
               (layout-columns ops frame))
        render-line (:render-line ops)]
    (str (render-line (:header frame)) "\n"
         (render-line (:tabs frame)) "\n"
         (str/join "\n" body) "\n"
         (render-line (:footer frame))
         (when-let [help (:help frame)]
           (str "\n" (render-line [help])))
         (when-let [modal (seq (:modal frame))]
           (str "\n" (str/join "\n" (map render-line (block-lines modal))))))))

(defn render
  "Plain-text frame: what --print, non-TTY output and tests see.  Span tags
  are dropped, so output stays identical to the unstyled renderer."
  [model]
  (frame->string (plain-ops) (render-lines model)))

(defonce ^:private terminal-profile-cache (atom nil))

(defn- terminal-profile []
  (or @terminal-profile-cache
      (reset! terminal-profile-cache
              (if (System/getenv "NO_COLOR")
                :ascii
                (color/detect-color-profile)))))

(defn render-terminal
  "Terminal frame: palette colours downgraded to the detected colour profile
  (or :ascii under NO_COLOR), measured and clipped with charm.ansi.width,
  and the detail pane windowed through charm's viewport."
  ([model]
   (render-terminal model (terminal-profile)))
  ([model profile]
   (frame->string (terminal-ops profile) (render-lines model))))
