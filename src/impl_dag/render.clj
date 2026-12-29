(ns impl-dag.render
  "Render saved DAG results and the interactive graph."
  (:require [impl-dag.args :as cli-args]
            [impl-dag.judgment :as judgment]
            [clojure.data.json :as json]
            [clojure.java.io :as io]
            [clojure.string :as str]
            [hiccup2.core :as h]
            [impl-dag.palette :as palette]
            [impl-dag.pass-controller :as pass-controller]
            [impl-dag.paths :as paths]
            [impl-dag.report :as report]
            [impl-dag.graph :as graph]
            [impl-dag.run-store :as run-store]
            [observability.io :as obs-io]))

;; ---------------------------------------------------------------------------
;; Template
;; ---------------------------------------------------------------------------

(defn- template-path
  "Resolve dag-template.html relative to IMPL_DAG_PROJECT_ROOT in the injected
  `env` map, defaulting to the skill directory."
  [env]
  (let [project-root (or (get env "IMPL_DAG_PROJECT_ROOT") (paths/skill-root env))]
    (str (.getPath (io/file project-root "dag-template.html")))))

(defn- read-template
  "Read the HTML template through the injected FileSystem as a string."
  [fs env]
  (obs-io/read-file fs (template-path env)))

;; ---------------------------------------------------------------------------
;; JSON payload
;; ---------------------------------------------------------------------------

(defn- escape-json
  "Escape `</` to `<\\/` inside the JSON string, matching the Python
  convention so the template's `</script>` guard never matches inside
  the payload."
  [s]
  (clojure.string/replace s "</" "<\\/"))

(defn- build-payload
  "Serialize `report` as a JSON string, escaped for template injection."
  [report]
  (-> (json/write-str report)
      (escape-json)))

;; ---------------------------------------------------------------------------
;; Render
;; ---------------------------------------------------------------------------

(defn- result-css []
  (str "*{box-sizing:border-box}
   body{margin:0;background:#101512;color:#e9ede8;font:14px/1.55 ui-monospace,monospace;
        background-image:linear-gradient(rgba(199,244,100,.02) 1px,transparent 1px),
                         linear-gradient(90deg,rgba(199,244,100,.02) 1px,transparent 1px);
        background-size:32px 32px}
   main{max-width:1200px;margin:auto;padding:32px 20px 48px}
   h1{color:#a5def0;font-size:1.5rem;margin:0;overflow-wrap:anywhere;letter-spacing:-.02em}
   .eyebrow{font:600 10px ui-monospace,monospace;letter-spacing:.14em;text-transform:uppercase;color:#c7f464;margin-bottom:10px}
   p,h2,small,th{color:#8c9991} h2{font-size:.92rem;font-weight:600;margin:0;letter-spacing:.02em}
   .sub{margin:6px 0 0;font-size:12px}
   .summary{display:grid;grid-template-columns:repeat(auto-fit,minmax(170px,1fr));gap:1px;
            background:#334139;border:1px solid #334139;margin:24px 0}
   .metric{background:#171e1a;padding:14px 16px}
   .metric .k{font:600 9px ui-monospace;letter-spacing:.12em;text-transform:uppercase;color:#8c9991}
   .metric .v{font:600 20px ui-monospace;margin-top:8px;overflow-wrap:anywhere}
   .metric .v.actual{color:#c7f464} .metric .v.pos{color:#ff825c} .metric .v.neg{color:#82c9ff}
   .metric .d{color:#8c9991;font-size:10px;margin-top:4px}
   .graph-wrap{border:1px solid #334139;background:#171e1a;overflow:auto;margin:20px 0}
   .graph-wrap .cap{font:600 9px ui-monospace;letter-spacing:.12em;color:#8c9991;padding:12px 16px;
                     border-bottom:1px solid #334139;text-transform:uppercase}
   svg{display:block;min-width:100%}
   .edge{stroke:#526158;stroke-width:1.3;fill:none;marker-end:url(#rarrow)}
   .gn rect{fill:#202923;stroke:#46564c;stroke-width:1}
   .gn text{fill:#e9ede8;font-family:ui-monospace,monospace}
   .gn .id{font-size:11px;font-weight:600}
   .gn .m{font-size:9px;fill:#8c9991}
   .gn .est{fill:#82c9ff} .gn .act{fill:#c7f464} .gn .dev{fill:#ff825c}
   .gn .st{font-size:8px;letter-spacing:.08em}
   section{border-top:1px solid #334139;padding:12px 0}
   .layer-head{display:flex;justify-content:space-between;gap:12px;margin-bottom:6px}
   ul{list-style:none;margin:4px 0;padding-left:0}
   li{display:grid;grid-template-columns:1.5em minmax(0,1.1fr) 90px repeat(4,minmax(96px,1fr));
      gap:4px 10px;padding:8px 0;border-bottom:1px solid #27322b;align-items:center}
   li:last-child{border-bottom:0}
   .num{font-family:ui-monospace,monospace;font-size:11px;white-space:nowrap}
   .lbl{font:600 8px ui-monospace;letter-spacing:.08em;text-transform:uppercase;color:#8c9991;display:block}
   small{grid-column:2/-1;overflow-wrap:anywhere;color:#8c9991;font-size:11px}
   strong{overflow-wrap:anywhere}
   .pos{color:#ff825c} .neg{color:#82c9ff}
   footer{border-top:1px solid #334139;margin-top:28px;padding-top:14px;font-size:11px;color:#8c9991;
          display:flex;justify-content:space-between;gap:16px;flex-wrap:wrap}
   @media print{
     @page{size:A3 landscape;margin:12mm}
     body{background:#fff;color:#141a16;font-size:9pt}
     main{max-width:none;padding:0}
     h1{color:#141a16;font-size:18pt} .eyebrow,.metric .k,.lbl{color:#5b665e}
     p,h2,small,th,footer{color:#5b665e}
     .summary{grid-template-columns:repeat(4,1fr);background:#c9d2ca;border-color:#c9d2ca;margin:10px 0}
     .metric{background:#f4f6f3;padding:6px 9px}
     .metric .v,.metric .v.actual,.metric .v.pos,.metric .v.neg{color:#141a16;font-size:13pt}
     .metric .d{color:#5b665e}
     .graph-wrap{border:1px solid #c9d2ca;background:#fff;overflow:visible;break-inside:avoid}
     .graph-wrap .cap{color:#5b665e;border-bottom-color:#c9d2ca}
     svg{max-height:110mm}
     .gn rect{fill:#f4f6f3;stroke:#9aa89d} .gn text{fill:#141a16}
     .gn .m{fill:#5b665e} .gn .est{fill:#1f5c8c} .gn .act{fill:#3f6b00} .gn .dev{fill:#a33a18}
     .edge{stroke:#9aa89d}
     section{border-top-color:#c9d2ca;break-inside:avoid;padding:6px 0}
     li{border-bottom-color:#dfe5df;padding:4px 0;font-size:8pt;
        grid-template-columns:1.4em minmax(0,1.1fr) 70px repeat(4,minmax(80px,1fr))}
     .num{font-size:8pt}
     footer{border-top-color:#c9d2ca;margin-top:10px;padding-top:6px}
   }
   "
       (palette/css-classes [:status/done :status/failed :status/running
                             :status/blocked :status/pending])))

(defn- node-layers [nodes]
  (let [by-id (into {} (map (juxt #(get % "id") identity)) nodes)
        depths (reduce (fn [depths id]
                         (let [deps (get-in by-id [id "deps"])]
                           (assoc depths id (inc (reduce max 0 (map depths deps))))))
                       {} (pass-controller/topological-order nodes))]
    (sort-by key (group-by #(get depths (get % "id")) nodes))))

(defn- node-state [states id]
  (let [state (get-in states [id "state"])]
    (if (contains? #{nil "pending" "planned"} state) "waiting" state)))

(defn- fmt-usd [v]
  (if (number? v) (format "$%.4f" (double v)) "unavailable"))

(defn- fmt-actual
  "Actual cost of node metrics `m`, marked when it is only an upper bound."
  [m]
  (str (when (= "upper_bound" (:cost-precision m)) "≤ ") (fmt-usd (:cost-usd m))))

(defn- fmt-min [v]
  (if (number? v) (format "%.2fm" (double v)) "unavailable"))

(defn- fmt-pct [v]
  (if (number? v) (format "%+.1f%%" (double v)) "n/a"))

(defn- node-metrics
  "Expected / actual / deviation figures for one node, from the report map."
  [report id]
  (let [decision (get-in report ["routing" "decisions" id] {})
        est-usd (get-in decision ["cost_estimate" "usd"])
        times (get-in decision ["time_estimates"] {})
        {:strs [minutes cost_usd cost_precision]} (get-in report ["node_measurements" id])
        {:strs [status delta_usd percent]} (get-in report ["node_deviations" id])]
    {:est-usd (when (number? est-usd) est-usd)
     :cost-time (get times "cost")
     :fast-time (get times "fast")
     :minutes (when (number? minutes) minutes)
     :cost-usd (when (number? cost_usd) cost_usd)
     :cost-precision cost_precision
     :delta-usd (when (number? delta_usd) delta_usd)
     :percent (when (number? percent) percent)
     :dev-status status
     :model (get decision "exec_model")}))

(defn- result-summary-metrics [report nodes]
  (let [ms (map #(node-metrics report (get % "id")) nodes)
        known-est (filter :est-usd ms)
        known-actual (filter :cost-usd ms)
        known-minutes (filter :minutes ms)
        total-est (reduce + 0.0 (map :est-usd known-est))
        total-actual (reduce + 0.0 (map :cost-usd known-actual))
        total-minutes (reduce + 0.0 (map :minutes known-minutes))
        total-cost-time (reduce + 0 (filter number? (map :cost-time ms)))
        total-fast-time (reduce + 0 (filter number? (map :fast-time ms)))
        metrics (get report "metrics" [])
        stages (count metrics)
        tokens (reduce + 0 (filter number? (concat (map #(get % "input_tokens") metrics)
                                                   (map #(get % "output_tokens") metrics))))
        feature-actual (get report "actual" {})
        stage-spend (when (number? (get feature-actual "cost_usd"))
                      (get feature-actual "cost_usd"))
        shown-actual (if (seq known-actual) total-actual stage-spend)
        delta (when (and shown-actual (seq known-est)) (- shown-actual total-est))
        counts (frequencies (map #(node-state (get-in report ["status" "nodes"] {})
                                              (get % "id"))
                                 nodes))
        edge-count (reduce + (map #(count (get % "deps")) nodes))]
    {:total-est total-est :known-est (count known-est)
     :total-actual total-actual :shown-actual shown-actual
     :stage-spend stage-spend :actual-status (get feature-actual "cost_status")
     :delta delta
     :total-minutes total-minutes :known-minutes (count known-minutes)
     :total-cost-time total-cost-time :total-fast-time total-fast-time
     :stages stages :tokens tokens :counts counts :edge-count edge-count
     :node-count (count nodes)}))

(defn- result-metric [key value detail cls]
  [:div.metric
   [:div.k key]
   [:div {:class (str "v " (or cls ""))} value]
   [:div.d detail]])

(defn- result-summary [report nodes s]
  (let [status-text (str/join " · " (map (fn [[state n]] (str n " " state))
                                         (sort-by key (:counts s))))]
    [:div.summary
     (result-metric "Expected spend"
                    (if (pos? (:known-est s)) (fmt-usd (:total-est s)) "unavailable")
                    (format "%d/%d nodes priced" (:known-est s) (:node-count s)) nil)
     (result-metric "Measured spend"
                    (if (:shown-actual s) (fmt-usd (:shown-actual s)) "unavailable")
                    (format "%d rollups · status %s" (count (filter :cost-usd (map #(node-metrics report (get % "id")) nodes)))
                            (or (:actual-status s) "unavailable"))
                    "actual")
     (result-metric "Spend deviation"
                    (if (:delta s) (format "%+.4f USD" (:delta s)) "n/a")
                    (if (:delta s) (str "vs " (fmt-usd (:total-est s)) " expected")
                        "needs estimate and actual")
                    (when (:delta s) (if (neg? (:delta s)) "neg" "pos")))
     (result-metric "Estimated serial time"
                    (format "~%dm" (:total-cost-time s))
                    (format "cost profile · fast ~%dm · not parallel wall time"
                            (:total-fast-time s)) nil)
     (result-metric "Measured node time"
                    (if (pos? (:known-minutes s)) (fmt-min (:total-minutes s)) "unavailable")
                    (format "%d nodes with durations" (:known-minutes s)) "actual")
     (result-metric "Graph"
                    (format "%d nodes / %d edges" (:node-count s) (:edge-count s))
                    status-text nil)
     (result-metric "Stage telemetry"
                    (format "%d stages" (:stages s))
                    (format "%d tokens in + out" (:tokens s)) nil)
     (result-metric "Generated"
                    (or (get report "generated_at") "n/a")
                    (str (or (get report "profile") "planning") " profile · "
                         (or (get report "out_dir") "n/a")) nil)]))

(defn- result-graph-svg [report nodes states]
  (let [layers (node-layers nodes)
        w 224, h 104, gx 56, gy 22, pad 24
        layer-keys (map first layers)
        positions (into {}
                        (for [[layer members] layers
                              i (range (count members))
                              :let [li (.indexOf (vec layer-keys) layer)]]
                          [(get (nth members i) "id")
                           {:x (+ pad (* li (+ w gx)))
                            :y (+ pad (* i (+ h gy)))}]))
        width (+ (* 2 pad) (* (count layers) w) (* (max 0 (dec (count layers))) gx))
        max-members (reduce max 1 (map #(count (second %)) layers))
        height (+ (* 2 pad) (* max-members h) (* (max 0 (dec max-members)) gy))
        pos (fn [id] (get positions id))
        state-color {"done" "#c7f464" "failed" "#ff825c" "running" "#82c9ff"
                     "blocked" "#c4a7ff"}]
    [:div.graph-wrap
     [:div.cap "DAG / full dependency map · expected vs measured cost, time and deviation"]
     [:svg {:xmlns "http://www.w3.org/2000/svg" :viewBox (format "0 0 %d %d" width height)
            :width width :height height :role "img"
            :aria-label "Implementation dependency graph"}
      [:defs
       [:marker {:id "rarrow" :markerWidth "8" :markerHeight "8" :refX "7" :refY "4"
                 :orient "auto"}
        [:path {:d "M0,0 L8,4 L0,8 Z" :fill "#526158"}]]]
      (for [node nodes
            dep (get node "deps")
            :let [a (pos dep) b (pos (get node "id"))]
            :when (and a b)]
        [:path.edge {:d (format "M%d,%d C%d,%d %d,%d %d,%d"
                                (+ (:x a) w) (+ (:y a) (/ h 2))
                                (+ (:x a) w 24) (+ (:y a) (/ h 2))
                                (- (:x b) 24) (+ (:y b) (/ h 2))
                                (:x b) (+ (:y b) (/ h 2)))}])
      (for [node nodes
            :let [id (get node "id") p (pos id) m (node-metrics report id)
                  st (node-state states id)]]
        [:g.gn {:transform (format "translate(%d,%d)" (:x p) (:y p))}
         [:rect {:width w :height h :rx "2"}]
         [:text {:class "st" :x (- w 8) :y 15 :text-anchor "end"
                 :fill (get state-color st "#6b7a71")}
          (str/upper-case st)]
         [:text {:class "id" :x 10 :y 20} (if (> (count id) 24) (str (subs id 0 23) "…") id)]
         [:text {:class "m" :x 10 :y 38}
          (let [brief (or (get node "brief") "")]
            (if (> (count brief) 32) (str (subs brief 0 31) "…") brief))]
         [:text {:class "est m" :x 10 :y 55}
          (format "EST %s  C ~%sm F ~%sm"
                  (fmt-usd (:est-usd m))
                  (or (:cost-time m) "?") (or (:fast-time m) "?"))]
         [:text {:class "act m" :x 10 :y 71}
          (format "ACT %s  %s" (fmt-actual m) (fmt-min (:minutes m)))]
         [:text {:class "dev m" :x 10 :y 87}
          (if (:delta-usd m)
            (format "DEV %+.4f USD / %s" (:delta-usd m) (fmt-pct (:percent m)))
            (str "DEV " (or (:dev-status m) "pending")))]
         [:text {:class "m" :x 10 :y 100}
          (str (or (:model m) "model pending") " · " (count (get node "deps")) " deps")]])]]))

(defn- render-result-node [report states {:strs [id brief deps]}]
  (let [saved (get states id)
        state (node-state states id)
        mark (get {"done" "✓" "failed" "×" "blocked" "–" "running" "▶"} state "·")
        m (node-metrics report id)
        dev-class (when (:delta-usd m) (if (neg? (:delta-usd m)) "neg" "pos"))]
    [:li
     [:span {:class state :aria-hidden "true"} mark]
     [:div
      [:strong id]
      [:small (str/join " · "
                        (keep identity
                              [brief
                               (when (seq deps) (str "After " (str/join ", " deps)))
                               (or (get saved "model") (:model m))
                               (get saved "error")]))]]
     [:div.num [:span.lbl "State"] state]
     [:div.num [:span.lbl "Expected"] (fmt-usd (:est-usd m))]
     [:div.num [:span.lbl "Actual"] (if (or (:cost-usd m) (:minutes m))
                                      (str (fmt-min (:minutes m)) " / " (fmt-actual m))
                                      "not measured")]
     [:div.num [:span.lbl "Est. time"]
      (format "~%sm / ~%sm" (or (:cost-time m) "?") (or (:fast-time m) "?"))]
     [:div.num {:class dev-class} [:span.lbl "Deviation"]
      (if (:delta-usd m)
        (str (format "%+.4f USD / " (:delta-usd m)) (fmt-pct (:percent m)))
        (or (:dev-status m) "pending"))]]))

;; Report sections fed by `report/render-report` (gate results, cost-profile
;; grilling, revision lineage).  Each section is omitted when it has nothing
;; to show, so a legacy run renders unchanged.

(defn- gates-section [report]
  (let [gates (dissoc (get report "gate_results") "per_node")
        ran (remove (fn [[_ g]] (= "not_run" (get g "status"))) (sort-by key gates))]
    (when (seq ran)
      [:section.gates
       [:h2 "Gate results"]
       [:ul (for [[name g] ran]
              [:li [:strong name] [:span (str (get g "status"))]
               (when-let [e (get g "error")] [:small (str e)])])]])))

(defn- verification-section [report]
  (let [remarks (seq (judgment/verdict-remarks (get report "verification")))
        {:strs [error] {:strs [status reason commands] :as runs} "check_runs"}
        (get-in report ["status" "verification"])]
    (list
     (when (or error runs)
       [:section.verification
        [:h2 "Verification"]
        [:ul
         (when error [:li [:strong "error"] [:span (str error)]])
         (when runs [:li [:strong "listed commands against the verifier's log"] [:span (str status)]
                     (when reason [:small (str reason)])])
         (for [{:strs [kind command ran]} commands]
           [:li [:strong (str kind " check ran: " ran)] [:span (str command)]])]])
     (when remarks
       [:section.verification
        [:h2 "Verifier remarks"]
        [:ul (for [remark remarks] [:li [:span remark]])]]))))

(defn- grilling-section [report]
  (let [g (get report "grilling")]
    (when (and g (not= "not_run" (get g "status")))
      [:section.grilling
       [:h2 "Cost-profile grilling"]
       [:ul (for [k ["status" "question_count" "judgment" "confidence"
                     "respondent_model" "evidence"]
                  :when (some? (get g k))]
              [:li [:strong k] [:span (str (get g k))]])]])))

(defn- lineage-section [report]
  (let [lineage (get report "revision_lineage")]
    (when (seq lineage)
      [:section.revision-lineage
       [:h2 "Revision lineage"]
       [:ul (for [k (sort (keys lineage))]
              [:li [:strong k]])]])))

(defn- result-html [report]
  (let [nodes (get-in report ["dag" "nodes"] [])
        states (get-in report ["status" "nodes"] {})
        s (result-summary-metrics report nodes)
        summary (concat [(str (:node-count s) (if (= 1 (:node-count s)) " node" " nodes"))
                         (str (:edge-count s) (if (= 1 (:edge-count s)) " edge" " edges"))]
                        (map (fn [[state n]] (str n " " state)) (sort-by key (:counts s))))
        feature-status (get-in report ["feature" "status"])]
    (str (h/html {:mode :html}
                 (h/raw "<!doctype html>")
                 [:html {:lang "en"}
                  [:head [:meta {:charset "utf-8"}]
                   [:meta {:name "viewport" :content "width=device-width, initial-scale=1"}]
                   [:title "DAG result · cost and time report"]
                   [:style (h/raw (result-css))]]
                  [:body
                   [:main
                    [:div.eyebrow "Implementation DAG / static cost & traversal report"]
                    [:h1 (or (get-in report ["dag" "task"]) "DAG result")]
                    [:p.sub (str/join " · " summary)]
                    (when (and feature-status (not= "planned" feature-status))
                      [:p.sub (str "Feature " feature-status)])
                    (result-summary report nodes s)
                    (when (seq nodes) (result-graph-svg report nodes states))
                    (for [[layer members] (node-layers nodes)]
                      [:section
                       [:div.layer-head
                        [:h2 (str "Layer " layer " · " (count members)
                                  (if (= 1 (count members)) " node" " nodes"))]
                        [:span.lbl "State · expected · actual · est. time · deviation"]]
                       [:ul (map #(render-result-node report states %) members)]])
                    (gates-section report)
              (verification-section report)
                    (grilling-section report)
                    (lineage-section report)
                    [:footer
                     [:span (str "Generated " (or (get report "generated_at") "n/a")
                                 " · " (or (get report "profile") "planning") " profile"
                                 " · " (or (get report "out_dir") "n/a"))]
                     [:span "Estimates and actuals are separate · unavailable usage stays unavailable, never zero"]]]]]))))

(defn render-html
  "Write a static DAG results page via the injected filesystem."
  [fs out-dir report & _options]
  (let [dag-dir (str (io/file out-dir "dag"))
        target (str (io/file dag-dir "index.html"))]
    (obs-io/mkdirs! fs dag-dir)
    (obs-io/write-atomic! fs target (result-html report))
    target))

;; ---------------------------------------------------------------------------
;; CLI command handler
;; ---------------------------------------------------------------------------

(defn run
  "Run the render command: [system args] -> exit code.

  Reads the out-dir from --out-dir (defaults to \".\"), calls
  report/render-report with the injected :fs, then renders the HTML."
  [system args]
  (let [out-dir (or (second (drop-while #(not= % "--out-dir") args)) ".")
        fs (:fs system)
        env (:env system)
        profile (or (second (drop-while #(not= % "--profile") args)) "cost")
        report-map (report/render-report fs out-dir profile :env env :clock (:clock system))
        target (render-html fs out-dir report-map :env env)]
    (println (str "HTML: " target))
    0))

(def ^:private cli-spec
  "argparse-equivalent options for `render`."
  {"--profile" {:required true :choices judgment/profiles} "--out-dir" {:required true} "--routing" {}})

(defn command
  "CLI handler entry point: [system args] -> exit code.  Rejects unknown,
  missing-required, and out-of-choice arguments with exit 2, as argparse does."
  [system args]
  (run system (cli-args/canonical "render" cli-spec args)))

(defn render-graph
  "Write the interactive graph entry point into an output directory."
  [system out-dir]
  (let [template (read-template (:fs system) (:env system))
        store (run-store/run-store system out-dir)
        manifest (run-store/load-manifest system store)
        graph-state (graph/state {:store store :system system})
        base (report/render-report (:fs system) out-dir "cost" :env (:env system) :clock (:clock system))
        report (merge base (select-keys graph-state ["dag" "routing"])
                      {"live" "graph"
                       "revision_id" (get graph-state "revision_id")
                       "status" {"nodes" {}}
                       "graph_history" (into {} (for [[id pass] (get manifest "passes" {})]
                                                   [id (get pass "markdown" {})]))})
        data (build-payload report)
        html (str/replace template "\"__DAG_REPORT__\"" data)
        dag-dir (str (io/file out-dir "dag"))
        target (str (io/file dag-dir "live.html"))]
    (obs-io/mkdirs! (:fs system) dag-dir)
    (obs-io/write-atomic! (:fs system) target html)
    target))
