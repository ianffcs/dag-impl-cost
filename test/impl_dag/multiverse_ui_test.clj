(ns impl-dag.multiverse-ui-test
  (:require [charm.ansi.width :as w]
            [charm.message :as msg]
            [clojure.string :as str]
            [clojure.test :refer [deftest is testing]]
            [impl-dag.multiverse-ui :as ui]
            [impl-dag.review :as review]))

(def dag
  {"task" "game UI"
   "nodes" [{"id" "root" "brief" "root" "deps" [] "writes" []}
            {"id" "left" "brief" "left" "deps" ["root"] "writes" []}
            {"id" "right" "brief" "right" "deps" ["root"] "writes" []}
            {"id" "check" "brief" "check" "deps" ["left" "right"] "writes" []
             "direction" "backward"}]})

(def routing
  {"dispatch_mode" "serial" "verification_model" "audit"
   "decisions" (into {} (for [id ["root" "left" "right" "check"]]
                          [id {"needs_plan" false "exec_model" "worker"
                               "time_estimates" {"cost" 5 "fast" 5}
                               "cost_estimate" {"status" "estimated" "usd" 0.1 "basis" "test"}}]))})

(defn- model [] (review/review-model dag routing "root"))

(deftest fold-while-walking-preserves-locality-and-shows-signature
  (let [folded (ui/update-ui (model) (msg/key-press " "))
        rendered (ui/render folded)]
    (is (= "root" (:selected folded)))
    (is (= #{"root"} (:collapsed folded)))
    (is (= ["root"] (ui/visible-ids folded)))
    (is (str/includes? rendered "[f*] root [fffb]"))
    (let [expanded (ui/update-ui folded (msg/key-press " "))]
      (is (= #{} (:collapsed expanded)))
      (is (= "root" (:selected expanded))))))

(deftest travel-tabs-zoom-and-controls-are-local-state
  (let [down (ui/update-ui (model) (msg/key-press :down))
        parent (ui/update-ui down (msg/key-press :left))
        paths (ui/update-ui down (msg/key-press "4"))
        zoomed (ui/update-ui down (msg/key-press "+"))
        focused (ui/update-ui down (msg/key-press "]"))
        adjusted (ui/update-ui focused (msg/key-press "."))]
    (is (= "left" (:selected down)))
    (is (= "root" (:selected parent)))
    (is (= :paths (:view-tab paths)))
    (is (str/includes? (ui/render paths) "Pareto") "path ranking is labeled in the view")
    (is (= 1.25 (:zoom zoomed)))
    (is (= 1 (:control-focus focused)))
    (is (< 0.60 (get-in adjusted [:controls "cost_weight"]))))
  (doseq [[index tab] (map-indexed vector ui/tabs)]
    (testing (str "tab " tab)
      (let [next (ui/update-ui (model) (msg/key-press (str (inc index))))]
        (is (= tab (:view-tab next)))
        (is (string? (ui/render next)))))))

(deftest narrow-layout-keeps-selected-tensor
  (let [narrow (assoc (model) :width 80)]
    (is (str/includes? (ui/render narrow) "T = [Ps"))
    (is (str/includes? (ui/render narrow) "Node-local tensor"))))

;; ---------------------------------------------------------------------------
;; Styled-line seam: the view returns semantic spans, adapters draw them

(defn- key-event [k]
  {:type :key-press :key k :alt false :ctrl false :shift false})

(defn- contains-segment?
  "Deep search for a [token text] span satisfying `pred` anywhere in `coll`."
  [pred coll]
  (some (fn [x]
          (cond
            (and (vector? x) (= 2 (count x)) (keyword? (first x))) (pred x)
            (sequential? x) (contains-segment? pred x)
            :else false))
        coll))

(deftest render-lines-exposes-semantic-spans
  (let [frame (ui/render-lines (model))]
    (is (some #{[:node/id "root"]} (first (:right frame)))
        "the selected node id is a semantic span")
    (let [tensor-line (some #(when (and (sequential? %) (some #{"T = [Ps "} %)) %)
                            (:left frame))]
      (is (some? tensor-line))
      (is (contains-segment? #(= :value/estimated (first %)) tensor-line)
          "tensor values are estimated-value spans"))
    (is (some #{[:tab/active "1 graph"]} (:tabs frame))
        "the active tab is highlighted as a span")))

(deftest terminal-adapter-colours-spans-and-strips-back-to-plain
  (let [narrow (assoc (model) :width 80)
        plain (ui/render narrow)
        terminal (ui/render-terminal narrow :true-color)]
    (is (not (str/includes? plain "\u001b[")))
    (is (str/includes? terminal "\u001b[")
        "the terminal adapter emits ANSI escapes")
    (is (= plain (w/strip-ansi terminal))
        "with escapes stripped the terminal frame equals the plain frame"))
  ;; tall models keep the whole detail pane, so degradation is byte-exact;
  ;; at real terminal heights the detail pane is a scrollable window instead
  (let [tall (assoc (model) :height 100)]
    (is (= (ui/render tall) (ui/render-terminal tall :ascii))
        "the :ascii profile degrades to the plain frame")
    (is (= (ui/render tall) (w/strip-ansi (ui/render-terminal tall :ansi)))
        "the 16-colour profile strips back to the plain frame")))

(deftest keymap-drives-the-watch-gate-and-the-footer
  ;; single property over the table: no paid or mutating action is
  ;; reachable in read-only watch mode, and every watch-reachable binding
  ;; is navigation or quit
  (is (every? #(not (:watch? %)) (filter #(or (:paid? %) (= :reject (:action %))) ui/keymap)))
  (is (every? #(not (:watch? %)) (filter :paid? ui/keymap)))
  (is (every? #(contains? (:contexts %) :nav) (filter :watch? ui/keymap)))
  (let [out (ui/render (model))]
    (is (str/includes? out "Space fold · v view"))
    (is (not (str/includes? out "acc/min"))
        "the drifted m label is gone; the footer comes from the table")))

(deftest watch-stays-read-only-with-live-status
  (let [model (assoc (model) :watch? true
                     :runtime-control {"requested_state" "paused"
                                       "observed_state" "paused"
                                       "control_version" 1
                                       "acknowledged_version" 1})
        state {:model model :status :review}]
    (doseq [key ["a" "f" "b"]]
      (let [[updated command] (review/update-review state (msg/key-press key))]
        (is (nil? command) key)
        (is (= model (:model updated)) key)
        (is (= :review (:status updated)) key)
        (is (str/includes? (:message updated) "read-only") key)
        (is (str/includes? (:message updated) "OMH") key)))
    (let [rendered (ui/render model)]
      (is (str/includes? rendered "paused"))
      (is (str/includes? rendered "controls via OMH session")))))

(deftest page-keys-scroll-the-detail-pane
  (let [short (assoc (model) :height 12)]
    (is (zero? (:detail-offset short)))
    (let [paged (ui/update-ui short (key-event :page-down))]
      (is (pos? (:detail-offset paged)))
      (is (zero? (:detail-offset (ui/update-ui paged (key-event :page-up)))))
      (is (zero? (:detail-offset (ui/update-ui paged (msg/key-press :down))))
          "changing selection resets the scroll offset"))
    ;; the legacy :pagedown keyword and the mouse wheel scroll too
    (is (pos? (:detail-offset (ui/update-ui short (msg/key-press :pagedown)))))
    (is (= 3 (:detail-offset (ui/update-ui short {:type :mouse :action :wheel-down
                                                  :button :none :x 0 :y 0}))))))

(deftest resize-reclamps-graph-and-detail-viewports
  (let [scrolled (-> (assoc (model) :height 12 :node-offset 99 :detail-offset 99)
                     (ui/update-ui (key-event :page-down)))
        resized (ui/update-ui scrolled {:type :window-size :width 40 :height 8})]
    (is (= 40 (:width resized)))
    (is (= 8 (:height resized)))
    (is (<= 0 (:node-offset resized)))
    (is (= 0 (:detail-offset resized)))
    (is (some #{(:selected resized)} (ui/visible-ids resized)))))

(deftest cost-tab-renders-the-selected-node-projection
  (let [row {:idea "game UI" :node "root" :models ["worker"] :runs 1 :attempts 1
             :input-tokens 10 :output-tokens 2 :elapsed-ms 1500 :output-tokens-per-second 1.3333333333333333
             :repricing {:status :complete :actual-usd 0.5 :premium-usd 3.0 :avoided-usd 2.5
                         :coverage {:priced 1 :total 1} :unpriced []}
             :matched nil}
        center (fn [m] (str/join "\n" (map #(if (string? %) % (pr-str %))
                                           (flatten (:center (ui/render-lines m))))))]
    (testing "the selected node's row is shown on the cost tab"
      (let [text (center (assoc (model) :view-tab :cost :cost-projection [row]))]
        (is (str/includes? text "Cost: game UI / root"))
        (is (str/includes? text "avoided +$2.5000 (complete 1/1)"))))
    (testing "no row for the selected node says so"
      (is (str/includes? (center (assoc (model) :view-tab :cost :cost-projection [(assoc row :node "left")]))
                         "Cost: no projection")))))
