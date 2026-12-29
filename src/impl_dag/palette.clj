(ns impl-dag.palette
  "Semantic colour tokens shared by the Multiverse TUI and the HTML result page.

  One answer to \"what colour is failed\": every consumer (terminal adapter,
  CSS generator) reads this map.  Hex values are the ones the HTML result
  page already used, so both UIs stay in sync."
  (:require [charm.style.color :as color]
            [charm.style.core :as style]
            [clojure.string :as str]))

;; token -> style attributes.  Colours stay hex strings here so the CSS
;; generator can emit them verbatim and the terminal adapter can downgrade
;; them through charm's colour profiles.
(def ^:private specs
  {:status/done       {:fg "#8fe2a2"}
   :status/failed     {:fg "#ff9c9f"}
   :status/running    {:fg "#ffd48b"}
   :status/blocked    {:fg "#c9a0ff"}
   :status/pending    {:fg "#8a94a6"}
   :value/measured    {:fg "#8fe2a2"}
   :value/estimated   {:fg "#bac3d0" :italic true}
   :value/unavailable {:fg "#8a94a6" :italic true}
   :node/id           {:fg "#a5def0" :bold true}
   :tab/active        {:fg "#a5def0" :bold true}
   :action/paid       {:fg "#ff9c9f" :bg "#3a1f22"}
   :mode/read-only    {:fg "#ffd0d2" :bg "#5a2a2e"}})

(def tokens
  "The set of semantic tokens the palette knows about."
  (set (keys specs)))

(def status-tokens
  "Run-status word (as returned by multiverse-ui/watch-status and the HTML
  page's node-state) -> palette token."
  {"done" :status/done
   "running" :status/running
   "failed" :status/failed
   "blocked" :status/blocked
   "pending" :status/pending})

(defn style-for
  "charm style map for `token`, with colours downgraded to `profile`
  (:ascii :ansi :ansi256 :true-color).  :ascii means no styling at all."
  ([token] (style-for token :true-color))
  ([token profile]
   (if (= :ascii profile)
     (style/style)
     (when-let [{:keys [fg bg bold italic]} (get specs token)]
       (cond-> {}
         fg (assoc :fg (color/downgrade-color (color/hex fg) profile))
         bg (assoc :bg (color/downgrade-color (color/hex bg) profile))
         bold (assoc :bold true)
         italic (assoc :italic true))))))

(defn status-token
  "Palette token for a run-status word, e.g. \"failed\" -> :status/failed."
  [status]
  (get status-tokens status))

(defn- css-decls
  [token]
  (when-let [{:keys [fg bg bold italic]} (get specs token)]
    (let [decls (cond-> []
                  fg (conj (str "color:" fg))
                  bg (conj (str "background-color:" bg))
                  bold (conj "font-weight:bold")
                  italic (conj "font-style:italic"))]
      (when (seq decls)
        (str (name token) "{" (str/join ";" decls) "}")))))

(defn css-classes
  "CSS class rules for tokens whose name is namespaced (e.g.
  :status/done -> .done{...}), suitable for the result page's <style>."
  [token-seq]
  (apply str (keep #(when-let [rule (css-decls %)] (str "." rule)) token-seq)))
