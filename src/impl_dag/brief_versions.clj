(ns impl-dag.brief-versions
  "Candidate 1 (architecture review): the brief is a versioned document.

  One Feature run owns an append-only Brief version chain: every accepted
  wording of the feature brief is an entry, and rephrasing the task for
  The judgment model appends version n+1 and bumps the current pointer instead of
  evicting the run into a fresh OUT_DIR (which would drop prediction,
  routing and review state).  The judgment model may attach a rationale string to the
  new version.

  The chain is durable as the additive \"brief_versions\" manifest key
  (A3: additive keys only; every pre-existing key keeps its meaning and
  the brief digest is untouched).  This namespace owns the document and
  its pure transitions; impl-dag.plan decides when a rephrase happened
  and persists through run-store/update!."
  (:require [clojure.string :as str]))

(defn new-chain
  "A fresh chain for `feature-id` whose first version freezes `text`."
  [feature-id text]
  (when-not (and (string? text) (not (str/blank? text)))
    (throw (ex-info "brief version text must be a non-blank string" {:text text})))
  {"feature_id" feature-id
   "versions" [{"version" 1 "text" text "rationale" nil}]
   "current" 1})

(defn chain-feature-id
  "The Feature identity this chain belongs to."
  [chain]
  (get chain "feature_id"))

(defn versions
  "The version entries in append order.  Append-only: never mutated in place."
  [chain]
  (get chain "versions"))

(defn current-version
  "The version number the current pointer selects."
  [chain]
  (get chain "current"))

(defn current-entry
  "The version entry the current pointer selects."
  [chain]
  (some #(when (= (current-version chain) (get % "version")) %)
        (versions chain)))

(defn current-text
  "The wording of the current version: the run's live brief."
  [chain]
  (some-> (current-entry chain) (get "text")))

(defn append-version
  "Append version n+1 with `text` and an optional judgment-model `rationale`, bumping
  the current pointer.  Append-only: earlier versions are never rewritten.
  Throws when `text` is blank or equals the current version's text — that
  is not a rephrase."
  ([chain text]
   (append-version chain text nil))
  ([chain text rationale]
   (when-not (and (string? text) (not (str/blank? text)))
     (throw (ex-info "brief version text must be a non-blank string" {:text text})))
   (when (and (some? rationale) (not (string? rationale)))
     (throw (ex-info "brief version rationale must be a string or nil" {:rationale rationale})))
   (when (= text (current-text chain))
     (throw (ex-info "new brief version must differ from the current version"
                     {:version (current-version chain)})))
   (let [n (inc (long (current-version chain)))]
     (-> chain
         (update "versions" conj {"version" n "text" text "rationale" rationale})
         (assoc "current" n)))))

(defn- valid-entry? [entry]
  (and (map? entry)
       (integer? (get entry "version"))
       (pos? (get entry "version"))
       (string? (get entry "text"))
       (or (nil? (get entry "rationale")) (string? (get entry "rationale")))))

(defn from-manifest
  "The persisted chain under the additive \"brief_versions\" manifest key,
  or nil when the run predates versioning.  A malformed chain is a hard
  error: planning must not silently proceed on corrupted brief history."
  [manifest]
  (let [chain (get manifest "brief_versions")]
    (when (some? chain)
      (when-not (and (map? chain)
                     (string? (get chain "feature_id"))
                     (vector? (get chain "versions"))
                     (seq (get chain "versions"))
                     (every? valid-entry? (get chain "versions"))
                     (integer? (get chain "current"))
                     (some #(= (get chain "current") (get % "version"))
                           (get chain "versions")))
        (throw (ex-info "invalid brief version chain in run manifest" {:chain chain})))
      chain)))

(defn to-manifest
  "Persist `chain` under the additive \"brief_versions\" key."
  [manifest chain]
  (assoc manifest "brief_versions" chain))


;; ---------------------------------------------------------------------------
;; Node history — per-node refinement records, independent of the Feature
;; brief_versions chain.  Additive manifest key "node_history".
;; ---------------------------------------------------------------------------

(defn new-node-history
  "A fresh node history entry for `node-id` with the initial `text` as the
  first record.  The node's own brief is versioned independently from the
  Feature brief_versions chain."
  [node-id text]
  (when-not (and (string? text) (not (str/blank? text)))
    (throw (ex-info "node history text must be a non-blank string" {:text text})))
  {"node_id" node-id
   "records" [{"version" 1 "text" text "rationale" nil}]})

(defn node-history-records
  "The refinement records for `node-id` from the manifest's \"node_history\"
  additive key, or nil when no node history exists."
  [manifest node-id]
  (some #(when (= node-id (get % "node_id")) (get % "records"))
        (get manifest "node_history")))

(defn current-node-text
  "The text of the latest refinement record for `node-id`, or nil."
  [manifest node-id]
  (let [records (node-history-records manifest node-id)]
    (when (seq records)
      (get (last records) "text"))))

(defn append-node-refinement
  "Append a refinement record for `node-id` with `text` and optional
  `rationale`.  Returns the updated manifest (does not persist).  The
  Feature brief_versions chain is never touched."
  [manifest node-id text & [rationale]]
  (when-not (and (string? text) (not (str/blank? text)))
    (throw (ex-info "node refinement text must be a non-blank string" {:text text})))
  (when (and (some? rationale) (not (string? rationale)))
    (throw (ex-info "node refinement rationale must be a string or nil" {:rationale rationale})))
  (let [existing (some #(when (= node-id (get % "node_id")) %) (get manifest "node_history"))
        new-entry {"version" (if existing (inc (long (get (last (get existing "records")) "version"))) 1)
                   "text" text
                   "rationale" rationale}]
    (if existing
      (let [updated (update existing "records" conj new-entry)]
        (update manifest "node_history"
                (fn [hist]
                  (mapv (fn [h] (if (= node-id (get h "node_id")) updated h)) hist))))
      (update manifest "node_history"
              (fnil conj [])
              {"node_id" node-id "records" [new-entry]}))))
