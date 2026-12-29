(ns impl-dag.split-lineage
  "Pure/store functions for the manifest splits ledger.

  A *split-lineage entry* records that a DAG node was replaced by a set of
  children (a split).  Entries are locked-appended to the manifest's \"splits\"
  vector.  An entry is *live* when its `revision_parent` matches an activated
  revision's `activated_parent` AND that revision's DAG no longer contains the
  entry's parent node.

  Public API:
    record!, record-outcome!   — locked store writes, [system store ...]
    activated?, live-entries   — pure queries over a manifest
    lineage-depth, inherited-root, completion-entry — derived queries
    ledger-update!, splits, summary — ledger helpers matching auto-split"
  (:require [clojure.string :as str]
            [impl-dag.revisions :as revisions]
            [impl-dag.run-store :as store]))

;; ---------------------------------------------------------------------------
;; Helpers

(defn- dedupe-key
  "The identity key for deduplication: source + parent + revision-parent +
  sorted children.  Two entries with the same key are considered identical."
  [entry]
  [(get entry "source") (get entry "parent") (get entry "revision_parent")
   (vec (sort (get entry "children")))])

(defn- manifest-splits [manifest]
  (vec (get manifest "splits")))

;; ---------------------------------------------------------------------------
;; Node helpers shared by the breaking gate and recovery

(defn obligations
  "The parent's enumerated obligations: its \"obligations\" list, else the
  bullet/numbered lines of its brief."
  [node]
  (let [declared (get node "obligations")]
    (if (and (sequential? declared) (seq declared) (every? string? declared))
      (vec declared)
      (into [] (keep #(second (re-matches #"\s*(?:[-*]|\d+[.)])\s+(.+?)\s*" %)))
            (str/split-lines (str (get node "brief")))))))

(defn final-child
  "The id of the terminal child: the one no sibling depends on."
  [children]
  (let [internal (into #{} (mapcat #(get % "deps")) children)]
    (some #(when-not (internal (get % "id")) (get % "id")) children)))

(def ^:private dead-status #{"refused" "rejected"})

;; ---------------------------------------------------------------------------
;; Store writes

(defn record!
  "Locked append of a split-lineage entry to the manifest.  Defaults \"id\"
  (split-N-parent) and \"status\" (\"proposed\").

  Idempotent: if an entry with the same source, parent, revision-parent and
  sorted children already exists, nothing is appended and that existing entry
  is returned.  Otherwise the stored entry is returned."
  [system store entry]
  (let [stored (volatile! nil)]
    (store/update! system store
                   (fn [manifest]
                     (let [entries (manifest-splits manifest)
                           existing (some #(when (= (dedupe-key entry) (dedupe-key %)) %) entries)]
                       (if existing
                         (do (vreset! stored existing) manifest)
                         (let [e (cond-> entry
                                   (nil? (get entry "id"))
                                   (assoc "id" (str "split-" (count entries) "-" (get entry "parent")))
                                   (nil? (get entry "status")) (assoc "status" "proposed"))]
                           (vreset! stored e)
                           (assoc manifest "splits" (conj entries e)))))))
    @stored))

(defn record-outcome!
  "Locked append of a refused/rejected split-lineage entry.

  These entries carry a status of \"refused\" or \"rejected\" and are never
  live.  They are NOT deduplicated (each refusal/rejection is distinct)."
  [system store entry]
  (store/update! system store (fn [m] (update m "splits" (fnil conj []) entry)))
  entry)

;; ---------------------------------------------------------------------------
;; Activation queries

(defn activated?
  "PURE.  True iff the entry is not refused/rejected and some revision in the
  manifest's \"revisions\" has `activated_parent` equal to the entry's
  `revision_parent` AND that revision's DAG contains every child of the entry
  but NOT the entry's parent.  Only activated revisions are listed, so a
  revision without `activated_parent` (older manifests) falls back to its
  bundle `parent`.  Derived from activation, so a failed
  activation (CAS, digest, rejected review) never leaves a live entry."
  [manifest entry]
  (let [revision-parent (get entry "revision_parent")
        children (get entry "children")
        parent (get entry "parent")]
    (boolean
     (and (not (dead-status (get entry "status")))
          (seq children)
          (some (fn [rev]
                  (and (= revision-parent (get rev "activated_parent" (get rev "parent")))
                       (let [node-ids (set (map #(get % "id") (get-in rev ["dag" "nodes"])))]
                         (and (every? node-ids children)
                              (not (contains? node-ids parent))))))
                (get manifest "revisions"))))))

;; ---------------------------------------------------------------------------
;; Derived queries

(defn live-entries
  "Entries whose split was activated (see `activated?`), in ledger order."
  [manifest]
  (filterv #(activated? manifest %) (manifest-splits manifest)))

(defn lineage-depth
  "How many LIVE splits led to `node-id` (a child of a split has depth 1)."
  [manifest node-id]
  (let [live (live-entries manifest)]
    (loop [id node-id depth 0 seen #{}]
      (if-let [entry (when-not (seen id)
                       (some #(when (some #{id} (get % "children")) %) (rseq live)))]
        (recur (get entry "parent") (inc depth) (conj seen id))
        depth))))

(defn inherited-root
  "The root a split of `node` must keep covering, with resolved
  \"obligations\".  When `node` is the final child of a live split, that
  split's root is inherited (so splitting a final child again keeps the
  original obligations); otherwise the root is `node` itself."
  [manifest node]
  (let [node-id (get node "id")
        prior (some #(when (some #{node-id} (get % "children")) %)
                    (rseq (live-entries manifest)))
        root (or (when (and prior (= node-id (get prior "final"))) (get prior "root"))
                 (select-keys node ["id" "brief" "writes" "test_command" "obligations"]))]
    (assoc root "obligations" (obligations root))))

(defn completion-entry
  "The latest live split entry whose `final` equals `node-id`, but only when
  `node-id` is present in the active revision's DAG.  Returns nil otherwise."
  [manifest node-id]
  (let [active-id (revisions/active-id manifest)
        active (some #(when (= active-id (get % "id")) %) (get manifest "revisions"))
        dag-node-ids (set (map #(get % "id") (get-in active ["dag" "nodes"])))]
    (when (contains? dag-node-ids node-id)
      (some #(when (= node-id (get % "final")) %) (rseq (live-entries manifest))))))

;; ---------------------------------------------------------------------------
;; Ledger helpers (same API as auto-split)

(defn ledger-update!
  "Locked update of a single split entry by id."
  [system store entry-id f]
  (store/update! system store
                 (fn [m]
                   (update m "splits"
                           (fn [entries]
                             (mapv #(if (= entry-id (get % "id")) (f %) %) (or entries [])))))))

(defn splits
  "All split entries from a manifest, as a vector."
  [manifest]
  (manifest-splits manifest))

(defn summary
  "Compact per-split summary including the auto-split keys plus \"source\"
  and derived \"activated\"."
  [manifest]
  (let [live (set (map #(get % "id") (live-entries manifest)))]
    (mapv (fn [e]
            (let [base (select-keys e ["id" "parent" "children" "status" "model" "review"
                                       "routing_source" "usage" "reason" "completion_checks"
                                       "completed"])]
              (assoc base "source" (get e "source")
                     "activated" (contains? live (get e "id")))))
          (manifest-splits manifest))))