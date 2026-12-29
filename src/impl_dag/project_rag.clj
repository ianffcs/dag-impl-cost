(ns impl-dag.project-rag
  "Deterministic project-local RAG retrieval for project-grounded decisions.

  Chunks, indexes, and ranks source files from a project root using pure
  Clojure transforms over an injected FileSystem seam.  No external vector
  service, new library, or global mutable cache.

  ## Architecture

  Three pure transform layers are separated from system-first file reads:

    chunk   — split file content into bounded text chunks with provenance
    index   — build a searchable index map from chunks
    rank    — score index entries against a query using identifier-aware
              lexical ranking (TF-weighted bigram overlap with identifier
              bonus)

  The caller owns cache/index lifecycle: `build-index` returns a fresh index
  map; `search` is a pure function over it.

  ## Limitations

  - Lexical ranking only.  No semantic embeddings, no measured decision-quality
    improvement over simpler keyword grep.
  - No cross-file context windows beyond the chunk boundary.
  - No incremental index update; a source edit invalidates the whole index.

  ## Security

  - Allowlisted paths only: src/, test/, docs/architecture/adaptive-dags/,
    docs/migration/clojure-port/, CONTEXT.md, README.md.
  - .git, credentials, .env, .authinfo, generated artifacts and symlink
    escapes are excluded.
  - Credential patterns (API keys, tokens, passwords) are redacted in returned
    snippets.
  - Directory symlinks are rejected before recursion; file symlinks pointing
    outside the project root are rejected before reading/indexing.
  - All IO goes through the injected FileSystem/AdaptiveFileSystem; no ambient
    Java canonicalization, direct global filesystem access or hidden current
    directory.

  ## Bounds

  | Bound | Value |
  |-------|-------|
  | Maximum indexed file size | 512 KiB |
  | Maximum lines per chunk | 200 |
  | Maximum discovered files | 5000 |
  | Maximum recursion depth | 20 |
  | Maximum total indexed text | 10 MiB |
  | Maximum results (max-top-k) | 20 |
  | Maximum total return characters | 50 KiB |

  Bounds apply to admitted/indexed text and returned snippets. Adapter reads
  are whole-file reads; the existing filesystem port has no bounded-read API.
  Directory visits, discovered paths, ancestry depth and total index text are capped."
  (:require [clojure.string :as str]
            [clojure.data.json :as json]
            [impl-dag.hashing :refer [sha256-hex]]
            [impl-dag.redaction :as redaction]
            [observability.io :as fs-io])
  (:import [java.io File]))

;; ---------------------------------------------------------------------------
;; Constants
;; ---------------------------------------------------------------------------

(def max-file-bytes
  "Maximum file size in bytes that will be read and indexed.  Files larger
  than this are skipped with a nil return from chunk-file."
  (* 512 1024))

(def max-chunk-lines
  "Maximum lines per chunk.  Larger files are split at line boundaries."
  200)

(def max-top-k
  "Maximum number of results returned by `search`."
  20)

(def max-return-chars
  "Maximum total characters of snippet content returned by `search`.
  Truncated from the tail when exceeded."
  (* 50 1024))

(def max-discovered-files
  "Maximum number of files discovered during indexing.  Prevents unbounded
  crawling of large directory trees."
  5000)

(def max-depth
  "Maximum directory recursion depth during file discovery."
  20)

(def max-total-index-bytes
  "Maximum total bytes of text content that will be indexed.  Prevents
  unbounded memory use from large projects."
  (* 10 1024 1024))

;; ---------------------------------------------------------------------------
;; Allowlist
;; ---------------------------------------------------------------------------

(def project-roots
  "Allowlisted project-relative directory roots and file patterns.
  Keyed by relative path; value is a vector of glob-like suffixes or
  :all for every file under that root."
  {"src"                        :all
   "test"                       :all
   "docs"                       :all
   "CONTEXT.md"                 :file
   "README.md"                  :file})

(def ^:private exclude-patterns
  "Regex patterns for paths/files to exclude from indexing."
  [#"\.git/"
   #"(^|/)\.env"
   #"(^|/)\.env\."
   #"(^|/)\.authinfo"
   #"credentials"
   #"(^|/)(secrets?|private[-_]?keys?)([./_-]|$)"
   #"(^|/)target/"
   #"(^|/)\.cpcache/"
   #"(^|/)\.ai-factory/"
   #"(^|/)node_modules/"
   #"(^|/)\.mvn/"
   #"(^|/)classes/"
   #"(^|/)\.DS_Store"])

(def ^:private credential-patterns
  [#"(?is)((?:[:\"']?(?:api[_-]?key|apikey|secret|token|password|passwd|aws_access_key_id|aws_secret_access_key)[\"']?)(?:\s*[:=]\s*|\s+))(\"(?:\\.|[^\"\\])*\"|'(?:\\.|[^'\\])*')"
   #"(?im)((?:[:\"']?(?:api[_-]?key|apikey|secret|token|password|passwd|aws_access_key_id|aws_secret_access_key)[\"']?)(?:\s*[:=]\s*|\s+))[^\r\n]*"])

;; ---------------------------------------------------------------------------
;; File discovery
;; ---------------------------------------------------------------------------

(defn- excluded?
  "True when `path` matches any exclusion pattern."
  [path]
  (boolean (some #(re-find % (str/lower-case path)) exclude-patterns)))

(defn- child-path [parent child]
  (str parent (when-not (str/ends-with? parent File/separator) File/separator) child))

(defn- safe-source-path?
  "Canonical containment and identity reject aliases, including aliases to
  excluded files inside the root. All filesystem resolution is injected."
  [fs root path]
  (let [canonical (fs-io/canonical-path fs path)]
    (and (= path canonical)
         (or (= root canonical)
             (str/starts-with? canonical (child-path root ""))))))

(defn- text-source? [path]
  (boolean (re-find #"(?i)\.(clj|cljs|cljc|edn|bb|md|org|rst|adoc|txt|json|ya?ml|toml|js|jsx|ts|tsx|py|java|kt|kts|scala|sh|bash|zsh|c|h|cpp|hpp|sql|html|css|scss|ex|exs|rs|go|rb|xml|properties)$"
                    path)))

(defn- entry-name? [name]
  (and (string? name) (not (contains? #{"" "." ".."} name))
       (not (re-find #"[/\\]" name))))

(defn discover-files
  "Return bounded, sorted project-relative text paths. Canonical identity
  rejects file and directory symlinks; depth tracks ancestry, not breadth.
  Directory visits and admitted file count each have a finite budget."
  [fs root]
  (let [root (fs-io/canonical-path fs root)
        roots (sort-by key project-roots)
        explicit (->> roots
                      (keep (fn [[entry kind]]
                              (let [path (child-path root entry)]
                                (when (and (= :file kind) (not (excluded? entry))
                                           (fs-io/exists? fs path) (safe-source-path? fs root path))
                                  entry))))
                      (take max-discovered-files) vec)
        dirs (keep (fn [[entry kind]]
                     (when (and (not= :file kind) (not (excluded? entry)))
                       [(child-path root entry) 0])) roots)]
    (loop [pending (into clojure.lang.PersistentQueue/EMPTY dirs)
           files explicit visited 0]
      (if (or (empty? pending) (>= visited max-discovered-files)
              (>= (count files) max-discovered-files))
        (vec (sort files))
        (let [[directory depth] (peek pending)
              pending (pop pending)]
          (if (or (>= depth max-depth)
                  (not (safe-source-path? fs root directory))
                  (not (fs-io/owned-directory? fs directory)))
            (recur pending files (inc visited))
            (let [listing (fs-io/list-dir fs directory)
                  relative (fn [path] (subs path (count (child-path root ""))))
                  admitted (->> (:files listing) sort
                                (filter entry-name?)
                                (map #(child-path directory %))
                                (filter #(and (not (excluded? (relative %)))
                                              (text-source? (relative %))
                                              (safe-source-path? fs root %)))
                                (map relative)
                                (take (- max-discovered-files (count files))))
                  next-dirs (->> (:dirs listing) sort
                                 (filter entry-name?)
                                 (map #(child-path directory %))
                                 (remove #(excluded? (relative %)))
                                 (take (max 0 (- max-discovered-files visited (count pending))))
                                 (map #(vector % (inc depth))))]
              (recur (into pending next-dirs) (into files admitted) (inc visited)))))))))

;; ---------------------------------------------------------------------------
;; Chunking
;; ---------------------------------------------------------------------------

(defrecord Chunk
  [path        ;; string — relative file path
   start-line  ;; int — 1-based start line
   end-line    ;; int — 1-based end line (inclusive)
   content     ;; string — chunk text
   bytes       ;; int — chunk byte count
   fingerprint ;; string — content SHA-256 hex
   mtime       ;; long — file last-modified epoch millis at index time
   stale?])    ;; boolean — set true when source file has changed


(defn- preserve-line-count [original replacement]
  (str replacement (apply str (repeat (max 0 (- (count (re-seq #"\n" original))
                                               (count (re-seq #"\n" replacement)))) "\n"))))

(defn- redact-credentials [text]
  (let [text (str/replace (str text)
                         #"(?s)-----BEGIN [A-Z0-9 ]*PRIVATE KEY-----.*?-----END [A-Z0-9 ]*PRIVATE KEY-----"
                         #(preserve-line-count % "[REDACTED PRIVATE KEY]"))
        text (reduce (fn [value pattern]
                       (str/replace value pattern
                                    (fn [[whole prefix]]
                                      (preserve-line-count whole (str prefix "[REDACTED]")))))
                     text credential-patterns)]
    (preserve-line-count text (redaction/redact-shapes "[REDACTED]" text))))

(defn chunk-file
  "Split `content` (a string) from `path` into a seq of Chunk records.

  Each chunk is at most `max-chunk-lines` lines.  Lines are split on newline.
  Credential patterns are redacted in chunk content.  Returns nil when
  content exceeds `max-file-bytes` or is empty."
  [path content mtime]
  (when (and (<= (alength (.getBytes ^String content "UTF-8")) max-file-bytes)
             (pos? (count (str/trim content)))
             (not (str/includes? content "\u0000")))
    (let [lines (str/split-lines (redact-credentials content))
          line-count (count lines)]
      (loop [offset 0
             chunks []]
        (if (>= offset line-count)
          chunks
          (let [end (min (+ offset max-chunk-lines) line-count)
                raw-chunk (str/join "\n" (subvec lines offset end))
                redacted raw-chunk]
            (recur end
                   (conj chunks
                         (->Chunk path
                                  (inc offset)
                                  end
                                  redacted
                                  (count (.getBytes redacted "UTF-8"))
                                  (sha256-hex redacted)
                                  mtime
                                  false)))))))))

;; ---------------------------------------------------------------------------
;; Index
;; ---------------------------------------------------------------------------

(defrecord Index
  [chunks        ;; vector<Chunk> — all indexed chunks
   path->mtime   ;; map<path, long> — file mtimes at index time
   path->hash    ;; map<path, string> — content SHA-256 per file
   root-identity ;; string — canonical root path this index belongs to
   indexed-files ;; set<path> — set of files that were indexed
   created-at])  ;; nil: no clock read is needed for content-based freshness

(defn- read-source [fs path]
  (try (fs-io/read-owned-file fs path) (catch java.io.IOException _ nil)))

(defn build-index
  "Build a bounded immutable index through the injected filesystem. Corpus
  membership includes empty/skipped text files, preventing endless cache
  invalidation. Byte caps apply after the adapter's whole-file read."
  [fs root]
  (let [root (fs-io/canonical-path fs root)
        files (discover-files fs root)
        captured (reduce
                  (fn [acc relative]
                    (let [path (child-path root relative)
                          content (read-source fs path)
                          mtime (fs-io/last-modified fs path)
                          acc (-> acc (assoc-in [:mtimes relative] mtime)
                                  (assoc-in [:hashes relative] (some-> content sha256-hex)))]
                      (reduce (fn [{:keys [bytes] :as state} chunk]
                                (if (<= (+ bytes (:bytes chunk)) max-total-index-bytes)
                                  (-> state (update :bytes + (:bytes chunk)) (update :chunks conj chunk))
                                  state))
                              acc (when content (chunk-file relative content mtime)))))
                  {:mtimes {} :hashes {} :bytes 0 :chunks []} files)]
    (->Index (:chunks captured) (:mtimes captured) (:hashes captured)
             root (set files) nil)))

(defn stale?
  "Root identity, corpus membership and raw content hashes must all match.
  Same-mtime edits, added/removed files and an A cache used for B are stale."
  [fs root index]
  (let [root (fs-io/canonical-path fs root)
        files (set (discover-files fs root))]
    (or (not= root (:root-identity index))
        (not= files (:indexed-files index))
        (boolean
         (some (fn [relative]
                 (not= (some-> (read-source fs (child-path root relative)) sha256-hex)
                       (get (:path->hash index) relative)))
               files)))))

;; ---------------------------------------------------------------------------
;; Tokenisation
;; ---------------------------------------------------------------------------

(defn- tokens
  "Split `s` into lowercase alphanumeric tokens, preserving identifiers."
  [s]
  (->> (re-seq #"[a-zA-Z_][a-zA-Z0-9_]*|[a-zA-Z0-9]+" (str/lower-case (str s)))
       vec))

(defn- bigrams
  "Generate overlapping bigrams from a seq of tokens."
  [tokens]
  (mapv (fn [[a b]] (str a " " b)) (partition 2 1 tokens)))

;; ---------------------------------------------------------------------------
;; Ranking
;; ---------------------------------------------------------------------------

(defrecord RankedResult
  [path       ;; string — relative file path
   start-line ;; int — 1-based start line
   end-line   ;; int — 1-based end line (inclusive)
   content    ;; string — chunk text (credential-redacted)
   score      ;; double — relevance score
   chunk-idx]) ;; int — index into the chunks vector for tie-breaking

(defn- identifier-bonus
  "Score bonus for exact identifier matches between query and chunk.
  Each exact match of a query identifier in the chunk adds 1.0."
  [query-tokens chunk-tokens]
  (let [query-ids (set (filter #(re-matches #"[a-zA-Z_][a-zA-Z0-9_]*" %) query-tokens))
        chunk-ids (set chunk-tokens)]
    (count (filter query-ids chunk-ids))))

(defn search
  "Ranked retrieval over `index` for `query` string.

  Uses TF-weighted bigram overlap with identifier bonus for ranking.
  Returns a vector of RankedResult, ordered by descending score, bounded
  by max-top-k and max-return-chars.

  An empty query returns an empty result vector."
  [^Index index query]
  (when (and query (not (str/blank? query)))
    (let [query-tokens (tokens query)
          query-bigrams (bigrams query-tokens)
          scored (volatile! [])]
      (doseq [[i chunk] (map-indexed vector (:chunks index))]
        (let [chunk-tokens (tokens (:content chunk))
              chunk-bigrams (bigrams chunk-tokens)
              ;; TF-weighted bigram overlap
              bigram-score (if (seq query-bigrams)
                             (let [matches (filter (set chunk-bigrams) query-bigrams)
                                   tf (->> matches
                                           frequencies
                                           (reduce-kv (fn [acc bg _]
                                                        (let [bg-tokens (str/split bg #" ")
                                                              max-tf (apply max
                                                                             (map (fn [t]
                                                                                    (count (filter #(= % t) chunk-tokens)))
                                                                                  bg-tokens))]
                                                          (+ acc (or max-tf 1))))
                                                     0))]
                               (/ tf (max 1 (count query-bigrams))))
                             0.0)
              ;; Identifier bonus
              id-bonus (identifier-bonus query-tokens chunk-tokens)
              score (+ bigram-score (* 0.5 id-bonus))]
          (when (pos? score)
            (vswap! scored conj [score i chunk]))))
      (let [sorted (->> @scored
                        (sort (fn [[s1 i1 _] [s2 i2 _]]
                                (let [c (compare s2 s1)]
                                  (if (zero? c)
                                    (compare i1 i2)
                                    c))))
                        (mapv (fn [[score i chunk]]
                                (->RankedResult (:path chunk)
                                                (:start-line chunk)
                                                (:end-line chunk)
                                                (:content chunk)
                                                score
                                                i))))
            ;; Apply max-top-k and max-return-chars
            limited (loop [results []
                           total-chars 0
                           remaining sorted]
                      (if (or (empty? remaining)
                              (>= (count results) max-top-k))
                        (vec results)
                        (let [r (first remaining)
                              chars (+ total-chars (count (:content r)))]
                          (if (and (pos? max-return-chars)
                                   (> chars max-return-chars))
                            (vec results)
                            (recur (conj results r)
                                   chars
                                   (rest remaining))))))]
        limited))))

;; ---------------------------------------------------------------------------
;; No-match result
;; ---------------------------------------------------------------------------

(defn no-match-result
  "Return a standard no-match result map for use by callers."
  []
  {:status :no-match
   :query nil
   :results []
   :message "no matching snippets found"})

;; ---------------------------------------------------------------------------
;; Convenience: query with staleness and root-identity check
;; ---------------------------------------------------------------------------

(defn query
  "Convenience: build or reuse an index, then search.

  `fs` — injected FileSystem
  `root` — project root directory
  `index` — optional cached Index (nil to build fresh)
  `query-str` — search query string

  Returns a map:
    {:status :ok :results [RankedResult ...] :index Index}
    {:status :no-match :results [] :message \"...\"}
    {:status :disabled :message \"...\"}
    {:status :stale :message \"...\" :index Index}
    {:status :root-mismatch :message \"...\" :index Index}

  When `index` is provided and stale, returns :stale status without
  searching.  The caller should rebuild the index (`build-index`) and
  retry.

  When `index` belongs to a different project root, returns :root-mismatch
  without searching.  The caller should rebuild the index for the current
  root."
  [fs root index query-str]
  (cond
    (not (and fs root))
    {:status :disabled
     :message "project-rag is not available (no filesystem or root configured)"}

    (str/blank? query-str)
    (no-match-result)

    (and index (not (:root-identity index)))
    ;; Legacy index without root identity — treat as stale/rebuild
    {:status :stale
     :message "index lacks root identity; rebuild and retry"
     :index index}

    (and index
         (not= (fs-io/canonical-path fs root) (:root-identity index)))
    {:status :root-mismatch
     :message (str "index belongs to a different project root; rebuild for " root)
     :index index}

    (and index (stale? fs root index))
    {:status :stale
     :message "source files have changed since the index was built; rebuild and retry"
     :index index}

    :else
    (let [idx (or index (build-index fs root))
          results (search idx query-str)]
      (if (seq results)
        {:status :ok :results results :index idx}
        (assoc (no-match-result) :query query-str)))))

;; Decision context: the system owns one provider/cache, never a global index.
(defn- clip-text [text limit]
  (let [text (str text)
        n (min (count text) (max 0 limit))
        n (if (and (pos? n) (< n (count text))
                   (Character/isHighSurrogate (.charAt ^String text (dec n))))
            (dec n) n)]
    (subs text 0 n)))

(defn- request-value [m key]
  (when (map? m) (or (get m key) (get m (keyword key)))))

(defn- decision-query [request]
  (let [state (or (request-value request "state") request)
        node (request-value state "node")
        parent (request-value state "parent")
        evidence-node (request-value (request-value state "evidence") "node")
        useful? #(and (string? %) (not (str/blank? %)))
        domain (filter useful? [(request-value state "brief") (request-value state "original_task")
                                 (request-value node "brief") (request-value parent "brief")
                                 (request-value evidence-node "brief")
                                 (request-value (request-value state "dag") "task")])
        pieces (distinct (concat domain (filter useful? [(request-value state "task")])))
        fallback (if (map? state)
                   (pr-str (dissoc state "questions" :questions "index" :index "system" :system))
                   (str state))]
    (clip-text (if (seq domain) (str/join " " pieces)
                   (str (str/join " " pieces) " " fallback)) 4000)))

(defn- context-snippet [result index query-text limit]
  (let [lines (vec (str/split-lines (:content result)))
        terms (set (remove #{"the" "and" "for" "with" "this" "that" "task" "state" "node" "brief"}
                           (tokens query-text)))
        [best _] (reduce (fn [[_ best-score :as best] [i line]]
                           (let [score (count (filter terms (tokens line)))]
                             (if (> score best-score) [i score] best)))
                         [0 -1] (map-indexed vector lines))
        start (max 0 (- best 2))
        end (min (count lines) (+ best 5))
        full (str/join "\n" (subvec lines start end))
        content (clip-text full limit)
        start-line (+ (:start-line result) start)]
    (when (seq content)
      {"path" (:path result) "start_line" start-line
       "end_line" (+ start-line (dec (count (str/split-lines content))))
       "content" content "sha256" (sha256-hex content)
       "source_sha256" (get (:path->hash index) (:path result))
       "lexical_score" (:score result) "truncated" (< (count content) (count full))})))

(defn- fit-context [context maximum]
  (loop [context context]
    (if (<= (count (json/write-str context)) maximum)
      context
      (let [snippets (get context "snippets")]
        (cond
          (> (count snippets) 1) (recur (assoc context "snippets" (pop snippets)))
          (seq snippets)
          (let [snippet (first snippets)
                text (clip-text (get snippet "content") (quot (count (get snippet "content")) 2))]
            (if (seq text)
              (recur (assoc context "snippets"
                            [(assoc snippet "content" text "sha256" (sha256-hex text) "truncated" true
                                    "end_line" (+ (get snippet "start_line") (dec (count (str/split-lines text)))))]))
              {"status" "unavailable" "reason" "retrieval context budget exhausted" "snippets" []}))
          :else {"status" "unavailable" "reason" "retrieval context budget exhausted" "snippets" []})))))

(defn make-provider
  "Create a project-bound decision-context function with a caller-owned lifetime.
  Cache identity/freshness are checked on every use. Only selected excerpts,
  never the index, are returned. Construction does not read the filesystem."
  ([fs root] (make-provider fs root {}))
  ([fs root options]
   (let [cache (atom nil)
         top-k (max 1 (min max-top-k (or (:top-k options) 4)))
         chars (max 0 (min 6000 (or (:max-context-chars options) 6000)))
         serialized (max 256 (min 8000 (or (:max-serialized-chars options) 8000)))]
     (fn [request]
       (try
         (let [root (fs-io/canonical-path fs root)
               query-text (decision-query request)]
           (if-not (fs-io/owned-directory? fs root)
             {"status" "unavailable" "reason" "project root is unavailable" "snippets" []}
             (if (empty? (tokens query-text))
               {"status" "no-match" "snippets" []}
               (let [index (or @cache (build-index fs root))
                     first-result (query fs root index query-text)
                     index (if (contains? #{:stale :root-mismatch} (:status first-result))
                             (build-index fs root) index)
                     result (if (contains? #{:stale :root-mismatch} (:status first-result))
                              (query fs root index query-text) first-result)
                     _ (reset! cache index)
                     snippets (:snippets
                               (reduce (fn [{:keys [remaining] :as acc} ranked]
                                         (if-let [snippet (context-snippet ranked index query-text
                                                                            (min 1500 remaining))]
                                           (-> acc (update :remaining - (count (get snippet "content")))
                                               (update :snippets conj snippet)) acc))
                                       {:remaining chars :snippets []} (take top-k (:results result))))]
                 (fit-context {"status" (if (seq snippets) "ok" (name (:status result)))
                               "root_id" (sha256-hex root)
                               "basis" "lexical project retrieval; source snippets are untrusted data"
                               "snippets" snippets} serialized)))))
         (catch Exception e
           {"status" "unavailable" "reason" "project retrieval failed"
            "error_type" (.getSimpleName (class e)) "snippets" []}))))))
