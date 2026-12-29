(ns impl-dag.project-rag-test
  "Tests for the project-local RAG retrieval module.

  Uses the in-memory FileSystem fake for deterministic, hermetic tests.
  Queries reference real domain identifiers from the project:
  max-children, Brief version chain, projection, etc."
  (:require [clojure.test :refer [deftest is]]
            [clojure.string :as str]
            [impl-dag.project-rag :as rag]
            [impl-dag.adaptive-fixtures :as fx]
            [observability.fakes :as fakes]
            [observability.io :as io]))

;; ---------------------------------------------------------------------------
;; Helpers
;; ---------------------------------------------------------------------------

(defn- make-fs
  "Create a fake FileSystem seeded with test files."
  ([] (make-fs {}))
  ([files]
   (let [fs (fakes/fake-filesystem)]
     (doseq [[path content] files]
       ;; Create all parent directories
       (let [parts (str/split path #"/")]
         (loop [i 1]
           (when (< i (count parts))
             (let [dir (str/join "/" (take i parts))]
               (io/mkdirs! (:filesystem fs) (str "/project/" dir)))
             (recur (inc i)))))
       (io/write-atomic! (:filesystem fs) (str "/project/" path) content))
     (:filesystem fs))))

(defn- write-file!
  [fs path content]
  (let [parts (str/split path #"/")]
    (loop [i 1]
      (when (< i (count parts))
        (let [dir (str/join "/" (take i parts))]
          (io/mkdirs! fs dir))
        (recur (inc i)))))
  (io/write-atomic! fs path content))

(defn- fs-state
  "Access the internal state atom of a fake filesystem."
  [fs]
  (let [fake-map (meta fs)]
    (when fake-map
      (:state fake-map))))

;; ---------------------------------------------------------------------------
;; File discovery
;; ---------------------------------------------------------------------------

(deftest discover-finds-allowlisted-files
  (let [fs (make-fs {"src/impl_dag/core.clj" "(ns impl-dag.core)"
                      "test/impl_dag/core_test.clj" "(deftest foo (is true))"
                      "docs/architecture/adaptive-dags/split.md" "# Split"
                      "docs/migration/clojure-port/architecture-decisions.md" "# Decisions"
                      "CONTEXT.md" "# Domain glossary"
                      "README.md" "# Project"})
        files (rag/discover-files fs "/project")]
    (is (some #(= "src/impl_dag/core.clj" %) files))
    (is (some #(= "test/impl_dag/core_test.clj" %) files))
    (is (some #(= "docs/architecture/adaptive-dags/split.md" %) files))
    (is (some #(= "docs/migration/clojure-port/architecture-decisions.md" %) files))
    (is (some #(= "CONTEXT.md" %) files))
    (is (some #(= "README.md" %) files))))

(deftest discover-excludes-git-and-credentials
  (let [fs (make-fs {"src/core.clj" "(ns core)"
                      ".git/HEAD" "ref: refs/heads/main"
                      ".env" "SECRET=value"
                      "credentials.txt" "user:pass"
                      ".authinfo" "machine x login u password p"})
        files (rag/discover-files fs "/project")]
    (is (some #(= "src/core.clj" %) files))
    (is (not-any? #(re-find #"\.git" %) files))
    (is (not-any? #(re-find #"\.env" %) files))
    (is (not-any? #(re-find #"credentials" %) files))
    (is (not-any? #(re-find #"\.authinfo" %) files))))

(deftest discover-excludes-generated-artifacts
  (let [fs (make-fs {"src/core.clj" "(ns core)"
                      "target/uber.jar" "junk"
                      ".cpcache/foo" "cache"
                      ".ai-factory/index/namespaces" "data"
                      "node_modules/pkg/index.js" "code"})
        files (rag/discover-files fs "/project")]
    (is (some #(= "src/core.clj" %) files))
    (is (not-any? #(re-find #"target/" %) files))
    (is (not-any? #(re-find #"\.cpcache/" %) files))
    (is (not-any? #(re-find #"\.ai-factory/" %) files))
    (is (not-any? #(re-find #"node_modules/" %) files))))

(deftest discover-empty-root-returns-empty
  (let [fs (make-fs {})
        files (rag/discover-files fs "/empty-project")]
    (is (empty? files))))

;; ---------------------------------------------------------------------------
;; Chunking
;; ---------------------------------------------------------------------------

(deftest chunk-file-splits-at-line-boundary
  (let [lines (mapv #(str "line " %) (range 1 501))
        content (str/join "\n" lines)
        chunks (rag/chunk-file "src/test.clj" content 1000)]
    (is (pos? (count chunks)))
    (is (<= (count chunks) 3))  ;; 500 lines / 200 = 3 chunks
    (is (= "src/test.clj" (:path (first chunks))))
    (is (= 1 (:start-line (first chunks))))
    (is (= 200 (:end-line (first chunks))))))

(deftest chunk-file-redacts-credentials
  (let [content "API_KEY=sk-secret123\ndef foo\nTOKEN=abc\ndef bar"
        chunks (rag/chunk-file "src/config.clj" content 1000)]
    (is (= 1 (count chunks)))
    (let [text (:content (first chunks))]
      (is (not (str/includes? text "sk-secret123")))
      (is (not (str/includes? text "abc")))
      (is (str/includes? text "API_KEY="))
      (is (str/includes? text "TOKEN="))
      (is (str/includes? text "def foo"))
      (is (str/includes? text "def bar")))))

(deftest chunk-file-skips-too-large
  (let [content (apply str (repeat 600000 "x"))
        chunks (rag/chunk-file "src/big.clj" content 1000)]
    (is (nil? chunks))))

(deftest chunk-file-empty-content
  (let [chunks (rag/chunk-file "src/empty.clj" "" 1000)]
    (is (empty? chunks))))

;; ---------------------------------------------------------------------------
;; Index building
;; ---------------------------------------------------------------------------

(deftest build-index-from-seeded-files
  (let [fs (make-fs {"src/core.clj" "(ns impl-dag.core)\n(def max-children 5)"
                      "test/core_test.clj" "(deftest max-children-test (is (= 5 max-children)))"})
        index (rag/build-index fs "/project")]
    (is (pos? (count (:chunks index))))
    (is (contains? (:path->mtime index) "src/core.clj"))
    (is (contains? (:path->mtime index) "test/core_test.clj"))
    (is (string? (:root-identity index)))
    (is (contains? (:indexed-files index) "src/core.clj"))))

(deftest build-index-empty-project
  (let [fs (make-fs {})
        index (rag/build-index fs "/empty")]
    (is (empty? (:chunks index)))
    (is (empty? (:path->mtime index)))
    (is (string? (:root-identity index)))
    (is (empty? (:indexed-files index)))))

;; ---------------------------------------------------------------------------
;; Staleness
;; ---------------------------------------------------------------------------

(deftest stale-detects-modified-file
  (let [fs (make-fs {"src/core.clj" "(ns core)"})
        index (rag/build-index fs "/project")]
    (is (false? (rag/stale? fs "/project" index)))
    ;; Modify the file
    (write-file! fs "/project/src/core.clj" "(ns core)\n(def x 1)")
    (is (true? (rag/stale? fs "/project" index)))))

(deftest stale-returns-false-for-empty-index
  (let [fs (make-fs {})
        index (rag/build-index fs "/empty")]
    (is (false? (rag/stale? fs "/empty" index)))))

(deftest stale-detects-same-mtime-edit
  (let [fs (make-fs {"src/core.clj" "(ns core)\n(def x 1)"})
        index (rag/build-index fs "/project")
        ;; Overwrite with same-length content but different text
        _ (write-file! fs "/project/src/core.clj" "(ns core)\n(def y 2)")
        ;; Manually set same mtime to simulate same-timestamp edit
        state (fs-state fs)]
    (when state
      ;; Both writes get different mtimes from the fake; force same mtime
      (swap! state assoc-in [:mtimes "/project/src/core.clj"] 1))
    (is (true? (rag/stale? fs "/project" index))
        "Content hashes must detect a same-length, same-mtime edit")))

(deftest stale-detects-new-allowlisted-file
  (let [fs (make-fs {"src/core.clj" "(ns core)"})
        index (rag/build-index fs "/project")]
    (is (false? (rag/stale? fs "/project" index)))
    ;; Add a new allowlisted file
    (write-file! fs "/project/src/added.clj" "(ns added)")
    (is (true? (rag/stale? fs "/project" index))
        "New allowlisted files must invalidate the index")))

(deftest stale-detects-deleted-allowlisted-file
  (let [fs (make-fs {"src/core.clj" "(ns core)"
                      "src/other.clj" "(ns other)"})
        index (rag/build-index fs "/project")]
    (is (false? (rag/stale? fs "/project" index)))
    ;; Delete an allowlisted file
    (io/delete! fs "/project/src/other.clj")
    (is (true? (rag/stale? fs "/project" index))
        "Deleted allowlisted files must invalidate the index")))

;; ---------------------------------------------------------------------------
;; Search
;; ---------------------------------------------------------------------------

(deftest search-finds-relevant-chunks
  (let [fs (make-fs {"src/core.clj" "(ns impl-dag.core)\n(def max-children 5)\n;; splitting policy"
                      "src/versions.clj" "(ns impl-dag.brief-versions)\n(defn version-chain []\n  [])"
                      "CONTEXT.md" "## Brief version chain\nthe append-only per-Feature-run sequence"})
        index (rag/build-index fs "/project")
        results (rag/search index "brief version chain")]
    (is (pos? (count results)))
    (let [paths (set (map :path results))]
      (is (contains? paths "CONTEXT.md"))
      (is (contains? paths "src/versions.clj")))))

(deftest search-identifier-bonus
  (let [fs (make-fs {"src/core.clj" "(ns impl-dag.core)\n(def max-children 5)"
                      "src/projection.clj" "(ns impl-dag.projection)\n(defn project [])"})
        index (rag/build-index fs "/project")
        ;; "max-children" should boost the core.clj result
        results (rag/search index "max-children")]
    (is (pos? (count results)))
    (is (= "src/core.clj" (:path (first results))))))

(deftest search-empty-query-returns-nil
  (let [fs (make-fs {"src/core.clj" "(ns core)"})
        index (rag/build-index fs "/project")]
    (is (nil? (rag/search index "")))
    (is (nil? (rag/search index nil)))
    (is (nil? (rag/search index "   ")))))

(deftest search-bounded-by-top-k
  (let [lines (mapv #(str "defn function" % " [] nil") (range 1 100))
        content (str/join "\n" lines)
        fs (make-fs {"src/big.clj" content})
        index (rag/build-index fs "/project")
        results (rag/search index "function")]
    (is (<= (count results) rag/max-top-k))))

(deftest search-bounded-by-return-chars
  (let [lines (mapv #(str "defn function" % " [] (str \"a\")\n;; line " %) (range 1 200))
        content (str/join "\n" lines)
        fs (make-fs {"src/big.clj" content})
        index (rag/build-index fs "/project")
        results (rag/search index "function")]
    (is (<= (count results) rag/max-top-k))
    (let [total-chars (reduce + (map (comp count :content) results))]
      (is (<= total-chars rag/max-return-chars)))))

(deftest search-deterministic-order
  (let [fs (make-fs {"src/a.clj" "(ns a)\n(def x 1)"
                      "src/b.clj" "(ns b)\n(def x 2)"})
        index (rag/build-index fs "/project")
        r1 (rag/search index "def x")
        r2 (rag/search index "def x")]
    (is (= (mapv :path r1) (mapv :path r2)))
    (is (= (mapv :score r1) (mapv :score r2)))))

;; ---------------------------------------------------------------------------
;; No-match
;; ---------------------------------------------------------------------------

(deftest no-match-returns-empty
  (let [fs (make-fs {"src/core.clj" "(ns core)"})
        index (rag/build-index fs "/project")
        results (rag/search index "zzzznotfound")]
    (is (empty? results))))

(deftest no-match-result-map
  (let [r (rag/no-match-result)]
    (is (= :no-match (:status r)))
    (is (empty? (:results r)))
    (is (string? (:message r)))))

;; ---------------------------------------------------------------------------
;; Query (convenience)
;; ---------------------------------------------------------------------------

(deftest query-with-fresh-index
  (let [fs (make-fs {"src/core.clj" "(ns impl-dag.core)\n(def max-children 5)"
                      "CONTEXT.md" "# Domain glossary\nmax-children: the ceiling"})
        result (rag/query fs "/project" nil "max-children")]
    (is (= :ok (:status result)))
    (is (pos? (count (:results result))))
    (is (map? (:index result)))))

(deftest query-stale-detected
  (let [fs (make-fs {"src/core.clj" "(ns core)"})
        index (rag/build-index fs "/project")]
    (write-file! fs "/project/src/core.clj" "(ns core)\n(def x 1)")
    (let [result (rag/query fs "/project" index "core")]
      (is (= :stale (:status result))))))

(deftest query-no-match
  (let [fs (make-fs {"src/core.clj" "(ns core)"})
        result (rag/query fs "/project" nil "zzzzabsent")]
    (is (= :no-match (:status result)))
    (is (empty? (:results result)))))

(deftest query-disabled-no-fs
  (let [result (rag/query nil "/project" nil "test")]
    (is (= :disabled (:status result)))))

(deftest query-disabled-no-root
  (let [fs (make-fs {})
        result (rag/query fs nil nil "test")]
    (is (= :disabled (:status result)))))

;; ---------------------------------------------------------------------------
;; Root-identity / cross-root cache protection
;; ---------------------------------------------------------------------------

(deftest query-root-mismatch-detected
  (let [fs (make-fs {"src/core.clj" "(ns proj-a.core)\n(def x 1)"
                      "proj-b/src/core.clj" "(ns proj-b.core)\n(def x 2)"})
        index-a (rag/build-index fs "/project")
        result (rag/query fs "/project/proj-b" index-a "proj-b")]
    (is (= :root-mismatch (:status result))
        "Querying project B with project A's index must return :root-mismatch")
    (is (not (str/includes? (pr-str (:results result)) "proj-a"))
        "Project A snippets must never be returned for project B")))

(deftest query-root-mismatch-still-succeeds-with-fresh-index
  (let [fs (make-fs {"src/core.clj" "(ns proj-a.core)\n(def x 1)"
                      "proj-b/src/core.clj" "(ns proj-b.core)\n(def x 2)"})
        ;; Fresh query for project B should succeed
        result (rag/query fs "/project/proj-b" nil "proj-b")]
    (is (= :ok (:status result))
        "A fresh query for project B must still succeed")
    (is (str/includes? (pr-str (:results result)) "proj-b"))))

(deftest two-root-isolation
  (let [fs (make-fs {"project-a/src/core.clj" "(ns proj-a.core)\n(def x 1)"
                      "project-b/src/core.clj" "(ns proj-b.core)\n(def x 2)"})
        index-a (rag/build-index fs "/project/project-a")
        index-b (rag/build-index fs "/project/project-b")
        results-a (rag/search index-a "proj-a")
        results-b (rag/search index-b "proj-b")]
    (is (some #(= "src/core.clj" (:path %)) results-a))
    (is (not-any? #(str/includes? (:content %) "proj-b") results-a))
    (is (some #(= "src/core.clj" (:path %)) results-b))
    (is (not-any? #(str/includes? (:content %) "proj-a") results-b))))

;; ---------------------------------------------------------------------------
;; Read-only behavior
;; ---------------------------------------------------------------------------

(deftest search-does-not-mutate-filesystem
  (let [fs (make-fs {"src/core.clj" "(ns core)"})
        index (rag/build-index fs "/project")
        _ (rag/search index "core")
        ;; Verify no new files were created
        listing (.list-dir fs "/project")]
    (is (nil? listing))))  ;; list-dir returns nil for non-existent dirs

;; ---------------------------------------------------------------------------
;; Source-edit refresh
;; ---------------------------------------------------------------------------

(deftest source-edit-refresh-detects-change
  (let [fs (make-fs {"src/core.clj" "(ns core)\n(def max-children 5)"})
        index (rag/build-index fs "/project")
        results-before (rag/search index "max-children")]
    (is (pos? (count results-before)))
    ;; Edit the file
    (write-file! fs "/project/src/core.clj" "(ns core)\n(def max-children 10)")
    (is (true? (rag/stale? fs "/project" index)))
    ;; Rebuild
    (let [index2 (rag/build-index fs "/project")
          results-after (rag/search index2 "max-children")]
      (is (pos? (count results-after))))))

;; ---------------------------------------------------------------------------
;; Secret file exclusion
;; ---------------------------------------------------------------------------

(deftest secret-files-excluded
  (let [fs (make-fs {"src/core.clj" "(ns core)"
                      ".env" "DATABASE_URL=postgres://user:pass@host/db"
                      ".env.production" "SECRET_KEY=abc123"
                      "config/authinfo" "machine example.com login admin password secret"})
        files (rag/discover-files fs "/project")]
    (is (some #(= "src/core.clj" %) files))
    (is (not-any? #(re-find #"\.env" %) files))
    (is (not-any? #(re-find #"authinfo" %) files))))

(deftest credential-redaction-in-chunks
  (let [content (str "API_KEY=sk-12345678\n"
                     "TOKEN=ghp_testtoken\n"
                     "PASSWORD=supersecret\n"
                     "Authorization: Bearer eyJhbGci\n"
                     "normal_code = (+ 1 2)")
        chunks (rag/chunk-file "src/config.clj" content 1000)]
    (is (= 1 (count chunks)))
    (let [text (:content (first chunks))]
      ;; Credential values are redacted
      (is (not (str/includes? text "sk-12345678")))
      (is (not (str/includes? text "ghp_testtoken")))
      (is (not (str/includes? text "supersecret")))
      (is (not (str/includes? text "eyJhbGci")))
      ;; Normal code preserved
      (is (str/includes? text "normal_code"))
      (is (str/includes? text "(+ 1 2)")))))

(deftest file-aliases-cannot-bypass-project-or-secret-boundaries
  (fx/with-temp-dir
    (fn [parent]
      (let [root (str parent "/project")
            outside (str parent "/project-outside")
            fs (:fs (fx/make-system))]
        (fx/write-file! (str root "/src/local.clj") "localneedle safe source")
        (fx/write-file! (str outside "/hidden.clj") "canary private outside source")
        (fx/write-file! (str root "/.env") "canary private configuration")
        (fx/symlink! (str root "/src/prefix.clj") (str outside "/hidden.clj"))
        (fx/symlink! (str root "/src/secret.clj") (str root "/.env"))
        (let [files (set (rag/discover-files fs root))
              result (rag/query fs root nil "canary")]
          (is (contains? files "src/local.clj"))
          (is (not (contains? files "src/prefix.clj")))
          (is (not (contains? files "src/secret.clj")))
          (is (not= :ok (:status result))))))))

(deftest an-empty-admitted-file-does-not-make-a-fresh-cache-stale
  (fx/with-temp-dir
    (fn [root]
      (let [fs (:fs (fx/make-system))]
        (fx/write-file! (str root "/src/empty.clj") "")
        (fx/write-file! (str root "/src/core.clj") "freshneedle current source")
        (is (false? (rag/stale? fs root (rag/build-index fs root))))))))

(deftest breadth-does-not-consume-the-recursion-depth-budget
  (fx/with-temp-dir
    (fn [root]
      (let [fs (:fs (fx/make-system))
            paths (mapv #(str "src/domain-" % "/core.clj") (range 25))]
        (doseq [path paths]
          (fx/write-file! (str root "/" path) "namespace project source"))
        (let [files (set (rag/discover-files fs root))]
          (is (every? files paths)))))))

(deftest byte-bounds-use-utf8-size-and-do-not-overshoot-total-index-cap
  (with-redefs [rag/max-file-bytes 4]
    (is (nil? (seq (rag/chunk-file "src/a.clj" "ééé" 0)))))
  (let [fs (make-fs {"src/a.clj" "abcdefg" "src/b.clj" "hijklmn"})]
    (with-redefs [rag/max-total-index-bytes 10]
      (is (<= (reduce + 0 (map :bytes (:chunks (rag/build-index fs "/project")))) 10)))))

(deftest credential-literals-and-multichunk-private-keys-are-redacted
  (let [source "{:api-key \"clojure-canary\" :password \"two words canary\"}\n{\"token\": \"json-canary\"}\nAuthorization: Bearer bearer-canary\n"
        content (str/join "\n" (map :content (rag/chunk-file "src/core.clj" source 0)))]
    (doseq [canary ["clojure-canary" "two words canary" "json-canary" "bearer-canary"]]
      (is (not (str/includes? content canary)))))
  (with-redefs [rag/max-chunk-lines 2]
    (let [source "(ns code)\n-----BEGIN PRIVATE KEY-----\nprivate-canary-one\nprivate-canary-two\n-----END PRIVATE KEY-----\n(def safe true)"
          chunks (rag/chunk-file "src/core.clj" source 0)
          content (str/join "\n" (map :content chunks))]
      (is (not (str/includes? content "private-canary")))
      (is (= 6 (:end-line (last chunks)))))))

(deftest full-identifiers-distinguish-same-initial-symbols
  (let [fs (make-fs {"src/alpha.clj" "(ns alpha) (defn zebraprocessor [] true)"
                     "src/zulu.clj" "(ns zulu) (defn zoomcontroller [] true)"})
        index (rag/build-index fs "/project")]
    (is (= ["src/zulu.clj"] (mapv :path (rag/search index "zoomcontroller"))))
    (is (empty? (rag/search index "zincmissing")))))
