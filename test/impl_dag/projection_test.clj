(ns impl-dag.projection-test
  (:require [clojure.data.json :as json]
            [clojure.java.io :as jio]
            [clojure.string :as str]
            [clojure.test :refer [deftest is testing]]
            [impl-dag.adaptive-cli :as adaptive-cli]
            [impl-dag.adaptive-fixtures :as fx]
            [impl-dag.projection :as projection]
            [impl-dag.review :as review]
            [impl-dag.revisions :as revisions]
            [observability.io :as io]))

(defn- write-json [path value]
  (fx/write-file! path (str (json/write-str value) "\n")))

(defn- setup-run [dir]
  (let [dag {"task" "projection test" "feature_id" "run-1"
             "nodes" [{"id" "build" "brief" "secret-free build brief" "deps" [] "writes" ["src"]}
                      {"id" "verify" "brief" "run checks" "deps" ["build"] "writes" []
                       "direction" "backward"}]}
        routing {"profile" "cost" "dispatch_mode" "serial" "verification_model" "audit"
                 "decisions" {"build" {"needs_plan" false "exec_model" "worker"
                                       "time_estimates" {"cost" 5 "fast" 5}
                                       "cost_estimate" {"status" "estimated" "usd" 0.2 "basis" "test"}}
                              "verify" {"needs_plan" false "exec_model" "worker"
                                        "time_estimates" {"cost" 5 "fast" 5}
                                        "cost_estimate" {"status" "estimated" "usd" 0.3 "basis" "test"}}}}]
    (write-json (str dir "/dag.json") dag)
    (write-json (str dir "/routing.json") routing)
    (write-json (str dir "/feature.json") {"id" "run-1" "run_id" "run-1" "status" "planned"})
    {:dag dag :routing routing}))

(deftest projection-is-read-only-and-omh-compatible
  (fx/with-temp-dir
    (fn [dir]
      (let [_ (setup-run dir)
            system (assoc (fx/make-system) :env {"IMPL_DAG_LEDGER" (str dir "/missing-ledger")})
            out (java.io.StringWriter.)
            exit (binding [*out* out]
                   (adaptive-cli/command system ["projection" "--out-dir" dir]))
            result (json/read-str (str out))]
        (is (zero? exit))
        (is (= 1 (get result "schema_version")))
        (is (= "run-1" (get result "run_id")))
        (is (integer? (get result "graph_version")))
        (is (= 2 (get-in result ["summary" "nodes"])))
        (is (= 1 (get-in result ["summary" "backward"])))
        (is (= 0.5 (get-in result ["summary" "estimated_cost_usd"])))
        (is (= ["build"] (get-in result ["layers" 0 "nodes"])))
        (is (= ["verify"] (get-in result ["layers" 1 "nodes"])))
        (is (= "planned" (get-in result ["nodes" 0 "status"])))
        (is (= "fb" (get-in result ["nodes" 0 "signature"])))
        (is (= "unavailable" (get-in result ["nodes" 0 "tensor" "e" "status"])))
        (is (not (.exists (jio/file dir ".adaptive"))) "projection must not initialize a store")
        (is (not (str/includes? (str out) "secret-free build brief")))))))

(deftest projection-prefers-saved-pre-run-draft
  (fx/with-temp-dir
    (fn [dir]
      (let [{:keys [dag routing]} (setup-run dir)
            system (assoc (fx/make-system) :env {"IMPL_DAG_LEDGER" (str dir "/missing-ledger")})
            revised (assoc-in routing ["decisions" "build" "cost_estimate" "usd"] 0.8)
            draft {"schema_version" 1 "dag" dag "routing" revised
                   "digest" (revisions/digest dag revised) "selected_node" "build"
                   "controls" {"cost_weight" 0.9} "stale_nodes" ["build"]}]
        (write-json (str dir "/.adaptive/manifest.json")
                    {"schema_version" 1 "feature_id" "run-1" "revisions" [] "attempts" {}})
        (write-json (str dir "/.adaptive/review-draft.json") draft)
        (let [result (projection/projection system dir)]
          (is (= "build" (get result "selected_node")))
          (is (= 1.1 (get-in result ["summary" "estimated_cost_usd"])))
          (is (= 0.9 (get-in result ["controls" "cost_weight"])))
          (is (= ["build"] (get result "stale_nodes"))))))))

(deftest projection-does-not-create-a-missing-run
  (fx/with-temp-dir
    (fn [dir]
      (let [missing (str dir "/missing")]
        (is (thrown? clojure.lang.ExceptionInfo
                     (projection/projection (fx/make-system) missing)))
        (is (not (.exists (jio/file missing))))))))

(deftest runtime-control-is-shared-with-watch
  (fx/with-temp-dir
    (fn [dir]
      (let [{:keys [dag routing]} (setup-run dir)
            system (assoc (fx/make-system) :env {"IMPL_DAG_LEDGER" (str dir "/missing-ledger")})
            digest (revisions/digest dag routing)
            bundle (revisions/build-bundle dag routing
                                            {"decision" "accept" "digest" digest} nil)
            control {"requested_state" "paused" "observed_state" "draining"
                     "control_version" 3 "acknowledged_version" 2 "max_in_flight" 2}
            manifest {"schema_version" 1 "feature_id" "run-1"
                      "active_revision" (get bundle "id") "revisions" [bundle]
                      "accepted" {} "attempts" {} "runtime_control" control}
            manifest-path (str dir "/.adaptive/manifest.json")]
        (write-json manifest-path manifest)
        (let [projection-before (projection/projection system dir)
              watch (review/watch-model manifest "build")
              control-after (assoc control "control_version" 4)]
          (is (= control (get projection-before "runtime_control")))
          (is (= control (:runtime-control watch)))
          (is (= "run-1" (:run-id watch)))
          (is (= (get bundle "id") (:revision-id watch)))
          (write-json manifest-path (assoc manifest "runtime_control" control-after))
          (let [projection-after (projection/projection system dir)]
            (is (= (get projection-before "graph_version") (get projection-after "graph_version")))
            (is (= control-after (get projection-after "runtime_control")))))))))

(deftest runtime-control-view-is-read-only
  (fx/with-temp-dir
    (fn [dir]
      (let [{:keys [dag routing]} (setup-run dir)
            system (assoc (fx/make-system) :env {"IMPL_DAG_LEDGER" (str dir "/missing-ledger")})
            digest (revisions/digest dag routing)
            bundle (revisions/build-bundle dag routing
                                            {"decision" "accept" "digest" digest} nil)
            before (into {} (for [file (file-seq (jio/file dir)) :when (.isFile file)]
                              [(.getPath file) (slurp file)]))
            projected (projection/projection system dir)
            defaults {"requested_state" "running" "observed_state" "running"
                      "control_version" 0 "acknowledged_version" 0}
            watch-manifest {"feature_id" "run-1" "active_revision" (get bundle "id")
                            "revisions" [bundle] "attempts" {}}
            watch (review/watch-model watch-manifest "build")
            after (into {} (for [file (file-seq (jio/file dir)) :when (.isFile file)]
                             [(.getPath file) (slurp file)]))]
        (is (= defaults (get projected "runtime_control")))
        (is (= defaults (:runtime-control watch)))
        (is (not (.exists (jio/file dir ".adaptive"))))
        (is (= before after))
        (is (= "build" (get-in projected ["nodes" 0 "id"])))))))

;; ---------------------------------------------------------------------------
;; Captured selection — active revision passes DAG/routing/manifest
;; to render-report without re-reading the adaptive manifest
;; ---------------------------------------------------------------------------

(deftest projection-passes-captured-selection-to-render-report
  (testing "projection with active revision passes captured-selection to
  render-report so it does not re-read the adaptive manifest"
    (fx/with-temp-dir
     (fn [dir]
       (let [{:keys [dag routing]} (setup-run dir)
             system (assoc (fx/make-system) :env {"IMPL_DAG_LEDGER" (str dir "/missing-ledger")})
             digest (revisions/digest dag routing)
             bundle (revisions/build-bundle dag routing
                                             {"decision" "accept" "digest" digest} nil)
             manifest {"active_revision" (get bundle "id") "revisions" [bundle]
                       "attempts" {} "accepted" {} "verification" {}}
             manifest-path (str dir "/.adaptive/manifest.json")
             manifest-reads (atom 0)
             real-fs (:fs system)
             ;; Counting filesystem that wraps the real one and counts
             ;; manifest reads, offering revision B on a second read
             counting-fs (reify io/FileSystem
                           (mkdirs! [_ path] (io/mkdirs! real-fs path))
                           (write-atomic! [_ path content] (io/write-atomic! real-fs path content))
                           (read-file [_ path]
                             (if (str/ends-with? (str path) "/.adaptive/manifest.json")
                               (let [n (swap! manifest-reads inc)]
                                 (if (= 1 n)
                                   (io/read-file real-fs path)
                                   ;; Second read offers revision B
                                   (json/write-str {"active_revision" "revision-b"
                                                    "revisions" [{"id" "revision-b"
                                                                  "digest" "revision-b"
                                                                  "dag" {"task" "B" "nodes" []}
                                                                  "routing" {}
                                                                  "review" {"decision" "accept"
                                                                            "digest" "revision-b"}}]})))
                               (io/read-file real-fs path)))
                           (exists? [_ path] (io/exists? real-fs path))
                           (delete! [_ path] (io/delete! real-fs path))
                           (last-modified [_ path] (io/last-modified real-fs path))
                           (append-line! [_ path line] (io/append-line! real-fs path line))
                           (acquire-lock! [_ path] (io/acquire-lock! real-fs path))
                           (release-lock! [_ handle] (io/release-lock! real-fs handle))
                           (list-dir [_ path] (io/list-dir real-fs path)))]
         ;; Write the manifest so projection can find it
         (.mkdirs (jio/file dir ".adaptive"))
         (fx/write-file! manifest-path (json/write-str manifest))
         ;; Write stale dag.json/routing.json on disk — projection must use
         ;; the captured revision, not re-read these stale files
         (fx/write-file! (str dir "/dag.json") (json/write-str {"task" "stale" "nodes" []}))
         (fx/write-file! (str dir "/routing.json") (json/write-str {"dispatch_mode" "stale"}))
         (let [document (projection/projection (assoc system :fs counting-fs) dir)]
           (is (= 1 (get document "schema_version")))
           (is (= ["build" "verify"] (mapv #(get % "id") (get document "nodes"))))
           (is (= 1 @manifest-reads) "manifest must be read exactly once")
           ;; The report must use the captured revision's DAG, not stale files
           (is (= "projection test" (get document "task")))
           ;; No .adaptive files were created by the call
           (is (not (.exists (jio/file dir ".adaptive/review-draft.json"))))))))))

(deftest projection-draft-only-works-without-legacy-files
  (testing "projection with a valid draft works without dag.json/routing.json on disk"
    (fx/with-temp-dir
     (fn [dir]
       (let [dag (fx/dag-of (fx/node "draft-node" []))
             routing (fx/routing-for "draft-node")
             system (assoc (fx/make-system) :env {"IMPL_DAG_LEDGER" (str dir "/missing-ledger")})
             digest (revisions/digest dag routing)
             draft {"schema_version" 1 "dag" dag "routing" routing "digest" digest
                    "selected_node" "draft-node" "controls" {"cost_weight" 0.8}
                    "stale_nodes" [] "alternatives" []}]
         ;; Write only the draft — no dag.json, no routing.json, no manifest
         (fx/write-file! (str dir "/.adaptive/review-draft.json") (json/write-str draft))
         (fx/write-file! (str dir "/feature.json") (json/write-str {"id" "draft-run" "status" "planned"}))
         (let [document (projection/projection system dir)]
           (is (= 1 (get document "schema_version")))
           (is (= ["draft-node"] (mapv #(get % "id") (get document "nodes"))))
           (is (= "draft-node" (get document "selected_node")))
           (is (= 0.8 (get-in document ["controls" "cost_weight"])))
           ;; Draft-only: no active revision, so revision-id = digest
           (is (= digest (get document "revision_id")))
           (is (= digest (get document "digest")))))))))

(deftest projection-legacy-works-without-adaptive
  (testing "projection with no adaptive directory falls back to legacy dag.json/routing.json"
    (fx/with-temp-dir
     (fn [dir]
       (let [_ (setup-run dir)
             system (assoc (fx/make-system) :env {"IMPL_DAG_LEDGER" (str dir "/missing-ledger")})
             document (projection/projection system dir)]
         ;; No .adaptive directory at all
         (is (= 1 (get document "schema_version")))
         (is (= ["build" "verify"] (mapv #(get % "id") (get document "nodes"))))
         (is (= "run-1" (get document "run_id")))
         (is (nil? (get document "selected_node")))
         ;; Default controls from multiverse/view (no draft)
         (is (map? (get document "controls"))))))))

(deftest projection-missing-manifest-fails
  (testing "a missing .adaptive/manifest.json is allowed (treated as no active revision)"
    (fx/with-temp-dir
     (fn [dir]
       (let [_ (setup-run dir)
             system (assoc (fx/make-system) :env {"IMPL_DAG_LEDGER" (str dir "/missing-ledger")})]
         ;; .adaptive directory exists but no manifest.json
         (.mkdirs (jio/file dir ".adaptive"))
         (let [document (projection/projection system dir)]
           ;; Falls through to legacy — no active, no draft
           (is (= 1 (get document "schema_version")))
           (is (= ["build" "verify"] (mapv #(get % "id") (get document "nodes"))))))))))

(deftest projection-malformed-manifest-fails
  (testing "a malformed manifest.json throws"
    (fx/with-temp-dir
     (fn [dir]
       (let [system (assoc (fx/make-system) :env {"IMPL_DAG_LEDGER" (str dir "/missing-ledger")})]
         (.mkdirs (jio/file dir ".adaptive"))
         (fx/write-file! (str dir "/.adaptive/manifest.json") "not valid json {{{")
         (is (thrown? clojure.lang.ExceptionInfo
                      (projection/projection system dir))))))))

(deftest projection-draft-digest-mismatch-fails
  (testing "a review draft whose digest does not match its DAG and routing throws"
    (fx/with-temp-dir
     (fn [dir]
       (let [dag (fx/dag-of (fx/node "mismatch" []))
             routing (fx/routing-for "mismatch")
             system (assoc (fx/make-system) :env {"IMPL_DAG_LEDGER" (str dir "/missing-ledger")})
             wrong-digest (apply str (repeat 64 "a"))
             draft {"schema_version" 1 "dag" dag "routing" routing
                    "digest" wrong-digest}]
         (.mkdirs (jio/file dir ".adaptive"))
         (fx/write-file! (str dir "/.adaptive/review-draft.json") (json/write-str draft))
         (is (thrown? clojure.lang.ExceptionInfo
                      (projection/projection system dir))))))))

(deftest projection-is-read-only-no-effects
  (testing "projection never writes or initializes any file"
    (fx/with-temp-dir
     (fn [dir]
       (let [_ (setup-run dir)
             system (assoc (fx/make-system) :env {"IMPL_DAG_LEDGER" (str dir "/missing-ledger")})
             before (into {} (for [file (file-seq (jio/file dir)) :when (.isFile file)]
                               [(.getPath file) (slurp file)]))]
         (projection/projection system dir)
         (let [after (into {} (for [file (file-seq (jio/file dir)) :when (.isFile file)]
                                [(.getPath file) (slurp file)]))]
           (is (= before after) "projection must not create or modify any file")))))))

(deftest projection-accepted-id-without-attempt
  (testing "accepted ID without attempt => 'done' in projection"
    (fx/with-temp-dir
     (fn [dir]
       (let [{:keys [dag routing]} (setup-run dir)
             system (assoc (fx/make-system) :env {"IMPL_DAG_LEDGER" (str dir "/missing-ledger")})
             digest (revisions/digest dag routing)
             bundle (revisions/build-bundle dag routing
                                             {"decision" "accept" "digest" digest} nil)
             manifest {"active_revision" (get bundle "id") "revisions" [bundle]
                       "accepted" {"build" "some-accepted-value"} "attempts" {}
                       "verification" {}}
             manifest-path (str dir "/.adaptive/manifest.json")]
         (.mkdirs (jio/file dir ".adaptive"))
         (fx/write-file! manifest-path (json/write-str manifest))
         (let [document (projection/projection system dir)]
           (is (= "done" (get-in document ["nodes" 0 "status"])))
           (is (= "planned" (get-in document ["nodes" 1 "status"])))))))))
