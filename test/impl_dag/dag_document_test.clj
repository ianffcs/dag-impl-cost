(ns impl-dag.dag-document-test
  "OBS-12: dag_document parity tests against the Python oracle fixture
  test/fixtures/python-contracts/dag_document_revisions.json."
  (:require [clojure.data.json :as json]
            [clojure.test :refer [deftest is testing]]
            [impl-dag.document :as document]
            [impl-dag.errors :as errors]
            [observability.fakes :as fakes]))

(def fixture
  (json/read-str (slurp "test/fixtures/python-contracts/dag_document_revisions.json")))

(defn- err-message [f]
  (try (f) nil (catch clojure.lang.ExceptionInfo e (ex-message e))))

(defn- strip-error-type
  "The Python fixtures record `f\"{type(exc).__name__}: {exc}\"` (capture.py:132),
  so a golden `expected_error` carries a `DagError: ` type prefix that the
  Clojure error message (Python's bare `str(exc)`) does not."
  [expected]
  (if (string? expected)
    (second (re-find #"^[A-Za-z]*Error: (.*)$" expected))
    expected))

;; ---------------------------------------------------------------------------
;; Golden validate_cases
;; ---------------------------------------------------------------------------

(deftest golden-validate-cases
  (doseq [case (get fixture "validate_cases")
          :let [name (get case "name")
                input (get case "input" (get fixture "dag_input"))]]
    (testing name
      (if-let [expected (get case "expected_error")]
        (is (= (strip-error-type expected) (err-message #(document/validate-dag-document input))))
        (do
          (is (= "OK" (get case "expected")))
          (is (some? (document/validate-dag-document input))))))))

(deftest valid-dag-returns-dag-and-nodes
  (let [[dag nodes] (document/validate-dag-document (get fixture "dag_input"))]
    (testing "nodes is a map keyed by node id"
      (is (= #{"a" "b"} (set (keys nodes)))))
    (testing "deps and writes are defaulted to vectors"
      (is (= [] (get-in nodes ["a" "deps"])))
      (is (= ["docs/a.md"] (get-in nodes ["a" "writes"])))
      (is (= ["a"] (get-in nodes ["b" "deps"]))))
    (testing "the returned dag is the deep-copied document"
      (is (= (get fixture "dag_input") dag)))))

(deftest node-id-and-brief-rules
  (testing "a non-string id renders with Python repr"
    (is (= "invalid node id: 'a b'"
           (err-message #(document/validate-dag-document
                          {"nodes" [{"id" "a b" "brief" "x" "deps" [] "writes" []}]})))))
  (testing "duplicate node id"
    (is (= "duplicate node id: a"
           (err-message #(document/validate-dag-document
                          {"nodes" [{"id" "a" "brief" "x" "deps" [] "writes" []}
                                    {"id" "a" "brief" "y" "deps" [] "writes" []}]})))))
  (testing "blank brief"
    (is (= "node a has no brief"
           (err-message #(document/validate-dag-document
                          {"nodes" [{"id" "a" "brief" "  " "deps" [] "writes" []}]})))))
  (testing "deps and writes must be lists"
    (is (= "node a deps and writes must be lists"
           (err-message #(document/validate-dag-document
                          {"nodes" [{"id" "a" "brief" "x" "deps" "nope" "writes" []}]})))))
  (testing "deps must be node ids"
    (is (= "node a deps must be node ids"
           (err-message #(document/validate-dag-document
                          {"nodes" [{"id" "a" "brief" "x" "deps" [1] "writes" []}]})))))
  (testing "writes must be non-empty paths"
    (is (= "node a writes must be non-empty paths"
           (err-message #(document/validate-dag-document
                          {"nodes" [{"id" "a" "brief" "x" "deps" [] "writes" [""]}]}))))))

(deftest max-nodes-cap
  (is (= "DAG has 2 nodes; IMPL_DAG_MAX_NODES is 1"
         (err-message #(document/validate-dag-document (get fixture "dag_input") 1))))
  (testing "a cap at or above the count passes"
    (is (some? (document/validate-dag-document (get fixture "dag_input") 2)))))

;; ---------------------------------------------------------------------------
;; Write-scope overlap rules
;; ---------------------------------------------------------------------------

(deftest unrelated-overlap-rejected-dependency-ordered-allowed
  (testing "dependency-ordered nodes may overlap"
    (is (some? (document/validate-dag-document
                {"nodes" [{"id" "a" "brief" "x" "deps" [] "writes" ["p"]}
                          {"id" "b" "brief" "x" "deps" ["a"] "writes" ["p"]}]}))))
  (testing "unrelated overlapping writes are rejected"
    (is (= "unrelated nodes a and b have overlapping writes"
           (err-message #(document/validate-dag-document
                          {"nodes" [{"id" "a" "brief" "x" "deps" [] "writes" ["p"]}
                                    {"id" "b" "brief" "x" "deps" [] "writes" ["p"]}]})))))
  (testing "parent/child scopes overlap"
    (is (= "unrelated nodes a and b have overlapping writes"
           (err-message #(document/validate-dag-document
                          {"nodes" [{"id" "a" "brief" "x" "deps" [] "writes" ["src"]}
                                    {"id" "b" "brief" "x" "deps" [] "writes" ["src/x.clj"]}]})))))
  (testing "disjoint writes are fine"
    (is (some? (document/validate-dag-document
                {"nodes" [{"id" "a" "brief" "x" "deps" [] "writes" ["src/a.clj"]}
                          {"id" "b" "brief" "x" "deps" [] "writes" ["src/b.clj"]}]})))))

(deftest scopes-overlap-helper
  (is (document/scopes-overlap "p" "p"))
  (is (document/scopes-overlap "src" "src/x.clj"))
  (is (document/scopes-overlap "src/x.clj" "src"))
  (is (not (document/scopes-overlap "src/a.clj" "src/b.clj")))
  (testing "normalization collapses ./"
    (is (document/scopes-overlap "./src" "src/x"))))

(deftest dependency-and-cycle-rules
  (testing "unknown deps are reported sorted"
    (is (= "node a has unknown deps: m, z"
           (err-message #(document/validate-dag-document
                          {"nodes" [{"id" "a" "deps" ["z" "m" "b"] "brief" "x" "writes" []}
                                    {"id" "b" "deps" [] "brief" "x" "writes" []}]})))))
  (testing "a self-dependency is a cycle"
    (is (= "cycle detected at node a"
           (err-message #(document/validate-dag-document
                          {"nodes" [{"id" "a" "deps" ["a"] "brief" "x" "writes" []}]})))))
  (testing "a three-node cycle is detected"
    (is (= "cycle detected at node a"
           (err-message #(document/validate-dag-document
                          {"nodes" [{"id" "a" "deps" ["b"] "brief" "x" "writes" []}
                                    {"id" "b" "deps" ["c"] "brief" "x" "writes" []}
                                    {"id" "c" "deps" ["a"] "brief" "x" "writes" []}]})))))
  (testing "the cycle is reported at the first node in document order"
    (is (= "cycle detected at node z"
           (err-message #(document/validate-dag-document
                          {"nodes" [{"id" "z" "deps" ["y"] "brief" "x" "writes" []}
                                    {"id" "y" "deps" ["z"] "brief" "x" "writes" []}]}))))))

(deftest normalized-write-overlap
  (testing "a `..` segment normalizes before the overlap test"
    (is (= "unrelated nodes a and b have overlapping writes"
           (err-message #(document/validate-dag-document
                          {"nodes" [{"id" "a" "deps" [] "brief" "x" "writes" ["src/../src/x"]}
                                    {"id" "b" "deps" [] "brief" "x" "writes" ["src/x"]}]}))))))

(deftest nodes-shape-errors
  (testing "a missing nodes key reports the Python KeyError text"
    (is (= "invalid DAG document: 'nodes'" (err-message #(document/validate-dag-document {})))))
  (testing "a null or empty nodes list reports the empty assertion text"
    (is (= "invalid DAG document: " (err-message #(document/validate-dag-document {"nodes" nil}))))
    (is (= "invalid DAG document: " (err-message #(document/validate-dag-document {"nodes" []})))))
  (testing "a non-object node is rejected"
    (is (= "DAG nodes must be objects"
           (err-message #(document/validate-dag-document {"nodes" [1]}))))))

(deftest node-ancestors-transitive
  (let [nodes {"a" {"deps" []} "b" {"deps" ["a"]} "c" {"deps" ["b"]}}]
    (is (= #{"a" "b"} (document/node-ancestors nodes "c")))
    (is (= #{} (document/node-ancestors nodes "a")))))

;; ---------------------------------------------------------------------------
;; parse-dag: pure text parsing, no filesystem
;; ---------------------------------------------------------------------------

(deftest parse-dag-pure-valid
  (let [[dag nodes] (document/parse-dag (json/write-str (get fixture "dag_input"))
                                        "/anywhere/dag.json")]
    (testing "parses and validates without any filesystem access"
      (is (= #{"a" "b"} (set (keys nodes))))
      (is (= (get fixture "dag_input") dag)))
    (testing "a nil max-nodes imposes no cap"
      (is (some? (document/parse-dag (json/write-str (get fixture "dag_input"))
                                     "/anywhere/dag.json" nil))))))

(deftest parse-dag-invalid-json-labels-the-given-path
  (is (.startsWith (err-message #(document/parse-dag "{not json" "/label/dag.json"))
                   "invalid or missing /label/dag.json: ")))

(deftest parse-dag-max-nodes-cap
  (is (= "DAG has 2 nodes; IMPL_DAG_MAX_NODES is 1"
         (err-message #(document/parse-dag (json/write-str (get fixture "dag_input"))
                                           "/label/dag.json" 1))))
  (testing "a cap at or above the count passes"
    (is (some? (document/parse-dag (json/write-str (get fixture "dag_input"))
                                   "/label/dag.json" 2)))))

(deftest parse-dag-surfaces-validation-errors
  (is (= "invalid DAG document: 'nodes'"
         (err-message #(document/parse-dag "{\"version\": 1}" "/label/dag.json")))))

;; ---------------------------------------------------------------------------
;; load-dag: system-first read through the injected fs
;; ---------------------------------------------------------------------------

(defn- dag-system
  "A minimal injected system for document/load-dag: only :fs and :env are
  used.  Returns {:system .. :fake ..} so tests can inspect the effect log."
  ([fake] (dag-system fake {}))
  ([fake env]
   {:fake fake
    :system {:fs (:filesystem fake) :env env}}))

(deftest load-dag-reads-and-validates
  (let [fake (fakes/fake-filesystem)
        _ (.write-atomic! ^observability.io.FileSystem (:filesystem fake)
                          "/run/dag.json" (json/write-str (get fixture "dag_input")))
        [dag nodes] (document/load-dag (:system (dag-system fake)) "/run")]
    (is (= #{"a" "b"} (set (keys nodes))))
    (is (= (get fixture "dag_input") dag))))

(deftest load-dag-performs-exactly-one-read
  (let [fake (fakes/fake-filesystem)
        _ (.write-atomic! ^observability.io.FileSystem (:filesystem fake)
                          "/run/dag.json" (json/write-str (get fixture "dag_input")))]
    (document/load-dag (:system (dag-system fake)) "/run")
    (is (= [[:read "/run/dag.json"]]
           (filterv #(= :read (first %)) (fakes/effect-log fake))))))

(deftest load-dag-missing-file
  (let [fake (fakes/fake-filesystem)]
    (is (= "invalid or missing /run/dag.json: file not found"
           (err-message #(document/load-dag (:system (dag-system fake)) "/run"))))))

(deftest load-dag-invalid-json
  (let [fake (fakes/fake-filesystem)
        _ (.write-atomic! ^observability.io.FileSystem (:filesystem fake)
                          "/run/dag.json" "{not json")]
    (is (.startsWith (err-message #(document/load-dag (:system (dag-system fake)) "/run"))
                     "invalid or missing /run/dag.json: "))))

(deftest load-dag-injected-read-failure
  (let [fake (fakes/fake-filesystem {:fail-reads #{"/run/dag.json"}})]
    (is (= "invalid or missing /run/dag.json: simulated read failure"
           (err-message #(document/load-dag (:system (dag-system fake)) "/run"))))
    (is (= [[:read "/run/dag.json"]] (fakes/effect-log fake)))))

(deftest load-dag-applies-max-nodes-from-env
  (let [fake (fakes/fake-filesystem)
        _ (.write-atomic! ^observability.io.FileSystem (:filesystem fake)
                          "/run/dag.json" (json/write-str (get fixture "dag_input")))]
    (is (= "DAG has 2 nodes; IMPL_DAG_MAX_NODES is 1"
           (err-message #(document/load-dag (:system (dag-system fake {"IMPL_DAG_MAX_NODES" "1"}))
                                            "/run"))))
    (testing "an absent setting imposes no cap"
      (is (some? (document/load-dag (:system (dag-system fake)) "/run"))))))

(deftest errors-are-feature-run-errors
  (is (errors/feature-run-error?
       (try (document/validate-dag-document {"nodes" []})
            (catch clojure.lang.ExceptionInfo e e)))))
