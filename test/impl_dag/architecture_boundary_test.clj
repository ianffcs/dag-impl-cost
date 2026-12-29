(ns impl-dag.architecture-boundary-test
  "Stage 0 of the configuration/I/O architecture refactor.

  Two responsibilities, both established BEFORE any production interface
  changes:

  1. A static architecture boundary test.  It reads the `ns` forms and code
     forms of the pure DAG modules (`impl-dag.document`, `impl-dag.revisions`)
     with `clojure.core/read` — never evaluating the production namespaces —
     and forbids ambient `slurp`/`spit` and imports of optional model-service
     client namespaces.  Explicit adapters (observability.io, run-store,
     judgment) stay allowed.  Stage 1+ migrations must keep this green.

  2. A deterministic behavior characterization.  Current observable behavior
     of the configuration and DAG surfaces is captured as versioned EDN
     fixtures under `test/fixtures/architecture-baseline/`: `.env` parsing and
     loading, `config` (text and `--json`), DAG validation/loading,
     `revisions/split-dag` + bundle building, routing load success/error
     values, and digests.  Inputs are fully fixed (fake filesystem paths such
     as `/baseline-out`, no temporary directories, UUIDs, timestamps, or
     process ids), so no normalization is required and every fixture is
     byte-stable.  Re-run the characterization after each migration stage;
     only intentional behavior changes may move a fixture.

     Capture mode: ARCH_BASELINE_CAPTURE=1 rewrites the fixtures.  Normal
     runs byte-compare the checked-in fixtures."
  (:require [clojure.data.json :as json]
            [clojure.java.io :as io]
            [clojure.set :as set]
            [clojure.test :refer [deftest is]]
            [impl-dag.config :as config]
            [impl-dag.document :as document]
            [impl-dag.errors :as errors]
            [impl-dag.judgment :as judgment]
            [impl-dag.revisions :as revisions]
            [impl-dag.settings :as settings]
            [impl-dag.validate :as validate]
            [observability.fakes :as fakes])
  (:import [java.io PushbackReader]))

;; ---------------------------------------------------------------------------
;; 1. Static architecture boundary (reads ns/code forms; never evaluates)
;; ---------------------------------------------------------------------------

(def pure-dag-module-files
  {"src/impl_dag/document.clj"  'impl-dag.document
   "src/impl_dag/revisions.clj" 'impl-dag.revisions})

(def optional-model-service-namespaces
  "Optional model/router service client namespaces.  Pure DAG modules must not
  import these: model discovery, pricing, and routing client access belong to
  explicit adapters injected through the system, not to pure parsing and
  transformation code.  Keep this list in sync with the service-client
  namespaces in src/impl_dag."
  '#{impl-dag.catalog
     impl-dag.deepinfra-candidates
     impl-dag.kev
     impl-dag.model-assignment
     impl-dag.model-facts
     impl-dag.model-ladder
     impl-dag.price-snapshot
     impl-dag.predict
     impl-dag.quote
     impl-dag.router-chat
     impl-dag.router-client
     impl-dag.router-verifier
     impl-dag.swe
     impl-dag.swe-contract
     impl-dag.swe-dispatch
     impl-dag.swe-wire
     impl-dag.swe-workspace})

(defn- read-source-forms
  "Read every top-level form of `path` without evaluating."
  [path]
  (with-open [reader (PushbackReader. (io/reader path))]
    (loop [forms []]
      (let [form (read {:eof ::eof :read-cond :allow} reader)]
        (if (= ::eof form)
          forms
          (recur (conj forms form)))))))

(defn- ns-declaration [forms]
  (first (filter #(and (seq? %) (= 'ns (first %))) forms)))

(defn- require-clause? [form]
  (and (seq? form) (contains? #{:require :require-macros} (first form))))

(defn- require-spec->namespace [spec]
  (cond
    (symbol? spec) spec
    (seq? spec) (first spec)
    :else nil))

(defn- required-namespaces
  "Every namespace imported by the `ns` form, from the declaration only."
  [ns-decl]
  (->> (filter require-clause? ns-decl)
       (mapcat rest)
       (keep require-spec->namespace)
       set))

(defn- forbidden-effect-symbols
  "Every occurrence of ambient slurp/spit anywhere in the code forms."
  [forms]
  (letfn [(walk [form]
            (cond
              (seq? form) (mapcat walk form)
              (symbol? form) (when (contains? #{"slurp" "spit"} (name form))
                               [(str form)])
              (map? form) (mapcat walk (concat (keys form) (vals form)))
              (coll? form) (mapcat walk form)
              :else []))]
    (distinct (mapcat walk forms))))

(deftest pure-dag-modules-declare-no-optional-model-service-imports
  (doseq [[file expected-ns] pure-dag-module-files]
    (let [decl (ns-declaration (read-source-forms file))]
      (is (some? decl) (str file " must contain an ns form"))
      (is (= expected-ns (second decl))
          (str file " must declare " expected-ns ", found " (second decl)))
      (let [forbidden (set/intersection
                       optional-model-service-namespaces
                       (required-namespaces decl))]
        (is (empty? forbidden)
            (str file " imports optional model-service namespaces " forbidden
                 "; route model access through an injected adapter instead"))))))

(deftest pure-dag-modules-use-no-ambient-slurp-or-spit
  (doseq [[file _] pure-dag-module-files]
    (let [forms (read-source-forms file)]
      (is (empty? (forbidden-effect-symbols forms))
          (str file " uses ambient slurp/spit; file I/O must go through the"
               " injected filesystem adapter")))))

;; ---------------------------------------------------------------------------
;; 2. Deterministic behavior characterization
;; ---------------------------------------------------------------------------

(def fixture-dir "test/fixtures/architecture-baseline")

;; Fully fixed inputs: no temporary directories, UUIDs, timestamps, or pids.

(def baseline-env-text
  "# baseline .env exercising the supported grammar
export SMALL_ROUTER_URL=\"http://127.0.0.1:9999\"  # inline comment
QWEN = qwen-code
MAX_WALL_TIME='30m'
MAX_PARALLEL=6
BARE=value with spaces
# trailing comment
")

(def baseline-env-file "/baseline/.env")

(def baseline-shell-env
  {"IMPL_DAG_ENV_FILE" baseline-env-file
   "SMALL_ROUTER_URL" "http://shell.example:1"
   "OBS_JDBC_PASSWORD" "shell-secret"})

(def baseline-env-file-text
  "MAX_PARALLEL=6
NEW_ONLY=from-file
OBS_JDBC_USER=file-user
")

(def dag-doc
  {"version" 1
   "nodes" [{"id" "alpha" "brief" "do alpha" "writes" ["src/a.clj"]}
            {"id" "beta" "brief" "do beta" "deps" ["alpha"] "writes" ["src/b.clj"]}
            {"id" "gamma" "brief" "do gamma" "deps" ["beta"]}]})

(def routing-doc
  {"version" 1
   "dispatch_mode" "parallel"
   "verification_model" "verifier"
   "decisions"
   {"alpha" {"needs_plan" false
             "exec_model" "code"
             "time_estimates" {"cost" 15 "fast" 5}
             "cost_estimate" {"status" "estimated" "usd" 0.5 "basis" "prior"}}
    "beta" {"needs_plan" false
            "exec_model" "code"
            "time_estimates" {"cost" 15 "fast" 5}
            "cost_estimate" {"status" "estimated" "usd" 0.5 "basis" "prior"}}
    "gamma" {"needs_plan" false
             "exec_model" "code"
             "time_estimates" {"cost" 15 "fast" 5}
             "cost_estimate" {"status" "estimated" "usd" 0.5 "basis" "prior"}}}})

(def baseline-out-dir "/baseline-out")

(defn- message-of [f]
  (try
    (f)
    ::no-error
    (catch Exception exc (ex-message exc))))

(defn- with-fake-fs
  "Build a fake filesystem seeded with `path -> content` string writes."
  [writes]
  (let [{:keys [filesystem] :as fake} (fakes/fake-filesystem)]
    (doseq [[path content] writes]
      (.write-atomic! ^observability.io.FileSystem filesystem path content))
    fake))

;; -- env.edn ----------------------------------------------------------------

(defn- env-baseline []
  {:fixture "env"
   :version 1
   :normalization "none — inputs are fully fixed (no temp dirs, UUIDs, timestamps, or pids)"
   :parse-env
   {:grammar (settings/parse-env baseline-env-text baseline-env-file)
    :export-and-inline-comment (settings/parse-env "export A=\"b\"  # note\nC='d'\n" "x.env")
    :errors
    {:no-separator (message-of #(settings/parse-env "NOT A LINE\n" "x.env"))
     :invalid-name (message-of #(settings/parse-env "1BAD=x\n" "x.env"))
     :unterminated-quote (message-of #(settings/parse-env "A=\"unterminated\n" "x.env"))
     :trailing-text-after-quote (message-of #(settings/parse-env "A='x' junk\n" "x.env"))
     :label-and-line-in-text (message-of #(settings/parse-env "A=1\nB\n" "x.env"))}}
   :load-env
   {:with-file
    (let [{:keys [filesystem]} (with-fake-fs {baseline-env-file baseline-env-file-text})]
      (settings/load-env baseline-shell-env filesystem))
    :missing-file
    (let [{:keys [filesystem]} (fakes/fake-filesystem)]
      (settings/load-env {"IMPL_DAG_ENV_FILE" "/baseline/absent.env"} filesystem))
    :shell-precedence
    (let [{:keys [filesystem]} (with-fake-fs {baseline-env-file baseline-env-file-text})]
      (select-keys (settings/load-env baseline-shell-env filesystem)
                   [:from-file :loaded-path]))}
   :source-attribution
   {:from-file {:name "MAX_PARALLEL" :source (settings/source-of {"MAX_PARALLEL" "6"} {"MAX_PARALLEL" "6"} "MAX_PARALLEL")}
    :shell {:name "SMALL_ROUTER_URL" :source (settings/source-of {"SMALL_ROUTER_URL" "a"} {} "SMALL_ROUTER_URL")}
    :default {:name "QWEN" :source (settings/source-of {} {} "QWEN")}
    :secret-masked {:name "OBS_JDBC_PASSWORD"
                    :masked (settings/is-secret "OBS_JDBC_PASSWORD")}}})

;; -- config-cli.edn ---------------------------------------------------------

(defn- config-baseline []
  (let [{:keys [filesystem]} (with-fake-fs {baseline-env-file baseline-env-file-text})
        system {:env baseline-shell-env :fs filesystem}]
    {:fixture "config-cli"
     :version 1
     :normalization "none — inputs are fully fixed"
     :json (with-out-str (config/run system ["--json"]))
     :text (with-out-str (config/run system []))
     :exit-code (let [out (java.io.StringWriter.)]
                  (binding [*out* out] (config/run system ["--json"])))}))

;; -- dag.edn ----------------------------------------------------------------

(defn- dag-validation-baseline []
  (let [[validated-dag nodes] (document/validate-dag-document dag-doc)
        {:keys [filesystem]} (with-fake-fs {(document/dag-path baseline-out-dir)
                                            (json/write-str dag-doc)})]
    {:fixture "dag"
     :version 1
     :normalization "none — inputs are fully fixed"
     :validated {:dag validated-dag
                 :nodes nodes
                 :node-order (mapv #(get % "id") (get validated-dag "nodes"))}
     :load-dag
     {:success (document/load-dag {:fs filesystem :env {}} baseline-out-dir)
      :missing-file (message-of #(document/load-dag {:fs (:filesystem (fakes/fake-filesystem)) :env {}} "/nowhere"))
      :node-cap (let [{:keys [filesystem]} (with-fake-fs {(document/dag-path baseline-out-dir)
                                                          (json/write-str dag-doc)})]
                  (message-of #(document/load-dag {:fs filesystem :env {"IMPL_DAG_MAX_NODES" "2"}}
                                                  baseline-out-dir)))}
     :errors
     {:missing-nodes (message-of #(document/validate-dag-document {"version" 1}))
      :empty-nodes (message-of #(document/validate-dag-document {"version" 1 "nodes" []}))
      :non-map-node (message-of #(document/validate-dag-document {"nodes" ["x"]}))
      :invalid-node-id (message-of #(document/validate-dag-document
                                     {"nodes" [{"id" "a b" "brief" "x"}]}))
      :duplicate-node-id (message-of #(document/validate-dag-document
                                       {"nodes" [{"id" "a" "brief" "x"} {"id" "a" "brief" "y"}]}))
      :no-brief (message-of #(document/validate-dag-document {"nodes" [{"id" "a" "brief" "  "}]}))
      :bad-direction (message-of #(document/validate-dag-document
                                   {"nodes" [{"id" "a" "brief" "x" "direction" "sideways"}]}))
      :unknown-deps (message-of #(document/validate-dag-document
                                  {"nodes" [{"id" "a" "brief" "x"}
                                            {"id" "b" "brief" "y" "deps" ["zzz"]}]}))
      :cycle (message-of #(document/validate-dag-document
                          {"nodes" [{"id" "a" "brief" "x" "deps" ["b"]}
                                    {"id" "b" "brief" "y" "deps" ["a"]}]}))
      :overlapping-writes (message-of #(document/validate-dag-document
                                       {"nodes" [{"id" "a" "brief" "x" "writes" ["src/x"]}
                                                 {"id" "b" "brief" "y" "writes" ["src/x/y.clj"]}]}))}}))

;; -- routing.edn ------------------------------------------------------------

(defn- routing-baseline []
  (let [routing-path (str baseline-out-dir java.io.File/separator "routing.json")
        fetch (fn [] ["verifier" "code"])
        [_ nodes] (document/validate-dag-document dag-doc)
        parse-nodes (fn [] (second (document/validate-dag-document dag-doc)))]
    {:fixture "routing"
     :version 1
     :normalization "none — inputs are fully fixed"
     :parse-routing (let [r (judgment/parse-routing routing-doc (keys nodes))]
                      {:raw (:raw r) :models (:models r)})
     :load-routing
     {:success
      (let [{:keys [filesystem]} (with-fake-fs {routing-path (json/write-str routing-doc)})
            r (validate/load-routing {:fs filesystem :fetch fetch} (parse-nodes) routing-path nil)]
        {:raw (:raw r) :models (:models r)})
      :standalone-skips-fetch
      (let [{:keys [filesystem]} (with-fake-fs {routing-path (json/write-str routing-doc)})
            poisoned-fetch (fn [] (throw (errors/feature-run-error "fetch must not be called in standalone mode")))
            r (validate/load-routing {:fs filesystem :fetch poisoned-fetch} (parse-nodes) routing-path
                                     {:standalone true})]
        {:raw (:raw r) :models (:models r)})
      :missing-file (let [{:keys [filesystem]} (fakes/fake-filesystem)]
                      (message-of #(validate/load-routing {:fs filesystem :fetch fetch} (parse-nodes) routing-path nil)))
      :invalid-json (let [{:keys [filesystem]} (with-fake-fs {routing-path "{not json"})]
                      (message-of #(validate/load-routing {:fs filesystem :fetch fetch} (parse-nodes) routing-path nil)))
      :shape-error-wrapped (let [{:keys [filesystem]} (with-fake-fs {routing-path (json/write-str {"dispatch_mode" "parallel"})})]
                             (message-of #(validate/load-routing {:fs filesystem :fetch fetch} (parse-nodes) routing-path nil)))
      :contract-error-unwrapped (let [bad (assoc routing-doc "verification_model" "code")
                                      {:keys [filesystem]} (with-fake-fs {routing-path (json/write-str bad)})]
                                  (message-of #(validate/load-routing {:fs filesystem :fetch (fn [] ["code"])} (parse-nodes) routing-path nil)))}
     :require-models
     {:missing (message-of #(validate/require-models (fn [] ["a"]) ["x" "y" "a"]))
      :fetch-failure (message-of #(validate/require-models
                                   (fn [] (throw (errors/feature-run-error "cannot read small-router catalog at u: boom")))
                                   ["a"]))}}))

;; -- revisions.edn ----------------------------------------------------------

(defn- revisions-baseline []
  (let [split-children [{"id" "beta-1" "brief" "part one" "deps" [] "writes" ["src/b1.clj"]}
                        {"id" "beta-2" "brief" "part two" "deps" ["beta-1"] "writes" ["src/b2.clj"]}]
        split-result (revisions/split-dag dag-doc "beta" split-children)
        digest (revisions/digest dag-doc routing-doc)
        review {"decision" "accept" "digest" digest}]
    {:fixture "revisions"
     :version 1
     :normalization "none — inputs are fully fixed"
     :split-dag
     {:success {:dag split-result
                :node-order (mapv #(get % "id") (get split-result "nodes"))}
      :unknown-node (message-of #(revisions/split-dag dag-doc "zzz" split-children))
      :empty-children (message-of #(revisions/split-dag dag-doc "beta" []))
      :reused-child-id (message-of #(revisions/split-dag dag-doc "beta" [{"id" "alpha" "brief" "x"}]))
      :depth-cap (message-of #(revisions/split-dag dag-doc "beta" split-children {:max-depth 2}))}
     :build-bundle
     {:success (revisions/build-bundle dag-doc routing-doc review)
      :bad-decision (message-of #(revisions/build-bundle dag-doc routing-doc {"decision" "reject" "digest" digest}))
      :bad-digest (message-of #(revisions/build-bundle dag-doc routing-doc {"decision" "accept" "digest" "0" "parent" "p"}))}
     :authorize-yolo (revisions/authorize-yolo dag-doc routing-doc "parent-1")}))

;; -- digests.edn ------------------------------------------------------------

(defn- digests-baseline []
  {:fixture "digests"
   :version 1
   :normalization "none — inputs are fully fixed"
   :document-digest (revisions/digest dag-doc routing-doc)
   :node-content-digest (revisions/node-content-digest
                         (first (get dag-doc "nodes"))
                         (get-in routing-doc ["decisions" "alpha"]))
   :node-content-digests (revisions/node-content-digests dag-doc routing-doc)
   :sha256-hex (revisions/sha256-hex "hello\nworld")})

;; -- canonical rendering, capture, and comparison ---------------------------

(defn- canonicalize [value]
  (cond
    (map? value)
    (into (sorted-map-by (fn [a b] (compare (pr-str a) (pr-str b))))
          (map (fn [[k v]] [k (canonicalize v)]))
          value)
    (sequential? value) (mapv canonicalize value)
    (set? value)
    (into (sorted-set-by (fn [a b] (compare (pr-str a) (pr-str b))))
          (map canonicalize)
          value)
    :else value))

(defn- render-fixture [value]
  (binding [*print-length* nil *print-level* nil]
    (str (pr-str (canonicalize value)) "\n")))

(defn- baseline-fixtures []
  {"env.edn" (render-fixture (env-baseline))
   "config-cli.edn" (render-fixture (config-baseline))
   "dag.edn" (render-fixture (dag-validation-baseline))
   "routing.edn" (render-fixture (routing-baseline))
   "revisions.edn" (render-fixture (revisions-baseline))
   "digests.edn" (render-fixture (digests-baseline))})

(deftest architecture-baseline-matches-checked-in-fixtures
  (doseq [[filename expected] (baseline-fixtures)
          :let [file (io/file fixture-dir filename)]]
      (if (= "1" (System/getenv "ARCH_BASELINE_CAPTURE"))
      (do (io/make-parents file)
          (spit file expected))
      (do
        (is (.exists file)
            (str file " is missing; run with ARCH_BASELINE_CAPTURE=1 to (re)capture"))
        (when (.exists file)
          (is (= expected (slurp file))
              (str "behavior drift against " filename
                   "; re-run with ARCH_BASELINE_CAPTURE=1 and review the diff")))))))

(deftest architecture-baseline-is-byte-identical-across-regenerations
  (let [runs (repeatedly 3 #(baseline-fixtures))]
    (is (apply = runs)
        "regenerating every baseline three times must produce byte-identical output")))
