(ns impl-dag.validate-test
  "OBS-12: the `validate` command end to end through the injected system,
  including the routing load path and the shared require-models check."
  (:require [clojure.data.json :as json]
            [clojure.test :refer [deftest is]]
            [impl-dag.cli :as cli]
            [impl-dag.document :as document]
            [impl-dag.errors :as errors]
            [impl-dag.system :as system]
            [impl-dag.validate :as validate]
            [observability.fakes :as fakes]))

(def dag-fixture
  (json/read-str (slurp "test/fixtures/python-contracts/dag_document_revisions.json")))

(def dag-doc (get dag-fixture "dag_input"))

(defn- valid-routing-doc []
  {"dispatch_mode" "parallel"
   "verification_model" "verifier"
   "decisions" {"a" {"needs_plan" false
                     "exec_model" "code"
                     "time_estimates" {"cost" 15 "fast" 5}
                     "cost_estimate" {"status" "estimated" "usd" 0.5 "basis" "prior"}}
                "b" {"needs_plan" false
                     "exec_model" "code"
                     "time_estimates" {"cost" 15 "fast" 5}
                     "cost_estimate" {"status" "estimated" "usd" 0.5 "basis" "prior"}}}})

(defn- with-run
  "Build a system over a fake fs containing dag.json (and optionally a routing
  file) in /run.  `fetch` defaults to a fake returning the routing's models."
  [{:keys [routing fetch env]}]
  (let [fs (:filesystem (fakes/fake-filesystem))
        _ (.write-atomic! fs "/run/dag.json" (json/write-str dag-doc))
        _ (when routing (.write-atomic! fs "/run/routing.json" routing))
        system (system/make-system {:env (or env {})
                                    :fs fs
                                    :fetch (or fetch (fn [] ["verifier" "code"]))})]
    system))

(defn- run-command [system args]
  (let [out (java.io.StringWriter.)
        err (java.io.StringWriter.)]
    {:code (binding [*out* out *err* err] (validate/command system args))
     :out (str out)
     :err (str err)}))

;; ---------------------------------------------------------------------------
;; require-models
;; ---------------------------------------------------------------------------

(deftest require-models-all-present
  (is (nil? (validate/require-models (fn [] ["a" "b" "c"]) ["a" "c"]))))

(deftest require-models-missing
  (is (= "model ids absent from small-router: x, y"
         (try (validate/require-models (fn [] ["a"]) ["x" "y" "a"])
              nil
              (catch clojure.lang.ExceptionInfo e (ex-message e))))))

(deftest require-models-fetch-failure-propagates
  (let [exc (try (validate/require-models
                  (fn [] (throw (errors/feature-run-error "cannot read small-router catalog at u: boom")))
                  ["a"])
                 nil
                 (catch clojure.lang.ExceptionInfo e e))]
    (is (errors/feature-run-error? exc))
    (is (= "cannot read small-router catalog at u: boom" (ex-message exc)))))

;; ---------------------------------------------------------------------------
;; parse-routing: pure text parsing, no file or catalog I/O
;; ---------------------------------------------------------------------------

(deftest parse-routing-pure-valid
  (let [[_ nodes] (document/validate-dag-document dag-doc)
        r (validate/parse-routing (json/write-str (valid-routing-doc)) nodes "/run/routing.json")]
    (is (= ["verifier" "code"] (:models r)))))

(deftest parse-routing-invalid-json-labels-the-given-path
  (let [[_ nodes] (document/validate-dag-document dag-doc)]
    (is (.startsWith (try (validate/parse-routing "{not json" nodes "/label/routing.json")
                          nil
                          (catch clojure.lang.ExceptionInfo e (ex-message e)))
                      "invalid routing file /label/routing.json: "))))

(deftest parse-routing-shape-error-wrapped-with-label
  (let [[_ nodes] (document/validate-dag-document dag-doc)]
    (is (.startsWith (try (validate/parse-routing (json/write-str {"dispatch_mode" "parallel"})
                                                  nodes "/label/routing.json")
                          nil
                          (catch clojure.lang.ExceptionInfo e (ex-message e)))
                      "invalid routing file /label/routing.json: "))))

(deftest parse-routing-contract-error-not-wrapped
  (let [[_ nodes] (document/validate-dag-document dag-doc)]
    (is (= "verification_model must differ from every execution model"
           (try (validate/parse-routing
                 (json/write-str (assoc (valid-routing-doc) "verification_model" "code"))
                 nodes "/label/routing.json")
                nil
                (catch clojure.lang.ExceptionInfo e (ex-message e)))))))

(deftest parse-routing-contract-version-check
  (let [[_ nodes] (document/validate-dag-document dag-doc)
        exc (try (validate/parse-routing (json/write-str (assoc (valid-routing-doc) "version" 2))
                                         nodes "/label/routing.json")
                 nil
                 (catch clojure.lang.ExceptionInfo e e))]
    (is (= "Unsupported routing contract version" (ex-message exc)))
    (is (= :unsupported-contract-version (:error-kind (ex-data exc))))))

;; ---------------------------------------------------------------------------
;; load-routing: system-first read, fetch only outside standalone
;; ---------------------------------------------------------------------------

(defn- routing-system
  "A minimal injected system for validate/load-routing: :fs serves the read,
  :fetch serves the catalog check.  Returns {:system .. :fake ..}."
  [fake fetch]
  {:fake fake
   :system {:fs (:filesystem fake) :fetch fetch}})

(deftest load-routing-valid
  (let [fake (fakes/fake-filesystem)
        _ (.write-atomic! ^observability.io.FileSystem (:filesystem fake)
                          "/run/routing.json" (json/write-str (valid-routing-doc)))
        [_ nodes] (document/validate-dag-document dag-doc)
        r (validate/load-routing (:system (routing-system fake (fn [] ["verifier" "code"])))
                                 nodes "/run/routing.json")]
    (is (= ["verifier" "code"] (:models r)))))

(deftest load-routing-performs-exactly-one-read
  (let [fake (fakes/fake-filesystem)
        _ (.write-atomic! ^observability.io.FileSystem (:filesystem fake)
                          "/run/routing.json" (json/write-str (valid-routing-doc)))
        [_ nodes] (document/validate-dag-document dag-doc)]
    (validate/load-routing (:system (routing-system fake (fn [] ["verifier" "code"])))
                           nodes "/run/routing.json")
    (is (= [[:read "/run/routing.json"]]
           (filterv #(= :read (first %)) (fakes/effect-log fake))))))

(deftest load-routing-standalone-never-fetches
  (let [fake (fakes/fake-filesystem)
        _ (.write-atomic! ^observability.io.FileSystem (:filesystem fake)
                          "/run/routing.json" (json/write-str (valid-routing-doc)))
        [_ nodes] (document/validate-dag-document dag-doc)
        calls (atom 0)
        poisoned (fn [] (swap! calls inc)
                   (throw (errors/feature-run-error "fetch must not be called in standalone mode")))
        r (validate/load-routing (:system (routing-system fake poisoned))
                                 nodes "/run/routing.json" {:standalone true})]
    (is (= ["verifier" "code"] (:models r)))
    (is (zero? @calls) "standalone mode must not call the injected fetch")
    (is (= [[:read "/run/routing.json"]]
           (filterv #(= :read (first %)) (fakes/effect-log fake))))))

(deftest load-routing-truthy-standalone-opts-never-fetches
  (let [fake (fakes/fake-filesystem)
        _ (.write-atomic! ^observability.io.FileSystem (:filesystem fake)
                          "/run/routing.json" (json/write-str (valid-routing-doc)))
        [_ nodes] (document/validate-dag-document dag-doc)
        calls (atom 0)
        poisoned (fn [] (swap! calls inc) ["verifier" "code"])
        r (validate/load-routing (:system (routing-system fake poisoned))
                                 nodes "/run/routing.json" true)]
    (is (= ["verifier" "code"] (:models r)))
    (is (zero? @calls) "a truthy non-map opts means standalone, as before")))

(deftest load-routing-fetches-once-outside-standalone
  (let [fake (fakes/fake-filesystem)
        _ (.write-atomic! ^observability.io.FileSystem (:filesystem fake)
                          "/run/routing.json" (json/write-str (valid-routing-doc)))
        [_ nodes] (document/validate-dag-document dag-doc)
        calls (atom 0)
        counting-fetch (fn [] (swap! calls inc) ["verifier" "code"])]
    (validate/load-routing (:system (routing-system fake counting-fetch))
                           nodes "/run/routing.json")
    (is (= 1 @calls) "the default (no opts) path checks the catalog exactly once")))

(deftest load-routing-missing-file
  (let [fake (fakes/fake-filesystem)
        [_ nodes] (document/validate-dag-document dag-doc)]
    (is (= "invalid routing file /run/routing.json: file not found"
           (try (validate/load-routing (:system (routing-system fake (fn [] [])))
                                       nodes "/run/routing.json")
                nil
                (catch clojure.lang.ExceptionInfo e (ex-message e)))))))

(deftest load-routing-injected-read-failure
  (let [fake (fakes/fake-filesystem {:fail-reads #{"/run/routing.json"}})
        [_ nodes] (document/validate-dag-document dag-doc)]
    (is (= "invalid routing file /run/routing.json: simulated read failure"
           (try (validate/load-routing (:system (routing-system fake (fn [] [])))
                                       nodes "/run/routing.json")
                nil
                (catch clojure.lang.ExceptionInfo e (ex-message e)))))))

(deftest load-routing-invalid-json
  (let [fake (fakes/fake-filesystem)
        _ (.write-atomic! ^observability.io.FileSystem (:filesystem fake)
                          "/run/routing.json" "{not json")
        [_ nodes] (document/validate-dag-document dag-doc)]
    (is (.startsWith (try (validate/load-routing (:system (routing-system fake (fn [] [])))
                                                 nodes "/run/routing.json")
                          nil
                          (catch clojure.lang.ExceptionInfo e (ex-message e)))
                      "invalid routing file /run/routing.json: "))))

(deftest load-routing-shape-error-wrapped-with-filename
  (let [fake (fakes/fake-filesystem)
        _ (.write-atomic! ^observability.io.FileSystem (:filesystem fake)
                          "/run/routing.json" (json/write-str {"dispatch_mode" "parallel"}))
        [_ nodes] (document/validate-dag-document dag-doc)]
    (is (.startsWith (try (validate/load-routing (:system (routing-system fake (fn [] [])))
                                                 nodes "/run/routing.json")
                          nil
                          (catch clojure.lang.ExceptionInfo e (ex-message e)))
                      "invalid routing file /run/routing.json: "))))

(deftest load-routing-contract-error-not-wrapped
  (let [fake (fakes/fake-filesystem)
        _ (.write-atomic! ^observability.io.FileSystem (:filesystem fake)
                          "/run/routing.json"
                          (json/write-str (assoc (valid-routing-doc) "verification_model" "code")))
        [_ nodes] (document/validate-dag-document dag-doc)]
    (is (= "verification_model must differ from every execution model"
           (try (validate/load-routing (:system (routing-system fake (fn [] ["code"])))
                                       nodes "/run/routing.json")
                nil
                (catch clojure.lang.ExceptionInfo e (ex-message e)))))))

;; ---------------------------------------------------------------------------
;; The command end to end
;; ---------------------------------------------------------------------------

(deftest validate-without-routing
  (let [system (with-run {})
        {:keys [code out]} (run-command system ["--profile" "cost" "--out-dir" "/run"])]
    (is (= 0 code))
    (is (= "valid DAG: 2 nodes\n" out))))

(deftest validate-with-routing-prints-routing-valid
  (let [system (with-run {:routing (json/write-str (valid-routing-doc))})
        {:keys [code out]} (run-command system ["--profile" "cost" "--out-dir" "/run" "--routing" "/run/routing.json"])]
    (is (= 0 code))
    (is (= "valid DAG: 2 nodes; routing valid\n" out))))

(deftest validate-missing-model-raises
  (let [system (with-run {:routing (json/write-str (valid-routing-doc))
                          :fetch (fn [] ["verifier"])})]
    (is (= "model ids absent from small-router: code"
           (try (validate/command system ["--profile" "cost" "--out-dir" "/run" "--routing" "/run/routing.json"])
                nil
                (catch clojure.lang.ExceptionInfo e (ex-message e)))))))

(deftest validate-bad-routing-file-exits-2-via-cli
  (let [system (with-run {:routing "{not json"})
        err (java.io.StringWriter.)
        code (binding [*err* err]
               (cli/main ["validate" "--profile" "cost" "--out-dir" "/run" "--routing" "/run/routing.json"] system))]
    (is (= 2 code))
    (is (.startsWith (str err) "ERROR: invalid routing file /run/routing.json: "))))

(deftest validate-missing-model-exits-2-via-cli
  (let [system (with-run {:routing (json/write-str (valid-routing-doc))
                          :fetch (fn [] ["verifier"])})
        err (java.io.StringWriter.)
        code (binding [*err* err]
               (cli/main ["validate" "--profile" "cost" "--out-dir" "/run" "--routing" "/run/routing.json"] system))]
    (is (= 2 code))
    (is (= "ERROR: model ids absent from small-router: code\n" (str err)))))

(deftest validate-missing-dag-exits-2-via-cli
  (let [system (system/make-system {:env {} :fs (:filesystem (fakes/fake-filesystem))
                                    :fetch (fn [] [])})
        err (java.io.StringWriter.)
        code (binding [*err* err]
               (cli/main ["validate" "--profile" "cost" "--out-dir" "/absent"] system))]
    (is (= 2 code))
    (is (.startsWith (str err) "ERROR: invalid or missing /absent/dag.json: "))))
