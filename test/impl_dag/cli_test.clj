(ns impl-dag.cli-test
  "OBS-12: CLI dispatch seam tests — lazy resolution, usage/exit codes, and the
  production RouterFetch against an in-process HttpServer."
  (:require [clojure.data.json :as json]
            [clojure.test :refer [deftest is testing]]
            [impl-dag.cli :as cli]
            [impl-dag.artifact-gc :as artifact-gc]
            [impl-dag.errors :as errors]
            [impl-dag.executor :as executor]
            [impl-dag.feature :as feature]
            [impl-dag.run-store :as run-store]
            [impl-dag.speculation :as speculation]
            [impl-dag.system :as system]
            [observability.fakes :as fakes]
            [observability.io :as io])
  (:import [com.sun.net.httpserver HttpExchange HttpHandler HttpServer]
           [java.net InetSocketAddress]
           [java.nio.charset StandardCharsets]))

;; ---------------------------------------------------------------------------
;; Command table / lazy dispatch
;; ---------------------------------------------------------------------------

(deftest command-table-covers-impl-dag-commands
  (is (= #{"config" "judgment-command" "catalog" "deepinfra-candidates"
           "validate" "render" "predict" "plan" "run" "adaptive"
           "ledger" "run-history" "balanced-routing" "iteration-cost" "kimi-cost" "cost-org" "install" "preflight"
           "grill" "decision-eval" "single-task" "audit-checkpoint" "audit-verify" "state-tracking"}
         (set (keys cli/commands))))
  (testing "every command maps to a fully-qualified handler symbol"
    (is (every? #(and (symbol? %) (namespace %)) (vals cli/commands)))))

(deftest every-command-resolves-to-a-handler
  (testing "each table symbol resolves to a var"
    (doseq [[name sym] cli/commands]
      (is (var? (cli/resolve-handler sym)) (str name " -> " sym)))))

(deftest resolve-handler-throws-feature-run-error
  (is (errors/feature-run-error?
       (try (cli/resolve-handler 'impl-dag.nope/command)
            (catch clojure.lang.ExceptionInfo e e)))))

;; ---------------------------------------------------------------------------
;; Usage / exit codes
;; ---------------------------------------------------------------------------

(deftest help-exits-zero-with-usage
  (let [out (java.io.StringWriter.)
        code (binding [*out* out] (cli/main ["--help"] (system/make-system {:env {}})))]
    (is (= 0 code))
    (is (.contains (str out) "usage: impl-dag"))
    (is (.contains (str out) "config"))
    (is (.contains (str out) "judgment-command"))))

(deftest no-command-exits-two-with-usage
  (let [err (java.io.StringWriter.)
        code (binding [*err* err] (cli/main [] (system/make-system {:env {}})))]
    (is (= 2 code))
    (is (.contains (str err) "usage: impl-dag"))))

(deftest unknown-command-exits-two
  (let [err (java.io.StringWriter.)
        code (binding [*err* err] (cli/main ["bogus"] (system/make-system {:env {}})))]
    (is (= 2 code))
    (is (.contains (str err) "unknown command: bogus"))))

;; ---------------------------------------------------------------------------
;; config text output — Python list repr for the fixed line
;; ---------------------------------------------------------------------------

(deftest config-text-fixed-line-uses-python-list-repr
  (let [out (java.io.StringWriter.)
        fs (:filesystem (fakes/fake-filesystem))
        code (binding [*out* out] (cli/main ["config"] (system/make-system {:env {} :fs fs})))]
    (is (= 0 code))
    (is (.contains (str out) "fixed by the Judgment contract: TIME_BUCKETS=[5, 15, 30, 60]\n"))
    (is (.contains (str out) "[router]\n"))
    (is (.contains (str out) "  SMALL_ROUTER_URL=http://127.0.0.1:8081  (default)\n"))))

(deftest config-masks-secret-and-hides-router-key
  (let [out (java.io.StringWriter.)
        code (binding [*out* out]
               (cli/main ["config"]
                         (system/make-system {:env {"OBS_JDBC_PASSWORD" "hunter2"
                                                    "SMALL_ROUTER_API_KEY" "routerkey"}})))]
    (is (= 0 code))
    (is (.contains (str out) "OBS_JDBC_PASSWORD=****"))
    (is (not (.contains (str out) "hunter2")))
    (is (not (.contains (str out) "routerkey")))))

(deftest system-resolves-only-injected-credential-references
  (let [sys (system/make-system {:env {"PROVIDER_TOKEN" "secret-value"}})]
    (is (= "secret-value" ((:credential sys) "env:PROVIDER_TOKEN")))
    (is (nil? ((:credential sys) "env:MISSING_TOKEN")))
    (is (thrown-with-msg? clojure.lang.ExceptionInfo #"unsupported credential reference"
                          ((:credential sys) "file:/tmp/key")))
    (is (not (.contains (pr-str (select-keys sys [:role-config :adapters])) "secret-value")))))

;; ---------------------------------------------------------------------------
;; RouterFetch — production fetch against an in-process HttpServer
;; ---------------------------------------------------------------------------

(defn- with-http-server
  "Start an HttpServer on 127.0.0.1:0 serving `body` at /v1/models; call f with
  the base url; shut the server down afterwards."
  [body f]
  (let [server (HttpServer/create (InetSocketAddress. "127.0.0.1" 0) 0)]
    (.createContext server "/v1/models"
                    (reify HttpHandler
                      (^void handle [_ ^HttpExchange exchange]
                        (let [bytes (.getBytes ^String body StandardCharsets/UTF_8)]
                          (.sendResponseHeaders exchange 200 (alength bytes))
                          (with-open [os (.getResponseBody exchange)]
                            (.write os bytes))))))
    (.start server)
    (try
      (f (str "http://127.0.0.1:" (.getPort (.getAddress server))))
      (finally (.stop server 0)))))

(deftest router-fetch-sorts-and-dedupes
  (with-http-server
    "{\"data\":[{\"id\":\"zeta\"},{\"id\":\"alpha\"},{\"id\":\"alpha\"},{\"id\":\"\"},{\"noid\":1},{\"id\":\"beta\"}]}"
    (fn [base]
      (let [fetch (system/router-fetch {"SMALL_ROUTER_URL" base})]
        (is (= ["alpha" "beta" "zeta"] (fetch)))))))

(deftest router-fetch-strips-trailing-slash
  (with-http-server
    "{\"data\":[{\"id\":\"only\"}]}"
    (fn [base]
      (let [fetch (system/router-fetch {"SMALL_ROUTER_URL" (str base "/")})]
        (is (= ["only"] (fetch)))))))

(deftest router-fetch-failure-message
  (testing "a closed port yields the documented message prefix"
    (let [fetch (system/router-fetch {"SMALL_ROUTER_URL" "http://127.0.0.1:1"})
          exc (try (fetch) nil (catch clojure.lang.ExceptionInfo e e))]
      (is (errors/feature-run-error? exc))
      (is (.startsWith (ex-message exc)
                       "cannot read small-router catalog at http://127.0.0.1:1: ")))))

;; ---------------------------------------------------------------------------
;; RouterFetch — authenticated access (OBS-12 requires auth; the Python oracle
;; lacks it).  The credential is `SMALL_ROUTER_API_KEY`, sent as
;; `Authorization: Bearer <key>` and never printed.
;; ---------------------------------------------------------------------------

(defn- with-http-server-headers
  "Like with-http-server, but also records the request's Authorization header
  into the atom `seen` (a map) before replying with `body`."
  [body seen f]
  (let [server (HttpServer/create (InetSocketAddress. "127.0.0.1" 0) 0)]
    (.createContext server "/v1/models"
                    (reify HttpHandler
                      (^void handle [_ ^HttpExchange exchange]
                        (swap! seen assoc :authorization
                               (first (.get (.getRequestHeaders exchange) "Authorization")))
                        (let [bytes (.getBytes ^String body StandardCharsets/UTF_8)]
                          (.sendResponseHeaders exchange 200 (alength bytes))
                          (with-open [os (.getResponseBody exchange)]
                            (.write os bytes))))))
    (.start server)
    (try
      (f (str "http://127.0.0.1:" (.getPort (.getAddress server))))
      (finally (.stop server 0)))))

(deftest router-fetch-sends-bearer-token-when-key-set
  (let [seen (atom {})]
    (with-http-server-headers
      "{\"data\":[{\"id\":\"m1\"}]}" seen
      (fn [base]
        (let [fetch (system/router-fetch {"SMALL_ROUTER_URL" base
                                          "SMALL_ROUTER_API_KEY" "s3cr3t-token"})]
          (is (= ["m1"] (fetch)))
          (is (= "Bearer s3cr3t-token" (:authorization @seen))))))))

(deftest router-fetch-omits-authorization-without-key
  (let [seen (atom {})]
    (with-http-server-headers
      "{\"data\":[{\"id\":\"m1\"}]}" seen
      (fn [base]
        (let [fetch (system/router-fetch {"SMALL_ROUTER_URL" base})]
          (is (= ["m1"] (fetch)))
          (is (nil? (:authorization @seen))))))))

(deftest router-fetch-blank-key-is-unauthenticated
  (let [seen (atom {})]
    (with-http-server-headers
      "{\"data\":[{\"id\":\"m1\"}]}" seen
      (fn [base]
        (let [fetch (system/router-fetch {"SMALL_ROUTER_URL" base
                                          "SMALL_ROUTER_API_KEY" "   "})]
          (is (= ["m1"] (fetch)))
          (is (nil? (:authorization @seen))))))))

(deftest router-fetch-never-prints-credential
  (testing "a failing authenticated fetch does not echo the key"
    (let [fetch (system/router-fetch {"SMALL_ROUTER_URL" "http://127.0.0.1:1"
                                      "SMALL_ROUTER_API_KEY" "top-secret-key"})
          exc (try (fetch) nil (catch clojure.lang.ExceptionInfo e e))]
      (is (errors/feature-run-error? exc))
      (is (not (.contains (ex-message exc) "top-secret-key")))
      (is (not (.contains (str (ex-data exc)) "top-secret-key"))))))

;; ---------------------------------------------------------------------------
;; System construction
;; ---------------------------------------------------------------------------

(deftest make-system-defaults-and-overrides
  (let [sys (system/make-system {:env {"A" "1"}})]
    (is (= {"A" "1"} (:env sys)))
    (is (fn? (:fetch sys)))
    (is (some? (:fs sys)))
    (is (some? (:clock sys))))
  (testing "overrides win"
    (let [my-fetch (fn [] ["x"])
          sys (system/make-system {:env {} :fetch my-fetch})]
      (is (identical? my-fetch (:fetch sys))))))

(deftest production-system-loads-env-before-constructing-adapters
  (let [seen (atom {})
        fs (:filesystem (fakes/fake-filesystem))]
    (with-http-server-headers
      "{\"data\":[{\"id\":\"from-router\"}]}" seen
      (fn [base]
        (.write-atomic! fs "/client.env"
                        (str "SMALL_ROUTER_URL=" base "\n"
                             "SMALL_ROUTER_API_KEY=file-token\n"
                             "MAX_WALL_TIME=5m\n"))
        (let [sys (system/make-system
                   {:env {"IMPL_DAG_ENV_FILE" "/client.env"
                          "MAX_WALL_TIME" "30m"}
                    :fs fs :load-env? true})]
          (is (= "file-token" (get-in sys [:env "SMALL_ROUTER_API_KEY"])))
          (is (= "file-token" ((:credential sys) "env:SMALL_ROUTER_API_KEY")))
          (is (= "30m" (get-in sys [:env "MAX_WALL_TIME"])))
          (when (= base (get-in sys [:env "SMALL_ROUTER_URL"]))
            (is (= ["from-router"] ((:fetch sys))))
            (is (= "Bearer file-token" (:authorization @seen))))
          (is (= base (get-in sys [:env-from-file "SMALL_ROUTER_URL"])))
          (let [out (java.io.StringWriter.)]
            (binding [*out* out] (cli/main ["config"] sys))
            (is (.contains (str out) (str "SMALL_ROUTER_URL=" base "  (.env)")))
            (is (not (.contains (str out) "file-token")))))
        (let [sys (system/make-system
                   {:env {"IMPL_DAG_ENV_FILE" "/client.env"
                          "SMALL_ROUTER_API_KEY" "shell-token"}
                    :fs fs :load-env? true})]
          (is (= "shell-token" ((:credential sys) "env:SMALL_ROUTER_API_KEY"))))))))

(defn- invoke-adaptive [sys & argv]
  (let [out (java.io.StringWriter.)
        err (java.io.StringWriter.)
        exit (binding [*out* out *err* err]
               (cli/main (into ["adaptive"] argv) sys))]
    {:exit exit :stdout (str out) :stderr (str err)}))

(deftest gc-defaults-to-dry-run-and-emits-the-summary-as-json
  (let [sys (system/make-system {:env {}})
        calls (atom [])
        summary {"dry_run" true "reclaimable_attempts" ["candidate"]
                 "reclaimed_attempts" [] "deleted_files" []}]
    (with-redefs [run-store/run-store (fn [system out-dir]
                                      (is (= [sys "run"] [system out-dir]))
                                      :store)
                  artifact-gc/collect! (fn [store options]
                                         (swap! calls conj [store options]) summary)]
      (doseq [[argv options] [[[] {:grace-seconds 86400.0 :dry-run? true}]
                              [["--grace-seconds" "0.5" "--apply"]
                               {:grace-seconds 0.5 :dry-run? false}]]]
        (let [{:keys [exit stdout stderr]}
              (apply invoke-adaptive sys "gc" "--out-dir" "run" argv)]
          (is (= 0 exit) stderr)
          (is (= "" stderr))
          (is (= summary (json/read-str stdout)))
          (is (= [:store options] (last @calls))))))))

(deftest gc-rejects-invalid-options-before-opening-a-store
  (let [sys (system/make-system {:env {}})]
    (with-redefs [run-store/run-store (fn [& _] (throw (AssertionError. "store opened")))]
      (doseq [argv [["--out-dir" "run" "gc"]
                   ["--out-dir" "run" "gc" "--unknown"]
                   ["gc" "--out-dir" "run" "--apply=true"]
                   ["gc" "--out-dir" "run" "--grace-seconds"]
                   ["gc" "--out-dir" "run" "--grace-seconds" "abc"]
                   ["gc" "--out-dir" "run" "--grace-seconds" "-1"]
                   ["gc" "--out-dir" "run" "--grace-seconds" "NaN"]
                   ["gc" "--out-dir" "run" "--grace-seconds" "Infinity"]]]
        (let [{:keys [exit stdout stderr]} (apply invoke-adaptive sys argv)]
          (is (= 2 exit) (pr-str argv))
          (is (= "" stdout))
          (is (.contains stderr "ERROR:") (str (pr-str argv) " -> " stderr)))))))

(deftest gc-collector-errors-use-the-cli-error-contract
  (let [sys (system/make-system {:env {}})]
    (with-redefs [run-store/run-store (constantly :store)
                  artifact-gc/collect! (fn [_ _]
                                        (throw (errors/feature-run-error
                                                "unsafe artifact path")))]
      (let [{:keys [exit stdout stderr]}
            (invoke-adaptive sys "gc" "--out-dir" "run" "--apply")]
        (is (= 2 exit))
        (is (= "" stdout))
        (is (.contains stderr "unsafe artifact path"))))))

(deftest speculate-dispatches-reviewed-inputs
  (let [fs (:filesystem (fakes/fake-filesystem))
        sys (system/make-system {:env {} :fs fs})
        calls (atom [])]
    (io/write-atomic! fs "assumptions.json" "{}")
    (with-redefs [run-store/run-store (fn [system out-dir]
                                      (is (= [sys "run"] [system out-dir]))
                                      :store)
                  executor/make-executor (fn [argv & {:keys [timeout-seconds]}]
                                           (is (= ["/bin/true"] argv))
                                           (is (= 3.5 timeout-seconds))
                                           {:isolated true})
                  speculation/launch! (fn [& args]
                                       (swap! calls conj args)
                                       "candidate")]
      (let [{:keys [exit stdout stderr]}
            (invoke-adaptive sys "speculate"
                             "--out-dir" "run" "--node" "build"
                             "--assumptions" "assumptions.json" "--revision" "current"
                             "--executor-argv" "[\"/bin/true\"]" "--timeout" "3.5")]
        (is (= 0 exit) stderr)
        (is (= "candidate" (json/read-str stdout)))
        (is (= "" stderr))
        (is (= [[sys :store {:isolated true} "build" {} {:revision-id "current"}]]
               @calls))))))

(deftest settle-dispatches-without-worker
  (let [sys (system/make-system {:env {}})
        projections (atom [])
        manifest {"active_revision" "revision"}
        refusals {"promoted" false "attempt_id" "stale" "reason" "revision changed"}]
    (with-redefs [run-store/run-store (constantly :store)
                  run-store/load-manifest (constantly manifest)
                  run-store/with-owner (fn [_ _ project] (project))
                  run-store/update! (fn [_ _ update-manifest]
                                      (is (= "feature-1" (get (update-manifest manifest) "feature_id"))))
                  executor/make-executor (fn [& _] (throw (AssertionError. "worker constructed")))
                  feature/project-adaptive (fn [& args]
                                             (swap! projections conj args)
                                             {"id" "feature-1"})
                  speculation/promote! (fn [_ _ id]
                                        (if (= id "current")
                                          {"promoted" true "attempt_id" id}
                                          refusals))
                  speculation/reject! (fn [_ _ id reason]
                                       {"promoted" false "attempt_id" id "reason" reason})]
      (testing "successful promotion projects the legacy view"
        (let [{:keys [exit stdout]}
              (invoke-adaptive sys "promote" "--out-dir" "run" "--attempt" "current")]
          (is (= 0 exit))
          (is (= {"promoted" true "attempt_id" "current"} (json/read-str stdout)))
          (is (= [[sys "run" manifest nil (:clock sys)]] @projections))))
      (testing "refused promotion has a JSON outcome and exits 2"
        (let [{:keys [exit stdout]}
              (invoke-adaptive sys "promote" "--out-dir" "run" "--attempt" "stale")]
          (is (= 2 exit))
          (is (= refusals (json/read-str stdout)))
          (is (= 1 (count @projections)))))
      (testing "explicit rejection exits 0 and defaults the reason"
        (let [{:keys [exit stdout]}
              (invoke-adaptive sys "reject" "--out-dir" "run" "--attempt" "candidate")]
          (is (= 0 exit))
          (is (= {"promoted" false "attempt_id" "candidate" "reason" "rejected"}
                 (json/read-str stdout)))
          (is (= 1 (count @projections))))))))

;; ---------------------------------------------------------------------------
;; Caller work id
;; ---------------------------------------------------------------------------

(deftest work-id-is-recorded-in-the-run-directory
  (let [root (.toFile (java.nio.file.Files/createTempDirectory
                       "impl-dag-work-id" (make-array java.nio.file.attribute.FileAttribute 0)))
        record (fn [env command & args]
                 (let [out (java.io.File. root (str (gensym "run")))]
                   (with-redefs [cli/resolve-handler (fn [_] (fn [_ _] 0))]
                     (cli/dispatch {:env env}
                                   {:command command
                                    :args (vec (concat args ["--out-dir" (str out)]))}))
                   (let [file (java.io.File. out "work-id.json")]
                     (when (.isFile file) (json/read-str (slurp file))))))
        env {"IMPL_DAG_WORK_ID" "card-7"}
        expected {"schema_version" "impl_dag_work_id/v1" "work_id" "card-7"}]
    (is (= expected (record env "single-task")))
    (is (= expected (record env "adaptive" "run")))
    (is (nil? (record env "adaptive" "status")))
    (is (nil? (record {} "single-task")))
    (is (nil? (record {"IMPL_DAG_WORK_ID" " "} "single-task")))))
