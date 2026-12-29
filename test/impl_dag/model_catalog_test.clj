(ns impl-dag.model-catalog-test
  "OBS-12: the `catalog` command tests — pure logic and end-to-end through
  the injected system.

  Tests mirror the Python oracle contracts in
  test/fixtures/python-contracts/model_catalog.json and
  test/fixtures/python-contracts/families/model_catalog.py."
  (:require [clojure.data.json :as json]
            [clojure.test :refer [deftest is testing]]
            [impl-dag.catalog :as catalog]
            [impl-dag.cli :as cli]
            [impl-dag.system :as system]
            [observability.fakes :as fakes]))

;; ---------------------------------------------------------------------------
;; model-score
;; ---------------------------------------------------------------------------

(deftest both-router-fetches-warn-without-changing-admission
  (let [snapshot (fn [name]
                   (let [body (slurp (str "test/impl_dag/fixtures/model_catalog/" name ".json"))
                         err (java.io.StringWriter.)]
                     (with-redefs [system/http-get (constantly body)]
                       (binding [*err* err]
                         (let [fetch (system/router-fetch {})
                               ids (fetch)
                               facts ((system/router-fetch-facts {}))]
                           (is (= ["editor" "local" "unknown"] ids))
                           (is (nil? (catalog/require-models fetch ["editor"])))
                           (is (thrown? Exception (catalog/require-models fetch ["absent"])))
                           (is (= (if (= "catalog" name) 0 4)
                                  (count (re-seq #"unexpected-readiness" (str err)))))
                           (is (not (re-find #"editor" (str err))))
                           (catalog/fact-overview facts {} {} "cost" {}))))))]
    (is (= (snapshot "catalog") (snapshot "unexpected-ready")))))

(deftest model-score-cost-table
  (testing "model-score cost profile mirrors Python oracle exactly"
    (let [cases [["cheap" -210] ["CHEAP-Flash" -145] ["flash-x" -55]
                 ["mini-20b" -85] ["qwen-coder" -20] ["pro-big" 55]
                 ["big-large" 80] ["max" 90] ["ultra" 100]
                 ["code" -25] ["zeta" 0]]]
      (doseq [[mid expected] cases]
        (is (= expected (#'catalog/model-score mid "cost"))
            (str "model-score \"" mid "\" cost"))))))

(deftest model-score-fast-table
  (testing "model-score fast profile mirrors Python oracle exactly"
    (let [cases [["fast" -215] ["flash-x" -65] ["lightning" -70]
                 ["qwen-coder" -20] ["pro-big" 25] ["large" 70]
                 ["max" 80] ["ultra" 90] ["code" -25]
                 ["cheap" 0] ["mini-20b" 0]]]
      (doseq [[mid expected] cases]
        (is (= expected (#'catalog/model-score mid "fast"))
            (str "model-score \"" mid "\" fast"))))))

;; ---------------------------------------------------------------------------
;; shortlist
;; ---------------------------------------------------------------------------

(deftest shortlist-orders-by-score-then-name
  (testing "shortlist cost orders by score then name descending"
    (let [models ["cheap" "code" "flash-x" "pro-big" "reasoning" "zeta"]
          result (catalog/shortlist models "cost")]
      (is (= ["cheap" "flash-x" "code" "reasoning" "zeta" "pro-big"] result))))
  (testing "shortlist fast orders by score then name descending"
    (let [models ["cheap" "code" "flash-x" "pro-big" "reasoning" "zeta"]
          result (catalog/shortlist models "fast")]
      (is (= ["flash-x" "code" "cheap" "reasoning" "zeta" "pro-big"] result)))))

(deftest shortlist-default-size-appends-fallbacks
  (testing "shortlist at default size (12) appends missing fallbacks"
    (let [models (vec (concat (map #(str "m" (format "%02d" %)) (range 12)) ["reasoning"]))
          result (catalog/shortlist models "cost")]
      (is (= 13 (count result)))
      (is (some #(= "reasoning" %) result))
      (is (= "reasoning" (last result))))))

(deftest shortlist-does-not-duplicate-fallbacks
  (testing "shortlist does not duplicate fallbacks already in ranked"
    (let [models ["cheap" "flash-x" "code" "reasoning"]
          result (catalog/shortlist models "cost")]
      (is (= ["cheap" "flash-x" "code" "reasoning"] result)))))

;; ---------------------------------------------------------------------------
;; selectable
;; ---------------------------------------------------------------------------

(deftest selectable-without-filter-is-everything-fetched
  (testing "selectable returns all fetched models when IMPL_DAG_MODELS is not set"
    (let [result (catalog/selectable (fn [] ["cheap" "code" "flash-x" "pro-big" "reasoning" "zeta"]) {})]
      (is (= ["cheap" "code" "flash-x" "pro-big" "reasoning" "zeta"] result)))))

(deftest selectable-filter-keeps-allowed-order-and-drops-unknown
  (testing "selectable with IMPL_DAG_MODELS keeps allowed order and drops unknown"
    (let [result (catalog/selectable
                  (fn [] ["cheap" "code" "flash-x" "pro-big" "reasoning" "zeta"])
                  {"IMPL_DAG_MODELS" "zeta, cheap, flash-x, nonexistent"})]
      (is (= ["zeta" "cheap" "flash-x"] result)))))

;; ---------------------------------------------------------------------------
;; candidates
;; ---------------------------------------------------------------------------

(deftest candidates-filtered-sliced-to-shortlist-without-fallbacks
  (testing "candidates with IMPL_DAG_MODELS slices to shortlist size without fallbacks"
    (let [result (catalog/candidates
                  (fn [] ["cheap" "code" "flash-x" "pro-big" "reasoning" "zeta"])
                  {"IMPL_DAG_MODELS" "zeta, cheap, flash-x, nonexistent"
                   "IMPL_DAG_SHORTLIST_SIZE" "2"}
                  "cost")]
      (is (= ["zeta" "cheap"] result)))))

(deftest candidates-unfiltered-use-shortlist
  (testing "candidates without IMPL_DAG_MODELS use shortlist"
    (let [result (catalog/candidates
                  (fn [] ["cheap" "code" "flash-x" "pro-big" "reasoning" "zeta"])
                  {"IMPL_DAG_SHORTLIST_SIZE" "6"}
                  "cost")]
      (is (= ["cheap" "flash-x" "code" "reasoning" "zeta" "pro-big"] result)))))

;; ---------------------------------------------------------------------------
;; preferred
;; ---------------------------------------------------------------------------

(deftest preferred-only-lists-set-tiers-and-is-not-trimmed
  (testing "preferred lists only set tiers and does not trim"
    (let [result (catalog/preferred {"IMPL_DAG_EXEC_MODELS" "flash-x, cheap"
                                     "IMPL_DAG_VERIFY_MODELS" "zeta"})]
      (is (= {"exec" ["flash-x" "cheap"] "verify" ["zeta"]} result)))))

(deftest preferred-empty-when-nothing-set
  (testing "preferred returns empty map when no tier models are set"
    (is (= {} (catalog/preferred {})))))

;; ---------------------------------------------------------------------------
;; require-models
;; ---------------------------------------------------------------------------

(deftest require-passes-for-available-and-ignores-models-filter
  (testing "require passes when all ids are available, ignoring IMPL_DAG_MODELS"
    (is (nil? (catalog/require-models (fn [] ["cheap" "code" "flash-x"]) ["cheap" "code"])))))

(deftest require-names-sorted-missing-models
  (testing "require lists missing models in sorted order"
    (is (thrown-with-msg? clojure.lang.ExceptionInfo
                          #"model ids absent from small-router: aa, zz"
                          (catalog/require-models (fn [] ["cheap"]) ["aa" "zz"])))))

;; ---------------------------------------------------------------------------
;; End-to-end command tests
;; ---------------------------------------------------------------------------

(defn- with-catalog-run
  "Build a system over a fake fs, optionally with a ledger file.
  `fetch` defaults to a fake returning the standard test models."
  [{:keys [ledger fetch env]}]
  (let [fs (:filesystem (fakes/fake-filesystem))
        _ (when ledger
            (.write-atomic! fs "/run/ledger.jsonl"
                            (str (json/write-str ledger) "\n")))
        system (system/make-system {:env (merge {"IMPL_DAG_LEDGER" "/run/ledger.jsonl"}
                                                (or env {}))
                                    :fs fs
                                    :fetch (or fetch (fn [] ["cheap" "code" "flash-x"
                                                             "pro-big" "reasoning" "zeta"]))})]
    system))

(defn- run-catalog
  "Run the catalog command and return {:code :out :err}."
  [system & args]
  (let [out (java.io.StringWriter.)
        err (java.io.StringWriter.)]
    {:code (binding [*out* out *err* err]
             (cli/main (into ["catalog"] args) system))
     :out (str out)
     :err (str err)}))

(deftest catalog-default-cost
  (testing "catalog command with default cost profile"
    (let [system (with-catalog-run {:env {"IMPL_DAG_SHORTLIST_SIZE" "6"}})
          result (run-catalog system "--profile" "cost")]
      (is (zero? (:code result)))
      (let [data (json/read-str (:out result))]
        (is (= "cost" (get data "profile")))
        (is (= ["cheap" "flash-x" "code" "reasoning" "zeta" "pro-big"]
               (get data "candidates")))
        (is (= 6 (get data "catalog_size")))
        (is (zero? (get data "history_size")))
        (is (= {} (get data "model_stats")))))))

(deftest catalog-fast-with-filter-and-preferred
  (testing "catalog command with fast profile, IMPL_DAG_MODELS filter, and preferred"
    (let [system (with-catalog-run
                   {:env {"IMPL_DAG_SHORTLIST_SIZE" "2"
                          "IMPL_DAG_MODELS" "zeta, cheap, flash-x, nonexistent"
                          "IMPL_DAG_PLAN_MODELS" "pro-big"
                          "IMPL_DAG_VERIFY_MODELS" "zeta, cheap"}
                    :fetch (fn [] ["cheap" "code" "flash-x" "pro-big" "reasoning" "zeta"])})
          result (run-catalog system "--profile" "fast")]
      (is (zero? (:code result)))
      (let [data (json/read-str (:out result))]
        (is (= "fast" (get data "profile")))
        (is (= ["zeta" "cheap"] (get data "candidates")))
        (is (= 3 (get data "catalog_size")))
        (is (zero? (get data "history_size")))
        (is (= {"plan" ["pro-big"] "verify" ["zeta" "cheap"]}
               (get data "preferred")))))))

(deftest catalog-with-ledger-history
  (testing "catalog command includes model_stats from ledger"
    (let [entry {"feature_id" "f1" "profile" "cost"
                 "classification" {"domain" "api" "size" "s"}
                 "model_bets" [{"model" "cheap" "outcome" "good" "weight" 2
                                "duration_seconds" 20.0 "cost_usd" 0.02}
                               {"model" "cheap" "outcome" "wrong" "weight" 1
                                "duration_seconds" 20.0 "cost_usd" 0.02}
                               {"model" "pro-big" "outcome" "good" "weight" 1
                                "duration_seconds" nil "cost_usd" nil}]}
          system (with-catalog-run {:ledger entry
                                    :env {"IMPL_DAG_SHORTLIST_SIZE" "6"}})
          result (run-catalog system "--profile" "cost")]
      (is (zero? (:code result)))
      (let [data (json/read-str (:out result))]
        (is (= 1 (get data "history_size")))
        (let [stats (get data "model_stats")]
          (is (contains? stats "cheap"))
          (is (contains? stats "pro-big"))
          (is (= 2 (get-in stats ["cheap" "bets"])))
          (is (= 1 (get-in stats ["pro-big" "bets"]))))))))

(deftest catalog-command-resolves
  (testing "the catalog command is in the command table"
    (is (contains? cli/commands "catalog"))
    (is (= 'impl-dag.catalog/command (get cli/commands "catalog")))))

(deftest catalog-with-empty-ledger-file
  (testing "catalog command handles missing ledger file gracefully"
    (let [fs (:filesystem (fakes/fake-filesystem))
          system (system/make-system {:env {"IMPL_DAG_SHORTLIST_SIZE" "6"}
                                      :fs fs
                                      :fetch (fn [] ["cheap" "code"])})
          result (run-catalog system "--profile" "cost")]
      (is (zero? (:code result)))
      (let [data (json/read-str (:out result))]
        (is (zero? (get data "history_size")))
        (is (= {} (get data "model_stats")))))))

(deftest catalog-rejects-arguments-like-argparse
  (testing "--profile is required, must be cost|fast, and unknown options are rejected (exit 2)"
    (let [system (with-catalog-run {})]
      (doseq [[args needle] [[[] "the following arguments are required: --profile"]
                             [["--profile" "bogus"] "invalid choice: 'bogus'"]
                             [["--profile" "cost" "--ledger" "/x"] "unrecognized arguments: --ledger /x"]]]
        (let [{:keys [code out err]} (apply run-catalog system args)]
          (is (= 2 code) (pr-str args))
          (is (= "" out) (pr-str args))
          (is (.contains ^String err needle) (pr-str args)))))))

;; ---------------------------------------------------------------------------
;; HTTP fixture tests -- ID-vector consumer compatibility (MC02)
;; ---------------------------------------------------------------------------

(defn- with-http-server
  "Start a minimal HTTP server that replies with `body` on GET /v1/models,
  call (f base-url), then stop the server."
  [body f]
  (let [addr (java.net.InetSocketAddress. "127.0.0.1" 0)
        server (com.sun.net.httpserver.HttpServer/create addr 0)]
    (.createContext server "/v1/models"
                    (reify com.sun.net.httpserver.HttpHandler
                      (^void handle [_ ^com.sun.net.httpserver.HttpExchange exchange]
                        (let [bytes (.getBytes ^String body
                                       java.nio.charset.StandardCharsets/UTF_8)]
                          (.sendResponseHeaders exchange 200 (alength bytes))
                          (with-open [os (.getResponseBody exchange)]
                            (.write os bytes))))))
    (.start server)
    (try
      (f (str "http://127.0.0.1:" (.getPort (.getAddress server))))
      (finally (.stop server 0)))))

(deftest router-fetch-minimal-producer-yields-id-vector
  (testing "minimal producer response (id/object only) yields sorted unique IDs"
    (with-http-server
      (json/write-str {"object" "list"
                       "data" [{"id" "cheap" "object" "model"}
                                {"id" "flash-x" "object" "model"}
                                {"id" "code" "object" "model"}]})
      (fn [base]
        (let [fetch (system/router-fetch {"SMALL_ROUTER_URL" base})]
          (is (= ["cheap" "code" "flash-x"] (fetch))))))))

(deftest router-fetch-enriched-producer-yields-same-id-vector
  (testing "provider-enriched producer response yields the same sorted unique IDs"
    (with-http-server
      (json/write-str {"object" "list"
                       "data" [{"id" "cheap" "object" "model" "provider" "deepinfra"}
                                {"id" "flash-x" "object" "model" "provider" "deepinfra"}
                                {"id" "code" "object" "model" "provider" "anthropic"}]})
      (fn [base]
        (let [fetch (system/router-fetch {"SMALL_ROUTER_URL" base})]
          (is (= ["cheap" "code" "flash-x"] (fetch))))))))

;; ---------------------------------------------------------------------------
;; Four distinct parser-outcome tests (N2)
;; ---------------------------------------------------------------------------

(deftest router-fetch-invalid-json-throws
  (testing "invalid JSON payload throws at the existing exception boundary"
    (with-http-server "not-json"
      (fn [base]
        (let [fetch (system/router-fetch {"SMALL_ROUTER_URL" base})]
          (is (thrown? clojure.lang.ExceptionInfo (fetch))))))))

(deftest router-fetch-http-error-throws
  (testing "HTTP status >= 400 throws at the existing exception boundary"
    (let [server (com.sun.net.httpserver.HttpServer/create
                  (java.net.InetSocketAddress. "127.0.0.1" 0) 0)]
      (.createContext server "/v1/models"
                      (reify com.sun.net.httpserver.HttpHandler
                        (^void handle [_ ^com.sun.net.httpserver.HttpExchange exchange]
                          (.sendResponseHeaders exchange 500 0)
                          (.close (.getResponseBody exchange)))))
      (.start server)
      (try
        (let [fetch (system/router-fetch
                     {"SMALL_ROUTER_URL" (str "http://127.0.0.1:" (.getPort (.getAddress server)))})]
          (is (thrown? clojure.lang.ExceptionInfo (fetch))))
        (finally (.stop server 0))))))

(deftest router-fetch-absent-null-empty-data-yields-empty-vector
  (testing "valid JSON with absent 'data' yields empty ID vector"
    (with-http-server (json/write-str {"object" "list"})
      (fn [base]
        (let [fetch (system/router-fetch {"SMALL_ROUTER_URL" base})]
          (is (= [] (fetch)))))))
  (testing "valid JSON with null 'data' yields empty ID vector"
    (with-http-server (json/write-str {"object" "list" "data" nil})
      (fn [base]
        (let [fetch (system/router-fetch {"SMALL_ROUTER_URL" base})]
          (is (= [] (fetch)))))))
  (testing "valid JSON with empty 'data' array yields empty ID vector"
    (with-http-server (json/write-str {"object" "list" "data" []})
      (fn [base]
        (let [fetch (system/router-fetch {"SMALL_ROUTER_URL" base})]
          (is (= [] (fetch))))))))

(deftest router-fetch-missing-blank-id-skipped
  (testing "entries with missing 'id' key are skipped"
    (with-http-server (json/write-str {"object" "list"
                                       "data" [{"object" "model"}
                                                {"id" "flash-x" "object" "model"}]})
      (fn [base]
        (let [fetch (system/router-fetch {"SMALL_ROUTER_URL" base})]
          (is (= ["flash-x"] (fetch)))))))
  (testing "entries with blank string ID are skipped"
    (with-http-server (json/write-str {"object" "list"
                                       "data" [{"id" "" "object" "model"}
                                                {"id" "flash-x" "object" "model"}]})
      (fn [base]
        (let [fetch (system/router-fetch {"SMALL_ROUTER_URL" base})]
          (is (= ["flash-x"] (fetch))))))))

(deftest router-fetch-unknown-fields-ignored
  (testing "entries with unknown additive fields (readiness, ready, extra) are ignored"
    (with-http-server (json/write-str {"object" "list"
                                       "data" [{"id" "flash-x" "object" "model"
                                                  "readiness" "unknown" "ready" false
                                                  "extra" {"foo" 1}}]})
      (fn [base]
        (let [fetch (system/router-fetch {"SMALL_ROUTER_URL" base})]
          (is (= ["flash-x"] (fetch))))))))
