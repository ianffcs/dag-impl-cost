(ns impl-dag.adaptive-cli-test
  "P01/C04: the adaptive run lane establishes durable producer identity through
  the same Feature run lifecycle ownership as the legacy lane before any fact
  is emitted.  Tests drive the real `adaptive-cli/command` entry point with a
  fast-failing isolated worker (/usr/bin/false) so before-run identity
  behavior is exercised without paid agents or successful stage execution."
  (:require [clojure.data.json :as json]
            [clojure.java.io :as jio]
            [clojure.string :as str]
            [clojure.test :refer [deftest is testing]]
            [impl-dag.adaptive-cli :as adaptive-cli]
            [impl-dag.adaptive-fixtures :as fx]
            [impl-dag.adaptive-run :as adaptive-run]
            [impl-dag.breaking-gate :as breaking-gate]
            [impl-dag.decision-backends :as decision-backends]
            [impl-dag.executor :as executor]
            [impl-dag.feature :as feature]
            [impl-dag.graph :as graph]
            [impl-dag.revisions :as revisions]
            [impl-dag.role-election :as role-election]
            [impl-dag.run-store :as run-store]
            [observability.events :as events]
            [observability.fakes :as fakes]
            [observability.io :as io])
  (:import [java.time Instant]))

(def ^:private uuid-re
  #"^[0-9a-f]{8}-[0-9a-f]{4}-[0-9a-f]{4}-[0-9a-f]{4}-[0-9a-f]{12}$")

(defn- seed-active-revision!
  "Activate a reviewed one-node revision in the store at `dir`."
  [system dir]
  (let [store (run-store/run-store system dir)]
    (revisions/activate! system
                         store
                         (fx/reviewed (fx/dag-of (fx/node "n1" []))
                                      (fx/routing-for "n1"))
                         nil)
    store))

(defn- run-adaptive!
  "Run `adaptive run` with a worker that always fails fast; returns the exit
  code.  The before-run hook still executes before the first attempt fails."
  [system dir]
  (adaptive-cli/command system ["run" "--out-dir" dir
                                "--executor-argv" "[\"/usr/bin/false\"]"
                                "--verifier-argv" "[\"/usr/bin/false\"]"]))

(deftest adaptive-election-uses-authorized-catalog-with-real-election
  (doseq [models [["alpha" "beta"] [] :unavailable]]
    (fx/with-temp-dir
      (fn [dir]
        (let [fetch-calls (atom 0)
              recommendation-calls (atom [])
              check-calls (atom [])
              system (assoc (fx/make-system)
                            :env {"IMPL_DAG_DECISION_BACKEND" "judgment"})
              fetch (fn []
                      (swap! fetch-calls inc)
                      (if (= :unavailable models)
                        (throw (ex-info "catalog unavailable" {}))
                        models))]
          (seed-active-revision! system dir)
          (with-redefs [decision-backends/recommend
                        (fn [_ backend request]
                          (swap! recommendation-calls conj [backend request])
                          nil)
                        role-election/check-election-not-blank!
                        (fn [election]
                          (swap! check-calls conj election)
                          (throw (ex-info "stop after real election" {})))]
            (is (thrown-with-msg? clojure.lang.ExceptionInfo #"stop after real election"
                                  (run-adaptive! (assoc system :fetch fetch) dir)))
            (is (= 1 @fetch-calls) "the authorized catalog is fetched once")
            (is (= 1 (count @check-calls)) "the real election gate is reached")
            (if (and (vector? models) (seq models))
              (is (= [["alpha" "beta"]]
                     (mapv #(get-in % [1 "eligible"]) @recommendation-calls))
                  "a populated catalog reaches the real election with its IDs")
              (is (empty? @recommendation-calls)
                  "an empty or unavailable catalog does not request an election"))))))))

(deftest authorized-model-snapshot-uses-fetch-facts-for-ids-and-sourced-facts
  (let [fetch-facts-calls (atom 0)
        legacy-fetch-calls (atom 0)
        system (assoc (fx/make-system)
                      :fetch (fn []
                               (swap! legacy-fetch-calls inc)
                               ["stale-legacy-model"])
                      :fetch-facts (fn []
                                     (swap! fetch-facts-calls inc)
                                     [{"id" "live-model"
                                       "provider" "live-provider"
                                       "pricing" {"input_per_million" 2.5
                                                  "output_per_million" 7.5
                                                  "unit" "USD_PER_MILLION_TOKENS"}}]))
        snapshot (role-election/authorized-model-snapshot system)]
    (is (= ["live-model"] (:eligible snapshot))
        "the authorized facts response supplies exact eligible IDs")
    (is (= ["live-model"] (vec (keys (:facts snapshot))))
        "facts are limited to IDs from that same response")
    (is (= "live-provider" (get-in snapshot [:facts "live-model" :provider]))
        "provider evidence comes from the authorized response, not a stale fetch")
    (is (= :producer (get-in snapshot [:facts "live-model" :provider-source]))
        "the returned fact retains its source")
    (is (= 1 @fetch-facts-calls) "the facts endpoint is called once")
    (is (zero? @legacy-fetch-calls) "the legacy ID-only fetch is not consulted")))

(deftest authorized-model-snapshot-fails-closed-for-empty-or-unavailable-facts
  (testing "an empty authorized response stays empty instead of using stale IDs"
    (let [legacy-fetch-calls (atom 0)
          fetch-facts-calls (atom 0)
          system (assoc (fx/make-system)
                        :fetch (fn []
                                 (swap! legacy-fetch-calls inc)
                                 ["stale-legacy-model"])
                        :fetch-facts (fn []
                                       (swap! fetch-facts-calls inc)
                                       []))
          snapshot (role-election/authorized-model-snapshot system)]
      (is (= [] (:eligible snapshot)))
      (is (= {} (:facts snapshot)))
      (is (= 1 @fetch-facts-calls))
      (is (zero? @legacy-fetch-calls)
          "an empty facts response must not widen eligibility from legacy IDs")))
  (testing "a failed configured facts endpoint is fatal, with no legacy fallback"
    (let [legacy-fetch-calls (atom 0)
          fetch-facts-calls (atom 0)
          system (assoc (fx/make-system)
                        :fetch (fn []
                                 (swap! legacy-fetch-calls inc)
                                 ["stale-legacy-model"])
                        :fetch-facts (fn []
                                       (swap! fetch-facts-calls inc)
                                       (throw (ex-info "facts unavailable" {}))))]
      (is (thrown-with-msg? clojure.lang.ExceptionInfo
                            #"authorized model facts unavailable"
                            (role-election/authorized-model-snapshot system)))
      (is (= 1 @fetch-facts-calls))
      (is (zero? @legacy-fetch-calls)
          "a configured facts failure must not fall back to stale legacy IDs"))))

(deftest adaptive-run-fetches-eligible-models-before-role-election
  (testing "adaptive startup invokes the injected model fetch port"
    (fx/with-temp-dir
      (fn [dir]
        (let [fetch-calls (atom 0)
              system (assoc (fx/make-system)
                            :fetch (fn [] (swap! fetch-calls inc) []))
              _ (seed-active-revision! system dir)
              exit (run-adaptive! system dir)]
          (is (= 2 exit))
          (is (= 1 @fetch-calls)
              "role election receives fetched model ids, not the fetch function"))))))

(deftest adaptive-run-invokes-configured-local-intake-once-after-projection
  (testing "P06-B1 (adaptive lane): a terminal adaptive run invokes the local
            intake exactly once after result projection"
    (fx/with-temp-dir
      (fn [dir]
        (let [calls (atom [])
              system (assoc (fx/make-system)
                            :env {"OBS_OUTBOX_DIR" (str dir "/outbox")}
                            :local-intake (fn [_ out-dir] (swap! calls conj out-dir)))
              _ (seed-active-revision! system dir)
              _ (feature/write-json system (feature/feature-path dir)
                                    {"id" "feat-p06" "task" "adaptive intake"
                                     "user_id" "user-a" "request_id" "req-p06"})
              exit (adaptive-cli/command system ["run" "--out-dir" dir
                                                 "--executor-argv" "[\"/usr/bin/false\"]"
                                                 "--verifier-argv" "[\"/usr/bin/false\"]"])]
          (is (= 2 exit))
          (is (= [dir] @calls)
              "local intake invoked exactly once, after projection"))))))

(deftest adaptive-run-before-run-establishes-durable-identity
  (testing "P01-B1: stored user/request identity becomes one stable non-unknown
            run UUID on feature.json, the identity map, and every emitted fact"
    (fx/with-temp-dir
      (fn [dir]
        (let [fs (:fs (fx/make-system))
              system (assoc (fx/make-system fs)
                            :env {"OBS_OUTBOX_DIR" (str dir "/outbox")})
              _ (seed-active-revision! system dir)
              ;; stored producer identity (feature.json provisioned before run)
              _ (feature/write-json system (feature/feature-path dir)
                                    {"id" "feat-p01-b1" "task" "adaptive identity"
                                     "user_id" "user-a" "request_id" "req-p01-b1"})
              exit (run-adaptive! system dir)
              feature (feature/read-json system (feature/feature-path dir) true)
              run-id (get feature "run_id")
              outbox (str dir "/outbox")
              outbox-events (events/read-events fs outbox)
              run-outbox (str dir "/" run-id "/.observability")]
          (is (= 2 exit) "fast-failing worker: run fails after before-run ran")
          (is (re-matches uuid-re (str run-id))
              "feature.json carries one stable run UUID, not unknown")
          (is (= "user-a" (get feature "user_id")))
          (is (= (str dir "/outbox") (get feature "outbox_dir")))
          (is (true? (io/exists? fs (str dir "/" run-id "/user-run.json")))
              "durable user-run.json is written under the out-dir root")
          (is (= {"user-a::req-p01-b1" (str run-id)}
                 (json/read-str (or (io/read-file fs (str dir "/.observability/identity-map.json"))
                                    "{}")))
              "identity map adopts the same UUID keyed user_id::request_id")
          (is (= 1 (count (filter #(= "run:created" (get % "event_type"))
                                  (events/read-events fs run-outbox))))
              "exactly one run:created fact is emitted for the new run")
          (is (seq outbox-events)
              "the failed attempt still emits stage-metric facts to the outbox")
          (is (every? #(= (str run-id) (get % "run_id")) outbox-events)
              "every emitted fact carries the stable run UUID")
          (is (every? #(= "user-a" (get % "user_id")) outbox-events)))))))

(deftest adaptive-run-retry-adopts-original-identity
  (testing "P01-B2: a retry after identity commit adopts the original UUID with
            no duplicate identity or creation fact"
    (fx/with-temp-dir
      (fn [dir]
        (let [fs (:fs (fx/make-system))
              system (assoc (fx/make-system fs)
                            :env {"OBS_OUTBOX_DIR" (str dir "/outbox")})
              _ (seed-active-revision! system dir)
              _ (feature/write-json system (feature/feature-path dir)
                                    {"id" "feat-p01-b2" "task" "adaptive retry"
                                     "user_id" "user-a" "request_id" "req-p01-b2"})
              exit-1 (run-adaptive! system dir)
              feature-1 (feature/read-json system (feature/feature-path dir) true)
              run-id (get feature-1 "run_id")
              ;; Retry on a fresh store over the same durable out-dir.
              exit-2 (run-adaptive! system dir)
              feature-2 (feature/read-json system (feature/feature-path dir) true)
              identity-map (json/read-str (or (io/read-file fs (str dir "/.observability/identity-map.json"))
                                              "{}"))]
          (is (= 2 exit-1 exit-2) "both runs fail fast at the worker; before-run still ran")
          (is (re-matches uuid-re (str run-id)))
          (is (= (str run-id) (get feature-2 "run_id"))
              "retry adopts the original run UUID")
          (is (= {"user-a::req-p01-b2" (str run-id)} identity-map)
              "no second identity-map entry appears")
          (is (= 1 (count (filter #(= "run:created" (get % "event_type"))
                                  (events/read-events fs (str dir "/" run-id "/.observability")))))
              "no duplicate run:created fact appears")
          (is (every? #(= (str run-id) (get % "run_id"))
                      (events/read-events fs (str dir "/outbox")))
              "retry facts still carry the original run UUID"))))))

(deftest adaptive-run-conflicting-identity-rejects-without-overwrite
  (testing "P01-B3: conflicting user/request identity is rejected by the existing
            conflict rules; run/user identity is never overwritten"
    (fx/with-temp-dir
      (fn [dir]
        (let [fs (:fs (fx/make-system))
              repo (fakes/fake-repository)
              _ (io/insert-run! repo {:schema-version 1
                                      :run-id (java.util.UUID/randomUUID)
                                      :user-id "user-b"
                                      :request-id "req-p01-b3"
                                      :created-at (Instant/now)
                                      :status :created})
              system (assoc (fx/make-system fs)
                            :user-run-repository repo
                            :env {"OBS_OUTBOX_DIR" (str dir "/outbox")})
              _ (seed-active-revision! system dir)
              _ (feature/write-json system (feature/feature-path dir)
                                    {"id" "feat-p01-b3" "task" "adaptive conflict"
                                     "user_id" "user-a" "request_id" "req-p01-b3"})
              exit-1 (run-adaptive! system dir)
              feature-1 (feature/read-json system (feature/feature-path dir) true)
              conflicting (io/find-run-by-request-id repo "req-p01-b3")]
          (is (= 2 exit-1) "telemetry-isolated conflict: the run still executes")
          (is (nil? (get feature-1 "run_id"))
              "conflict: no run identity is stamped on the feature")
          (is (= "user-b" (:user-id conflicting))
              "the stored run/user identity is never overwritten")
          (is (nil? (io/read-file fs (str dir "/.observability/identity-map.json")))
              "no identity-map entry is written for the conflicting request")
          ;; Operator corrects the stored request identity; the next run gets a
          ;; fresh identity while the conflicting row stays untouched.
          (feature/write-json system (feature/feature-path dir)
                              {"id" "feat-p01-b3" "task" "adaptive conflict"
                               "user_id" "user-a" "request_id" "req-p01-b3-ok"})
          (let [exit-2 (run-adaptive! system dir)
                feature-2 (feature/read-json system (feature/feature-path dir) true)
                run-id-2 (get feature-2 "run_id")]
            (is (= 2 exit-2))
            (is (re-matches uuid-re (str run-id-2))
                "corrected request establishes a fresh durable identity")
            (is (= "user-b" (:user-id (io/find-run-by-request-id repo "req-p01-b3")))
                "original conflicting row is still untouched")
            (is (true? (io/exists? fs (str dir "/" run-id-2 "/user-run.json")))
                "the corrected run writes its own durable user-run.json")
            (is (= 1 (count (filter #(= "run:created" (get % "event_type"))
                                    (events/read-events fs (str dir "/" run-id-2 "/.observability")))))
                "the corrected run emits exactly one run:created fact")))))))


(deftest review-pass-reuses-saved-node-settings
  (fx/with-temp-dir
    (fn [dir]
      (let [system (fx/make-system)
            store (seed-active-revision! system dir)
            source (assoc (first (revisions/checked-active (run-store/load-manifest system store)))
                          :out-dir dir)
            source {:dag (get source "dag") :routing (get source "routing") :out-dir dir}
            _ (run-store/update! system store #(assoc-in % ["graph_settings" "forward" "n1"]
                                                         {"model" "saved-model" "retries" 3}))
            captured (atom nil)]
        (with-redefs [graph/launch-pass! (fn [_ payload _]
                                           (reset! captured payload)
                                           {:record {"id" "p1" "state" "running"}
                                            :future (future nil)})]
          (adaptive-cli/start-review-pass! system {"--out-dir" dir
                                                   "--executor-argv" "[\"true\"]"
                                                   "--verifier-argv" "[\"true\"]"}
                                           source "forward"))
        (is (= {"model" "saved-model" "retries" 3}
               (get-in @captured ["settings" "n1" "forward"])))
        (is (thrown-with-msg? clojure.lang.ExceptionInfo #"reviewed revision changed"
                              (adaptive-cli/start-review-pass!
                               system {"--out-dir" dir} (update source :dag assoc "task" "stale")
                               "forward")))))))

;; ---------------------------------------------------------------------------
;; --verifier-router: host-side Small Router verification

(defn- echo-executor-argv
  "An isolated executor that succeeds with an empty artifact map."
  []
  "[\"/usr/bin/echo\", \"{\\\"artifacts\\\":{},\\\"metrics\\\":{}}\"]")

(defn- isolation-available?
  "The isolated executor needs bubblewrap (Linux only); FreeBSD and macOS
  fail closed, so end-to-end executor runs are skipped there."
  []
  (:ok? (executor/default-capability-probe "/usr/bin/bwrap")))

(defn- fake-router-http
  "System :http seam standing in for the Small Router; captures the request."
  [captured respond]
  (fn [request]
    (reset! captured request)
    (respond request)))

(defn- router-ok [verdict]
  (fn [_]
    {:status 200
     :body (json/write-str {"model" "verifier-resolved"
                            "choices" [{"message" {"role" "assistant"
                                                  "content" (json/write-str verdict)}}]
                            "usage" {"prompt_tokens" 13 "completion_tokens" 5}})}))

(defn- provision-feature! [system dir]
  (feature/write-json system (feature/feature-path dir)
                      {"id" "feat-router" "task" "router verification"
                       "user_id" "user-a" "request_id" "req-router"}))

(defn- find-verdict-files [dir]
  (->> (file-seq (jio/file dir))
       (filter #(.isFile ^java.io.File %))
       (filter #(= "verdict.json" (.getName ^java.io.File %)))
       (mapv #(str %))))

(deftest verifier-router-runs-the-reviewed-verification-model-end-to-end
  (when (isolation-available?)
    (fx/with-temp-dir
      (fn [dir]
        (let [system (fx/make-system)
              _ (seed-active-revision! system dir)
              _ (provision-feature! system dir)
              captured (atom nil)
              system (assoc system :http (fake-router-http captured (router-ok {"implemented" true
                                                                                 "evidence" "verified by the router"
                                                                                 "issues" []})))
              exit (adaptive-cli/command system ["run" "--out-dir" dir
                                                 "--executor-argv" (echo-executor-argv)
                                                 "--verifier-router"])]
          (is (= 0 exit) "a passing router verdict completes the run")
          (is (= "verifier" (get (json/read-str (:body @captured)) "model"))
              "the request uses the reviewed routing's verification_model")
          (is (= 300000 (:timeout-ms @captured)) "--verifier-timeout default is 300s")
          (is (not (contains? (json/read-str (:body @captured)) "temperature")))
          (is (not (contains? (json/read-str (:body @captured)) "max_tokens")))
          (is (not (contains? (:headers @captured) "Authorization"))
              "no Authorization header without SMALL_ROUTER_API_KEY")
          (let [verdicts (find-verdict-files dir)]
            (is (= 1 (count verdicts)) "exactly one verdict.json is recorded")
            (let [verdict (json/read-str (slurp (first verdicts)))]
              (is (= true (get verdict "implemented")))
              (is (= "verified by the router" (get verdict "evidence")))
              (is (= [] (get verdict "issues")))
              (is (= "verifier" (get-in verdict ["metrics" "model"])))
              (is (= "verifier-resolved" (get-in verdict ["metrics" "actual_model"])))
              (is (= 13 (get-in verdict ["metrics" "input_tokens"])))
              (is (= 5 (get-in verdict ["metrics" "output_tokens"])))
              (is (nil? (get-in verdict ["metrics" "cost_usd"]))))))))))

(deftest verifier-router-honors-timeout-temperature-max-tokens-and-api-key
  (when (isolation-available?)
    (fx/with-temp-dir
      (fn [dir]
        (let [system (fx/make-system)
              _ (seed-active-revision! system dir)
              _ (provision-feature! system dir)
              captured (atom nil)
              system (assoc system
                            :env {"SMALL_ROUTER_API_KEY" "rv-s3cr3t-123456"}
                            :http (fake-router-http captured (router-ok {"implemented" true
                                                                        "evidence" "ok"
                                                                        "issues" []})))
              out (java.io.StringWriter.)
              err (java.io.StringWriter.)
              exit (binding [*out* out *err* err]
                     (adaptive-cli/command system ["run" "--out-dir" dir
                                                   "--executor-argv" (echo-executor-argv)
                                                   "--verifier-router"
                                                   "--verifier-timeout" "12"
                                                   "--verifier-temperature" "0.3"
                                                   "--verifier-max-tokens" "256"]))]
          (is (= 0 exit) (str out \newline err))
          (is (= 12000 (:timeout-ms @captured)))
          (is (= "Bearer rv-s3cr3t-123456" (get-in @captured [:headers "Authorization"])))
          (let [body (json/read-str (:body @captured))]
            (is (= 0.3 (get body "temperature")))
            (is (= 256 (get body "max_tokens"))))
          (is (not (str/includes? (str out err) "rv-s3cr3t-123456"))
              "the API key never reaches the logs"))))))

(deftest verifier-router-fails-closed-and-fails-the-run
  (when (isolation-available?)
    (fx/with-temp-dir
      (fn [dir]
        (let [system (fx/make-system)
              _ (seed-active-revision! system dir)
              _ (provision-feature! system dir)
              secret "rv-fail-s3cr3t-9"
              system (assoc system
                            :env {"SMALL_ROUTER_API_KEY" secret}
                            :http (fake-router-http (atom nil) (fn [_] {:status 500 :body "boom"})))
              out (java.io.StringWriter.)
              err (java.io.StringWriter.)
              error (try (binding [*out* out *err* err]
                           (adaptive-cli/command system ["run" "--out-dir" dir
                                                         "--executor-argv" (echo-executor-argv)
                                                         "--verifier-router"])
                           nil)
                         (catch clojure.lang.ExceptionInfo e e))]
          (is (some? error) "a router failure fails the run")
          (is (re-find #"verifier router HTTP 500" (ex-message error)))
          (is (false? (:retryable (ex-data error))))
          (is (not (str/includes? (ex-message error) secret))
              "the failure must never print the API key"))))))

(deftest verifier-router-is-mutually-exclusive-with-script-workers
  (is (thrown-with-msg? clojure.lang.ExceptionInfo
                        #"verifier-router cannot be combined"
                        (adaptive-cli/command (fx/make-system)
                                              ["run" "--out-dir" (fx/temp-dir)
                                               "--executor-argv" (echo-executor-argv)
                                               "--verifier-router" "--verifier-argv" "[\"/usr/bin/true\"]"])))
  (is (thrown-with-msg? clojure.lang.ExceptionInfo
                        #"verifier-router cannot be combined"
                        (adaptive-cli/command (fx/make-system)
                                              ["run" "--out-dir" (fx/temp-dir)
                                               "--executor-argv" (echo-executor-argv)
                                               "--verifier-router" "--verifier-script" "/tmp/x.sh"]))))

(deftest verifier-router-flag-validation
  (doseq [[flag value] [["--verifier-temperature" "2.5"]
                        ["--verifier-temperature" "hot"]
                        ["--verifier-max-tokens" "0"]
                        ["--verifier-max-tokens" "1.5"]]]
    (is (thrown-with-msg? clojure.lang.ExceptionInfo
                          (re-pattern (str flag))
                          (fx/with-temp-dir
                            (fn [dir]
                              (let [system (fx/make-system)]
                                (seed-active-revision! system dir)
                                (provision-feature! system dir)
                                (adaptive-cli/command system ["run" "--out-dir" dir
                                                              "--executor-argv" (echo-executor-argv)
                                                              "--verifier-router" flag value]))))
                          (str flag " " value " must be refused before dispatch")))))

(deftest verifier-router-is-accepted-on-graph-verifier-selection-paths
  (is (= {"--out-dir" "/tmp/graph"
          "--executor-swe" false
          "--verifier-router" true
          "--executor-argv" "[\"worker\"]"
          "--verifier-temperature" "0.5"}
         (adaptive-cli/parse-graph-args ["--out-dir" "/tmp/graph"
                                         "--executor-argv" "[\"worker\"]"
                                         "--verifier-router"
                                         "--verifier-temperature" "0.5"])))
  (fx/with-temp-dir
    (fn [dir]
      (let [system (fx/make-system)
            store (seed-active-revision! system dir)
            source (assoc (first (revisions/checked-active (run-store/load-manifest system store)))
                          :out-dir dir)
            source {:dag (get source "dag") :routing (get source "routing") :out-dir dir}
            captured (atom nil)]
        (with-redefs [graph/launch-pass! (fn [_ payload _]
                                           (reset! captured payload)
                                           {:record {"id" "p1" "state" "running"}
                                            :future (future nil)})]
          (adaptive-cli/start-review-pass! system {"--out-dir" dir
                                                   "--executor-argv" (echo-executor-argv)
                                                   "--verifier-router" true
                                                   "--verifier-temperature" "0.7"}
                                           source "forward"))
        (is (= "forward" (get-in @captured ["direction"])))))))

(deftest verifier-router-is-unsupported-for-speculate
  (is (thrown-with-msg? clojure.lang.ExceptionInfo
                        #"speculate"
                        (fx/with-temp-dir
                          (fn [dir]
                            (adaptive-cli/command (fx/make-system)
                                                  ["speculate" "--out-dir" dir
                                                   "--node" "n1" "--assumptions" "{}"
                                                   "--verifier-router"]))))))

;; ---------------------------------------------------------------------------
;; Candidate 3: adaptive gate — the bounded breaking task between plan and activate

(defn- provision-draft!
  "A planned-looking out-dir: feature identity, dag.json and routing.json."
  [system dir]
  (feature/write-json system (feature/feature-path dir) {"id" "feat-gate"})
  (feature/write-json system (feature/dag-path dir)
                      (fx/dag-of (fx/node "n1" []) (fx/node "n2" ["n1"])))
  (feature/write-json system (feature/routing-path dir) (fx/routing-for "n1" "n2")))

(defn- cheap-backend [choice]
  {"judgment" (fn [_] {"answers" {"node_action" {"choice" choice "confidence" 0.9}
                                  "brief_readiness" {"choice" "ready" "confidence" 0.95}}})})

(deftest adaptive-gate-resolves-cheap-routes-and-prints-a-json-summary
  (fx/with-temp-dir
    (fn [dir]
      (let [system (fx/make-system)
            _ (provision-draft! system dir)
            system (assoc system :decision-backends (cheap-backend "route-cheap"))
            out (java.io.StringWriter.)
            exit (binding [*out* out]
                   (adaptive-cli/command system ["gate" "--out-dir" dir]))
            summary (json/read-str (str out))]
        (is (= 0 exit))
        (is (= "gated" (get summary "status")))
        (is (= ["n1" "n2"] (get summary "resolved")))
        (is (empty? (get summary "unresolved")))
        (is (nil? (get summary "active_revision"))
            "the cheap pass proposes and activates nothing")
        (let [manifest (run-store/load-manifest system (run-store/run-store system dir))]
          (is (= 2 (count (run-store/brief-decisions manifest)))
              "every gate decision is recorded in the additive ledger"))))))

(deftest adaptive-gate-fails-closed-without-a-decision-backend
  (fx/with-temp-dir
    (fn [dir]
      (let [system (fx/make-system)
            _ (provision-draft! system dir)
            out (java.io.StringWriter.)
            exit (binding [*out* out]
                   (adaptive-cli/command system ["gate" "--out-dir" dir]))
            summary (json/read-str (str out))]
        (is (= 2 exit))
        (is (= "unresolved" (get summary "status")))
        (is (= #{"n1" "n2"} (set (map #(get % "node") (get summary "unresolved")))))
        (is (every? #(re-find #"not available" (get % "reason"))
                    (get summary "unresolved")))
        (is (zero? (get summary "decisions")))
        (let [manifest (run-store/load-manifest system (run-store/run-store system dir))]
          (is (nil? (get manifest "active_revision")))
          (is (empty? (run-store/brief-decisions manifest)))
          (is (nil? (get manifest "brief_versions"))))))))

(deftest adaptive-gate-accepts-explicit-draft-documents
  (fx/with-temp-dir
    (fn [dir]
      (fx/with-temp-dir
        (fn [docs]
          (let [system (fx/make-system)
                _ (feature/write-json system (feature/feature-path dir) {"id" "feat-gate"})
                dag-path (str docs "/draft-dag.json")
                routing-path (str docs "/draft-routing.json")
                _ (feature/write-json system dag-path (fx/dag-of (fx/node "n1" [])))
                _ (feature/write-json system routing-path (fx/routing-for "n1"))
                system (assoc system :decision-backends (cheap-backend "route-cheap"))
                out (java.io.StringWriter.)
                exit (binding [*out* out]
                       (adaptive-cli/command system ["gate" "--out-dir" dir
                                                     "--dag" dag-path
                                                     "--routing" routing-path]))
                summary (json/read-str (str out))]
            (is (= 0 exit))
            (is (= "gated" (get summary "status")))
            (is (= ["n1"] (get summary "resolved")))))))))

(deftest adaptive-gate-split-records-the-activated-revision
  (fx/with-temp-dir
    (fn [dir]
      (let [system (fx/make-system)
            _ (provision-draft! system dir)
            backend (fn [request]
                      (let [ids (set (keys (get request "questions")))]
                        (cond
                          (contains? ids "child_count")
                          {"answers" {"child_count" {"choice" "2" "confidence" 0.99
                                                     "rationale" "two outcomes"}}}
                          (contains? ids "split_review")
                          {"answers" {"split_review" {"choice" "accept-split"
                                                      "confidence" 0.8
                                                      "rationale" "two outcomes"}}}
                          (contains? ids "node_action")
                          (if (= "n1" (get-in request ["node" "id"]))
                            {"answers" {"node_action" {"choice" "split-node" "confidence" 0.9}
                                        "brief_readiness" {"choice" "ready" "confidence" 0.95}}}
                            {"answers" {"node_action" {"choice" "route-cheap" "confidence" 0.9}
                                        "brief_readiness" {"choice" "ready" "confidence" 0.95}}})
                          :else (throw (ex-info "unexpected question" {:ids ids})))))
            http (fn [_request]
                   ;; one small-router chat completion proposing two children
                   {:status 200
                    :body (json/write-str
                           {"model" "cheap-planner"
                            "choices" [{"message" {"content" (json/write-str
                                                              {"children" [{"id" "n1-a" "brief" "first half"
                                                                            "writes" [] "deps" []
                                                                            "test_command" "t a"}
                                                                           {"id" "n1-b" "brief" "second half"
                                                                            "writes" [] "deps" ["n1-a"]
                                                                            "test_command" "t b"}]})}}]
                            "usage" {"prompt_tokens" 3 "completion_tokens" 2}})})
            system (assoc system :decision-backends {"judgment" backend} :http http)
            out (java.io.StringWriter.)
            exit (binding [*out* out]
                   (adaptive-cli/command system ["gate" "--out-dir" dir]))
            summary (json/read-str (str out))]
        (is (= 0 exit) (str out))
        (is (= "gated" (get summary "status")))
        (let [manifest (run-store/load-manifest system (run-store/run-store system dir))
              entry (first (filter #(= "split-node" (get % "action"))
                                   (run-store/brief-decisions manifest)))]
          (is (some? entry))
          (is (= (get manifest "active_revision") (get entry "revision")))
          (is (= 1 (count (get manifest "revisions")))))))))

(deftest failed-run-emits-an-explicit-stop-reason
  (fx/with-temp-dir
    (fn [dir]
      (let [system (fx/make-system)
            _ (seed-active-revision! system dir)
            out (with-out-str (is (= 2 (run-adaptive! system dir))))
            emitted (json/read-str (subs out (.indexOf out "{")))]
        (is (not= "done" (get emitted "status")))
        (is (= "failed" (get emitted "stop_reason")))))))

(deftest auto-split-flags-distinguish-default-from-hard-ceiling
  (let [requests (atom [])
        system (assoc (fx/make-system) :decision-backends
                      {"judgment" (fn [request]
                                (swap! requests conj request)
                                {"answers" {"child_count" {"choice" "stop" "confidence" 0.99}}})})
        args {"--auto-split" true "--review-repairs" true}
        implicit (#'adaptive-run/auto-split-config system args)
        explicit (#'adaptive-run/auto-split-config system (assoc args "--max-children" "3"))
        state {:node (fx/node "parent" []) :bundle {"dag" (fx/dag-of (fx/node "parent" []))}
               :event {} :extra-feedback []}]
    (is (= 6 (:max-children implicit)))
    (is (false? (:max-children-explicit? implicit)))
    (is (fn? (:selector implicit)))
    (is (= 3 (:max-children explicit)))
    (is (true? (:max-children-explicit? explicit)))
    (when-let [select (:selector implicit)]
      (select implicit state)
      (is (contains? (get-in (last @requests) ["questions" "child_count" "criteria"]) "7")))
    (when-let [select (:selector explicit)]
      (select explicit state)
      (is (not (contains? (get-in (last @requests) ["questions" "child_count" "criteria"]) "4"))))))

(deftest gate-cli-count-stop-never-calls-the-planner
  (fx/with-temp-dir
    (fn [dir]
      (let [planner-calls (atom 0)
            size-calls (atom 0)
            system (assoc (fx/make-system)
                          :http (fn [_] (swap! planner-calls inc) (throw (ex-info "No planner expected" {})))
                          :decision-backends
                          {"judgment" (fn [request]
                                    (if (contains? (get request "questions") "node_action")
                                      {"answers" {"node_action" {"choice" "split-node" "confidence" 0.99}
                                                  "brief_readiness" {"choice" "ready" "confidence" 0.95}}}
                                      (do (swap! size-calls inc)
                                          {"answers" {"child_count" {"choice" "stop" "confidence" 0.99
                                                                      "rationale" "already one outcome"}}})))})]
        (feature/write-json system (str dir "/dag.json") (fx/dag-of (fx/node "parent" [])))
        (feature/write-json system (str dir "/routing.json") (fx/routing-for "parent"))
        (let [exit (binding [*out* (java.io.StringWriter.)]
                     (adaptive-cli/command system ["gate" "--out-dir" dir "--max-split-revisions" "1"]))]
          (is (= 2 exit))
          (is (= 1 @size-calls))
          (is (zero? @planner-calls))
          (is (nil? (get (run-store/load-manifest system (run-store/run-store system dir)) "active_revision"))))))))

(deftest gate-cli-readiness-threshold-is-passed-to-gate-options
  (fx/with-temp-dir
    (fn [dir]
      (let [gate-opts (atom nil)
            system (assoc (fx/make-system)
                          :decision-backends (cheap-backend "route-cheap"))
            _ (provision-draft! system dir)
            _ (with-redefs [breaking-gate/run-gate!
                            (fn [_store _system _dag _routing opts]
                              (reset! gate-opts opts)
                              {"status" "gated" "resolved" [] "unresolved" []
                               "decisions" 0 "asks" 0})]
                (binding [*out* (java.io.StringWriter.)]
                  (adaptive-cli/command system ["gate" "--out-dir" dir
                                                "--readiness-threshold" "0.90"])))]
        (is (= 0.90 (get @gate-opts :readiness-threshold)))
        (is (nil? (get @gate-opts :success-threshold))
            "--success-threshold not given so absent from gate options")))))

(deftest gate-cli-success-threshold-is-passed-to-gate-options
  (fx/with-temp-dir
    (fn [dir]
      (let [gate-opts (atom nil)
            system (assoc (fx/make-system)
                          :decision-backends (cheap-backend "route-cheap"))
            _ (provision-draft! system dir)
            _ (with-redefs [breaking-gate/run-gate!
                            (fn [_store _system _dag _routing opts]
                              (reset! gate-opts opts)
                              {"status" "gated" "resolved" [] "unresolved" []
                               "decisions" 0 "asks" 0})]
                (binding [*out* (java.io.StringWriter.)]
                  (adaptive-cli/command system ["gate" "--out-dir" dir
                                                "--success-threshold" "0.60"])))]
        (is (= 0.60 (get @gate-opts :success-threshold)))
        (is (nil? (get @gate-opts :readiness-threshold))
            "--readiness-threshold not given so absent from gate options")))))

(deftest gate-cli-both-thresholds-passed-to-gate-options
  (fx/with-temp-dir
    (fn [dir]
      (let [gate-opts (atom nil)
            system (assoc (fx/make-system)
                          :decision-backends (cheap-backend "route-cheap"))
            _ (provision-draft! system dir)
            _ (with-redefs [breaking-gate/run-gate!
                            (fn [_store _system _dag _routing opts]
                              (reset! gate-opts opts)
                              {"status" "gated" "resolved" [] "unresolved" []
                               "decisions" 0 "asks" 0})]
                (binding [*out* (java.io.StringWriter.)]
                  (adaptive-cli/command system ["gate" "--out-dir" dir
                                                "--readiness-threshold" "0.85"
                                                "--success-threshold" "0.65"])))]
        (is (= 0.85 (get @gate-opts :readiness-threshold)))
        (is (= 0.65 (get @gate-opts :success-threshold)))))))

(deftest gate-cli-rejects-threshold-above-one
  (fx/with-temp-dir
    (fn [dir]
      (let [system (assoc (fx/make-system)
                          :decision-backends (cheap-backend "route-cheap"))
            _ (provision-draft! system dir)]
        (is (thrown-with-msg? Exception #"must be in \[0, 1\]"
              (adaptive-cli/command system ["gate" "--out-dir" dir
                                            "--readiness-threshold" "1.5"])))))))

(deftest gate-cli-rejects-threshold-below-zero
  (fx/with-temp-dir
    (fn [dir]
      (let [system (assoc (fx/make-system)
                          :decision-backends (cheap-backend "route-cheap"))
            _ (provision-draft! system dir)]
        (is (thrown-with-msg? Exception #"must be in \[0, 1\]"
              (adaptive-cli/command system ["gate" "--out-dir" dir
                                            "--success-threshold" "-0.1"])))))))

(deftest gate-cli-rejects-non-numeric-threshold
  (fx/with-temp-dir
    (fn [dir]
      (let [system (assoc (fx/make-system)
                          :decision-backends (cheap-backend "route-cheap"))
            _ (provision-draft! system dir)]
        (is (thrown-with-msg? Exception #"must be a number"
              (adaptive-cli/command system ["gate" "--out-dir" dir
                                            "--readiness-threshold" "not-a-number"])))))))

(deftest gate-cli-absent-thresholds-omit-keys-from-gate-options
  (fx/with-temp-dir
    (fn [dir]
      (let [gate-opts (atom nil)
            system (assoc (fx/make-system)
                          :decision-backends (cheap-backend "route-cheap"))
            _ (provision-draft! system dir)
            _ (with-redefs [breaking-gate/run-gate!
                            (fn [_store _system _dag _routing opts]
                              (reset! gate-opts opts)
                              {"status" "gated" "resolved" [] "unresolved" []
                               "decisions" 0 "asks" 0})]
                (binding [*out* (java.io.StringWriter.)]
                  (adaptive-cli/command system ["gate" "--out-dir" dir])))]
        (is (nil? (get @gate-opts :readiness-threshold))
            "absent --readiness-threshold -> no :readiness-threshold key")
        (is (nil? (get @gate-opts :success-threshold))
            "absent --success-threshold -> no :success-threshold key")))))

(deftest gate-cli-absent-split-model-omits-split-model-from-gate-options
  (fx/with-temp-dir
    (fn [dir]
      (let [gate-opts (atom nil)
            system (assoc (fx/make-system)
                          :decision-backends (cheap-backend "route-cheap"))
            _ (provision-draft! system dir)
            _ (with-redefs [breaking-gate/run-gate!
                            (fn [_store _system _dag _routing opts]
                              (reset! gate-opts opts)
                              {"status" "gated" "resolved" [] "unresolved" []
                               "decisions" 0 "asks" 0})]
                (binding [*out* (java.io.StringWriter.)]
                  (adaptive-cli/command system ["gate" "--out-dir" dir])))]
        (is (nil? (get @gate-opts :split-model))
            "absent --split-model -> no :split-model key, gate resolves cheapest served model via defaults")))))

(deftest gate-cli-explicit-split-model-present-in-gate-options
  (fx/with-temp-dir
    (fn [dir]
      (let [gate-opts (atom nil)
            system (assoc (fx/make-system)
                          :decision-backends (cheap-backend "route-cheap"))
            _ (provision-draft! system dir)
            _ (with-redefs [breaking-gate/run-gate!
                            (fn [_store _system _dag _routing opts]
                              (reset! gate-opts opts)
                              {"status" "gated" "resolved" [] "unresolved" []
                               "decisions" 0 "asks" 0})]
                (binding [*out* (java.io.StringWriter.)]
                  (adaptive-cli/command system ["gate" "--out-dir" dir
                                                "--split-model" "custom-model"])))]
        (is (= "custom-model" (get @gate-opts :split-model))
            "explicit --split-model -> :split-model key present in gate options")))))

(deftest gate-cli-max-escalations-passes-through
  (fx/with-temp-dir
    (fn [dir]
      (let [gate-opts (atom nil)
            system (assoc (fx/make-system)
                          :decision-backends (cheap-backend "route-cheap"))
            _ (provision-draft! system dir)
            _ (with-redefs [breaking-gate/run-gate!
                            (fn [_store _system _dag _routing opts]
                              (reset! gate-opts opts)
                              {"status" "gated" "resolved" [] "unresolved" []
                               "decisions" 0 "asks" 0})]
                (binding [*out* (java.io.StringWriter.)]
                  (adaptive-cli/command system ["gate" "--out-dir" dir
                                                "--max-escalations" "0"])))]
        (is (= 0 (get @gate-opts :max-escalations))
            "--max-escalations 0 is passed through to gate options")))))

(deftest gate-cli-max-escalations-defaults-to-2-when-absent
  (fx/with-temp-dir
    (fn [dir]
      (let [gate-opts (atom nil)
            system (assoc (fx/make-system)
                          :decision-backends (cheap-backend "route-cheap"))
            _ (provision-draft! system dir)
            _ (with-redefs [breaking-gate/run-gate!
                            (fn [_store _system _dag _routing opts]
                              (reset! gate-opts opts)
                              {"status" "gated" "resolved" [] "unresolved" []
                               "decisions" 0 "asks" 0})]
                (binding [*out* (java.io.StringWriter.)]
                  (adaptive-cli/command system ["gate" "--out-dir" dir])))]
        (is (nil? (get @gate-opts :max-escalations))
            "absent --max-escalations -> no :max-escalations key, gate uses default 2")))))

(deftest gate-cli-price-band-is-passed-to-gate-options
  (fx/with-temp-dir
    (fn [dir]
      (let [gate-opts (atom nil)
            system (assoc (fx/make-system)
                          :decision-backends (cheap-backend "route-cheap"))
            _ (provision-draft! system dir)
            run! (fn [extra]
                   (with-redefs [breaking-gate/run-gate!
                                 (fn [_store _system _dag _routing opts]
                                   (reset! gate-opts opts)
                                   {"status" "gated" "resolved" [] "unresolved" []
                                    "decisions" 0 "asks" 0})]
                     (binding [*out* (java.io.StringWriter.)]
                       (adaptive-cli/command system (into ["gate" "--out-dir" dir] extra)))))]
        (run! ["--price-band" "0.25"])
        (is (= 0.25 (get @gate-opts :price-band)))
        (run! [])
        (is (nil? (get @gate-opts :price-band))
            "absent flag leaves the gate default (0.10) in charge")
        (run! ["--confirm-threshold" "0.8" "--confirm-model" "judge-x"])
        (is (= 0.8 (get @gate-opts :confirm-threshold)))
        (is (= "judge-x" (get @gate-opts :confirm-model)))
        (run! [])
        (is (nil? (get @gate-opts :confirm-threshold)) "confirmation stays off by default")))))

;; ---------------------------------------------------------------------------
;; system-with-judgment-command registers under the CONFIGURED backend name
;; ---------------------------------------------------------------------------

(def ^:private system-with-judgment-command @#'adaptive-run/system-with-judgment-command)

(deftest system-with-judgment-command-registers-under-configured-backend-name
  (testing "default (judgment) backend keeps the historical \"judgment\" registration key"
    (let [system (system-with-judgment-command {:env {}} {"--judgment-command" "/bin/true"})]
      (is (some? (get-in system [:decision-backends "judgment"])))
      (is (nil? (get-in system [:decision-backends "kev"])))))
  (testing "an explicitly configured kev backend registers under \"kev\", not \"judgment\""
    (let [system (system-with-judgment-command
                  {:env {"IMPL_DAG_DECISION_BACKEND" "kev"}}
                  {"--judgment-command" "/bin/true"})]
      (is (some? (get-in system [:decision-backends "kev"])))
      (is (nil? (get-in system [:decision-backends "judgment"])))))
  (testing "jev and openjev also register under their own configured name"
    (doseq [backend ["jev" "openjev"]]
      (let [system (system-with-judgment-command
                    {:env {"IMPL_DAG_DECISION_BACKEND" backend}}
                    {"--judgment-command" "/bin/true"})]
        (is (some? (get-in system [:decision-backends backend])) backend))))
  (testing "an already-registered adapter under the configured name is not overwritten"
    (let [existing (fn [_] {"answers" {}})
          system (system-with-judgment-command
                  {:env {"IMPL_DAG_DECISION_BACKEND" "kev"}
                   :decision-backends {"kev" existing}}
                  {"--judgment-command" "/bin/true"})]
      (is (identical? existing (get-in system [:decision-backends "kev"])))))
  (testing "absent --judgment-command leaves the system untouched"
    (let [system (system-with-judgment-command {:env {"IMPL_DAG_DECISION_BACKEND" "kev"}} {})]
      (is (nil? (:decision-backends system))))))
