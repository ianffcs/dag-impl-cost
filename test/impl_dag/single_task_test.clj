(ns impl-dag.single-task-test
  (:require [clojure.data.json :as json]
            [clojure.edn :as edn]
            [clojure.java.io :as io]
            [clojure.string :as str]
            [clojure.test :refer [deftest is testing]]
            [impl-dag.adaptive-fixtures :as fx]
            [impl-dag.cli :as cli]
            [impl-dag.errors :as errors]
            [impl-dag.price-snapshot :as snapshot]
            [impl-dag.single-task :as st]
            [impl-dag.swe-test :as swe-test]
            [observability.filesystem :as rfs]
            [observability.io :as obs-io]))

(def now 1700000010)

(defn- row [id input output & [cached]]
  {"id" id "provider" (if (str/starts-with? id "p-") "premium" "deepinfra")
   "upstream_model" id "status" "priced" "unit" "USD_PER_MILLION_TOKENS"
   "input_per_million" input "output_per_million" output
   "cached_input_per_million" cached})

(defn- unknown-row [id]
  {"id" id "provider" "deepinfra" "upstream_model" id "status" "unknown" "unit" ""
   "input_per_million" nil "output_per_million" nil "cached_input_per_million" nil})

(defn- snap [models]
  (let [models (vec (sort-by #(get % "id") models))]
    {"schema_version" "model_price_snapshot/v1" "authority" "router-config"
     "generated_at" 1700000000 "expires_at" 1700000300
     "models" models "fingerprint" (snapshot/fingerprint models)}))

(def snapshot-doc
  (snap [(row "cheap-b" 0.1 0.4 0.05)
         (row "cheap-a" 0.2 0.3 0.1)
         (row "mid" 1.0 2.0)
         (unknown-row "free-looking")
         (row "p-premium" 3.0 15.0 0.3)]))

(def catalog ["cheap-a" "cheap-b" "mid" "free-looking" "p-premium" "not-priced-at-all"])

(defn- select [& {:as over}]
  (st/select-model (merge {:models catalog :snapshot snapshot-doc :now-seconds now
                           :env {} :premium-model "p-premium"}
                          over)))

;; ---------------------------------------------------------------------------
;; selection

(deftest selection-ranks-by-token-rate-with-id-tie-break
  (let [s (select)]
    (is (= "selected" (get s "status")))
    (is (= "cheapest-token-rate/v1" (get s "rule")))
    (testing "cheap-a and cheap-b tie at 0.5/M; model id breaks the tie"
      (is (= "cheap-a" (get s "selected_model")))
      (is (= ["cheap-a" "cheap-b" "mid" "p-premium"] (get s "ranking"))))
    (testing "unknown price is never free: unpriced models are excluded"
      (let [by-model (into {} (map (juxt #(get % "model") identity)) (get s "candidates"))]
        (is (= "unpriced" (get-in by-model ["free-looking" "excluded_reason"])))
        (is (= "unpriced" (get-in by-model ["not-priced-at-all" "excluded_reason"])))
        (is (false? (get-in by-model ["free-looking" "eligible"])))))
    (is (= (get snapshot-doc "fingerprint") (get s "price_fingerprint")))
    (is (= (st/catalog-fingerprint catalog) (get s "catalog_fingerprint")))
    (is (= {"input_per_million" 3.0 "output_per_million" 15.0
            "cached_input_per_million" 0.3 "token_rate_per_million" 18.0}
           (get s "reference_rates")))))

(deftest selection-respects-model-allowlist-and-policy
  (let [s (select :env {"IMPL_DAG_MODELS" "mid,p-premium"})]
    (is (= "mid" (get s "selected_model")))
    (is (some #(= "excluded_by_IMPL_DAG_MODELS" (get % "excluded_reason")) (get s "candidates")))))

(deftest selection-no-candidate-invalid-snapshot-and-unpriced-reference
  (is (= "no_candidate" (get (select :models ["free-looking" "not-priced-at-all"]) "status")))
  (is (nil? (get (select :models ["free-looking"]) "selected_model")))
  (let [stale (select :now-seconds 1700000400)]
    (is (= "invalid_snapshot" (get stale "status")))
    (is (nil? (get stale "selected_model"))))
  (is (= "invalid_snapshot" (get (select :snapshot (assoc snapshot-doc "fingerprint" "x")) "status")))
  (is (= "reference_unpriced" (get (select :premium-model "free-looking") "status"))))

(deftest catalog-ids-accepts-arrays-and-router-shapes
  (is (= ["a" "b"] (st/catalog-ids ["b" "a" "a" ""])))
  (is (= ["a" "b"] (st/catalog-ids {"data" [{"id" "b"} {"id" "a"}]})))
  (is (= ["x"] (st/catalog-ids {"models" ["x"]})))
  (is (errors/feature-run-error? (try (st/catalog-ids 7) (catch Exception e e)))))

;; ---------------------------------------------------------------------------
;; accounting

(def cheap {"input_per_million" 1.0 "output_per_million" 2.0 "cached_input_per_million" 0.5})
(def premium {"input_per_million" 10.0 "output_per_million" 20.0 "cached_input_per_million" 1.0})

(defn- call [id & {:as over}]
  (merge {"call_id" id "attempt" 1 "status" "answered" "requested_model" "cheap"
          "reported_model" "cheap" "identity" "matched"
          "input_tokens" 1000000 "output_tokens" 1000000 "cached_tokens" 0 "duration_ms" 10}
         over))

(defn- account [rows & {:as over}]
  (st/account rows (merge {:actual-rates cheap :reference-rates premium
                           :reference-model "p" :date "2023-11-14"}
                          over)))

(deftest exact-cost-from-complete-usage
  (let [c (account [(call "c1")])]
    (is (= "exact" (get c "status")))
    (is (true? (get c "exact")))
    (is (== 3.0 (get c "actual_usd")))
    (is (== 30.0 (get c "reference_usd")))
    (is (== 27.0 (get c "avoided_usd")))
    (is (= "usage_derived_not_provider_invoiced" (get c "cost_basis")))))

(deftest cached-tokens-use-cached-rates-on-both-sides
  (let [c (account [(call "c1" "cached_tokens" 500000)])]
    (is (= "exact" (get c "status")))
    ;; actual: 0.5M*1 + 0.5M*0.5 + 1M*2 = 2.75; reference: 0.5*10 + 0.5*1 + 20 = 25.5
    (is (== 2.75 (get c "actual_usd")))
    (is (== 25.5 (get c "reference_usd"))))
  (testing "missing cached rate is an upper bound, never an exact point"
    (let [c (account [(call "c1" "cached_tokens" 500000)]
                     :actual-rates (dissoc cheap "cached_input_per_million"))]
      (is (= "unavailable" (get c "status")))
      (is (nil? (get c "avoided_usd")))
      (is (= ["actual_cached_rate_missing"] (get-in c ["unpriced" 0 "reasons"])))))
  (testing "unknown cached usage with cached rates is not exact"
    (let [c (account [(call "c1" "cached_tokens" nil)])]
      (is (= ["cached_usage_unknown"] (get-in c ["unpriced" 0 "reasons"]))))))

(deftest identity-drift-and-unknown-are-not-exact
  (let [c (account [(call "c1" "reported_model" "other" "identity" "drift")
                    (call "c2" "reported_model" nil "identity" "unknown")])]
    (is (= "unavailable" (get c "status")))
    (is (= [["identity_drift"] ["identity_unknown"]] (mapv #(get % "reasons") (get c "unpriced"))))))

(deftest partial-coverage-reports-subtotal-not-point
  (let [c (account [(call "c1") (call "c2" "input_tokens" nil)])]
    (is (= "partial" (get c "status")))
    (is (nil? (get c "avoided_usd")))
    (is (== 27.0 (get-in c ["priced_subtotal" "avoided_usd"])))
    (is (= {"priced_calls" 1 "total_calls" 2 "reported_calls" 2} (get c "coverage")))
    (is (= [{"call_id" "c2" "reasons" ["missing_usage"]}] (get c "unpriced")))))

(deftest failed-calls-keep-cost-evidence
  (let [c (account [(call "c1" "status" "failed") (call "c2")])]
    (is (= "exact" (get c "status")))
    (is (== 6.0 (get c "actual_usd")))
    (is (= "failed" (get-in c ["calls" 0 "status"])))))

(deftest negative-avoided-cost-is-valid
  (let [c (account [(call "c1")] :reference-rates {"input_per_million" 0.1 "output_per_million" 0.1
                                                   "cached_input_per_million" 0.1})]
    (is (= "exact" (get c "status")))
    (is (neg? (get c "avoided_usd")))))

(deftest duplicate-calls-are-not-double-counted
  (testing "identical repeats count once"
    (let [c (account [(call "c1") (call "c1")])]
      (is (== 3.0 (get c "actual_usd")))
      (is (= 1 (get-in c ["coverage" "total_calls"])))))
  (testing "conflicting repeats are unpriced"
    (let [c (account [(call "c1") (call "c1" "output_tokens" 5)])]
      (is (= "unavailable" (get c "status")))
      (is (= ["conflicting_id"] (get-in c ["unpriced" 0 "reasons"])))))
  (testing "no per-call usage means unavailable, never aggregate"
    (let [c (account [])]
      (is (= "unavailable" (get c "status")))
      (is (= ["no_per_call_usage"] (get-in c ["unpriced" 0 "reasons"]))))))

(deftest normalize-call-reads-swe-wire-calls
  (let [r (st/normalize-call {"call_id" "x" "attempt" 1 "status" :answered
                              "requested_model" "m" "provider_model" "m" "identity" "matched"
                              "usage" {:prompt_tokens 10 :completion_tokens 5
                                       :prompt_tokens_details {:cached_tokens 3}}
                              "elapsed_ms" 7}
                             "m")]
    (is (= {"call_id" "x" "attempt" 1 "status" "answered" "requested_model" "m"
            "reported_model" "m" "identity" "matched" "input_tokens" 10 "output_tokens" 5
            "cached_tokens" 3 "duration_ms" 7}
           r)))
  (is (= "drift" (get (st/normalize-call {"requested_model" "m" "provider_model" "m"} "other") "identity")))
  (is (= "unknown" (get (st/normalize-call {"requested_model" "m"} "m") "identity"))))

(deftest saving-status-never-verifies-failed-or-unverified
  (is (= "not_a_saving_execution_failed" (st/saving-status "failed" "passed" "exact")))
  (is (= "unverified" (st/saving-status "succeeded" "unavailable" "exact")))
  (is (= "verified_execution_inexact_cost" (st/saving-status "succeeded" "passed" "partial")))
  (is (= "verified" (st/saving-status "succeeded" "passed" "exact"))))

;; ---------------------------------------------------------------------------
;; command

(def clock (reify obs-io/Clock (now [_] (java.time.Instant/ofEpochSecond now))))

(defn- swe-stdout [status calls]
  (str "progress 100%\n"
       (pr-str {:status status :model "cheap-a" :resolved-model "cheap-a"
                :usage {:input_tokens 999999 :output_tokens 999999}
                :calls calls})))

(def ok-calls
  [{:call-id "r1" :attempt 1 :requested-model "cheap-a" :provider-model "cheap-a"
    :identity :matched :status :answered :usage {:input_tokens 1000 :output_tokens 500 :cached_tokens 0}
    :elapsed-ms 1200}])

(defn- fake-process
  "Records every argv; checks the artifact already holds the selection when the
  SWE HTTP lane starts."
  [calls-log out-dir result]
  (fn [{:keys [argv] :as req}]
    (swap! calls-log conj (assoc req :artifact-at-dispatch
                                 (let [f (io/file out-dir "single-task.json")]
                                   (when (.isFile f) (json/read-str (slurp f))))))
    (if (= "git" (first argv))
      {:exit 1 :stdout "" :stderr "not a repo"}
      (do
        (when (and (= 0 (:exit result)) (= ["bb" "swe" "run"] (take 3 argv)))
          (let [spec (edn/read-string (slurp (nth argv 3)))
                f (io/file (:repo-dir spec) "src/widget.clj")]
            (io/make-parents f)
            (spit f "(ns widget)")))
        result))))

(defn- run-command [root result & extra]
  (let [out-dir (str root "/out")
        wt (str root "/wt")
        disp (str root "/disp")
        log (atom [])]
    (.mkdirs (io/file wt))
    (.mkdirs (io/file disp))
    (spit (io/file disp "bb.edn") "{}")
    (spit (io/file root "catalog.json") (json/write-str catalog))
    (spit (io/file root "snap.json") (json/write-str snapshot-doc))
    (let [system {:env {"IMPL_DAG_PREMIUM_MODEL" "p-premium"} :clock clock
                  :fs (rfs/real-filesystem)
                  :process (swe-test/fixture-receipts (fake-process log out-dir result))
                  :fetch (fn [] (throw (ex-info "live fetch must not be used" {})))}
          exit (binding [*out* (java.io.StringWriter.)]
                 (cli/main (into ["single-task" "--task" "Add a widget" "--out-dir" out-dir
                                  "--write" "src/widget.clj" "--test-command" "make test"
                                  "--catalog-file" (str root "/catalog.json")
                                  "--price-snapshot-file" (str root "/snap.json")
                                  "--worktree" wt "--swe-dispatcher" disp]
                                 extra)
                           system))]
      {:exit exit :log @log
       :artifact (json/read-str (slurp (io/file out-dir "single-task.json")))
       :out-dir out-dir})))

(defn- swe-runs [log]
  (filter #(= ["bb" "swe" "run"] (take 3 (:argv %))) log))

(deftest command-runs-exactly-one-swe-http-attempt
  (fx/with-temp-dir
    (fn [root]
      (let [{:keys [exit log artifact out-dir]}
            (run-command root {:exit 0 :stdout (swe-stdout :done ok-calls) :stderr ""})
            runs (swe-runs log)]
        (is (= 0 exit))
        (testing "one SWE HTTP invocation, nothing else but SWE's git lock probe"
          (is (= 1 (count runs)))
          (is (every? #(or (= "git" (first (:argv %))) (= ["bb" "swe" "run"] (take 3 (:argv %)))) log)))
        (testing "max_attempts = 1 and the selected model reach the SWE task spec"
          (let [spec (edn/read-string (slurp (nth (:argv (first runs)) 3)))]
            (is (= 1 (:max-attempts spec)))
            (is (= (artifact "attempt_id") (:attempt-id spec)))
            (is (= (artifact "revision_id") (:revision-id spec)))
            (is (= "cheap-a" (:model spec)))
            (is (= ["src/widget.clj"] (:target-files spec)))
            (is (= "Add a widget" (:spec-instruction spec)))))
        (testing "selection persisted before dispatch"
          (let [at-dispatch (:artifact-at-dispatch (first runs))]
            (is (= "selected" (get at-dispatch "phase")))
            (is (= "cheap-a" (get-in at-dispatch ["selection" "selected_model"])))
            (is (= "pending" (get-in at-dispatch ["execution" "status"])))))
        (testing "no DAG planner, manifest, or Qwen stage"
          (is (not (.exists (io/file out-dir ".adaptive"))))
          (is (not (.exists (io/file out-dir "manifest.json"))))
          (is (not-any? #(some (fn [a] (str/includes? (str a) "qwen")) (:argv %)) log)))
        (testing "artifact shape"
          (is (= "impl_dag_single_task/v1" (get artifact "schema_version")))
          (is (= 64 (count (get-in artifact ["task" "digest_sha256"]))))
          (is (every? #(contains? artifact %)
                      ["started_at" "finished_at" "selection" "execution" "verification"
                       "cost" "saving_status" "evidence"]))
          (is (= "succeeded" (get-in artifact ["execution" "status"])))
          (is (= "unavailable" (get-in artifact ["verification" "status"])))
          (is (= "unverified" (get artifact "saving_status")))
          (is (= "exact" (get-in artifact ["cost" "status"])))
          (is (= "usage_derived_not_provider_invoiced" (get-in artifact ["cost" "cost_basis"])))
          ;; per-call usage only: 1000*0.2 + 500*0.3 per M, not the 999999 aggregate
          (is (< (Math/abs (- 3.5E-4 (get-in artifact ["cost" "actual_usd"]))) 1e-12))
          (is (< (Math/abs (- 0.0105 (get-in artifact ["cost" "reference_usd"]))) 1e-12))
          (is (= 1 (count (get-in artifact ["cost" "calls"]))))
          (is (.isFile (io/file (get-in artifact ["evidence" "swe_task"]))))
          (is (.isFile (io/file (get-in artifact ["evidence" "swe_result"])))))))))

(deftest failed-execution-still-writes-accounting-evidence
  (fx/with-temp-dir
    (fn [root]
      (let [failed-calls (conj ok-calls
                               {:call-id "r2" :attempt 1 :requested-model "cheap-a" :provider-model nil
                                :identity :unknown :status :failed :usage nil :elapsed-ms 30000})
            {:keys [exit log artifact]}
            (run-command root {:exit 3 :stdout (swe-stdout :failed failed-calls) :stderr "boom"})]
        (is (= 1 exit))
        (is (= 1 (count (swe-runs log))) "no retry or escalation after failure")
        (is (= "failed" (get-in artifact ["execution" "status"])))
        (is (string? (get-in artifact ["execution" "failure"])))
        (is (= "not_a_saving_execution_failed" (get artifact "saving_status")))
        (is (= "partial" (get-in artifact ["cost" "status"])))
        (is (= 2 (count (get-in artifact ["cost" "calls"]))))
        (is (= ["missing_usage" "cached_usage_unknown" "identity_unknown"]
               (get-in artifact ["cost" "unpriced" 0 "reasons"])))))))

(deftest failed-execution-records-error-kind-when-known
  (fx/with-temp-dir
    (fn [root]
      (let [stdout (pr-str {:status :failed :task-id "single-task" :message "router said no"
                            :error-kind :provider/billing :router-code "billing"
                            :request-id "req-5" :model "cheap-a" :resolved-model nil
                            :usage nil :calls []})
            {:keys [exit artifact]} (run-command root {:exit 3 :stdout stdout :stderr "boom"})
            on-disk (json/read-str (slurp (str root "/out/single-task.json")))]
        (is (= 1 exit))
        (is (= "failed" (get-in artifact ["execution" "status"])))
        (doseq [doc [artifact on-disk]]
          (is (= "provider/billing" (get-in doc ["execution" "error_kind"]))
              "the kind keeps its namespace")
          (is (= "billing" (get-in doc ["execution" "router_code"])))
          (is (= "req-5" (get-in doc ["execution" "request_id"])))
          (is (not (contains? (get doc "execution") "failure_kind"))
              "failure_kind is the infrastructure|stage vocabulary, not this"))
        (is (string? (get-in on-disk ["execution" "failure"])))))))

(deftest failed-execution-without-kind-has-no-error-kind-keys
  (fx/with-temp-dir
    (fn [root]
      (let [{:keys [artifact]} (run-command root {:exit 3 :stdout (swe-stdout :failed []) :stderr "boom"})
            on-disk (json/read-str (slurp (str root "/out/single-task.json")))]
        (is (= "failed" (get-in artifact ["execution" "status"])))
        (doseq [doc [artifact on-disk]
                k ["error_kind" "router_code" "request_id" "failure_kind"]]
          (is (not (contains? (get doc "execution") k))))))))

(deftest executor-construction-failure-keeps-its-kind
  (fx/with-temp-dir
    (fn [root]
      (let [out-dir (str root "/out")
            artifact (st/run-single-task!
                      {:env {"IMPL_DAG_PREMIUM_MODEL" "p-premium"} :clock clock
                       :fs (rfs/real-filesystem)}
                      {:task "Add a widget" :out-dir out-dir :writes ["src/widget.clj"]
                       :test-command "make test" :premium-model "p-premium"
                       :catalog catalog :snapshot snapshot-doc
                       :make-executor (fn [_]
                                        (throw (ex-info "cannot build executor"
                                                        {:error-kind :provider/billing
                                                         :router-code "billing"
                                                         :request-id "req-6"})))})]
        (is (= "failed" (get-in artifact ["execution" "status"])))
        (is (= "cannot build executor" (get-in artifact ["execution" "failure"])))
        (is (= "provider/billing" (get-in artifact ["execution" "error_kind"])))
        (is (= "billing" (get-in artifact ["execution" "router_code"])))
        (is (= "req-6" (get-in artifact ["execution" "request_id"])))))))

(deftest no-candidate-writes-artifact-without-dispatch
  (fx/with-temp-dir
    (fn [root]
      (let [{:keys [exit log artifact]}
            (run-command root {:exit 0 :stdout "" :stderr ""} "--premium-model" "unpriced-ref")]
        (is (= 1 exit))
        (is (empty? (swe-runs log)))
        (is (= "not_started" (get-in artifact ["execution" "status"])))
        (is (= "reference_unpriced" (get-in artifact ["selection" "status"])))))))

(deftest supplied-verification-evidence-is-recorded
  (fx/with-temp-dir
    (fn [root]
      (spit (io/file root "verdict.json") (json/write-str {"status" "passed" "verifier" "x"}))
      (let [{:keys [artifact]}
            (run-command root {:exit 0 :stdout (swe-stdout :done ok-calls) :stderr ""}
                         "--verification-evidence" (str root "/verdict.json"))]
        (is (= "passed" (get-in artifact ["verification" "status"])))
        (is (= "verified" (get artifact "saving_status")))))))

(deftest argument-validation
  (let [err (fn [args]
              (binding [*err* (java.io.StringWriter.)]
                (cli/main (into ["single-task"] args) {:env {}})))]
    (is (= 2 (err ["--task" "x" "--task-file" "y" "--out-dir" "o" "--write" "a" "--test-command" "t"
                   "--premium-model" "p"])))
    (is (= 2 (err ["--out-dir" "o" "--write" "a" "--test-command" "t" "--premium-model" "p"])))
    (is (= 2 (err ["--task" "x" "--out-dir" "o" "--write" "a" "--test-command" "t"]))
        "reference model required")
    (is (= 2 (err ["--task" "x" "--out-dir" "o" "--test-command" "t" "--premium-model" "p"]))
        "at least one --write")))
