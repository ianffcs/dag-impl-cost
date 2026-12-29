(ns impl-dag.obs18-acceptance-test
  "Cross-lane OBS-18 acceptance through the real Clojure CLI and filesystem."
  (:require [clojure.data.json :as json]
            [clojure.string :as str]
            [clojure.test :refer [deftest is testing]]
            [impl-dag.adaptive-fixtures :as fx]
            [impl-dag.cli :as cli]
            [impl-dag.feature :as feature]
            [impl-dag.report :as report]
            [impl-dag.revisions :as revisions]
            [impl-dag.run-store :as store]
            [observability.io :as io]))

(defn- invoke-cli [system argv]
  (let [out (java.io.StringWriter.)
        err (java.io.StringWriter.)
        code (binding [*out* out *err* err]
               (cli/main argv system))]
    {:code code :out (str out) :err (str err)}))

(defn- write-legacy-run! [system out-dir]
  (let [fs (:fs system)
        route (fx/routing-for "node-a")
        classification {"domain" "api" "size" "s" "risk" "low" "complexity" "low"
                        "feature_weight" 2
                        "model_bets" {"exec-0" {"outcome" "good" "weight" 2
                                                "rationale" "implementation fits"}}}]
    (io/mkdirs! fs out-dir)
    (io/mkdirs! fs (str out-dir "/node-a"))
    (feature/write-json system (feature/feature-path out-dir)
                        {"id" "legacy-acceptance" "task" "legacy acceptance"
                         "profile" "cost" "status" "done"
                         "started_at" "2026-11-18T10:00:00Z"
                         "completed_at" "2026-11-18T10:01:00Z"})
    (feature/write-json system (feature/status-path out-dir)
                        {"verification" {"state" "passed"}})
    (feature/write-json system (feature/dag-path out-dir)
                        {"task" "legacy acceptance"
                         "nodes" [{"id" "node-a" "brief" "A" "deps" [] "writes" []}]})
    (feature/write-json system (feature/routing-path out-dir) route)
    (feature/write-json system (feature/planner-decision-path out-dir) {"strategy" "vertical"})
    (feature/write-json system (str out-dir "/classification.json") classification)
    (feature/write-json system (str out-dir "/node-a/exec.metrics.json")
                        {"stage" "exec" "model" "exec-0" "duration_seconds" 60
                         "input_tokens" 1000 "output_tokens" 500})
    (feature/write-json system (str out-dir "/pricing.json")
                        {"controller" {"input_per_million" 1.0 "output_per_million" 2.0}
                         "exec-0" {"input_per_million" 1.0 "output_per_million" 2.0}})
    (assoc system :env (assoc (:env system) "IMPL_DAG_PRICING" (str out-dir "/pricing.json")))))

(defn- write-verified-adaptive-run! [system out-dir]
  (let [fs (:fs system)
        _ (io/mkdirs! fs out-dir)
        _ (feature/write-json system (feature/feature-path out-dir)
                             {"id" "adaptive-acceptance" "task" "adaptive acceptance"
                              "profile" "cost"})
        adaptive (store/run-store system out-dir)
        dag (fx/dag-of (fx/node "node-a" []))
        routing (fx/routing-for "node-a")
        bundle (fx/reviewed dag routing)
        revision-id (revisions/activate! system adaptive bundle nil)
        exec (store/begin-attempt! system adaptive "node-a" revision-id {} "exec-0")
        _ (fx/write-file! (str (store/attempt-dir adaptive (get exec "id")) "/result.txt") "done")
        exec (store/finish-attempt! system adaptive (get exec "id") "done"
                                    {:artifacts {"result" "result.txt"}
                                     :metrics {"duration_seconds" 60
                                               "input_tokens" 1000 "output_tokens" 500 "cached_tokens" 0}})
        accepted (store/accept-attempt! system adaptive (get exec "id") revision-id {})
        verify (store/begin-attempt! system adaptive "verification" revision-id {} "verifier"
                                     {:stage "verify"})
        _ (fx/write-file! (str (store/attempt-dir adaptive (get verify "id")) "/verdict.json") "{}")
        verify (store/finish-attempt! system adaptive (get verify "id") "done"
                                      {:artifacts {"verdict" "verdict.json"}
                                       :metrics {"input_tokens" 100 "output_tokens" 50 "cached_tokens" 0}})
        hashes (store/fingerprint-artifacts system adaptive verify)
        verification {"state" "passed" "attempt_id" (get verify "id")
                      "revision_id" revision-id "accepted" accepted
                      "implemented" true "evidence" "synthetic verified acceptance"
                      "issues" []}
        _ (store/update! system adaptive #(-> %
                                              (assoc-in ["attempts" (get verify "id") "artifact_hashes"] hashes)
                                              (assoc "verification" verification)))
        manifest (store/load-manifest system adaptive)
        _ (feature/project-adaptive system out-dir manifest "done" (:clock system))
        classification {"domain" "api" "size" "s" "risk" "low" "complexity" "low"
                        "feature_weight" 2
                        "model_bets" {"exec-0" {"outcome" "good" "weight" 2
                                                "rationale" "adaptive implementation fits"}
                                      "verifier" {"outcome" "good" "weight" 1
                                                  "rationale" "independent verification"}}}]
    (feature/write-json system (str out-dir "/classification.json") classification)
    (feature/write-json system (str out-dir "/pricing.json")
                        {"exec-0" {"input_per_million" 1.0 "output_per_million" 2.0}
                         "verifier" {"input_per_million" 1.0 "output_per_million" 2.0}})
    (assoc system :env (assoc (:env system) "IMPL_DAG_PRICING" (str out-dir "/pricing.json")))))

(deftest legacy-cli-record-and-render-reconcile-with-prior-iteration
  (fx/with-temp-dir
    (fn [dir]
      (let [out-dir (str dir "/legacy")
            system (write-legacy-run! (fx/make-system) out-dir)
            ledger-path (str dir "/legacy-ledger.jsonl")
            iteration (invoke-cli system ["iteration-cost" "--out-dir" out-dir
                                          "--iteration" "controller-1" "--model" "controller"
                                          "--input-tokens" "1000000" "--output-tokens" "0"
                                          "--usage-status" "actual"])
            recorded (invoke-cli system ["ledger" "record" "--out-dir" out-dir
                                         "--classification" (str out-dir "/classification.json")
                                         "--ledger" ledger-path])
            rendered (invoke-cli system ["render" "--out-dir" out-dir "--profile" "cost"])
            entry (json/read-str (:out recorded))
            page (slurp (str out-dir "/dag/index.html"))
            report (report/render-report (:fs system) out-dir "cost" :env (:env system) :clock (:clock system))]
        (is (= 0 (:code iteration)) (:err iteration))
        (is (= 0 (:code recorded)) (:err recorded))
        (is (= 0 (:code rendered)) (:err rendered))
        (is (str/includes? page "Layer 1"))
        (is (str/includes? page "<strong>node-a</strong>"))
        (testing "the report and ledger use the same priced prior and stage evidence"
          (is (= 1.0 (get-in entry ["prior" "cost_usd"])))
          (is (= "actual" (get-in entry ["prior" "cost_status"])))
          (is (= 0.002 (get-in entry ["actual" "cost_usd"])))
          (is (= 1.002 (get-in entry ["combined" "cost_usd"])))
          (is (= (get entry "combined") (get report "combined")))
          (is (= (get-in entry ["actual" "cost_usd"]) (get-in report ["actual" "cost_usd"])))
          (is (= 0.002 (get-in report ["node_measurements" "node-a" "cost_usd"])))
          (is (= 1.0 (get-in report ["prior" "known_usd"])))
          (is (= 1.1 (get-in report ["prior" "combined_usd"])))
          (is (= (get entry "prior") (get-in report ["ledger_entry" "prior"]))))))))

(deftest adaptive-cli-record-requires-fresh-verified-history
  (fx/with-temp-dir
    (fn [dir]
      (let [out-dir (str dir "/adaptive")
            system (write-verified-adaptive-run! (fx/make-system) out-dir)
            ledger-path (str dir "/adaptive-ledger.jsonl")
            recorded (invoke-cli system ["ledger" "record" "--out-dir" out-dir
                                         "--classification" (str out-dir "/classification.json")
                                         "--ledger" ledger-path])
            entry (json/read-str (:out recorded))
            adaptive (store/run-store system out-dir)]
        (is (= 0 (:code recorded)) (:err recorded))
        (is (= "measured" (get-in entry ["actual" "cost_status"])))
        (is (= #{"exec-0" "verifier"}
               (set (map #(get % "model") (get entry "model_bets")))))
        (store/update! system adaptive #(assoc % "accepted" {}))
        (let [stale-ledger (str dir "/stale-ledger.jsonl")
              stale (invoke-cli system ["ledger" "record" "--out-dir" out-dir
                                       "--classification" (str out-dir "/classification.json")
                                       "--ledger" stale-ledger])]
          (is (= 2 (:code stale)))
          (is (not (.exists (java.io.File. stale-ledger))))
          (is (.contains (:err stale) "fresh passing verification"))
          (is (= 1 (count (str/split-lines (slurp ledger-path))))))))))
