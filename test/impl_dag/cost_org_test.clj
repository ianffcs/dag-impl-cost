(ns impl-dag.cost-org-test
  (:require [clojure.data.json :as json]
            [clojure.string :as str]
            [clojure.test :refer [deftest is testing]]
            [impl-dag.cost-org :as cost-org]
            [observability.fakes :as fakes]))

(def manifest
  {"feature_id" "feat-1"
   "attempts" {"a1" {"id" "a1" "node_id" "n1" "model" "cheap" "stage" "exec" "state" "done"
                     "started_at" "2026-12-01T10:00:00Z"
                     "metrics" {"duration_seconds" 2 "input_tokens" 1000000 "output_tokens" 1000000}}}})

(def prices {"cheap" {"input_per_million" 0.1 "output_per_million" 0.2}
             "premium" {"input_per_million" 1.0 "output_per_million" 2.0}})

(defn- system [files env]
  (let [{fs :filesystem state :state} (fakes/fake-filesystem)]
    (swap! state update :files merge files)
    {:system {:fs fs :env (merge {"IMPL_DAG_PRICING" "/p.json"} env)} :state state}))

(def files {"/run/.adaptive/manifest.json" (json/write-str manifest)
            "/p.json" (json/write-str prices)})

(defn- run-cmd! [sys & args]
  (let [out (with-out-str (is (= 0 (cost-org/command sys (vec args)))))]
    out))

(deftest writes-projection-block-and-is-idempotent
  (let [{:keys [system state]} (system (assoc files "/todo.org" "* TODO keep me\n") {})
        first-out (run-cmd! system "--out-dir" "/run" "--org-file" "/todo.org" "--premium-model" "premium")
        text (get-in @state [:files "/todo.org"])]
    (is (str/includes? first-out "Org: /todo.org (1 node rows)"))
    (is (str/starts-with? text "* TODO keep me\n"))
    (is (str/includes? text "** COST feat-1/n1"))
    (is (str/includes? text "premium_usd: 3.0000"))
    (testing "second run changes nothing"
      (is (str/includes? (run-cmd! system "--out-dir" "/run" "--org-file" "/todo.org" "--premium-model" "premium")
                         "unchanged"))
      (is (= text (get-in @state [:files "/todo.org"]))))))

(deftest org-file-resolution
  (testing "IMPL_DAG_ORG_FILE when no flag"
    (let [{:keys [system state]} (system files {"IMPL_DAG_ORG_FILE" "/env.org"})]
      (run-cmd! system "--out-dir" "/run")
      (is (str/includes? (get-in @state [:files "/env.org"]) "** COST feat-1/n1"))))
  (testing "no private default Org path is discovered"
    (let [{:keys [system]} (system (assoc files "/h/todo.org" "") {"HOME" "/h"})]
      (is (thrown-with-msg? Exception #"no Org file"
                            (cost-org/command system ["--out-dir" "/run"]))))))

(deftest refuses-without-org-file-or-manifest
  (let [{:keys [system state]} (system files {"HOME" "/h"})]
    (is (thrown-with-msg? Exception #"no Org file" (cost-org/command system ["--out-dir" "/run"])))
    (is (thrown-with-msg? Exception #"adaptive manifest does not exist"
                          (cost-org/command system ["--out-dir" "/none" "--org-file" "/x.org"])))
    (is (nil? (get-in @state [:files "/x.org"])))))

(deftest an-old-manifest-on-disk-is-repriced-with-its-bounds
  (let [cached-prices (update-vals prices #(assoc % "cached_input_per_million" 0.01))
        {:keys [system state]} (system (assoc files "/p.json" (json/write-str cached-prices)) {})]
    (run-cmd! system "--out-dir" "/run" "--org-file" "/todo.org" "--premium-model" "premium")
    (is (str/includes? (get-in @state [:files "/todo.org"])
                       (str "coverage: 1/1 complete\n"
                            "precision: spend upper_bound, premium upper_bound, avoided approximate\n")))))
