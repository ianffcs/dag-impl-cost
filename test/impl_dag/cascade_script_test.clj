(ns impl-dag.cascade-script-test
  "Exercise the deployment script with its actual Babashka dependencies."
  (:require [clojure.data.json :as json]
            [clojure.edn :as edn]
            [clojure.java.io :as io]
            [clojure.java.shell :as shell]
            [clojure.test :refer [deftest is testing]]))

(deftest cascade-adapter-contract
  (doseq [suite ["unit" "adapter"]]
    (testing suite
      (let [file (str "test/bb/judgment_cascade_" suite "_test.bb")
            env (select-keys (System/getenv) ["PATH" "HOME" "TMPDIR" "LANG"])
            {:keys [exit out err]} (shell/sh "bb" file :env env)]
        (is (zero? exit) (str out err))))))

(def ^:private adapter
  (.getAbsolutePath (io/file "scripts/judgment-cascade-adapter.bb")))

(defn- bb-outside-root
  "Run Babashka from a directory that is not the repository root."
  [env & args]
  (apply shell/sh "bb"
         (concat args [:dir (System/getProperty "java.io.tmpdir")
                       :env (merge (select-keys (System/getenv) ["PATH" "HOME" "TMPDIR" "LANG"])
                                   env)])))

(deftest cascade-adapter-starts-outside-the-repository-root
  (testing "a request without questions calls no tier"
    (let [{:keys [exit out err]} (bb-outside-root {} adapter :in "{\"state\":\"s\",\"questions\":{}}")]
      (is (zero? exit) err)
      (is (= {"answers" {}} (json/read-str out))))))

(deftest cascade-adapter-hosts-come-from-the-environment
  (let [tiers (fn [env]
                (let [{:keys [exit out err]}
                      (bb-outside-root env "-e" (str "(load-file " (pr-str adapter) ")"
                                                     "(prn (judgment.cascade-adapter/get-tier-cascade))"))]
                  (is (zero? exit) err)
                  (mapv (juxt :level :model :url :threshold) (edn/read-string out))))]
    (is (= [["L1" "tev1:0.8b" "http://127.0.0.1:11434/v1/systemone" 0.90]
            ["L2" "tev1:4b" "http://127.0.0.1:11434/v1/systemone" 0.60]
            ["L3" "kev-4b-mlx-8bit" "http://127.0.0.1:8009/v1/systemone" 0.80]]
           (tiers {})))
    (is (= ["http://g15.test:11434/v1/systemone"
            "http://g15.test:11434/v1/systemone"
            "http://mac.test:8009/v1/systemone"]
           (mapv #(nth % 2) (tiers {"JUDGMENT_CASCADE_G15_HOST" "g15.test"
                                    "JUDGMENT_CASCADE_MAC_HOST" "mac.test"}))))))
