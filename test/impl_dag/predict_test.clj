(ns impl-dag.predict-test
  "OBS-12: the `predict` command end to end through the injected system."
  (:require [clojure.data.json :as json]
            [clojure.test :refer [deftest is testing]]
            [impl-dag.cli :as cli]
            [impl-dag.system :as system]
            [observability.fakes :as fakes]
            [observability.io :as io]))

(defn- with-predict-run
  "Build a system over a fake fs containing a classification file and
  optionally a ledger file in /run.  Sets IMPL_DAG_LEDGER so the predict
  command finds it."
  [{:keys [classification ledger env]}]
  (let [fs (:filesystem (fakes/fake-filesystem))
        _ (.write-atomic! fs "/run/classification.json"
                          (json/write-str (or classification
                                              {"domain" "api" "size" "s"
                                               "risk" "low" "complexity" "low"})))
        _ (when ledger
            (.write-atomic! fs "/run/ledger.jsonl"
                            (str (json/write-str ledger) "\n")))
        system (system/make-system {:env (merge {"IMPL_DAG_LEDGER" "/run/ledger.jsonl"}
                                                (or env {}))
                                    :fs fs
                                    :fetch (fn [] [])})]
    system))

(defn- run-predict [system & args]
  (let [out (java.io.StringWriter.)
        err (java.io.StringWriter.)]
    {:code (binding [*out* out *err* err]
             (cli/main (into ["predict" "--classification" "/run/classification.json"
                              "--profile" "cost"] args) system))
     :out (str out)
     :err (str err)}))

;; ---------------------------------------------------------------------------
;; predict — basic flow
;; ---------------------------------------------------------------------------

(deftest predict-empty-ledger
  (let [system (with-predict-run {})
        result (run-predict system)]
    (is (zero? (:code result)))
    (let [pred (json/read-str (:out result))]
      (is (= "cost" (get pred "profile")))
      (is (= "global" (get pred "match")))
      (is (zero? (get pred "sample_size")))
      (is (= "low" (get pred "confidence")))
      (is (nil? (get pred "predicted_minutes")))
      (is (= "unavailable" (get pred "cost_status"))))))

(deftest predict-with-ledger-entries
  (let [entry {"feature_id" "f1" "profile" "cost"
               "classification" {"domain" "api" "size" "s"}
               "actual" {"duration_seconds" 600 "cost_usd" 1.0}
               "model_bets" []}
        system (with-predict-run {:ledger entry})
        result (run-predict system)]
    (is (zero? (:code result)))
    (let [pred (json/read-str (:out result))]
      (is (= "domain+size" (get pred "match")))
      (is (= 1 (get pred "sample_size")))
      (is (= 10.0 (get pred "predicted_minutes")))
      (is (= 1.0 (get pred "predicted_cost_usd"))))))

(deftest predict-writes-out-dir
  (let [entry {"feature_id" "f1" "profile" "cost"
               "classification" {"domain" "api" "size" "s"}
               "actual" {"duration_seconds" 600 "cost_usd" 0.5}
               "model_bets" []}
        system (with-predict-run {:ledger entry})
        result (run-predict system "--out-dir" "/run/out")]
    (is (zero? (:code result)))
    (let [saved (io/read-file (:fs system) "/run/out/prediction.json")]
      (is (some? saved))
      (let [pred (json/read-str saved)]
        (is (= "domain+size" (get pred "match")))))))

(deftest predict-custom-ledger
  (let [entry {"feature_id" "f1" "profile" "cost"
               "classification" {"domain" "api" "size" "s"}
               "actual" {"duration_seconds" 600 "cost_usd" 0.5}
               "model_bets" []}
        fs (:filesystem (fakes/fake-filesystem))
        _ (.write-atomic! fs "/run/classification.json"
                          (json/write-str {"domain" "api" "size" "s"
                                          "risk" "low" "complexity" "low"}))
        _ (.write-atomic! fs "/custom/ledger.jsonl"
                          (str (json/write-str entry) "\n"))
        system (system/make-system {:env {} :fs fs :fetch (fn [] [])})
        result (run-predict system "--ledger" "/custom/ledger.jsonl")]
    (is (zero? (:code result)))
    (let [pred (json/read-str (:out result))]
      (is (= 1 (get pred "sample_size"))))))

;; ---------------------------------------------------------------------------
;; predict — error cases
;; ---------------------------------------------------------------------------

(deftest predict-missing-classification
  (let [fs (:filesystem (fakes/fake-filesystem))
        system (system/make-system {:env {} :fs fs :fetch (fn [] [])})
        out (java.io.StringWriter.)
        err (java.io.StringWriter.)
        code (binding [*out* out *err* err]
               (cli/main ["predict" "--classification" "/run/nope.json"
                          "--profile" "cost"] system))]
    (is (= 2 code))
    (is (.contains (str err) "ERROR:"))
    (is (.contains (str err) "invalid or missing JSON"))))

(deftest predict-missing-profile
  (let [system (with-predict-run {})
        out (java.io.StringWriter.)
        err (java.io.StringWriter.)
        code (binding [*out* out *err* err]
               (cli/main ["predict" "--classification" "/run/classification.json"] system))]
    (is (= 2 code))))

(deftest predict-invalid-classification
  (let [fs (:filesystem (fakes/fake-filesystem))
        _ (.write-atomic! fs "/run/classification.json" "not-json")
        system (system/make-system {:env {} :fs fs :fetch (fn [] [])})
        out (java.io.StringWriter.)
        err (java.io.StringWriter.)
        code (binding [*out* out *err* err]
               (cli/main ["predict" "--classification" "/run/classification.json"
                          "--profile" "cost"] system))]
    (is (= 2 code))
    (is (.contains (str err) "ERROR:"))))

;; ---------------------------------------------------------------------------
;; predict — profile filtering
;; ---------------------------------------------------------------------------

(deftest predict-fast-profile
  (let [entry {"feature_id" "f1" "profile" "fast"
               "classification" {"domain" "api" "size" "s"}
               "actual" {"duration_seconds" 300 "cost_usd" 0.2}
               "model_bets" []}
        system (with-predict-run {:ledger entry})
        out (java.io.StringWriter.)
        err (java.io.StringWriter.)
        {:keys [code out-str]}
        (let [code (binding [*out* out *err* err]
                     (cli/main ["predict" "--classification" "/run/classification.json"
                                "--profile" "fast"] system))]
          {:code code :out-str (str out)})]
    (is (zero? code))
    (let [pred (json/read-str out-str)]
      (is (= "fast" (get pred "profile")))
      (is (= 5.0 (get pred "predicted_minutes"))))))

;; ---------------------------------------------------------------------------
;; predict — CLI dispatch through cli.clj
;; ---------------------------------------------------------------------------

(deftest predict-command-resolves
  (testing "the predict command is in the command table"
    (is (contains? cli/commands "predict"))
    (is (= 'impl-dag.predict/command (get cli/commands "predict")))))
;; ---------------------------------------------------------------------------
;; predict — generated_at comes from the injected clock
;; ---------------------------------------------------------------------------

(deftest predict-generated-at-uses-injected-clock
  (let [clock (:clock (fakes/fake-clock (java.time.Instant/parse "2026-11-15T02:17:24.271661Z")))
        base (with-predict-run {})
        system (assoc base :clock clock)
        pred (json/read-str (:out (run-predict system)))]
    (is (= "2026-11-15T02:17:24.271661+00:00" (get pred "generated_at")))))

;; ---------------------------------------------------------------------------
;; Baseline-fake effect checks: exact write set, no writes on refusal, and
;; zero model-catalog calls.
;; ---------------------------------------------------------------------------

(defn- effectful-predict-system
  "A predict system over the in-memory fake filesystem whose fetch counts
  calls and would fail a live read.  Returns {:system .. :state .. :fetches}."
  [{:keys [classification]}]
  (let [{:keys [filesystem state]} (fakes/fake-filesystem)
        fetches (atom 0)
        _ (.write-atomic! filesystem "/run/classification.json" classification)]
    {:state state
     :fetches fetches
     :system (system/make-system {:env {"IMPL_DAG_LEDGER" "/run/ledger.jsonl"}
                                  :fs filesystem
                                  :fetch (fn [] (swap! fetches inc)
                                           (throw (ex-info "live fetch must not be used" {})))})}))

(deftest predict-out-dir-effects-are-the-run-dir-plus-one-document
  (let [{:keys [system state fetches]}
        (effectful-predict-system
         {:classification (json/write-str {"domain" "api" "size" "s"
                                           "risk" "low" "complexity" "low"})})
        from (count (:log @state))
        result (run-predict system "--out-dir" "/run/out")
        ops (mapv first (subvec (vec (:log @state)) from))]
    (is (zero? (:code result)))
    (is (zero? @fetches) "prediction never consults the model catalog")
    (testing "exactly the private run dir and the prediction document are written"
      (is (= 1 (count (filter #{:private-directory} ops))))
      (is (= 1 (count (filter #{:write} ops)))))
    (is (some? (io/read-file (:fs system) "/run/out/prediction.json")))))

(deftest predict-refusal-writes-nothing
  (let [{:keys [system state]} (effectful-predict-system {:classification "not-json"})
        from (count (:log @state))
        out (java.io.StringWriter.)
        err (java.io.StringWriter.)
        code (binding [*out* out *err* err]
               (cli/main ["predict" "--classification" "/run/classification.json"
                          "--profile" "cost" "--out-dir" "/run/out"]
                         system))
        ops (mapv first (subvec (vec (:log @state)) from))]
    (is (= 2 code))
    (is (.contains (str err) "ERROR:"))
    (is (empty? (filter #{:write :private-directory :mkdirs} ops))
        "an invalid classification refuses before any run-dir or document write")))
