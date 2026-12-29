(ns impl-dag.swe-envelope-source-test
  (:require [clojure.data.json :as json]
            [clojure.test :refer [deftest is]]
            [impl-dag.swe-wire :as wire]))

(def complete-envelope
  (some (fn [{:strs [Name Verdict Text]}] (when (and (= "rendered-marker" Name) (= "pristine" Verdict)) Text))
        (json/read-str (slurp "test/impl_dag/fixtures/cge_envelope/envelope-cases.json"))))

(defn envelope [run]
  (#'wire/shared-index-envelope! run "/repo" "/tmp/test-run-index" "testing" {:dispatcher-dir "/swe"}))

(deftest one-swe-command
  (let [calls (atom [])
        text complete-envelope]
    (is (= text (envelope #(do (swap! calls conj %) {:exit 0 :stdout text}))))
    (is (= ["/swe"] (map :cwd @calls)))
    (is (= [["bb" "swe" "context-pack" "--repo" "/repo" "--index-dir" "/tmp/test-run-index"
             "--profile" "testing"]] (map :argv @calls)))))

(deftest failure-is-envelope-failed
  (let [data (try (envelope (constantly {:exit 3 :stderr "first\nlast\n"}))
                  (catch Exception e (ex-data e)))]
    (is (= :envelope-failed (:error-kind data)))
    (is (= 3 (:exit data)))
    (is (= "last" (:cge-stderr data)))))

(deftest invalid-envelope-is-refused
  (doseq [text ["" "bad" "=== STATIC CONTEXT ===\n=== DYNAMIC CONTEXT ==="]]
    (is (thrown? clojure.lang.ExceptionInfo (envelope (constantly {:exit 0 :stdout text}))))))

(deftest child-has-tool-paths-without-provider-secrets
  (let [env {"PATH" "/cge:/bin" "HOME" "/home/worker" "TMPDIR" "/scratch"
             "SMALL_ROUTER_API_KEY" "secret" "AWS_SECRET_ACCESS_KEY" "private"}
        seen (atom nil)
        run (fn [request]
              (reset! seen (:env request))
              {:exit 0 :stdout complete-envelope})]
    (#'wire/shared-index-envelope! run "/repo" "/tmp/test-run-index" "testing"
                                  {:dispatcher-dir "/swe" :context-env env})
    (is (= (select-keys env ["PATH" "HOME" "TMPDIR"]) @seen))))

(deftest cli-diagnostic-comes-from-structured-stdout
  (let [run (constantly {:exit 3 :stderr ""
                         :stdout (pr-str {:status :error :error-kind :envelope-failed
                                          :message "invalid CGE envelope" :stderr "scan failed"})})
        data (try (envelope run) (catch Exception e (ex-data e)))]
    (is (= "invalid CGE envelope\nscan failed" (:cge-stderr data))))
  (let [run (constantly {:exit 3 :stdout "not an error record" :stderr "safe diagnostic"})
        data (try (envelope run) (catch Exception e (ex-data e)))]
    (is (= "safe diagnostic" (:cge-stderr data)))))
