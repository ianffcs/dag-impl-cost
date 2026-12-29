(ns impl-dag.swe-wire-test
  (:require [clojure.java.io :as io]
            [clojure.string :as str]
            [clojure.test :refer [deftest is testing]]
            [impl-dag.swe-wire :as swe]
            [impl-dag.adaptive-fixtures :as fx]))

(def source "src/app/core.clj")
(def test-file "test/app/core_test.clj")

(deftest query-comes-from-a-few-plain-file-paths
  (is (= source (swe/context-query [source])))
  (is (= source (swe/context-query [source source])))
  (is (= (str source " " test-file) (swe/context-query [source test-file])))
  (doseq [writes [nil [] "src/a.clj" [source test-file "src/app/other.clj"]
                  ["src/app/"] ["src/**/*.clj"] ["src/app/[id].ts"] [source "src/app/"]
                  ["/etc/passwd"] ["../src/a.clj"] ["src/../a.clj"] ["./src/a.clj"] ["src//a.clj"]
                  ["src/a b.clj"] ["src/a.clj\n--profile=x"] ["src/a.clj\n"] ["src/a\u0000.clj"]
                  ["src/$(id).clj"] ["-x"] ["README.md"] [""] [nil] [7]]]
    (testing (pr-str writes)
      (is (nil? (swe/context-query writes))))))

(defn- envelope
  "A legacy (digest-free) envelope that lists `files`, a map of path to size."
  [files]
  (str "=== STATIC CONTEXT ===\n\n## Selected files\n\n"
       (apply str (for [[path size] files]
                    (str "#### " path "\npriority: high | size: " size " bytes | language: clojure\n"
                         "content: not included; read the file if it is needed\n\n")))
       swe/runtime-suffix))

(defn- pack
  "Run shared-index-envelope! in a worktree holding `existing` (path to text).
  `responses` answer the calls in order. Returns the calls, stderr and outcome."
  [existing writes & responses]
  (fx/with-temp-dir
    (fn [dir]
      (doseq [[path text] existing]
        (io/make-parents (io/file dir path))
        (spit (io/file dir path) text))
      (let [calls (atom [])
            err (java.io.StringWriter.)
            run (fn [request]
                  (let [n (count @calls)]
                    (swap! calls conj request)
                    (nth responses n)))
            result (binding [*err* err]
                     (try {:out (swe/shared-index-envelope!
                                 run dir (str dir "/index") "testing"
                                 {"id" "n1" "writes" writes :dispatcher-dir "/swe"
                                  :context-env {"PATH" "/bin" "API_TOKEN" "secret-value"}})}
                          (catch clojure.lang.ExceptionInfo e {:error (ex-data e)})))
            base ["bb" "swe" "context-pack" "--repo" (str dir) "--index-dir" (str dir "/index")
                  "--profile" "testing"]]
        (assoc result :err (str err) :requests @calls
               :queries (mapv (fn [{:keys [argv]}]
                                (is (= base (vec (take (count base) argv))))
                                (vec (drop (count base) argv)))
                              @calls))))))

(defn- ok [text] {:exit 0 :stdout text :stderr ""})
(def both {source "source" test-file "tests"})
(def scoped-flag [(str "--query=" source " " test-file)])
(def whole (envelope {"deps.edn" 2}))

(deftest scoped-pack-that-lists-every-existing-file-is-kept
  (let [text (envelope {source 6 test-file 5})
        {:keys [out queries err]} (pack both [source test-file] (ok text))]
    (is (= text out))
    (is (= [scoped-flag] queries))
    (is (= "" err)))
  (testing "a declared file that does not exist yet is not required"
    (let [text (envelope {source 6})
          {:keys [out queries]} (pack {source "source"} [source test-file] (ok text))]
      (is (= text out))
      (is (= [scoped-flag] queries)))))

(deftest unusable-scoped-pack-falls-back-once
  (doseq [[label response reason]
          [["no match" {:exit 3 :stderr "" :stdout (pr-str {:status :error :message "no node secret-value"})}
            "exit 3: no node [REDACTED]"]
           ["flag rejected by an older dispatcher" {:exit 1 :stdout "" :stderr "Unknown option"}
            "exit 1: Unknown option"]
           ["symbol match without files" (ok (envelope {})) (str "missing " source ", " test-file)]
           ["one file missing" (ok (envelope {source 6})) (str "missing " test-file)]
           ["other size" (ok (envelope {source 6 test-file 4})) (str "missing " test-file)]
           ["longer path" (ok (envelope {source 6 (str "x/" test-file) 5})) (str "missing " test-file)]]]
    (testing label
      (let [{:keys [out queries err requests]} (pack both [source test-file] response (ok whole))]
        (is (= whole out))
        (is (= [scoped-flag []] queries))
        (is (apply = (map #(dissoc % :argv) requests)))
        (is (= (str "SWE context-pack for n1 fell back to the whole testing profile: " reason)
               (str/trim err))))))
  (testing "the fallback itself still fails closed"
    (doseq [response [{:exit 3 :stderr "scan failed"} (ok "") (ok "bad") {:exit nil :timed-out? true}]]
      (let [{:keys [error queries]} (pack both [source test-file] {:exit 3 :stderr "no match"} response)]
        (is (= :envelope-failed (:error-kind error)))
        (is (= 2 (count queries)))))))

(deftest scoped-failure-that-is-not-a-miss-fails-closed
  (doseq [response [{:exit 3 :timed-out? true} {:exit 1 :cancelled? true} {:exit 1 :spawn-failed? true}
                    {:exit 4 :stderr "STALE_INDEX"} (ok "") (ok "bad")
                    (ok "=== STATIC CONTEXT ===\nstatic\n=== DYNAMIC CONTEXT ===\n")]]
    (testing (pr-str response)
      (let [{:keys [error queries err]} (pack both [source test-file] response)]
        (is (= :envelope-failed (:error-kind error)))
        (is (= [scoped-flag] queries))
        (is (= "" err))))))

(deftest unscoped-argv-is-unchanged
  (doseq [[existing writes] [[both nil] [both []] [both [source test-file "src/app/new.clj"]]
                             [both ["src/app/*.clj"]]
                             [both ["src/app"]]
                             [{} [source test-file]]]]
    (testing (pr-str writes)
      (let [{:keys [out queries]} (pack existing writes (ok whole))]
        (is (= whole out))
        (is (= [[]] queries))))))
