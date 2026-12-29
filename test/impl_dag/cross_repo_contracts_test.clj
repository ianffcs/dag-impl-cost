(ns impl-dag.cross-repo-contracts-test
  "The sibling programs are stand-in shell scripts here, so these tests prove how
  the contracts are started, judged and reported, not what the real programs do.
  For that, run cross-repo.contracts on a host that has them."
  (:require [clojure.data.json :as json]
            [clojure.java.io :as io]
            [clojure.string :as str]
            [clojure.test :refer [deftest is testing use-fixtures]]
            [impl-dag.adaptive-fixtures :as fx]))

(load-file "test-integration/cross_repo/contracts.clj")

(def ^:private run-contract (resolve 'cross-repo.contracts/run))

(def ^:private ^:dynamic *dir* nil)

(use-fixtures :each (fn [test] (fx/with-temp-dir #(binding [*dir* %] (test)))))

(defn- file [name] (io/file *dir* name))

(defn- program!
  "A stand-in program that logs its name and the variables the contracts set."
  [name body]
  (spit (file name) (str "#!/bin/sh\necho " name " $GOPROXY $GOMAXPROCS >>'" (file "log") "'\n" body "\n"))
  (.setExecutable (file name) true))

(defn- started []
  (if (.exists (file "log")) (str/split-lines (slurp (file "log"))) []))

(defn- environment []
  {"A10_RUN_CROSS_REPO" "1" "TMPDIR" *dir* "PATH" (str *dir* ":" (System/getenv "PATH"))})

(defn- run
  ([args] (run args (environment)))
  ([args env]
   (let [err (java.io.StringWriter.)
         exit (volatile! nil)
         out (with-out-str (binding [*err* err] (vreset! exit (run-contract args env))))]
     {:exit @exit :out out :err (str err)})))

(defn- fails-with [message {:keys [exit err]}]
  (is (= 1 exit))
  (is (str/starts-with? err "FAIL: "))
  (is (str/includes? err message)))

(deftest arguments
  (doseq [args [[] ["nonsense"] ["cge-mtime" "extra"] ["cge-mtime" "--nonsense"]]]
    (let [{:keys [exit err]} (run args)]
      (is (= 2 exit) args)
      (is (str/includes? err "usage: cross-repo.contracts") args)))
  (is (= 0 (:exit (run ["--help"]))))
  (is (= [] (started))))

;;; cge

(defn- cge! [& {:keys [scan clean stale]
                :or {scan "mkdir \"$5\"; cp \"$2/probe.go\" \"$5\"; chmod a-w \"$5\""
                     clean "echo OK"
                     stale "echo STALE_INDEX; echo 'content changed: probe.go (recorded sha256: 0)'; exit 4"}}]
  (program! "cge" (str "case $1 in\nscan) " scan " ;;\nverify) if cmp -s \"$4/probe.go\" \"$2/probe.go\"; then " clean
                       "\n else " stale "\n fi ;;\nesac")))

(deftest cge-refuses-to-start
  (cge!)
  (fails-with "A10_RUN_CROSS_REPO=1" (run ["cge-mtime"] (dissoc (environment) "A10_RUN_CROSS_REPO")))
  (fails-with "TMPDIR must be" (run ["cge-mtime" "--tmpdir" (str (file "absent"))]))
  (fails-with "real CGE CLI not executable" (run ["cge-mtime" "--cge-bin" (str (file "absent"))]))
  (is (= [] (started))))

(deftest cge-reports-the-edit
  (cge!)
  (testing "found on PATH, by variable and by option, in that order of strength"
    (doseq [[args env] [[[] {}]
                        [[] {"A10_CGE_BIN" (str (file "cge"))}]
                        [["--cge-bin" (str (file "cge"))] {"A10_CGE_BIN" "/absent"}]]]
      (let [{:keys [exit out err]} (run (into ["cge-mtime"] args) (merge (environment) env))]
        (is (= [0 ""] [exit err]))
        (is (str/includes? out "PASS: "))
        (is (str/includes? out "content changed: probe.go")))))
  (is (= (repeat 9 "cge off 1") (started)))
  (is (= #{"cge" "log"} (set (.list (io/file *dir*)))) "the scratch directory is removed, with cge's read-only index"))

(deftest cge-broken-answers-fail
  (doseq [[broken message]
          [[[:scan "echo no; exit 3"] "CGE scan failed (3):\nno"]
           [[:clean "echo BAD"] "clean index should verify (0)"]
           [[:clean "echo OK; exit 1"] "clean index should verify (1)"]
           [[:stale "echo OK"] "got exit 0"]
           [[:stale "echo 'content changed: probe.go (recorded sha256: 0)'; exit 4"] "got exit 4"]
           [[:stale "echo STALE_INDEX; echo 'content changed: other.go (recorded sha256: 0)'; exit 4"] "got exit 4"]
           [[:stale "echo STALE_INDEX; echo 'content changed: probe.go (recorded sha256: 0)'; exit 1"] "got exit 1"]]]
    (testing broken
      (apply cge! broken)
      (fails-with message (run ["cge-mtime"])))))

;;; small-router

(def ^:private record
  {"schema_version" 1 "request_id" "req_1" "attempts" 2 "input_tokens" 10 "output_tokens" 2 "cost_usd" 0.000077
   "attempt_log"
   (vec (for [[n result provider model in out cost] [[1 "failed" "fireworks" "a" 7 0 0.00007]
                                                     [2 "served" "deepinfra" "b" 3 2 0.000007]]]
          {"seq" n "attempt_id" (str "req_1." n) "result" result "provider" provider "model" model
           "input_tokens" in "output_tokens" out "cost_usd" cost
           "priced" true "cost_exact" true "usage_source" "upstream"}))})

(deftest each-ledger-check-rejects-its-broken-record
  (let [errors (resolve 'cross-repo.contracts/ledger-errors)]
    (is (= [] (errors record)))
    (doseq [[path value message]
            [[["schema_version"] 2 "schema_version must be 1"]
             [["request_id"] "" "request_id must be a non-empty string"]
             [["attempt_log"] [] "attempt_log must contain exactly two entries"]
             [["attempt_log" 0] "x" "attempt 1 is not an object"]
             [["attempt_log" 1 "attempt_id"] "req_1.3" "attempt 2 id is not bound to request_id and sequence"]
             [["attempt_log" 1 "attempt_id"] "req_1.1" "attempt IDs are duplicated"]
             [["attempt_log" 0 "seq"] 2 "attempt 1 seq mismatch"]
             [["attempt_log" 0 "result"] "served" "attempt 1 result mismatch"]
             [["attempt_log" 0 "provider"] "x" "attempt 1 provider mismatch"]
             [["attempt_log" 1 "model"] "x" "attempt 2 model mismatch"]
             [["attempt_log" 1 "input_tokens"] 4 "attempt 2 input_tokens mismatch"]
             [["attempt_log" 1 "output_tokens"] 4 "attempt 2 output_tokens mismatch"]
             [["attempt_log" 0 "cost_usd"] 0.000071 "attempt 1 cost_usd mismatch"]
             [["attempt_log" 0 "cost_usd"] "0.00007" "attempt cost breakdown does not total 0.000077 USD"]
             [["attempts"] 1 "aggregate attempts does not reconcile"]
             [["input_tokens"] 9 "aggregate input_tokens does not reconcile"]
             [["output_tokens"] nil "aggregate output_tokens does not reconcile"]
             [["cost_usd"] 0.00007 "aggregate cost_usd does not reconcile with attempts"]]]
      (is (some #{message} (errors (assoc-in record path value))) (str path " " value)))))

(defn- router!
  "A small-router tree, and a go that answers only in a copy of it with the probe."
  [{:keys [ledger id exit repeat-id] :or {ledger record id "req_1" exit 0}}]
  (doseq [path ["internal/api/x.go" "vendor/x.go"]]
    (io/make-parents (file (str "router/" path)))
    (spit (file (str "router/" path)) "package x\n"))
  (program! "go" (str "[ -f internal/api/x.go ] && [ ! -e vendor ] || { echo bad copy; exit 9; }\n"
                      "grep -q 'func TestA10ExportActualMockAttemptLog' internal/api/a10_cross_repo_attempt_fixture_test.go || exit 8\n"
                      "echo 'A10_RESPONSE_REQUEST_ID=" id "'\n"
                      (when repeat-id (str "echo 'A10_RESPONSE_REQUEST_ID=" id "'\n"))
                      "echo 'A10_ATTEMPT_LEDGER_JSON=" (json/write-str ledger) "'\nexit " exit)))

(defn- run-router [& args]
  (run (into ["small-router-attempt-log" "--output-dir" (str (file "out"))] args)
       (assoc (environment) "A10_ROUTER_ROOT" (str (file "router")))))

(deftest router-refuses-to-start
  (router! {})
  (fails-with "A10_RUN_CROSS_REPO=1" (run ["small-router-attempt-log"] {"TMPDIR" *dir*}))
  (fails-with "small-router tree missing" (run-router "--router-root" (str (file "absent"))))
  (is (= [] (started))))

(deftest router-ledger-is-written
  (router! {})
  (let [{:keys [exit out err]} (run-router)]
    (is (= [0 ""] [exit err]))
    (doseq [line ["A10_VERIFIED_COST_STATUS= measured" "A10_VERIFIED_COST_ATTEMPTS= 2"
                  "A10_VERIFIED_COST_MISMATCH_CONTROL= mismatch"]]
      (is (some #{line} (str/split-lines out)))))
  (is (= ["go off 1"] (started)))
  (is (= record (json/read-str (slurp (file "out/fixtures/small-router-attempt-ledger.json")))))
  (is (= "req_1\n" (slurp (file "out/fixtures/small-router-response-id.txt"))))
  (is (= ["x.go"] (vec (.list (file "router/internal/api")))) "the checkout is untouched"))

(deftest router-broken-answers-fail
  (doseq [[answer message]
          [[{:exit 1} "small-router test failed (1)"]
           [{:repeat-id true} "expected one A10_RESPONSE_REQUEST_ID= line, got 2"]
           [{:id "one"} "non-empty req_ identifier"]
           [{:id "req_2"} "does not match ledger request_id"]
           [{:ledger []} "record is not an object"]
           [{:ledger (assoc-in record ["attempt_log" 0 "priced"] false)} "fixture reconciliation failed"]]]
    (testing answer
      (router! answer)
      (fails-with message (run-router)))))

;;; receipt to learning

(deftest learning-refuses-to-start
  (let [env {"A10_RUN_CROSS_REPO" "1" "TMPDIR" "/var/tmp" "GOPROXY" "off" "GOMAXPROCS" "1"}]
    (doseq [[k message] {"A10_RUN_CROSS_REPO" "set A10_RUN_CROSS_REPO=1"
                         "TMPDIR" "TMPDIR must be /var/tmp"
                         "GOPROXY" "GOPROXY=off and GOMAXPROCS=1 are required"
                         "GOMAXPROCS" "GOPROXY=off and GOMAXPROCS=1 are required"}]
      (fails-with message (run ["receipt-learning"] (dissoc env k))))))

(deftest learning-judges-the-consumer
  (router! {})
  (let [check! (resolve 'cross-repo.contracts/check-learning!)
        learn (fn [consume]
                (let [scratch (doto (file (str "scratch-" (random-uuid))) .mkdir)]
                  (with-out-str
                    (check! consume {:env (environment) :tmpdir *dir* :router-root (str (file "router"))
                                     :swe-root (str (file "swe"))}
                            scratch))))
        seen (atom nil)
        out (learn (fn [ledger id dispatcher]
                     (reset! seen [(json/read-str (slurp ledger)) (slurp id) dispatcher])
                     (println "A10_RECEIPT_LEARNING_OK")))]
    (is (= [record "req_1\n" (.getCanonicalPath (file "swe"))] @seen))
    (is (= ["A10_RECEIPT_LEARNING_OK"] (take-last 1 (str/split-lines out))))
    (is (str/includes? out "A10_VERIFIED_COST_STATUS= measured"))
    (is (thrown-with-msg? Exception #"missing receipt-to-learning verdict:\nnearly"
                          (learn (fn [& _] (println "nearly")))))
    (is (thrown-with-msg? Exception #"receipt-to-learning failed: broken .*:why 1"
                          (learn (fn [& _] (throw (ex-info "broken" {:why 1}))))))))
