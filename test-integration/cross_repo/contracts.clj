(ns cross-repo.contracts
  "Opt-in, offline contracts between impl-dag and its sibling tools:

    A10_RUN_CROSS_REPO=1 clojure -M:integration -m cross-repo.contracts CASE [options]

  From a REPL started with :integration, `run` takes the same arguments and the
  environment as a map, and returns the exit code."
  (:require [clojure.data.json :as json]
            [clojure.java.io :as io]
            [clojure.string :as str]
            [clojure.tools.cli :as cli]
            [impl-dag.adaptive-fixtures :refer [delete-tree!]]
            [impl-dag.process :as process]
            [impl-dag.verified-cost :as verified-cost])
  (:import [java.nio.file CopyOption Files LinkOption]
           [java.nio.file.attribute FileAttribute FileTime]))

(def ^:private opt-in "A10_RUN_CROSS_REPO")

(defn- check! [ok? & message]
  (when-not ok? (throw (ex-info (apply str message) {}))))

(defn- canonical [path] (.getCanonicalFile (io/file path)))

(defn- run-tool
  "Run a sibling program offline; its exit code and its stdout, then stderr."
  [env cwd & argv]
  (let [result (process/run-process {:argv (mapv str argv) :cwd (str cwd) :timeout-ms 600000
                                     :env (merge env {"GOPROXY" "off" "GOMAXPROCS" "1"})})
        output (str (:stdout result) (:stderr result))]
    (check! (:exit result) "command did not finish: " (str/join " " argv) "\n" (:spawn-error result) output)
    (check! (not (:timed-out? result)) "command timed out: " (str/join " " argv) "\n" output)
    {:exit (:exit result) :output output :lines (str/split-lines output)}))

(defn- in-temp-dir [parent prefix f]
  (let [dir (.toFile (Files/createTempDirectory (.toPath (io/file parent)) prefix (make-array FileAttribute 0)))]
    (try (f dir)
         (finally
           ;; cge leaves its index read-only, which would keep it from being deleted
           (run! #(.setWritable % true) (filter #(.isDirectory %) (file-seq dir)))
           (delete-tree! dir)))))

(defn- opted-in-tmpdir [{:keys [env tmpdir]}]
  (let [dir (canonical tmpdir)]
    (check! (= "1" (get env opt-in)) "opt in explicitly with " opt-in "=1")
    (check! (and (.isDirectory dir) (.canWrite dir)) "TMPDIR must be an existing writable directory: " dir)
    dir))

;; cge must notice an edit that changes neither the size nor the mtime of a file.

(def ^:private fixed-time (FileTime/fromMillis 1234567890000))

(defn- write-probe! [file text]
  (spit file text)
  (Files/setLastModifiedTime (.toPath file) fixed-time)
  (check! (= [fixed-time 28] [(Files/getLastModifiedTime (.toPath file) (make-array LinkOption 0)) (.length file)])
          "failed to pin the probe to mtime 1234567890 and 28 bytes"))

(defn cge-mtime [{:keys [env cge-bin] :as options}]
  (let [tmpdir (opted-in-tmpdir options)
        cge (canonical cge-bin)]
    (check! (and (.isFile cge) (.canExecute cge)) "real CGE CLI not executable: " cge)
    (in-temp-dir
     tmpdir "a10-cge-"
     (fn [base]
       (let [repo (io/file base "repo")
             index (io/file base "index")
             probe (io/file repo "probe.go")
             cge! (partial run-tool (assoc env "TMPDIR" (str tmpdir)) (canonical ".") cge)
             verify! #(cge! "verify" index "--repo" repo)]
         (.mkdir repo)
         (write-probe! probe "package probe\nfunc Foo() {}\n")
         (let [{:keys [exit output]} (cge! "scan" repo "--no-git" "--output" index)]
           (check! (zero? exit) "CGE scan failed (" exit "):\n" output))
         (let [{:keys [exit output lines]} (verify!)]
           (check! (and (zero? exit) (some #{"OK"} lines)) "clean index should verify (" exit "):\n" output))
         (write-probe! probe "package probe\nfunc Bar() {}\n")
         (let [{:keys [exit output lines]} (verify!)]
           (check! (and (= 4 exit) (some #{"STALE_INDEX"} lines)
                        (str/includes? output "content changed: probe.go (recorded sha256:"))
                   "expected exit 4 with STALE_INDEX and content changed: probe.go after same-length "
                   "Foo->Bar at mtime 1234567890; got exit " exit ":\n" output)
           (println (str "PASS: " cge " clean verify exit=0; exact stale verdict exit=4 STALE_INDEX"))
           (println "CONTROL: Go Foo/Bar, equal byte length=28, mtime=1234567890 before scan and after edit")
           (println (str/trimr output))))))))

;; small-router's own mock-backed HTTP handler must write the attempt ledger,
;; and return the request ID, that impl-dag reconciles.

(def ^:private expected-attempts
  [{"seq" 1 "result" "failed" "provider" "fireworks" "model" "a" "input_tokens" 7 "output_tokens" 0 "cost_usd" 0.000070}
   {"seq" 2 "result" "served" "provider" "deepinfra" "model" "b" "input_tokens" 3 "output_tokens" 2 "cost_usd" 0.000007}])

(defn- usd= [expected value]
  (and (number? value) (<= (abs (- (double value) expected)) 1e-12)))

(defn ledger-errors
  "What is wrong with the ledger record that the mock request must produce."
  [record]
  (if-not (map? record)
    ["record is not an object"]
    (let [{id "request_id" log "attempt_log" cost "cost_usd"} record
          head (cond-> []
                 (not= 1 (record "schema_version")) (conj "schema_version must be 1")
                 (not (and (string? id) (seq id))) (conj "request_id must be a non-empty string"))]
      (if-not (and (vector? log) (= 2 (count log)))
        (conj head "attempt_log must contain exactly two entries")
        (let [costs (map #(when (map? %) (% "cost_usd")) log)]
          (cond-> (into head
                        (mapcat (fn [entry wanted]
                                  (let [n (wanted "seq")]
                                    (if-not (map? entry)
                                      [(str "attempt " n " is not an object")]
                                      (concat
                                       (when (not= (str id "." n) (entry "attempt_id"))
                                         [(str "attempt " n " id is not bound to request_id and sequence")])
                                       (for [k ["seq" "result" "provider" "model" "input_tokens" "output_tokens"]
                                             :when (not= (wanted k) (entry k))]
                                         (str "attempt " n " " k " mismatch"))
                                       (when-not (usd= (wanted "cost_usd") (entry "cost_usd"))
                                         [(str "attempt " n " cost_usd mismatch")])))))
                                log expected-attempts))
            (apply = (map #(when (map? %) (% "attempt_id")) log)) (conj "attempt IDs are duplicated")
            true (into (for [[k total] [["attempts" 2] ["input_tokens" 10] ["output_tokens" 2]]
                             :when (not= total (record k))]
                         (str "aggregate " k " does not reconcile")))
            (not (and (every? number? costs) (usd= 0.000077 (reduce + costs))))
            (conj "attempt cost breakdown does not total 0.000077 USD")
            (not (and (every? number? costs) (usd= (double (reduce + costs)) cost)))
            (conj "aggregate cost_usd does not reconcile with attempts")))))))

(defn response-id-errors
  "What is wrong with the X-Request-ID header, given the ledger record."
  [record response-id]
  (cond
    (not (and (string? response-id) (str/starts-with? response-id "req_")))
    ["response X-Request-ID must be a non-empty req_ identifier"]
    (not (and (map? record) (= response-id (record "request_id"))))
    ["response X-Request-ID does not match ledger request_id"]))

(defn check-reconciles!
  "The response ID is the independent, trusted input: it never comes from `record`."
  [response-id record]
  (let [result (verified-cost/reconcile [response-id] [record])
        mismatch (verified-cost/reconcile [(str response-id "_mismatch")] [record])]
    (check! (and (= :measured (:status result)) (empty? (:errors result)) (= 2 (:attempt-count result))
                 (usd= 0.000077 (:cost-usd result)) (= :mismatch (:status mismatch)))
            "verified-cost fixture reconciliation failed: " (pr-str {:result result :mismatch mismatch}))
    (println "A10_VERIFIED_COST_STATUS=" (name (:status result)))
    (println "A10_VERIFIED_COST_ATTEMPTS=" (:attempt-count result))
    (println "A10_VERIFIED_COST_MISMATCH_CONTROL=" (name (:status mismatch)))))

(defn- copy-tree! [from to skip?]
  (Files/copy (.toPath from) (.toPath to) (make-array CopyOption 0))
  (when (.isDirectory from)
    (doseq [child (.listFiles from) :when (not (skip? (.getName child)))]
      (copy-tree! child (io/file to (.getName child)) skip?))))

(defn- only-line [prefix {:keys [lines output]}]
  (let [found (filter #(str/starts-with? % prefix) lines)]
    (check! (= 1 (count found)) "expected one " prefix " line, got " (count found) ":\n" output)
    (subs (first found) (count prefix))))

(defn small-router-attempt-log [{:keys [env router-root output-dir] :as options}]
  (let [tmpdir (opted-in-tmpdir options)
        router (canonical router-root)
        ledger-file (io/file (canonical output-dir) "fixtures/small-router-attempt-ledger.json")
        id-file (io/file (canonical output-dir) "fixtures/small-router-response-id.txt")]
    (check! (.isDirectory router) "small-router tree missing: " router)
    (in-temp-dir
     tmpdir "a10-router-"
     (fn [base]
       (let [copy (io/file base "small-router")
             probe (io/file copy "internal/api/a10_cross_repo_attempt_fixture_test.go")
             _ (copy-tree! router copy #{".git" "vendor" "node_modules" "target" ".ai-factory"})
             _ (check! (not (.exists probe)) "refusing to overwrite generated probe in disposable copy")
             _ (io/copy (io/file "test-integration/cross_repo/attempt_fixture_test.go") probe)
             result (run-tool env copy "go" "test" "./internal/api" "-run" "^TestA10ExportActualMockAttemptLog$"
                              "-count=1" "-v")
             _ (check! (zero? (:exit result)) "local mock-backed small-router test failed (" (:exit result) "):\n"
                       (:output result))
             response-id (only-line "A10_RESPONSE_REQUEST_ID=" result)
             record (json/read-str (only-line "A10_ATTEMPT_LEDGER_JSON=" result))]
         (when-let [errors (seq (concat (response-id-errors record response-id) (ledger-errors record)))]
           (check! false "observed ledger failed the contract: " (str/join "; " errors) "\n"
                   response-id "\n" (json/write-str record)))
         (doseq [[label bad] {"duplicate IDs" (assoc-in record ["attempt_log" 1 "attempt_id"] (str response-id ".1"))
                              "mutated cost" (assoc-in record ["attempt_log" 0 "cost_usd"] 0.000071)
                              "missing attempt_log" (dissoc record "attempt_log")}]
           (check! (seq (ledger-errors bad)) "negative control accepted " label))
         (doseq [bad ["" (str response-id "_mismatch")]]
           (check! (seq (response-id-errors record bad)) "negative control accepted response ID " (pr-str bad)))
         (io/make-parents ledger-file)
         (spit ledger-file (str (json/write-str (into (sorted-map) record) :indent true) "\n"))
         (spit id-file (str response-id "\n"))
         (check-reconciles! (str/trim (slurp id-file)) (json/read-str (slurp ledger-file)))
         (println "PASS: disposable small-router copy ran local mock HTTP request and emitted its actual ledger record")
         (println (str "FIXTURE: " ledger-file))
         (println (str "RESPONSE_ID_FIXTURE: " id-file))
         (println "CONTROL: actual response ID matched ledger and attempts; missing/mismatched response IDs,"
                  "duplicate IDs, mutated attempt cost, and missing attempt_log rejected")
         (println (str/trimr (:output result))))))))

;; A10: that ledger goes through production receipt verification, runner and
;; store settlement, and learning.

(defn check-learning!
  "`consume` is called with the ledger, response ID and swe-dispatcher paths and
  prints its verdict."
  [consume {:keys [env swe-root] :as options} scratch]
  (let [state (io/file scratch "state")
        _ (.mkdir state)
        producer (with-out-str
                   (small-router-attempt-log
                    (assoc options :output-dir scratch :env (assoc env "SMALL_ROUTER_STATE_DIR" (str state)))))
        path #(str (io/file scratch "fixtures" %))
        report (java.io.StringWriter.)
        problem (try
                  (binding [*out* report]
                    (consume (path "small-router-attempt-ledger.json") (path "small-router-response-id.txt")
                             (str (canonical swe-root))))
                  nil
                  (catch Exception e (str (ex-message e) " " (pr-str (ex-data e)))))]
    (check! (nil? problem) "receipt-to-learning failed: " problem "\n" report)
    (check! (some #{"A10_RECEIPT_LEARNING_OK"} (str/split-lines (str report)))
            "missing receipt-to-learning verdict:\n" report)
    (println "PASS: disposable mock HTTP router emitted and persisted independent-header ledger")
    (println "PASS: ledger request ID and two priced attempts reconcile to $0.000077")
    (run! println (filter #(re-find #"^(A10_VERIFIED_COST_|PASS:)" %) (str/split-lines producer)))
    (println (str/trimr (str report)))))

(defn receipt-learning [{:keys [env] :as options}]
  (check! (= "1" (get env opt-in)) "set " opt-in "=1 to opt in")
  (check! (= "/var/tmp" (get env "TMPDIR")) "TMPDIR must be /var/tmp")
  (check! (= ["off" "1"] (map env ["GOPROXY" "GOMAXPROCS"])) "GOPROXY=off and GOMAXPROCS=1 are required")
  (in-temp-dir "/var/tmp" "a10-learning-"
               #(check-learning! (requiring-resolve 'cross-repo.consume-receipt/-main) options %)))

(def ^:private contracts
  {"cge-mtime" cge-mtime
   "small-router-attempt-log" small-router-attempt-log
   "receipt-learning" receipt-learning})

(defn- on-path [env program]
  (->> (str/split (get env "PATH" "") #":")
       (map #(io/file % program))
       (some #(when (and (.isFile %) (.canExecute %)) (str %)))))

(defn- cli-options [env]
  (let [sibling #(str (io/file (.getParentFile (canonical ".")) %))]
    [[nil "--cge-bin PATH" "cge program (A10_CGE_BIN)"
      :default (or (get env "A10_CGE_BIN") (on-path env "cge") (sibling "context-graph-engine/bin/cge"))]
     [nil "--router-root DIR" "small-router checkout (A10_ROUTER_ROOT)"
      :default (get env "A10_ROUTER_ROOT" (sibling "small-router"))]
     [nil "--swe-root DIR" "swe-dispatcher checkout (A10_SWE_ROOT)"
      :default (get env "A10_SWE_ROOT" (sibling "swe-dispatcher"))]
     [nil "--output-dir DIR" "where fixtures/ is written (A10_OUTPUT_DIR)"
      :default (get env "A10_OUTPUT_DIR" "target/cross-repo")]
     [nil "--tmpdir DIR" "scratch directory (TMPDIR)" :default (get env "TMPDIR" "/var/tmp")]
     ["-h" "--help"]]))

(defn run
  "Run one contract: 0 when it holds, 1 when it does not, 2 for wrong arguments."
  [args env]
  (let [{:keys [arguments options errors summary]} (cli/parse-opts args (cli-options env))
        contract (contracts (first arguments))
        usage (str "usage: cross-repo.contracts " (str/join "|" (sort (keys contracts))) " [options]\n" summary)]
    (cond
      (:help options) (do (println usage) 0)
      (or errors (nil? contract) (next arguments))
      (binding [*out* *err*] (println (str/join "\n" (conj (vec errors) usage))) 2)
      :else (try (contract (assoc options :env env)) 0
                 (catch Exception e
                   (binding [*out* *err*] (println (str "FAIL: " (ex-message e)))) 1)))))

(defn -main [& args]
  (let [exit (run args (into {} (System/getenv)))]
    (shutdown-agents)
    (System/exit exit)))
