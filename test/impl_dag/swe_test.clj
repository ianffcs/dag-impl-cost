(ns impl-dag.swe-test
  (:require [clojure.data.json :as json]
            [clojure.edn :as edn]
            [clojure.java.io :as io]
            [clojure.string :as str]
            [clojure.test :refer [deftest is testing]]
            [impl-dag.adaptive-cli :as adaptive-cli]
            [impl-dag.adaptive-fixtures :as fx]
            [impl-dag.feature :as feature]
            [impl-dag.process :as process]
            [impl-dag.revisions :as revisions]
            [impl-dag.run-store :as run-store]
            [impl-dag.swe-wire :as wire]
            [impl-dag.swe :as swe]
            [impl-dag.swe-dispatch :as dispatch]))

(def ^:private node
  {"id" "node-1" "brief" "Implement one observable outcome"
   "attempt_id" "attempt-1" "revision_id" "revision-1"
   "writes" ["src/example.clj" "test/example_test.clj"] "deps" []})

(def ^:private dispatcher-dir
  "A real dispatcher-shaped dir (make-executor requires dir + bb.edn)."
  (let [dir (.toFile (java.nio.file.Files/createTempDirectory
                      "swe-test-dispatcher" (make-array java.nio.file.attribute.FileAttribute 0)))]
    (spit (java.io.File. dir "bb.edn") "{}")
    (.deleteOnExit (java.io.File. dir "bb.edn"))
    (.deleteOnExit dir)
    (str dir)))

(def ^:private model-aliases
  "Router id -> CLI model, so the fixtures' reviewed models pass the backend allowlist."
  {"model-a" "kimi-a" "qwen3-32b-review" "kimi-qwen3-review"})

(deftest cge-envelope-contract-fixture
  (let [cases (edn/read-string (slurp "test/resources/cge-envelope-cases.edn"))]
    (doseq [{:keys [name text valid?]} cases]
      (testing (str name)
        (is (= valid? (boolean (#'wire/valid-cge-envelope? text))))))))

(defn- fake-cge-process [_]
  {:exit 0 :stdout (str "=== STATIC CONTEXT ===\nstatic" "\n=== DYNAMIC CONTEXT ===\n# Everything below this line is appended by the runtime:\n# the current task, tool outputs and conversation history.\n") :stderr ""})

(defn- sha256-bytes [bytes]
  (let [digest (java.security.MessageDigest/getInstance "SHA-256")]
    (.update digest ^bytes bytes)
    (apply str (map #(format "%02x" (bit-and % 0xff)) (.digest digest)))))

(defn- dispatched-evidence [spec evidence]
  (if (and spec (= :done (:status evidence)))
    (let [targets (vec (:target-files spec))
          changed (or (seq (:changed evidence)) (take 1 targets))]
      (-> evidence
          (assoc :changed (vec changed))
          (assoc :scope (assoc (or (:scope evidence) {}) :targets targets
                               :violations (vec (or (get-in evidence [:scope :violations]) []))))
          (update :gate #(let [gate (or % {})]
                           (if (or (:command gate) (:cmd gate)) gate
                               (assoc gate :cmd (:test-cmd spec) :exit 0))))))
    evidence))

(defn- fixture-receipt [spec mode evidence]
  (let [worktree (io/file (or (:worktree-dir spec) (:repo-dir spec) "/work/repo"))
        artifacts (mapv (fn [path]
                          (let [file (io/file worktree path)]
                            (if (.isFile file)
                              {:path path :state :present
                               :sha256 (sha256-bytes (java.nio.file.Files/readAllBytes (.toPath file)))}
                              {:path path :state :deleted})))
                        (:changed evidence))
        envelope-digest (if (some? (:envelope spec))
                          (sha256-bytes (.getBytes (str (:envelope spec)) "UTF-8"))
                          (or (get-in evidence [:context :envelope-digest])
                              (sha256-bytes (.getBytes "" "UTF-8"))))
        gate (or (:gate evidence) {})
        receipt {:schema "swe-execution-receipt/v1" :mode mode :status (:status evidence)
                 :identity (select-keys spec [:task-id :node-id :attempt-id :revision-id
                                              :context-digest :artifact-id])
                 :context {:envelope-digest envelope-digest}
                 :api-request-refs (vec (or (:api-request-refs evidence) []))
                 :scope {:targets (:target-files spec) :changed (:changed evidence)
                         :violations (get-in evidence [:scope :violations] [])}
                 :gate (cond-> (dissoc gate :cmd)
                         (or (:command gate) (:cmd gate))
                         (assoc :command (or (:command gate) (:cmd gate))))
                 :artifacts artifacts}]
    (assoc receipt :receipt-id (wire/execution-receipt-id receipt))))

(defn- target-hashes [spec]
  (into {} (for [path (:target-files spec)
                 :let [f (io/file (:repo-dir spec) path)]
                 :when (.isFile f)]
             [path (sha256-bytes (java.nio.file.Files/readAllBytes (.toPath f)))])))

(defn fixture-receipts [run-process]
  (fn [{:keys [argv] :as request}]
    (let [kind (cond (= "run" (nth argv 2 nil)) :http
                     (= "subagent" (nth argv 2 nil)) :subagent)
          spec-path (nth argv 3 nil)
          spec (when (and kind spec-path (.isFile (io/file spec-path)))
                 (edn/read-string (slurp spec-path)))
          out-index (.indexOf ^java.util.List argv "--out")
          result-path (when (and (= kind :subagent) (nat-int? out-index))
                        (nth argv (inc out-index)))
          _ (when (and result-path (.exists (io/file result-path))) (.delete (io/file result-path)))
          before (when (= kind :http) (target-hashes spec))
          result (run-process request)
          existing (or (when (and result-path (.isFile (io/file result-path)))
                         (try (edn/read-string (slurp result-path)) (catch Exception _ nil)))
                       (try (#'dispatch/last-edn-map (str (:stdout result))) (catch Exception _ nil)))
          existing (if (and (= :http kind) (= 0 (:exit result)) (not (contains? existing :receipt)))
                     (let [after (target-hashes spec)
                           changed (filterv #(not= (before %) (after %)) (:target-files spec))]
                       (merge {:status :done :changed changed} existing))
                     existing)]
      (if (and spec (map? existing) (not (contains? existing :receipt)))
        (let [evidence (dispatched-evidence spec existing)
              updated (assoc evidence :receipt (fixture-receipt spec kind evidence))]
          (if result-path
            (do (spit result-path (pr-str updated)) result)
            (update result :stdout str "\n" (pr-str updated))))
        result))))

(defn- executor
  ([] (executor (fn [_] {:exit 0 :stdout "" :stderr ""}) {}))
  ([run-process] (executor run-process {}))
  ([run-process options]
   (let [direct-cge? (:direct-cge? options)
         run-process (fixture-receipts run-process)
         run-process (if direct-cge?
                       run-process
                       (fn [{:keys [argv] :as request}]
                         (if (= "context-pack" (nth argv 2 nil))
                           (fake-cge-process request)
                           (run-process request))))]
     (swe/make-executor (merge {:worktree-dir "/work/repo"
                                :dispatcher-dir dispatcher-dir
                                :test-command "make test"
                                :profile "testing"
                                :revision-id "test-revision"
                                :model-aliases model-aliases
                                :run-process run-process}
                               (dissoc options :direct-cge?))))))

(defn- fake-subagent
  "Fake process that writes `result-edn` to the path following --out and
  returns `base` (default exit 0)."
  ([result-edn] (fake-subagent result-edn {:exit 0 :stdout "" :stderr ""}))
  ([result-edn base]
   (fn [{:keys [argv]}]
     (let [i (.indexOf ^java.util.List argv "--out")]
       (when (nat-int? i)
         (spit (nth argv (inc i)) result-edn)))
     base)))

(def ^:private done-evidence
  (pr-str {:status :done :backend "kimi" :model "model-a" :exit 0 :duration-ms 250
           :changed ["src/example.clj"]
           :scope {:targets ["src/example.clj"] :violations []}
           :gate {:cmd "make test" :exit 0 :out "ok" :err ""}}))

(defn- capturing
  "Fake process recording its request and returning :done evidence on stdout."
  [captured]
  (fn [{:keys [argv] :as request}]
    (reset! captured request)
    (let [spec (edn/read-string (slurp (nth argv 3)))]
      {:exit 0 :stdout (pr-str (assoc-in (edn/read-string done-evidence)
                                         [:gate :cmd] (:test-cmd spec))) :stderr ""})))

(deftest run-index-default-path-is-attempt-parent-sibling
  (is (= "/tmp/run-17/attempts/run-index"
         (wire/run-index-dir "/tmp/run-17/attempts/attempt-2")))
  (is (= "/attempt/run-index" (wire/run-index-dir "/attempt"))))

(deftest run-index-and-explicit-envelope-are-in-task-spec
  (let [spec (wire/subagent-task-spec
              {:worktree-dir "/work/repo" :test-command "make test"
               :backend "kimi" :timeout-seconds 300 :run-index "/shared/run-index"
               :model-aliases model-aliases
               :envelope "=== STATIC CONTEXT ===\nstatic\n=== DYNAMIC CONTEXT ===\ndynamic"}
              (assoc node "model" "model-a"))]
    (is (= "/shared/run-index" (:run-index spec)))
    (is (= "=== STATIC CONTEXT ===\nstatic\n=== DYNAMIC CONTEXT ===\ndynamic"
           (:envelope spec)))))

(defn- indexed-process [requests]
  (fn [{:keys [argv] :as request}]
    (swap! requests conj argv)
    (cond
      (= "context-pack" (nth argv 2 nil))
      (do (.mkdirs (io/file (nth argv 6))) (fake-cge-process request))
      (= "bb" (first argv)) ((fake-subagent done-evidence) request)
      :else {:exit 0 :stdout "" :stderr ""})))

(deftest shared-run-index-is-isolated-and-reused-for-same-worktree
  (fx/with-temp-dir
    (fn [dir]
      (let [attempts (str dir "/attempts")
            index (str attempts "/run-index")
            requests (atom [])
            worker (executor (indexed-process requests)
                             {:worktree-dir (str dir "/repo") :run-index index :direct-cge? true})
            worktree (io/file (str dir "/repo"))
            attempt-1 (str attempts "/attempt-1")
            attempt-2 (str attempts "/attempt-2")]
        (.mkdirs (io/file attempts))
        (.mkdirs worktree)
        (.mkdirs (io/file attempt-1))
        (.mkdirs (io/file attempt-2))
        (worker (assoc node "model" "model-a") {} attempt-1)
        (worker (assoc node "model" "model-a") {} attempt-2)
        (is (= (repeat 2 ["bb" "swe" "context-pack" "--repo" (str dir "/repo")
                           "--index-dir" index "--profile" "testing"])
               (filter #(= "context-pack" (nth % 2 nil)) @requests)))
        (is (.exists (io/file index)))))))

(deftest run-index-under-the-worktree-is-rejected-before-any-process-or-artifact
  (fx/with-temp-dir
    (fn [dir]
      (let [worktree (str dir "/repo")
            requests (atom [])
            attempt (str dir "/attempt")
            worker (executor (fn [request] (swap! requests conj request)
                               {:exit 0 :stdout "" :stderr ""})
                             {:worktree-dir worktree
                              :run-index (str worktree "/foreign-index")})]
        (.mkdirs (io/file worktree))
        (is (thrown-with-msg? clojure.lang.ExceptionInfo #"resolves inside the worktree"
                              (worker (assoc node "model" "model-a") {} attempt)))
        (is (empty? @requests))
        (is (not (.exists (io/file attempt))))
        (is (not (.exists (io/file worktree "foreign-index"))))
        (let [artifact-attempt (str worktree "/attempt")]
          (is (thrown-with-msg? clojure.lang.ExceptionInfo #"resolves inside the worktree"
                                (worker (assoc node "model" "model-a") {} artifact-attempt)))
          (is (not (.exists (io/file artifact-attempt)))))))))

(deftest owned-index-rejects-linked-files-before-any-process
  (doseq [kind [:hard :dangling :marker-hard :marker-dangling]]
    (fx/with-temp-dir
      (fn [dir]
        (let [root (io/file dir "attempts")
              attempt (io/file root "attempt-1")
              repo (io/file dir "repo")
              index (io/file root "run-index")
              marker (io/file (str index ".impl-dag-owner.edn"))
              external (io/file dir "external")
              owner (pr-str {:run-root (.getCanonicalPath root) :worktree (.getCanonicalPath repo)})
              marker? (#{:marker-hard :marker-dangling} kind)
              link (if marker? marker (io/file index "nested" "link"))
              calls (atom [])
              worker (executor (fn [r] (swap! calls conj r) {:exit 1})
                               {:worktree-dir (str repo) :run-index (str index) :direct-cge? true})
              permissions #(java.nio.file.Files/getPosixFilePermissions
                             (.toPath external) (make-array java.nio.file.LinkOption 0))]
          (doseq [f [attempt repo (io/file index "nested")]] (.mkdirs f))
          (when-not marker? (spit marker owner))
          (spit external owner)
          (if (#{:hard :marker-hard} kind)
            (java.nio.file.Files/createLink (.toPath link) (.toPath external))
            (java.nio.file.Files/createSymbolicLink (.toPath link) (.toPath (io/file dir "absent"))
              (make-array java.nio.file.attribute.FileAttribute 0)))
          (let [before (permissions)]
            (is (thrown-with-msg? clojure.lang.ExceptionInfo #"link"
                                  (worker (assoc node "model" "model-a") {} (str attempt))) (str kind))
            (is (empty? @calls) (str kind))
            (is (= owner (slurp external)))
            (is (= before (permissions)))))))))

(deftest shared-index-fails-closed-on-scan-pack-and-timeout-outcomes
  (doseq [[bad-tool bad-result] [["scan" {:exit 9 :stdout "scan failed" :stderr "bad fixture-secret"}]
                                 ["pack" {:exit 9 :stdout "=== STATIC CONTEXT ===\nstatic\n=== DYNAMIC CONTEXT ===\ndynamic"
                                          :stderr "bad"}]
                                 ["scan" {:exit 0 :stdout "" :stderr "" :timed-out? true}]
                                 ["verify" {:exit 9 :stdout "=== STATIC CONTEXT ===\nvalid-looking" :stderr "bad"}]
                                 ["verify" {:exit 0 :stdout "STALE_INDEX" :stderr "unexpected"}]
                                 ["verify" {:exit 0 :stdout "" :stderr "" :timed-out? true}]]]
    (fx/with-temp-dir
      (fn [dir]
        (let [attempts (str dir "/attempts")
              index (str attempts "/run-index")
            requests (atom [])
              runner (fn [{:keys [argv] :as req}]
                       (swap! requests conj argv)
                       (if (= "context-pack" (nth argv 2 nil))
                         bad-result
                         ((fake-subagent done-evidence) req)))
              worker (executor runner {:worktree-dir (str dir "/repo") :run-index index :direct-cge? true
                                       :env {"API_TOKEN" "fixture-secret"}})
              attempt (str attempts "/attempt")]
          (.mkdirs (io/file (str dir "/repo")))
          (.mkdirs (io/file attempts))
          (.mkdirs (io/file attempt))
          (is (thrown? clojure.lang.ExceptionInfo
                       (worker (assoc node "model" "model-a") {} attempt)))
          (let [report (slurp (io/file attempt "result.md"))]
            (is (str/includes? report "Error kind: envelope-failed"))
            (when (and (= 9 (:exit bad-result)) (= bad-tool "scan"))
              (is (str/includes? report "bad [REDACTED]"))
              (is (not (str/includes? report "fixture-secret")))))
          (is (not-any? #(= "subagent" (nth % 2 nil)) @requests)
              (str bad-tool " failure must prevent subagent dispatch")))))))

(deftest default-index-is-used-and-explicit-false-envelope-skips-cge
  (fx/with-temp-dir
    (fn [dir]
      (let [attempt (str dir "/attempts/attempt-a")
            index (str dir "/attempts/run-index")
            requests (atom [])
            worker (executor (indexed-process requests)
                             {:worktree-dir (str dir "/repo") :direct-cge? true})]
        (.mkdirs (io/file attempt))
        (.mkdirs (io/file (str dir "/repo")))
        (worker (assoc node "model" "model-a") {} attempt)
        (is (= index (nth (first (filter #(= "context-pack" (nth % 2 nil)) @requests)) 6)))
        (let [attempt2 (str dir "/attempts/attempt-b")
              captured (atom nil)
              explicit (executor (capturing captured)
                                 {:worktree-dir (str dir "/repo") :envelope false})]
          (.mkdirs (io/file attempt2))
          (explicit (assoc node "model" "model-a") {} attempt2)
          (is (= ["bb" "swe" "subagent"] (subvec (:argv @captured) 0 3)))
          (is (false? (:envelope (edn/read-string (slurp (str attempt2 "/swe-spec.edn")))))))))))

(deftest explicit-index-from-another-run-is-rejected-without-touching-it
  (fx/with-temp-dir
    (fn [dir]
      (let [run-a (str dir "/shared-run/attempts")
            run-b (str dir "/shared-run/attempts")
            worktree-a (str dir "/worktree-a")
            worktree-b (str dir "/worktree-b")
            index (str run-a "/run-index")
            attempt-a (str run-a "/attempt-a")
            attempt-b (str run-b "/attempt-b")
            requests (atom [])
            worker-a (executor (indexed-process requests)
                               {:worktree-dir worktree-a :run-index index :direct-cge? true})
            worker-b (executor (fn [r] (swap! requests conj (:argv r))
                                 {:exit 0 :stdout "" :stderr ""})
                               {:worktree-dir worktree-b :run-index index})]
        (doseq [p [worktree-a worktree-b attempt-a attempt-b]] (.mkdirs (io/file p)))
        (worker-a (assoc node "model" "model-a") {} attempt-a)
        (spit (str index "/ownership") "same-index-bytes")
        (let [before (slurp (str index "/ownership"))
              calls-before (count @requests)]
          (is (thrown? clojure.lang.ExceptionInfo
                       (worker-b (assoc node "model" "model-a") {} attempt-b)))
          (is (= before (slurp (str index "/ownership"))))
          (is (= calls-before (count @requests)) "foreign run is rejected before any command"))))))

(deftest symlinked-index-and-foreign-artifacts-are-rejected-before-access
  (fx/with-temp-dir
    (fn [dir]
      (let [attempts (str dir "/attempts")
            attempt (str attempts "/attempt")
            worktree (str dir "/repo")
            owned-index (str attempts "/owned-index")
            alias-index (str attempts "/alias-index")
            foreign-artifacts (str dir "/other-run/artifacts")
            requests (atom [])]
        (doseq [p [attempt worktree owned-index foreign-artifacts]] (.mkdirs (io/file p)))
        (spit (str owned-index "/evidence") "unmodified")
        (java.nio.file.Files/createSymbolicLink
         (.toPath (io/file alias-index)) (.toPath (io/file owned-index))
         (make-array java.nio.file.attribute.FileAttribute 0))
        (let [worker-index (executor (fn [r] (swap! requests conj (:argv r))
                                      {:exit 0 :stdout "" :stderr ""})
                                    {:worktree-dir worktree :run-index alias-index})
              worker-artifacts (executor (fn [r] (swap! requests conj (:argv r))
                                          {:exit 0 :stdout "" :stderr ""})
                                        {:worktree-dir worktree :artifacts-dir foreign-artifacts})]
          (is (thrown? clojure.lang.ExceptionInfo
                       (worker-index (assoc node "model" "model-a") {} attempt)))
          (is (thrown? clojure.lang.ExceptionInfo
                       (worker-artifacts (assoc node "model" "model-a") {} attempt)))
          (is (empty? @requests))
          (is (= "unmodified" (slurp (str owned-index "/evidence")))))))))

(deftest subagent-mode-builds-structured-spec
  (let [captured (atom nil)
        worker (executor (capturing captured))]
    (fx/with-temp-dir
      (fn [dir]
        (let [result (worker (assoc node "model" "model-a") {} dir)
              spec (edn/read-string (slurp (str dir "/swe-spec.edn")))]
          (is (= ["bb" "swe" "subagent" (str dir "/swe-spec.edn") "--out" (str dir "/swe-result.edn")]
                 (:argv @captured)))
          (is (= dispatcher-dir (:cwd @captured)))
          (is (= 300000 (:timeout-ms @captured)))
          (is (= "/work/repo" (:worktree-dir spec)))
          (is (= "/work/repo" (:repo-dir spec)))
          (is (= "node-1" (:task-id spec)))
          (is (= "Implement one observable outcome" (:objective spec)))
          (is (= ["src/example.clj" "test/example_test.clj"] (:target-files spec)))
          (is (= "make test" (:test-cmd spec)))
          (is (= "kimi" (:backend spec)))
          (is (= "testing" (:profile spec)))
          (is (= {:model "kimi-a"} (:route-override spec)))
          (is (= 205 (:timeout-secs spec))
              "subagent time: budget 300s minus 30s startup/scan/pack headroom, 10s subagent kill grace, the 50s gate budget and its 5s grace")
          (is (= 50 (:gate-timeout-secs spec))
              "gate time: one sixth of the budget, clamped to [10, 60]")
          (is (< (+ (:timeout-secs spec) 10 (:gate-timeout-secs spec) 5)
                 (/ (:timeout-ms @captured) 1000))
              "the outer process timeout stays above subagent time + kill grace + gate time + gate grace")
          (is (str/includes? (:envelope spec) "=== STATIC CONTEXT ===")
              "absent explicit :envelope is filled from the verified shared index")
          (is (= ["result"] (keys (get result "artifacts"))))
          (is (pos? (get-in result ["metrics" "duration_seconds"])))
          (is (nil? (get-in result ["metrics" "input_tokens"])))
          (is (nil? (get-in result ["metrics" "output_tokens"])))
          (is (nil? (get-in result ["metrics" "cost_usd"])))
          (is (false? (:isolated (meta worker)))))))))

(deftest node-fields-override-executor-defaults
  (let [captured (atom nil)
        worker (executor (capturing captured))]
    (fx/with-temp-dir
      (fn [dir]
        (worker (assoc node "model" "model-a"
                       "test_command" "clojure -M:test"
                       "context_profile" "security")
                {} dir)
        (let [spec (edn/read-string (slurp (str dir "/swe-spec.edn")))]
          (is (= "clojure -M:test" (:test-cmd spec)))
          (is (= "security" (:profile spec))))))))

(deftest reviewed-model-is-forwarded-as-route-override
  (fx/with-temp-dir
    (fn [dir]
      (let [captured (atom nil)
            worker (executor (capturing captured))]
        (worker (assoc node "model" "qwen3-32b-review") {} dir)
        (let [spec (edn/read-string (slurp (str dir "/swe-spec.edn")))
              routes {"kimi" {:exec "kimi" :model "kimi-k2.8"}}
              worker2 (executor (capturing (atom nil)) {:routes (pr-str routes)})]
          (is (= {:model "kimi-qwen3-review"} (:route-override spec)))
          (worker2 (assoc node "model" "qwen3-32b-review") {} dir)
          (let [spec2 (edn/read-string (slurp (str dir "/swe-spec.edn")))]
            (is (seq (edn/read-string (:routes spec2))) "routes are non-empty")
            (is (every? #(not= (get-in spec2 [:route-override :model]) (get % :model))
                        (vals (edn/read-string (:routes spec2))))
                "the forwarded reviewed model must replace route placeholders, not match them")))))))

(deftest blank-reviewed-model-fails-closed
  (fx/with-temp-dir
    (fn [dir]
      (let [worker (executor)]
        (is (thrown-with-msg? clojure.lang.ExceptionInfo #"requires model"
                              (worker (assoc node "model" "") {} dir)))))))

(deftest placeholder-reviewed-model-fails-closed
  (doseq [placeholder ["placeholder" "TBD" "todo" "unknown" "default" "<model>" "${MODEL}" "  " "none" "null"]]
    (fx/with-temp-dir
      (fn [dir]
        (let [called (atom false)
              worker (executor (fn [_] (reset! called true) {:exit 0 :stdout done-evidence :stderr ""}))]
          (is (thrown-with-msg? clojure.lang.ExceptionInfo #"(?i)requires model|placeholder"
                                (worker (assoc node "model" placeholder) {} dir))
              (str "placeholder model must fail closed: " (pr-str placeholder)))
          (is (false? @called) "no process may start for a placeholder model"))))))

(deftest backend-selection
  (fx/with-temp-dir
    (fn [dir]
      (let [captured (atom nil)
            worker (executor (capturing captured) {:backend "sonnet"
                                                   :model-aliases {"model-a" "claude-sonnet-4-5"}})]
        (worker (assoc node "model" "model-a") {} dir)
        (is (= "sonnet" (:backend (edn/read-string (slurp (str dir "/swe-spec.edn")))))))))
  (is (thrown-with-msg? clojure.lang.ExceptionInfo #"backend must be kimi or sonnet"
                          (executor (fn [_] {:exit 0}) {:backend "gpt-4"})))
  (is (thrown-with-msg? clojure.lang.ExceptionInfo #"mode must be subagent or http"
                        (executor (fn [_] {:exit 0}) {:mode "teapot"}))))

(deftest subagent-success-propagates-usage-and-evidence
  (fx/with-temp-dir
    (fn [dir]
      (let [evidence (pr-str {:status :done :backend "kimi" :model "model-a" :exit 0
                              :duration-ms 250
                              :usage {:input_tokens 10 :output_tokens 5 :cache_read_input_tokens 3 :total_tokens 15}
                              :changed ["src/example.clj"]
                              :scope {:targets ["src/example.clj"] :violations []}
                              :gate {:cmd "make test" :exit 0 :out "ok" :err ""}
                              :result-text "implemented"})
            worker (executor (fake-subagent evidence))
            result (worker (assoc node "model" "model-a") {} dir)
            evidence-md (slurp (str dir "/result.md"))]
            (is (= 10 (get-in result ["metrics" "input_tokens"])))
          (is (= 5 (get-in result ["metrics" "output_tokens"])))
          (is (nil? (get-in result ["metrics" "cost_usd"])))
          (is (str/includes? evidence-md "SWE subagent task: node-1"))
          (is (str/includes? evidence-md "Model (route-override, reviewed DAG): kimi-a"))
          (is (str/includes? evidence-md "Usage: input_tokens=10 output_tokens=5 cost_usd=unavailable"))
          (is (str/includes? evidence-md "Gate exit: 0"))
          (is (str/includes? evidence-md "implemented"))))))

(deftest subagent-failure-exits-throw-non-retryable
  (fx/with-temp-dir
    (fn [dir]
      (let [evidence (pr-str {:status :failed :error-kind :gate-failed :backend "kimi"
                              :model "model-a" :exit 12 :duration-ms 100
                              :gate {:cmd "make test" :exit 1 :out "" :err "boom"}
                              :stderr "gate red"})
            worker (executor (fake-subagent evidence {:exit 12 :stdout "" :stderr ""}))
            error (try (worker (assoc node "model" "model-a") {} dir)
                       nil
                       (catch clojure.lang.ExceptionInfo e e))]
            (is (some? error))
          (is (re-find #"failed \(exit 12\), gate-failed" (ex-message error)))
          (is (false? (:retryable (ex-data error))))
          (is (= :gate-failed (:error-kind (ex-data error))))
          (is (str/includes? (slurp (str dir "/result.md")) "Error kind: gate-failed")))))
  (fx/with-temp-dir
    (fn [dir]
      (let [worker (executor (fn [_] {:exit 1 :stdout (pr-str {:status :error :error-kind :bad-spec})
                                      :stderr "usage"}))
            error (try (worker (assoc node "model" "model-a") {} dir)
                       nil
                       (catch clojure.lang.ExceptionInfo e e))]
        (is (some? error))
          (is (re-find #"exit 1\), bad-spec" (ex-message error)))
          (is (false? (:retryable (ex-data error))))))))

(defn- thrown-by-http-failure
  "Run an HTTP-mode node whose dispatcher exits 1 printing `stdout`."
  [stdout]
  (fx/with-temp-dir
    (fn [dir]
      (let [worker (executor (fn [_] {:exit 1 :stdout stdout :stderr ""}) {:mode "http"})]
        (try (worker (assoc node "model" "model-a") {} dir) nil
             (catch clojure.lang.ExceptionInfo e e))))))

(deftest http-failure-carries-provider-error-kind
  (let [error (thrown-by-http-failure
               (str "progress\n"
                    (pr-str {:status :failed :task-id "node-1" :message "router said no"
                             :error-kind :provider-billing :router-code "billing"
                             :request-id "req-42"})))
        data (ex-data error)]
    (is (some? error))
    (is (re-find #"^SWE task node-1 exited 1; see " (ex-message error)))
    (is (= :provider-billing (:error-kind data)))
    (is (= "billing" (:router-code data)))
    (is (= "req-42" (:request-id data)))
    (is (false? (:retryable data)))))

(deftest http-failure-passes-unknown-future-kind-through
  (let [data (ex-data (thrown-by-http-failure
                       (pr-str {:status :failed :task-id "node-1" :message "m"
                                :error-kind :provider-something-new})))]
    (is (= :provider-something-new (:error-kind data)))
    (is (not (contains? data :router-code)))
    (is (not (contains? data :request-id)))))

(deftest http-failure-accepts-kind-as-string-after-round-trip
  (is (= :provider-billing
         (:error-kind (ex-data (thrown-by-http-failure
                                (pr-str {:status :failed :task-id "node-1" :message "m"
                                         :error-kind "provider-billing"}))))))
  (is (= :provider-billing
         (:error-kind (ex-data (thrown-by-http-failure
                                (pr-str {:status :failed :task-id "node-1" :message "m"
                                         :error-kind ":provider-billing"})))))))

(deftest http-failure-without-kind-has-no-kind-keys
  (doseq [stdout ["" (pr-str {:status :failed :message "x"})]]
    (let [data (ex-data (thrown-by-http-failure stdout))]
      (is (= #{:impl-dag.error/type :retryable :metrics :recovery-eligibility}
             (set (keys data)))
          "ex-data keys are exactly what they were before this change"))))

(declare error-of)

(def ^:private final-failure
  "The dispatcher's final failure map in the producer's real shape
  (swe.cli/handle-run): :status :failed, :task-id, :message, then the selected
  ex-data keys, here with :model, :usage and :calls."
  {:status :failed :task-id "node-1" :message "router said no"
   :error-kind :provider/billing :router-code "billing" :request-id "req-42"
   :model "model-a" :resolved-model "model-a"
   :usage {:input_tokens 3 :output_tokens 4}
   :calls [{:call-id "r1" :attempt 1 :requested-model "model-a" :status :failed}]})

(deftest http-failure-in-the-producers-real-shape-carries-attribution
  (let [data (ex-data (thrown-by-http-failure
                       (str "Carregadas 1 tarefa(s) de x.edn\n"
                            (pr-str {:status :done :task-id "node-0" :error-kind :stale-earlier})
                            "\n" (pr-str final-failure) "\n")))]
    (is (= :provider/billing (:error-kind data)) "namespace kept")
    (is (= "billing" (:router-code data)))
    (is (= "req-42" (:request-id data)))))

(defn- thrown-by-raw-http-failure
  "Like `thrown-by-http-failure` but without `fixture-receipts`, which appends
  a map built from the last stdout map and so would hide a stale one."
  [stdout]
  (fx/with-temp-dir
    (fn [dir]
      (let [worker (swe/make-executor {:worktree-dir "/work/repo"
                                       :dispatcher-dir dispatcher-dir
                                       :test-command "make test"
                                       :profile "testing"
                                       :revision-id "test-revision"
                                       :model-aliases model-aliases
                                       :mode "http"
                                       :run-process (fn [{:keys [argv] :as request}]
                                                      (if (= "context-pack" (nth argv 2 nil))
                                                        (fake-cge-process request)
                                                        {:exit 1 :stdout stdout :stderr ""}))})]
        (try (worker (assoc node "model" "model-a") {} dir) nil
             (catch clojure.lang.ExceptionInfo e e))))))

(deftest http-failure-takes-no-kind-from-an-earlier-map
  (let [earlier (pr-str final-failure)]
    (testing "earlier kind-bearing map, unreadable final form"
      (let [data (ex-data (thrown-by-raw-http-failure (str earlier "\n{:status :failed :task-id")))]
        (is (some? data))
        (is (not-any? #(contains? data %) [:error-kind :router-code :request-id]))))
    (testing "earlier kind-bearing map, final map is not a failure map"
      (let [data (ex-data (thrown-by-raw-http-failure
                           (str earlier "\n" (pr-str {:status :done :task-id "n"}))))]
        (is (some? data))
        (is (not-any? #(contains? data %) [:error-kind :router-code :request-id]))))
    (testing "a kind-bearing map without the failure map's keys is not attribution"
      (doseq [m [{:error-kind :provider-billing}
                 {:status :failed :error-kind :provider-billing}
                 {:status :done :task-id "n" :message "m" :error-kind :provider-billing}]]
        (is (not (contains? (ex-data (thrown-by-http-failure (pr-str m))) :error-kind))
            (pr-str m))))))

(deftest http-failure-drops-malformed-and-secret-attribution
  (fx/with-temp-dir
    (fn [dir]
      (let [env {"MY_API_TOKEN" "s3cr3t-value-123"}
            run (fn [m]
                  (let [worker (executor (fn [_] {:exit 1 :stdout (pr-str (merge final-failure m)) :stderr ""})
                                         {:mode "http" :env env})]
                    (ex-data (error-of #(worker (assoc node "model" "model-a") {} dir)))))]
        (let [data (run {:request-id "s3cr3t-value-123" :router-code "s3cr3t-value-123"})]
          (is (= :provider/billing (:error-kind data)))
          (is (not-any? #(contains? data %) [:router-code :request-id])
              "a value redaction would change never reaches the error data"))
        (let [data (run {:request-id "has space" :error-kind "a/b/c"})]
          (is (not-any? #(contains? data %) [:request-id :error-kind]))
          (is (= "billing" (:router-code data))))))))

(defn- http-failure-data-for-exit
  "The ex-data of an HTTP dispatcher run that ended with `exit` and `stdout`."
  [exit stdout]
  (fx/with-temp-dir
    (fn [dir]
      (let [worker (executor (fn [_] {:exit exit :stdout stdout :stderr ""}) {:mode "http"})]
        (ex-data (error-of #(worker (assoc node "model" "model-a") {} dir)))))))

(deftest killed-dispatcher-without-a-final-map-is-named
  (testing "killed by a signal, or no integer exit, with no final failure map"
    (is (= :dispatcher-crashed (:error-kind (http-failure-data-for-exit 137 ""))))
    (is (= :dispatcher-crashed (:error-kind (http-failure-data-for-exit nil "")))))
  (testing "a final failure map supplies the kind, or none, as before"
    (is (= :provider/billing
           (:error-kind (http-failure-data-for-exit 137 (pr-str final-failure)))))
    (is (not (contains? (http-failure-data-for-exit 137 (pr-str (dissoc final-failure :error-kind)))
                        :error-kind))))
  (testing "an ordinary exit carries no kind"
    (is (not (contains? (http-failure-data-for-exit 1 "") :error-kind)))
    (is (not (contains? (http-failure-data-for-exit 128 "") :error-kind)))))

(deftest dispatcher-timeout-and-spawn-failure-carry-their-own-kind
  (testing "timeout: a printed kind never overrides, in either mode"
    (doseq [options [{:mode "http"} {}]]
      (fx/with-temp-dir
        (fn [dir]
          (let [worker (executor (fn [_] {:exit nil :timed-out? true :stderr ""
                                          :stdout (pr-str final-failure)})
                                 options)
                error (error-of #(worker (assoc node "model" "model-a") {} dir))]
            (is (= :dispatcher-timeout (:error-kind (ex-data error))) (pr-str options))
            (is (re-find #"timed out" (ex-message error)))
            (is (false? (:retryable (ex-data error)))))))))
  (testing "spawn failure reported by the process runner"
    (fx/with-temp-dir
      (fn [dir]
        (let [worker (executor (fn [_] {:exit nil :spawn-failed? true :spawn-error "boom-exec"
                                        :stdout (pr-str final-failure)})
                               {:mode "http"})
              error (error-of #(worker (assoc node "model" "model-a") {} dir))]
          (is (= :dispatcher-spawn-failed (:error-kind (ex-data error))))
          (is (re-find #"spawn failed: boom-exec" (ex-message error)))
          (is (false? (:retryable (ex-data error))))))))
  (testing "process start throwing IOException"
    (fx/with-temp-dir
      (fn [dir]
        (let [worker (executor (fn [_] (throw (java.io.IOException. "no bb"))))
              error (error-of #(worker (assoc node "model" "model-a") {} dir))]
          (is (= :dispatcher-spawn-failed (:error-kind (ex-data error))))
          (is (re-find #"could not start the dispatcher" (ex-message error)))
          (is (false? (:retryable (ex-data error)))))))))

(deftest subagent-failure-carries-provider-error-kind-and-router-attribution
  (fx/with-temp-dir
    (fn [dir]
      (let [evidence (pr-str {:status :failed :error-kind :provider-billing
                              :router-code "billing" :request-id "req-7"
                              :backend "kimi" :model "model-a" :exit 12})
            worker (executor (fake-subagent evidence {:exit 12 :stdout "" :stderr ""}))
            error (try (worker (assoc node "model" "model-a") {} dir) nil
                       (catch clojure.lang.ExceptionInfo e e))
            data (ex-data error)]
        (is (re-find #"failed \(exit 12\), provider-billing" (ex-message error)))
        (is (= :provider-billing (:error-kind data)))
        (is (= "billing" (:router-code data)))
        (is (= "req-7" (:request-id data)))
        (is (false? (:retryable data))))))
  (testing "future kind passes through; no kind leaves the keys absent"
    (fx/with-temp-dir
      (fn [dir]
        (let [worker (executor (fake-subagent (pr-str {:status :failed :error-kind :provider-something-new})
                                              {:exit 1 :stdout "" :stderr ""}))
              data (ex-data (try (worker (assoc node "model" "model-a") {} dir) nil
                                 (catch clojure.lang.ExceptionInfo e e)))]
          (is (= :provider-something-new (:error-kind data))))))
    (fx/with-temp-dir
      (fn [dir]
        (let [worker (executor (fake-subagent (pr-str {:status :failed})
                                              {:exit 1 :stdout "" :stderr ""}))
              data (ex-data (try (worker (assoc node "model" "model-a") {} dir) nil
                                 (catch clojure.lang.ExceptionInfo e e)))]
          (is (not-any? #(contains? data %) [:error-kind :router-code :request-id])))))))

(deftest exit-zero-without-structured-evidence-fails-closed
  (fx/with-temp-dir
    (fn [dir]
      (let [worker (executor (fn [_] {:exit 0 :stdout "unparseable" :stderr ""}))]
        (is (thrown-with-msg? clojure.lang.ExceptionInfo #"failed \(exit 0\)"
                              (worker (assoc node "model" "model-a") {} dir)))))))

(deftest evidence-parses-from-stdout-when-out-file-missing
  (fx/with-temp-dir
    (fn [dir]
      (let [worker (executor (fn [_] {:exit 0 :stdout done-evidence :stderr ""}))
            result (worker (assoc node "model" "model-a") {} dir)]
        (is (= {"result" "result.md"} (get result "artifacts")))
        (is (str/includes? (slurp (str dir "/result.md")) "Status: :done"))))))

(deftest parse-evidence-prefers-result-file
  (let [from-file {:status :done :usage {:input_tokens 1}}
        from-stdout {:status :failed}]
    (fx/with-temp-dir
      (fn [dir]
        (let [path (str dir "/result.edn")]
          (spit path (pr-str from-file))
          (is (= from-file (dispatch/parse-evidence path (pr-str from-stdout))))
          (is (= from-stdout (dispatch/parse-evidence (str dir "/missing.edn") (pr-str from-stdout))))
          (is (nil? (dispatch/parse-evidence (str dir "/missing.edn") "not edn"))))))))

(deftest http-mode-keeps-direct-harness-compatibility
  (let [captured (atom nil)
        worker (executor (fn [request] (reset! captured request) {:exit 0 :stdout "" :stderr ""})
                         {:mode "http"})]
    (fx/with-temp-dir
      (fn [dir]
        (let [result (worker (assoc node "model" "model-a") {} dir)
              spec (edn/read-string (slurp (str dir "/swe-task.edn")))]
          (is (str/includes? (:repo-dir spec) "impl-dag-swe-attempt")
              "HTTP dispatch targets a disposable repo, not the shared worktree")
          (is (= "model-a" (:model spec)))
          (is (= 3 (:max-attempts spec)) "HTTP lane retries by default, feeding gate output back")
          (is (true? (:in-place spec)))
          (is (false? (:open-pr spec)))
          (is (= {"result" "result.md"} (get result "artifacts"))))))
    (fx/with-temp-dir
      (fn [dir]
        (let [failing (executor (fn [_] {:exit 7 :stdout "" :stderr ""}) {:mode "http"})]
          (is (thrown-with-msg? clojure.lang.ExceptionInfo #"SWE task node-1 exited 7"
                                (failing (assoc node "model" "model-a") {} dir)))
          (is (str/includes? (slurp (str dir "/result.md")) "Exit: 7")))))))

(deftest read-only-node-requires-an-explicit-fallback
  (fx/with-temp-dir
    (fn [dir]
      (let [worker (executor (fn [_] {:exit 0}))]
        (is (thrown-with-msg? clojure.lang.ExceptionInfo #"read-only node node-1"
                              (worker (assoc node "writes" []) {} dir)))))))

(deftest read-only-node-uses-isolated-fallback
  (fx/with-temp-dir
    (fn [dir]
      (let [calls (atom [])
            fallback (fn [node _ _]
                       (swap! calls conj (get node "id"))
                       {"artifacts" {} "metrics" {}})
            worker (swe/make-executor {:worktree-dir "/work/repo"
                                       :dispatcher-dir dispatcher-dir
                                       :fallback fallback})]
        (is (= {"artifacts" {} "metrics" {}}
               (worker (assoc node "writes" []) {} dir)))
        (is (= ["node-1"] @calls))
        (is (false? (:isolated (meta worker))))))))

(defn- run-swe-cli!
  "Run the adaptive CLI against a one-node DAG with a fake process, returning
  {:exit .. :captured .. :out :err}.  The fake is installed on the system's
  :process seam (the same seam production builds from
  impl-dag.process/run-process); the SWE dispatcher CLI call is captured and
  every other argv (e.g. the verifier) runs for real."
  ([dir extra-args run-process-fn]
   (run-swe-cli! dir extra-args run-process-fn ["src/example.clj"]))
  ([dir extra-args run-process-fn writes]
   (run-swe-cli! dir extra-args run-process-fn writes "kimi-cli-review"))
  ([dir extra-args run-process-fn writes exec-model]
   (run-swe-cli! dir extra-args run-process-fn writes exec-model {}))
  ([dir extra-args run-process-fn writes exec-model decision-extra]
   (let [worktree (str dir "-worktree")
         dag (fx/dag-of (assoc (fx/node "n1" []) "writes" writes
                               "brief" "Implement one observable outcome"))
         routing (cond-> (assoc-in (fx/routing-for "n1") ["decisions" "n1" "exec_model"] exec-model)
                   (seq decision-extra)
                   (update-in ["decisions" "n1"] merge decision-extra))
         system (fx/make-system)
         store (run-store/run-store system dir)]
     (revisions/activate! system store (fx/reviewed dag routing) nil)
     (feature/write-json system (feature/feature-path dir)
                         {"id" "feat-swe" "task" "SWE CLI wiring"
                          "user_id" "user-a" "request_id" "req-swe"})
     (let [captured (atom nil)
           exit (atom nil)
           out (java.io.StringWriter.)
           err (java.io.StringWriter.)
           process (fn [request]
                     (cond
                       (= "context-pack" (nth (:argv request) 2 nil)) (fake-cge-process request)
                       (= "bb" (first (:argv request)))
                       (do (reset! captured (assoc request :spec (edn/read-string (slurp (nth (:argv request) 3)))))
                           (run-process-fn request))
                       :else (process/run-process request)))
           system (assoc (fx/make-system) :process process)]
       (binding [*out* out *err* err]
         (reset! exit
                 (adaptive-cli/command
                  system (into ["run" "--out-dir" dir
                                "--executor-swe" "--swe-worktree" worktree
                                "--swe-dispatcher" dispatcher-dir
                                "--swe-test-command" "make test"
                                "--verifier-argv" "[\"/usr/bin/false\"]"]
                               extra-args))))
     (fx/delete-tree! worktree)
     {:exit @exit :captured @captured :out (str out) :err (str err)}))))

(deftest adaptive-cli-selects-subagent-mode-by-default
  (let [{:keys [exit captured]} (fx/with-temp-dir
                                  (fn [dir] (run-swe-cli! dir []
                                                          (fn [_] {:exit 9 :stdout "" :stderr ""}))))]
    (is (= 2 exit))
    (is (= ["bb" "swe" "subagent"] (subvec (:argv captured) 0 3)))
    (let [spec (:spec captured)]
      (is (= "kimi" (:backend spec)))
      (is (= {:model "kimi-cli-review"} (:route-override spec)))
      (is (= ["src/example.clj"] (:target-files spec)))
      (is (= "make test" (:test-cmd spec))))))

(deftest adaptive-cli-forwards-backend-and-mode
  (let [{:keys [exit captured]} (fx/with-temp-dir
                                  (fn [dir] (run-swe-cli! dir ["--swe-backend" "sonnet"]
                                                          (fn [_] {:exit 9 :stdout "" :stderr ""})
                                                          ["src/example.clj"] "claude-sonnet-4-5")))]
    (is (= 2 exit))
    (is (= "subagent" (nth (:argv captured) 2)))
    (is (= "sonnet" (:backend (:spec captured)))))
  (let [{:keys [exit captured]} (fx/with-temp-dir
                                  (fn [dir] (run-swe-cli! dir ["--swe-mode" "http"]
                                                          (fn [_] {:exit 9 :stdout "" :stderr ""}))))]
    (is (= 2 exit))
    (is (= ["bb" "swe" "run"] (subvec (:argv captured) 0 3)))
    (is (= "kimi-cli-review" (:model (:spec captured))))))
;; ---------------------------------------------------------------------------
;; wave-2 audit tests

(deftest default-profile-is-architecture
  (fx/with-temp-dir
    (fn [dir]
      (let [worker (executor (fn [_] {:exit 0 :stdout done-evidence :stderr ""})
                             {:profile "architecture"})]
        (worker (assoc node "model" "model-a") {} dir)
        (is (= "architecture" (:profile (edn/read-string (slurp (str dir "/swe-spec.edn"))))))))))

(deftest spec-keys-are-exactly-the-k1-keys
  (fx/with-temp-dir
    (fn [dir]
      (let [worker (executor (fn [_] {:exit 0 :stdout done-evidence :stderr ""})
                             {:artifacts-dir (str dir "/art")
                              :routes "{\"kimi\" {:exec \"kimi\"}}"})]
        (worker (assoc node "model" "model-a") {} dir)
        (let [spec (edn/read-string (slurp (str dir "/swe-spec.edn")))]
          (is (= 1 (:version spec)))
          (is (= #{:version :worktree-dir :repo-dir :task-id :objective :target-files :test-cmd
                   :backend :profile :envelope-format :timeout-secs :gate-timeout-secs :envelope
                   :artifacts-dir :routes :route-override :receipt-required? :node-id
                   :attempt-id :revision-id :context-digest :artifact-id}
                 (set (keys spec)))
              "exact key set; every key must be one K1 reads")
          (is (= :envelope (:envelope-format spec))
              "repo-index (CGE) only accepts json|envelope; never K1's old :edn default")
          (is (every? #{:version :worktree-dir :repo-dir :task-id :objective :target-files :test-cmd
                        :backend :profile :envelope :envelope-format :timeout-secs :gate-timeout-secs
                        :effort :artifacts-dir :ignore :routes :route-override :receipt-required?
                        :node-id :attempt-id :revision-id :context-digest :artifact-id}
                      (keys spec)))
          (is (= (str dir "/art") (:artifacts-dir spec)))
          (is (= "{\"kimi\" {:exec \"kimi\"}}" (:routes spec))))))))

(deftest supplied-envelope-is-forwarded
  (fx/with-temp-dir
    (fn [dir]
      (let [worker (executor (fn [_] {:exit 0 :stdout done-evidence :stderr ""}) {:envelope "ENV"})]
        (worker (assoc node "model" "model-a") {} dir)
        (is (= "ENV" (:envelope (edn/read-string (slurp (str dir "/swe-spec.edn"))))))))))

(deftest result-md-evidence-is-bounded
  (fx/with-temp-dir
    (fn [dir]
      (let [big (apply str (repeat 100000 "x"))
            evidence (pr-str {:status :done :result-text big :stderr big
                              :gate {:cmd "make test" :out big :exit 0}})
            worker (executor (fake-subagent evidence {:exit 0 :stdout "" :stderr big}))]
        (worker (assoc node "model" "model-a") {} dir)
        (is (<= (count (slurp (str dir "/result.md"))) 64000)
            "result.md is capped at 64000 chars in total")
        (is (str/includes? (slurp (str dir "/result.md")) "SWE subagent task: node-1")
            "the header survives the cap")))))

(deftest changed-and-violation-lists-are-bounded
  (fx/with-temp-dir
    (fn [dir]
      (let [many (mapv #(str "src/f" % ".clj") (range 500))
            evidence (pr-str {:status :failed :changed many
                              :scope {:violations many}})
            worker (executor (fake-subagent evidence))]
        (is (thrown-with-msg? clojure.lang.ExceptionInfo #"SWE subagent node-1 failed"
                              (worker (assoc node "model" "model-a") {} dir)))
        (let [md (slurp (str dir "/result.md"))]
          (is (str/includes? md "src/f49.clj"))
          (is (not (str/includes? md "src/f50.clj")) "lists stop at 50 entries")
          (is (str/includes? md "(+450 more)")))))))

(deftest cge-envelope-failure-exit-3-is-non-retryable
  (fx/with-temp-dir
    (fn [dir]
      (let [worker (executor (fn [_] {:exit 3 :stdout (pr-str {:status :error :error-kind :envelope-failed})
                                      :stderr "cge"}))
            error (try (worker (assoc node "model" "model-a") {} dir) nil
                       (catch clojure.lang.ExceptionInfo e e))]
        (is (some? error))
        (is (re-find #"exit 3" (ex-message error)))
        (is (false? (:retryable (ex-data error))))))))

(deftest exit-zero-with-failed-status-fails-closed
  (fx/with-temp-dir
    (fn [dir]
      (let [worker (executor (fn [_] {:exit 0 :stdout (pr-str {:status :failed :error-kind :gate-failed})
                                      :stderr ""}))]
        (is (thrown-with-msg? clojure.lang.ExceptionInfo #"failed \(exit 0\)"
                              (worker (assoc node "model" "model-a") {} dir)))))))

(deftest executor-never-requests-git-or-omh-actions
  (doseq [mode ["subagent" "http"]]
    (fx/with-temp-dir
      (fn [dir]
        (let [captured (atom nil)
              worker (executor (capturing captured) {:mode mode})]
          (worker (assoc node "model" "model-a") {} dir)
          (let [argv (:argv @captured)
                spec (edn/read-string (slurp (str dir (if (= mode "http") "/swe-task.edn" "/swe-spec.edn"))))]
            (is (contains? #{["bb" "swe" "subagent"] ["bb" "swe" "run"]} (vec (take 3 argv))))
            (is (not-any? #(contains? spec %) [:push :commit]))
            (if (= mode "subagent")
              (is (not (contains? spec :open-pr)))
              (is (false? (:open-pr spec)) "legacy http lane explicitly disables PRs"))))))))

(deftest adaptive-cli-read-only-node-fails-closed-without-executor-script
  (let [{:keys [exit captured out err]} (fx/with-temp-dir
                                          (fn [dir] (run-swe-cli! dir []
                                                                  (fn [_] {:exit 0 :stdout done-evidence :stderr ""})
                                                                  [])))]
    (is (not= 0 exit))
    (is (nil? captured) "no swe process may run for a read-only node")
    (is (re-find #"SWE cannot execute read-only node n1; configure an isolated executor fallback"
                 (str out "\n" err))
        "fails for the specific read-only reason, not any other error")))

(deftest relative-swe-routes-file-is-absolutized-before-reaching-the-spec
  (fx/with-temp-dir
    (fn [dir]
      (let [routes-file (java.io.File. (str dir "/routes.edn"))
            _ (spit routes-file "{\"kimi\" {:exec \"kimi\"}}")
            relative (str (.relativize (.toPath (.getAbsoluteFile (java.io.File. "")))
                                       (.toPath (.getAbsoluteFile routes-file))))
            worker (executor (fn [_] {:exit 0 :stdout done-evidence :stderr ""})
                             {:routes relative})]
        (is (not (str/starts-with? relative "/")) "fixture really is a relative path")
        (worker (assoc node "model" "model-a") {} dir)
        (is (= (.getCanonicalPath routes-file)
               (.getCanonicalPath (java.io.File. ^String (:routes (edn/read-string (slurp (str dir "/swe-spec.edn")))))))
            "spec :routes resolves to the routes file")
        (is (str/starts-with? (:routes (edn/read-string (slurp (str dir "/swe-spec.edn")))) "/")
            "spec :routes is absolute (the CLI cwd is the dispatcher dir, not ours)")))))

(deftest adaptive-cli-unknown-backend-fails-closed
  (let [ran (atom false)]
    (is (thrown-with-msg? clojure.lang.ExceptionInfo #"backend must be kimi or sonnet"
                          (fx/with-temp-dir
                            (fn [dir] (run-swe-cli! dir ["--swe-backend" "gpt-4"]
                                                    (fn [_] (reset! ran true) {:exit 0}))))))
    (is (false? @ran))))

;; --- fix wave 1 -------------------------------------------------------------------------------------

(defn- error-of [f]
  (try (f) nil (catch clojure.lang.ExceptionInfo e e)))

(deftest model-incompatible-with-backend-is-rejected-before-spawn
  (fx/with-temp-dir
    (fn [dir]
      (let [calls (atom 0)
            worker (executor (fn [_] (swap! calls inc) {:exit 0}) {:backend "sonnet"})
            error (error-of #(worker (assoc node "model" "glm-5-3") {} dir))]
        (is (some? error))
        (is (re-find #"glm-5-3" (ex-message error)))
        (is (re-find #"sonnet" (ex-message error)))
        (is (false? (:retryable (ex-data error))))
        (is (= 0 @calls) "no process may run")))))

(deftest out-dir-inside-worktree-fails-closed
  (fx/with-temp-dir
    (fn [wt]
      (let [out (str wt "/.out")
            _ (.mkdirs (java.io.File. out))
            calls (atom 0)
            worker (executor (fn [_] (swap! calls inc) {:exit 0}) {:worktree-dir wt})
            error (error-of #(worker (assoc node "model" "model-a") {} out))]
        (is (some? error))
        (is (re-find #"inside the worktree" (ex-message error)))
        (is (false? (:retryable (ex-data error))))
        (is (= 0 @calls))))))

(deftest out-dir-symlink-into-worktree-fails-closed
  (fx/with-temp-dir
    (fn [wt]
      (fx/with-temp-dir
        (fn [other]
          (let [link (str other "/link")
                _ (java.nio.file.Files/createSymbolicLink
                   (.toPath (java.io.File. link)) (.toPath (java.io.File. wt))
                   (make-array java.nio.file.attribute.FileAttribute 0))
                worker (executor (fn [_] {:exit 0}) {:worktree-dir wt})
                error (error-of #(worker (assoc node "model" "model-a") {} link))]
            (is (some? error))
            (is (re-find #"inside the worktree" (ex-message error)))))))))

(deftest same-worktree-runs-never-overlap
  (fx/with-temp-dir
    (fn [dir]
      (let [active (atom 0) max-active (atom 0)
            run (fn [_]
                  (let [n (swap! active inc)]
                    (swap! max-active max n)
                    (Thread/sleep 150)
                    (swap! active dec)
                    {:exit 0 :stdout done-evidence :stderr ""}))
            worker (executor run)
            mk (fn [i] (let [d (str dir "/a" i)]
                         (.mkdirs (java.io.File. d))
                         (future (worker (assoc node "model" "model-a") {} d))))
            futures (mapv mk (range 3))]
        (run! deref futures)
        (is (= 1 @max-active))))))

(deftest outer-timeout-surfaces-in-result-and-error
  (fx/with-temp-dir
    (fn [dir]
      (let [worker (executor (fn [_] {:exit nil :timed-out? true :stdout "" :stderr ""}))
            error (error-of #(worker (assoc node "model" "model-a") {} dir))]
        (is (re-find #"timed out" (ex-message error)))
        (is (re-find #"timed out" (slurp (str dir "/result.md"))))))))

(deftest spawn-failure-surfaces-in-result-and-error
  (fx/with-temp-dir
    (fn [dir]
      (let [worker (executor (fn [_] {:exit nil :spawn-failed? true :spawn-error "boom-exec" :stdout ""}))
            error (error-of #(worker (assoc node "model" "model-a") {} dir))]
        (is (re-find #"spawn failed: boom-exec" (ex-message error)))
        (is (re-find #"boom-exec" (slurp (str dir "/result.md"))))))))

(deftest bb-ioexception-is-non-retryable-and-writes-result
  (fx/with-temp-dir
    (fn [dir]
      (let [worker (executor (fn [_] (throw (java.io.IOException. "no bb"))))
            error (error-of #(worker (assoc node "model" "model-a") {} dir))]
        (is (false? (:retryable (ex-data error))))
        (is (re-find #"no bb" (slurp (str dir "/result.md"))))))))

(deftest missing-dispatcher-dir-fails-at-construction
  (is (thrown-with-msg? clojure.lang.ExceptionInfo #"bb.edn"
                        (swe/make-executor {:worktree-dir "/work/repo"
                                            :dispatcher-dir "/nonexistent/dispatcher"}))))

(deftest blank-objective-and-placeholder-models-are-rejected
  (fx/with-temp-dir
    (fn [dir]
      (let [worker (executor)]
        (is (re-find #"blank objective"
                     (ex-message (error-of #(worker (assoc node "model" "model-a" "brief" "  ") {} dir)))))
        (doseq [m ["foo-todo" "x TBD y" "---" "my model" "kimi-k2.8" "claude-sonnet"]]
          (is (some? (error-of #(worker (assoc node "model" m) {} dir))) m))))))

(deftest credentials-are-redacted-from-result-md
  (fx/with-temp-dir
    (fn [dir]
      (let [worker (executor (fn [_] {:exit 1 :stdout "leak s3cr3t-value-123 here" :stderr "also s3cr3t-value-123"})
                             {:env {"MY_API_TOKEN" "s3cr3t-value-123" "SHORT_KEY" "abc" "DEBUG_KEY" "true"}})]
        (error-of #(worker (assoc node "model" "model-a") {} dir))
        (is (not (str/includes? (slurp (str dir "/result.md")) "s3cr3t-value-123")))
        (is (str/includes? (slurp (str dir "/result.md")) "[REDACTED]"))))))

(deftest tagged-literals-in-evidence-do-not-break-parsing
  (let [evidence (dispatch/parse-evidence "/nonexistent" "{:status :done :at #inst \"2026-01-01\" :x #foo/bar 1}")]
    (is (= :done (:status evidence)))))

(deftest failed-attempt-merges-usage-metrics
  (fx/with-temp-dir
    (fn [dir]
      (let [ev (pr-str {:status :failed :error-kind :gate-failed :usage {:input_tokens 11 :output_tokens 22}})
            worker (executor (fn [_] {:exit 1 :stdout ev :stderr ""}))
            error (error-of #(worker (assoc node "model" "model-a") {} dir))]
        (is (= 11 (get-in (ex-data error) [:metrics "input_tokens"])))
        (is (= 22 (get-in (ex-data error) [:metrics "output_tokens"])))))))

(deftest nonzero-exit-with-stale-done-and-file-failed-vs-stdout-done-fail-closed
  (fx/with-temp-dir
    (fn [dir]
      (let [worker (executor (fn [_] {:exit 2 :stdout done-evidence :stderr ""}))]
        (is (some? (error-of #(worker (assoc node "model" "model-a") {} dir)))))))
  (fx/with-temp-dir
    (fn [dir]
      (let [worker (executor (fake-subagent (pr-str {:status :failed :error-kind :gate-failed})
                                            {:exit 0 :stdout done-evidence :stderr ""}))
            error (error-of #(worker (assoc node "model" "model-a") {} dir))]
        (is (re-find #"gate-failed" (ex-message error)))))))

;; --- wave B ----------------------------------------------------------------

(deftest timeout-budget-split-arithmetic
  (testing "boundary 90 is the smallest accepted budget"
    (is (= 30 (wire/spec-timeout-secs 90)))
    (is (= 15 (wire/gate-timeout-secs 90)))
    (is (= 90 (+ (wire/spec-timeout-secs 90) 10 (wire/gate-timeout-secs 90) 5 30))
        "subagent time + 10s kill grace + gate time + its 5s grace + 30s startup/scan/pack headroom = budget")
    (is (< (+ (wire/spec-timeout-secs 90) 10 (wire/gate-timeout-secs 90) 5) 90)
        "the outer timeout (the budget itself) stays strictly above the dispatched parts"))
  (testing "larger budgets scale the gate up to its cap"
    (is (= 50 (wire/gate-timeout-secs 300)))
    (is (= 205 (wire/spec-timeout-secs 300)))
    (is (= 60 (wire/gate-timeout-secs 3600)))
    (is (= 3495 (wire/spec-timeout-secs 3600)))
    (is (< (+ (wire/spec-timeout-secs 3600) 10 (wire/gate-timeout-secs 3600) 5) 3600))))

(deftest timeout-90-passes-split-budget-to-the-spec
  (let [captured (atom nil)
        worker (executor (capturing captured) {:timeout-seconds 90})]
    (fx/with-temp-dir
      (fn [dir]
        (worker (assoc node "model" "model-a") {} dir)
        (let [spec (edn/read-string (slurp (str dir "/swe-spec.edn")))]
          (is (= 30 (:timeout-secs spec)))
          (is (= 15 (:gate-timeout-secs spec)))
          (is (= 90000 (:timeout-ms @captured)))
          (is (< (+ (:timeout-secs spec) 10 (:gate-timeout-secs spec) 5)
                 (/ (:timeout-ms @captured) 1000))))))))

(deftest swe-timeout-must-be-integral-and-at-least-90
  (doseq [bad [60 89 90.5 0 -90]]
    (is (thrown-with-msg? clojure.lang.ExceptionInfo #"timeout"
                          (executor (fn [_] {:exit 0}) {:timeout-seconds bad}))
        (str "timeout " bad " must be refused before dispatch")))
  (is (some? (executor (fn [_] {:exit 0}) {:timeout-seconds 90}))
      "the boundary 90 is accepted")
  (is (thrown-with-msg? clojure.lang.ExceptionInfo #"timeout"
                        (executor (fn [_] {:exit 0}) {:timeout-seconds Double/NaN})))
  (doseq [bad ["60" "89" "90.5" "1e2" "abc"]]
    (is (thrown-with-msg? clojure.lang.ExceptionInfo #"timeout"
                          (fx/with-temp-dir
                            (fn [dir] (run-swe-cli! dir ["--timeout" bad]
                                                    (fn [_] {:exit 0}))))
                          (str "--timeout " bad " must be refused before any process starts")))))

(deftest gate-timeout-and-subagent-timeout-are-non-retryable-and-visible
  (doseq [[kind evidence-exit cli-exit] [[:gate-timeout 124 14] [:subagent-timeout 137 10]]]
    (fx/with-temp-dir
      (fn [dir]
        (let [evidence (pr-str {:status :failed
                                :error-kind kind
                                :exit evidence-exit
                                :duration-ms 10
                                :gate {:cmd "make test" :exit (if (= kind :gate-timeout) 124 0)
                                       :timeout-budget-secs 50}})
              worker (executor (fake-subagent evidence {:exit cli-exit :stdout "" :stderr ""}))
              error (error-of #(worker (assoc node "model" "model-a") {} dir))
              md (slurp (str dir "/result.md"))]
          (is (some? error))
          (is (= kind (:error-kind (ex-data error))))
          (is (false? (:retryable (ex-data error)))
              (str kind " is never worth another attempt"))
          (is (str/includes? md (str "Error kind: " (name kind)))
              (str kind " is visible in result.md"))
          (is (str/includes? md (str "Exit: " evidence-exit))
              "result.md prints the evidence's own exit"))))))

(deftest result-md-prefers-the-evidence-own-exit-over-the-dispatcher-cli
  (fx/with-temp-dir
    (fn [dir]
      (let [evidence (pr-str {:status :failed :error-kind :subagent-timeout :exit 124 :duration-ms 10
                              :gate {:cmd "make test" :exit 0}})
            worker (executor (fake-subagent evidence {:exit 10 :stdout "" :stderr ""}))]
        (error-of #(worker (assoc node "model" "model-a") {} dir))
        (let [md (slurp (str dir "/result.md"))]
          (is (str/includes? md "Exit: 124"))
          (is (not (re-find #"Exit: 10\b" md))
              "the dispatcher CLI's exit 10 must not mask the evidence's exit"))))))

(defn- lock-file-for [worktree]
  (let [hash (apply str (map #(format "%02x" (bit-and % 0xff))
                             (.digest (java.security.MessageDigest/getInstance "SHA-1")
                                      (.getBytes (.getCanonicalPath (io/file worktree)) "UTF-8"))))]
    (io/file (System/getProperty "java.io.tmpdir") "impl-dag-swe-locks" (str hash ".lock"))))

(deftest cross-process-lock-lives-outside-shared-git-metadata
  (fx/with-temp-dir
    (fn [parent]
      (let [wt (str parent "/repo")
            _ (.mkdirs (java.io.File. wt))
            init (process/run-process {:argv ["git" "-C" wt "init" "--quiet"]
                                       :env {} :timeout-ms 30000})]
        (is (zero? (:exit init)) "fixture worktree is a real git repo")
        (let [locks-dir (io/file (System/getProperty "java.io.tmpdir") "impl-dag-swe-locks")
              active (atom 0) max-active (atom 0)
              respond (fn [_]
                        (let [n (swap! active inc)]
                          (swap! max-active max n)
                          (Thread/sleep 150)
                          (swap! active dec)
                          {:exit 0 :stdout done-evidence :stderr ""}))
              ;; git argv (the lock's common-dir resolution) hits the real
              ;; process adapter; the SWE CLI stays faked
              worker (executor (fn [{:keys [argv] :as request}]
                                 (if (= "git" (first argv))
                                   (process/run-process request)
                                   (respond request)))
                               {:worktree-dir wt})
              out1 (str parent "/out1")
              out2 (str parent "/out2")
              _ (.mkdirs (io/file out1))
              _ (.mkdirs (io/file out2))
              f1 (future (worker (assoc node "model" "model-a") {} out1))
              f2 (future (worker (assoc node "model" "model-a") {} out2))]
          (run! deref [f1 f2])
          (is (= 1 @max-active)
              "two separate run stores/out-dirs on one worktree serialize")
          (let [locks (seq (.listFiles locks-dir))]
            (is (some? locks) "the lock is under the external temp lock root")
            (is (.isFile (lock-file-for wt)) "this worktree has its own external lock file")
            (is (not (.exists (io/file wt ".git" "swe-locks")))
                "lock acquisition does not mutate shared git metadata")
            (is (every? #(str/ends-with? (.getName ^java.io.File %) ".lock") locks))))))))

(deftest cross-process-lock-supports-linked-worktrees
  (fx/with-temp-dir
    (fn [parent]
      (let [main (str parent "/main")
            _ (.mkdirs (java.io.File. main))
            _ (is (zero? (:exit (process/run-process {:argv ["git" "-C" main "init" "--quiet"]
                                                      :env {} :timeout-ms 30000}))))
            _ (is (zero? (:exit (process/run-process {:argv ["git" "-C" main "commit" "--allow-empty" "-m" "init"]
                                                      :env {"PATH" (System/getenv "PATH")
                                                            "GIT_AUTHOR_NAME" "t" "GIT_AUTHOR_EMAIL" "t@t"
                                                            "GIT_COMMITTER_NAME" "t" "GIT_COMMITTER_EMAIL" "t@t"}
                                                      :timeout-ms 30000}))))
            wt (str parent "/linked")]
        (is (zero? (:exit (process/run-process {:argv ["git" "-C" main "worktree" "add" "--quiet" wt]
                                                :env {"PATH" (System/getenv "PATH")}
                                                :timeout-ms 30000}))))
        (let [locks-dir (io/file (System/getProperty "java.io.tmpdir") "impl-dag-swe-locks")
              worker (executor (fn [{:keys [argv] :as request}]
                                 (if (= "git" (first argv))
                                   (process/run-process request)
                                   {:exit 0 :stdout done-evidence :stderr ""}))
                               {:worktree-dir wt})
              out (str parent "/out")]
          (.mkdirs (io/file out))
          (worker (assoc node "model" "model-a") {} out)
          (is (some? (seq (.listFiles locks-dir)))
              "linked worktree lock is external to the main repo's git metadata")
          (is (.isFile (lock-file-for wt)))
          (is (not (.exists (io/file main ".git" "swe-locks"))))
          (fx/delete-tree! wt))))))

;; --- wave B: model aliases --------------------------------------------------

(deftest cli-rejects-malformed-model-aliases
  (doseq [bad ["not-edn" "{:a 1}" "[\"a\"]" "{\"a\" 1}" "{\"\" \"kimi-k2.8\"}"
               "{\"a\" \"\"}" "{\"a\" \"kimi-k2.8\"} extra"]]
    (is (thrown-with-msg? clojure.lang.ExceptionInfo #"model-aliases"
                          (fx/with-temp-dir
                            (fn [dir] (run-swe-cli! dir ["--swe-model-aliases" bad]
                                                    (fn [_] {:exit 0}))))
                          (str "aliases " bad " must be refused before any process starts")))))

(deftest router-ids-require-an-explicit-valid-alias
  (doseq [router-id ["kimi-k3-deepinfra" "glm-5-3" "anthropic/claude-sonnet"]]
    (fx/with-temp-dir
      (fn [dir]
        (let [calls (atom 0)
              worker (executor (fn [_] (swap! calls inc) {:exit 0}))
              error (error-of #(worker (assoc node "model" router-id) {} dir))]
          (is (some? error))
          (is (re-find #"alias" (ex-message error)))
          (is (re-find (re-pattern router-id) (ex-message error)))
          (is (false? (:retryable (ex-data error))))
          (is (= 0 @calls) (str "no process may start for router id " router-id))))))
  (doseq [[bad-alias why] [[{"model-a" "glm-5-3"} "alias target must be a CLI model id"]
                           [{"model-a" "kimi-k3-deepinfra"} "alias target must not be a router id"]]]
    (fx/with-temp-dir
      (fn [dir]
        (let [calls (atom 0)
              worker (executor (fn [_] (swap! calls inc) {:exit 0}) {:model-aliases bad-alias})
              error (error-of #(worker (assoc node "model" "model-a") {} dir))]
          (is (some? error) (str "alias " bad-alias " refused: " why))
          (is (= 0 @calls))))))
  (fx/with-temp-dir
    (fn [dir]
      (let [worker (executor (fn [_] {:exit 0 :stdout done-evidence :stderr ""})
                             {:model-aliases {"kimi-k3-deepinfra" "kimi-k2.8"}})]
        (worker (assoc node "model" "kimi-k3-deepinfra") {} dir)
        (is (= {:model "kimi-k2.8"}
               (:route-override (edn/read-string (slurp (str dir "/swe-spec.edn")))))
            "an explicit valid alias maps the router id to the CLI model")))))

(deftest cli-forwards-model-aliases-to-the-subagent-spec
  (let [{:keys [exit captured]} (fx/with-temp-dir
                                  (fn [dir] (run-swe-cli!
                                             dir ["--swe-model-aliases" "{\"kimi-k3-deepinfra\" \"kimi-k2.8\"}"]
                                             (fn [_] {:exit 9 :stdout "" :stderr ""})
                                             ["src/example.clj"] "kimi-k3-deepinfra")))]
    (is (= 2 exit))
    (is (= {:model "kimi-k2.8"} (:route-override (:spec captured))))))

;; --- wave B: dispatch tunables ----------------------------------------------

(deftest subagent-spec-carries-the-effective-effort
  (let [captured (atom nil)
        worker (executor (capturing captured) {:effort "high"})]
    (fx/with-temp-dir
      (fn [dir]
        (worker (assoc node "model" "model-a" "effort" "low") {} dir)
        (is (= "low" (:effort (edn/read-string (slurp (str dir "/swe-spec.edn")))))
            "the reviewed per-node effort overrides the CLI default")
        (worker (assoc node "model" "model-a") {} dir)
        (is (= "high" (:effort (edn/read-string (slurp (str dir "/swe-spec.edn")))))
            "the CLI default lands on the node when the review sets none")
        (let [bare (executor (capturing (atom nil)))]
          (worker (assoc node "model" "model-a") {} dir)
          (is (= "high" (:effort (edn/read-string (slurp (str dir "/swe-spec.edn"))))))
          (bare (assoc node "model" "model-a") {} dir)
          (is (not (contains? (edn/read-string (slurp (str dir "/swe-spec.edn"))) :effort))
              "no effort configured means no :effort key at all"))))))

(deftest subagent-mode-fails-closed-on-http-only-tunables
  (doseq [[where worker-fn] [["reviewed temperature"
                               (fn [] (executor (fn [_] {:exit 0})
                                                {:model-aliases model-aliases}))
                              ["reviewed max_tokens"
                               (fn [] (executor (fn [_] {:exit 0})
                                                {:model-aliases model-aliases}))]
                              ["CLI --swe-temperature"
                               (fn [] (executor (fn [_] {:exit 0})
                                                {:model-aliases model-aliases :temperature 0.7}))]
                              ["CLI --swe-max-tokens"
                               (fn [] (executor (fn [_] {:exit 0})
                                                {:model-aliases model-aliases :max-tokens 4096}))]]]]
    (fx/with-temp-dir
      (fn [dir]
        (let [node' (cond-> (assoc node "model" "model-a")
                      (= where "reviewed temperature") (assoc "temperature" 0.7)
                      (= where "reviewed max_tokens") (assoc "max_tokens" 4096))
              calls (atom 0)
              worker (worker-fn)
              worker (with-meta
                       (fn [n i d]
                         (let [r (worker n i d)]
                           (swap! calls inc)
                           r))
                       (meta worker))
              error (error-of #(worker node' {} dir))]
          (is (some? error))
          (is (re-find #"HTTP" (ex-message error))
              (str where " is refused in subagent mode rather than silently ignored"))
          (is (false? (:retryable (ex-data error))))
          (is (= 0 @calls) (str "no process may start for " where)))))))

(deftest http-spec-carries-effective-temperature-and-max-tokens
  (let [captured (atom nil)
        worker (executor (capturing captured) {:mode "http" :temperature 0.7 :max-tokens 4096})]
    (fx/with-temp-dir
      (fn [dir]
        (worker (assoc node "model" "model-a" "temperature" 0.1 "max_tokens" 1024) {} dir)
        (let [spec (edn/read-string (slurp (str dir "/swe-task.edn")))]
          (is (= 0.1 (:temperature spec)) "reviewed per-node temperature overrides the CLI default")
          (is (= 1024 (:max-tokens spec)) "reviewed per-node max_tokens overrides the CLI default"))
        (worker (assoc node "model" "model-a") {} dir)
        (let [spec (edn/read-string (slurp (str dir "/swe-task.edn")))]
          (is (= 0.7 (:temperature spec)))
          (is (= 4096 (:max-tokens spec))))
        (let [bare (executor (capturing (atom nil)) {:mode "http"})]
          (worker (assoc node "model" "model-a") {} dir)
          (let [spec (edn/read-string (slurp (str dir "/swe-task.edn")))]
            (is (= 0.7 (:temperature spec)))
            (is (= 4096 (:max-tokens spec))))
          (bare (assoc node "model" "model-a") {} dir)
          (let [spec (edn/read-string (slurp (str dir "/swe-task.edn")))]
            (is (not (contains? spec :temperature)))
            (is (not (contains? spec :max-tokens)))))))))

(deftest per-node-timeout-seconds-governs-inner-and-outer-budget
  (let [captured (atom nil)
        worker (executor (capturing captured) {:timeout-seconds 300})]
    (fx/with-temp-dir
      (fn [dir]
        (worker (assoc node "model" "model-a" "timeout_seconds" 600) {} dir)
        (let [spec (edn/read-string (slurp (str dir "/swe-spec.edn")))]
          (is (= 60 (:gate-timeout-secs spec)))
          (is (= 495 (:timeout-secs spec)))
          (is (= 600000 (:timeout-ms @captured))
              "the outer process timeout follows the node's timeout_seconds, not the CLI default")
          (is (< (+ (:timeout-secs spec) 10 (:gate-timeout-secs spec) 5) 600)))))))

(deftest invalid-tunable-values-fail-closed-before-spawn
  (doseq [[field value] [["effort" "ultra"] ["temperature" 2.5] ["temperature" -0.1]
                         ["max_tokens" 0] ["max_tokens" -1] ["max_tokens" 1.5]
                         ["timeout_seconds" 60] ["timeout_seconds" 89] ["timeout_seconds" 90.5]]]
    (fx/with-temp-dir
      (fn [dir]
        (let [calls (atom 0)
              worker (executor (fn [_] (swap! calls inc) {:exit 0}))
              error (error-of #(worker (assoc node "model" "model-a" field value) {} dir))]
          (is (some? error) (str field "=" value " must be refused"))
          (is (re-find (re-pattern (str field)) (ex-message error)))
          (is (false? (:retryable (ex-data error))))
          (is (= 0 @calls) (str "no process may start for " field "=" value))))))
  (doseq [[options field] [[{:effort "ultra"} "effort"]
                           [{:temperature 3.0} "temperature"]
                           [{:max-tokens -2} "max_tokens"]]]
    (is (thrown-with-msg? clojure.lang.ExceptionInfo (re-pattern field)
                          (executor (fn [_] {:exit 0}) options))
        (str "invalid CLI default " field " fails at construction"))))

(deftest cli-rejects-invalid-tunable-defaults
  (doseq [[flag pattern value] [["--swe-effort" #"effort" "ultra"]
                                ["--swe-temperature" #"temperature" "2.5"]
                                ["--swe-temperature" #"temperature" "hot"]
                                ["--swe-max-tokens" #"max-tokens" "0"]
                                ["--swe-max-tokens" #"max-tokens" "1.5"]]]
    (is (thrown-with-msg? clojure.lang.ExceptionInfo pattern
                          (fx/with-temp-dir
                            (fn [dir] (run-swe-cli! dir [flag value]
                                                    (fn [_] {:exit 0}))))
                          (str flag " " value " must be refused before any process starts")))))

(deftest reviewed-tunables-ride-the-routing-decision-to-the-spec
  (let [{:keys [exit captured]} (fx/with-temp-dir
                                  (fn [dir] (run-swe-cli!
                                             dir ["--swe-effort" "high"]
                                             (fn [_] {:exit 9 :stdout "" :stderr ""})
                                             ["src/example.clj"] "kimi-cli-review"
                                             {"effort" "low" "timeout_seconds" 600})))]
    (is (= 2 exit))
    (is (= "low" (:effort (:spec captured)))
        "the reviewed per-node effort overrides the CLI default at dispatch")
    (is (= 495 (:timeout-secs (:spec captured))))
    (is (= 600000 (:timeout-ms captured))))
  (let [{:keys [exit captured]} (fx/with-temp-dir
                                  (fn [dir] (run-swe-cli!
                                             dir ["--swe-mode" "http" "--swe-temperature" "0.7"]
                                             (fn [_] {:exit 9 :stdout "" :stderr ""})
                                             ["src/example.clj"] "kimi-cli-review"
                                             {"temperature" 0.1 "max_tokens" 1024})))]
    (is (= 2 exit))
    (is (= 0.1 (:temperature (:spec captured))))
    (is (= 1024 (:max-tokens (:spec captured))))))

;; --- HTTP lane: configurable attempts ---------------------------------------

(deftest http-spec-defaults-to-three-attempts-and-honors-overrides
  (fx/with-temp-dir
    (fn [dir]
      (let [spec-of (fn [options n]
                      (let [worker (executor (capturing (atom nil)) (merge {:mode "http"} options))]
                        (worker (merge (assoc node "model" "model-a") n) {} dir)
                        (edn/read-string (slurp (str dir "/swe-task.edn")))))]
        (is (= 3 (:max-attempts (spec-of {} {})))
            "a missing paren must not kill the node: the HTTP lane retries by default")
        (is (= 2 (:max-attempts (spec-of {:max-attempts 2} {}))) "CLI default fills what the review leaves open")
        (is (= 5 (:max-attempts (spec-of {:max-attempts 2} {"max_attempts" 5})))
            "the reviewed node max_attempts overrides the CLI default")))))

(deftest invalid-max-attempts-fail-closed-before-spawn
  (doseq [value [0 -1 11 1.5 "3" true]]
    (fx/with-temp-dir
      (fn [dir]
        (let [calls (atom 0)
              worker (executor (fn [_] (swap! calls inc) {:exit 0}) {:mode "http"})
              error (error-of #(worker (assoc node "model" "model-a" "max_attempts" value) {} dir))]
          (is (some? error) (str "max_attempts=" (pr-str value) " must be refused"))
          (is (re-find #"max_attempts" (ex-message error)))
          (is (= 0 @calls))))))
  (doseq [value [0 11 2.5]]
    (is (thrown-with-msg? clojure.lang.ExceptionInfo #"max_attempts"
                          (executor (fn [_] {:exit 0}) {:mode "http" :max-attempts value}))
        (str "invalid CLI default max-attempts " value " fails at construction"))))

(deftest subagent-mode-fails-closed-on-max-attempts
  (fx/with-temp-dir
    (fn [dir]
      (let [calls (atom 0)
            worker (executor (fn [_] (swap! calls inc) {:exit 0}))
            error (error-of #(worker (assoc node "model" "model-a" "max_attempts" 2) {} dir))]
        (is (some? error))
        (is (re-find #"HTTP" (ex-message error)))
        (is (= 0 @calls))))))

(deftest cli-wires-swe-max-attempts-and-rejects-invalid
  (let [{:keys [captured]} (fx/with-temp-dir
                             (fn [dir] (run-swe-cli! dir ["--swe-mode" "http" "--swe-max-attempts" "4"]
                                                     (fn [_] {:exit 9 :stdout "" :stderr ""}))))]
    (is (= 4 (:max-attempts (:spec captured)))))
  (let [{:keys [captured]} (fx/with-temp-dir
                             (fn [dir] (run-swe-cli! dir ["--swe-mode" "http" "--swe-max-attempts" "4"]
                                                     (fn [_] {:exit 9 :stdout "" :stderr ""})
                                                     ["src/example.clj"] "kimi-cli-review"
                                                     {"max_attempts" 6})))]
    (is (= 6 (:max-attempts (:spec captured))) "reviewed routing max_attempts rides to the spec"))
  (doseq [value ["0" "11" "1.5" "x"]]
    (is (thrown-with-msg? clojure.lang.ExceptionInfo #"max-attempts"
                          (fx/with-temp-dir
                            (fn [dir] (run-swe-cli! dir ["--swe-max-attempts" value] (fn [_] {:exit 0})))))
        (str "--swe-max-attempts " value " must be refused"))))

;; --- HTTP lane: rollback of a failed node's writes ---------------------------

(deftest http-dispatch-preserves-explicit-envelope
  (let [spec #(wire/http-task-spec (merge {:worktree-dir "/repo" :test-command "make test"} %)
                                  (assoc node "model" "model-a"))]
    (is (not (contains? (spec {}) :envelope)))
    (doseq [value [false "context\n "]]
      (is (= value (:envelope (spec {:envelope value})))))))

(defn- http-rollback-fixture
  "Run a failing/succeeding fake dispatcher against a real worktree dir that
  holds one pre-existing target (test/example_test.clj) and one absent target
  (src/example.clj under a not-yet-existing dir).  The fake model writes both
  plus an out-of-scope file.  Returns {:worktree :out :error}."
  [exit extra-result f]
  (fx/with-temp-dir
    (fn [root]
      (let [wt (str root "/repo") out (str root "/out")
            _ (.mkdirs (io/file wt "test"))
            _ (.mkdirs (io/file out))
            _ (spit (io/file wt "test/example_test.clj") "ORIGINAL")
            _ (spit (io/file wt "keep.txt") "KEEP")
            fake (fn [{:keys [argv]}]
                   (if (= "bb" (first argv))
                     (let [spec (edn/read-string (slurp (nth argv 3)))
                           repo (:repo-dir spec)]
                       (.mkdirs (io/file repo "src"))
                       (spit (io/file repo "src/example.clj") "NEW")
                       (spit (io/file repo "test/example_test.clj") "MODEL-WROTE")
                       (merge {:exit exit :stdout "" :stderr ""} extra-result))
                     {:exit 0 :stdout "" :stderr ""}))
            worker (executor fake {:mode "http" :worktree-dir wt})
            error (error-of #(worker (assoc node "model" "model-a") {} out))]
            (f {:wt wt :out out :error error})))))

(deftest http-failure-discards-the-disposable-workspace
  (http-rollback-fixture
   1 {}
   (fn [{:keys [wt out error]}]
     (is (some? error) "the node still fails")
     (is (not (.exists (io/file wt "src/example.clj"))))
     (is (= "ORIGINAL" (slurp (io/file wt "test/example_test.clj"))))
     (is (= "KEEP" (slurp (io/file wt "keep.txt"))))
     (is (not (.exists (io/file wt "other.txt"))))
     (is (str/includes? (slurp (str out "/result.md")) "workspace was discarded"))))
  (http-rollback-fixture
   124 {:timed-out? true}
   (fn [{:keys [wt error]}]
     (is (some? error))
     (is (not (.exists (io/file wt "src/example.clj"))) "timeout does not promote staged edits")
     (is (= "ORIGINAL" (slurp (io/file wt "test/example_test.clj")))))))

(deftest invalid-http-receipt-never-promotes-staged-files
  (http-rollback-fixture
   0 {:stdout (pr-str {:status :done :receipt {:schema "wrong"}})}
   (fn [{:keys [wt error]}]
     (is (= :receipt-schema (:error-kind (ex-data error))))
     (is (not (.exists (io/file wt "src/example.clj"))))
     (is (= "ORIGINAL" (slurp (io/file wt "test/example_test.clj")))))))

(deftest http-success-promotes-only-declared-writes
  (http-rollback-fixture
   0 {}
   (fn [{:keys [wt out error]}]
     (is (nil? error))
     (is (= "NEW" (slurp (io/file wt "src/example.clj"))))
     (is (= "MODEL-WROTE" (slurp (io/file wt "test/example_test.clj"))))
     (is (not (.exists (io/file wt "other.txt"))))
     (is (not (str/includes? (slurp (str out "/result.md")) "Rollback"))))))

(deftest rollback-ignores-write-paths-outside-the-worktree
  (fx/with-temp-dir
    (fn [root]
      (let [wt (str root "/repo") out (str root "/out") outside (str root "/outside.txt")
            _ (.mkdirs (io/file wt)) _ (.mkdirs (io/file out))
            _ (spit outside "PRECIOUS")
            worker (executor (fn [{:keys [argv]}]
                               (if (= "bb" (first argv))
                                 (do (spit outside "CLOBBERED") {:exit 1 :stdout "" :stderr ""})
                                 {:exit 0 :stdout "" :stderr ""}))
                             {:mode "http" :worktree-dir wt})]
        (error-of #(worker (assoc node "model" "model-a" "writes" ["../outside.txt" "src/ok.clj"]) {} out))
        (is (= "PRECIOUS" (slurp outside))
            "an escaping write path is rejected and cannot clobber the external file")))))

(defn- make-http-test-repo!
  [repo]
  (.mkdirs (io/file repo))
  (doseq [argv [["git" "-C" repo "init" "--quiet"]
                ["git" "-C" repo "config" "user.email" "a1@example.invalid"]
                ["git" "-C" repo "config" "user.name" "A1 test"]]]
    (is (zero? (:exit (process/run-process {:argv argv :env {} :timeout-ms 30000}))))))

(deftest http-rejects-same-size-write-with-restored-timestamp
  (fx/with-temp-dir
    (fn [root]
      (let [wt (str root "/repo") out (str root "/out")
            _ (make-http-test-repo! wt)
            sentinel (io/file wt "notes.txt")
            _ (spit sentinel "BASE")
            _ (process/run-process {:argv ["git" "-C" wt "add" "."] :env {} :timeout-ms 30000})
            _ (process/run-process {:argv ["git" "-C" wt "commit" "--quiet" "-m" "fixture"] :env {} :timeout-ms 30000})
            original-time (.lastModified sentinel)
            _ (.mkdirs (io/file out))
            fake (fn [{:keys [argv]}]
                   (let [spec (edn/read-string (slurp (nth argv 3)))
                         target (io/file (:repo-dir spec) "notes.txt")]
                     (spit target "EVIL")
                     (.setLastModified target original-time)
                     {:exit 0 :stdout "" :stderr ""}))
            worker (executor fake {:mode "http" :worktree-dir wt})
            error (error-of #(worker (assoc node "model" "model-a") {} out))]
        (is (some? error) "same-size, timestamp-restored undeclared residue is rejected")
        (is (= "BASE" (slurp sentinel)) "shared input remains byte-identical")))))

(deftest http-late-write-stays-in-disposable-workspace
  (fx/with-temp-dir
    (fn [root]
      (let [wt (str root "/repo") out (str root "/out")
            _ (make-http-test-repo! wt)
            _ (.mkdirs (io/file out))
            release-writer (promise)
            attempted-write (promise)
            executor-returned? (atom false)
            fake (fn [{:keys [argv]}]
                   (let [spec (edn/read-string (slurp (nth argv 3)))
                         target (io/file (:repo-dir spec) "src/example.clj")]
                     (.mkdirs (.getParentFile target))
                     (spit target "ADMITTED")
                     (future
                       (when (deref release-writer 3000 ::timeout)
                         (let [result (try (spit target "LATE") :written
                                           (catch Exception _ :workspace-removed))]
                           (deliver attempted-write {:after-return? @executor-returned?
                                                    :result result}))))
                     {:exit 0 :stdout "" :stderr ""}))
            worker (executor fake {:mode "http" :worktree-dir wt})
            error (error-of #(worker (assoc node "model" "model-a") {} out))]
        (reset! executor-returned? true)
        (deliver release-writer true)
        (let [attempted (deref attempted-write 3000 ::timeout)]
          (is (nil? error))
          (is (not= ::timeout attempted) "late writer synchronization is bounded")
          (is (true? (:after-return? attempted)) "writer attempted its write after executor return")
          (is (contains? #{:written :workspace-removed} (:result attempted)))
          (is (= "ADMITTED" (slurp (io/file wt "src/example.clj")))
              "a delayed writer can mutate only the disposable workspace"))))))

(deftest http-promotion-preserves-existing-posix-mode
  (fx/with-temp-dir
    (fn [root]
      (let [wt (str root "/repo") out (str root "/out")
            _ (make-http-test-repo! wt)
            target (io/file wt "script.sh")
            _ (spit target "#!/bin/sh\necho before\n")
            executable-mode #{java.nio.file.attribute.PosixFilePermission/OWNER_READ
                              java.nio.file.attribute.PosixFilePermission/OWNER_WRITE
                              java.nio.file.attribute.PosixFilePermission/OWNER_EXECUTE
                              java.nio.file.attribute.PosixFilePermission/GROUP_READ
                              java.nio.file.attribute.PosixFilePermission/GROUP_EXECUTE
                              java.nio.file.attribute.PosixFilePermission/OTHERS_READ
                              java.nio.file.attribute.PosixFilePermission/OTHERS_EXECUTE}
            _ (java.nio.file.Files/setPosixFilePermissions (.toPath target) executable-mode)
            _ (.mkdirs (io/file out))
            fake (fn [{:keys [argv]}]
                   (let [spec (edn/read-string (slurp (nth argv 3)))]
                     (spit (io/file (:repo-dir spec) "script.sh") "#!/bin/sh\necho after\n")
                     {:exit 0 :stdout "" :stderr ""}))
            worker (executor fake {:mode "http" :worktree-dir wt})
            node-with-script (assoc node "model" "model-a" "writes" ["script.sh"])
            original-mode (java.nio.file.Files/getPosixFilePermissions (.toPath target)
                                                                       (make-array java.nio.file.LinkOption 0))]
        (is (nil? (error-of #(worker node-with-script {} out))))
        (is (= executable-mode original-mode))
        (is (= executable-mode (java.nio.file.Files/getPosixFilePermissions
                                (.toPath target) (make-array java.nio.file.LinkOption 0)))
            "replacement retains executable mode")
        (is (= "#!/bin/sh\necho after\n" (slurp target)))))))

(deftest http-two-file-promotion-failure-rolls-back-prior-replacement
  (fx/with-temp-dir
    (fn [root]
      (let [wt (str root "/repo") out (str root "/out")
            _ (make-http-test-repo! wt)
            first-file (io/file wt "first.clj")
            second-file (io/file wt "second.clj")
            _ (spit first-file "FIRST-ORIGINAL")
            _ (spit second-file "SECOND-ORIGINAL")
            _ (.mkdirs (io/file out))
            move-count (atom 0)
            move-file! (fn [source target]
                         (if (= 2 (swap! move-count inc))
                           (throw (java.io.IOException. "injected second replacement failure"))
                           (java.nio.file.Files/move
                            source target
                            (into-array java.nio.file.CopyOption
                                        [java.nio.file.StandardCopyOption/ATOMIC_MOVE
                                         java.nio.file.StandardCopyOption/REPLACE_EXISTING]))))
            fake (fn [{:keys [argv]}]
                   (let [spec (edn/read-string (slurp (nth argv 3)))
                         staged-root (io/file (:repo-dir spec))
                         staged-second (io/file staged-root "second.clj")]
                     (spit (io/file staged-root "first.clj") "FIRST-NEW")
                     (spit staged-second "SECOND-NEW")
                     {:exit 0 :stdout "" :stderr ""}))
            worker (executor fake {:mode "http" :worktree-dir wt :move-file! move-file!})
            node-with-two-files (assoc node "model" "model-a" "writes" ["first.clj" "second.clj"])
            error (error-of #(worker node-with-two-files {} out))]
        (is (some? error) "injected second atomic replacement failure is reported")
        (is (= "FIRST-ORIGINAL" (slurp first-file))
            "an earlier promoted file is restored after later failure")
        (is (= "SECOND-ORIGINAL" (slurp second-file)))))))

(deftest http-partial-promotion-conflict-requires-unsafe-recovery
  (fx/with-temp-dir
    (fn [root]
      (let [wt (str root "/repo") out (str root "/out")
            _ (make-http-test-repo! wt)
            first-file (io/file wt "first.clj")
            second-file (io/file wt "second.clj")
            _ (spit first-file "FIRST-ORIGINAL")
            _ (spit second-file "SECOND-ORIGINAL")
            _ (.mkdirs (io/file out))
            move-count (atom 0)
            move-file! (fn [source target]
                         (if (= 2 (swap! move-count inc))
                           (do (spit first-file "CONCURRENT-EDIT")
                               (throw (java.io.IOException. "injected replacement failure after concurrent edit")))
                           (java.nio.file.Files/move
                            source target
                            (into-array java.nio.file.CopyOption
                                        [java.nio.file.StandardCopyOption/ATOMIC_MOVE
                                         java.nio.file.StandardCopyOption/REPLACE_EXISTING]))))
            fake (fn [{:keys [argv]}]
                   (let [spec (edn/read-string (slurp (nth argv 3)))
                         staged-root (io/file (:repo-dir spec))]
                     (spit (io/file staged-root "first.clj") "FIRST-NEW")
                     (spit (io/file staged-root "second.clj") "SECOND-NEW")
                     {:exit 0 :stdout "" :stderr ""}))
            worker (executor fake {:mode "http" :worktree-dir wt :move-file! move-file!})
            node-with-two-files (assoc node "model" "model-a" "writes" ["first.clj" "second.clj"])
            error (error-of #(worker node-with-two-files {} out))]
        (is (= :unsafe-recovery (:error-kind (ex-data error)))
            "rollback conflict is explicit and not safe to retry")
        (is (re-find #"manual recovery required" (ex-message error)))
        (is (= "CONCURRENT-EDIT" (slurp first-file))
            "rollback does not clobber the concurrent edit")
        (is (= "SECOND-ORIGINAL" (slurp second-file)))))))

(deftest http-promotion-rejects-concurrent-target-edits
  (fx/with-temp-dir
    (fn [root]
      (let [wt (str root "/repo") out (str root "/out")
            _ (make-http-test-repo! wt)
            target (io/file wt "src/example.clj")
            _ (.mkdirs (.getParentFile target))
            _ (spit target "ORIGINAL")
            _ (.mkdirs (io/file out))
            fake (fn [{:keys [argv]}]
                   (let [spec (edn/read-string (slurp (nth argv 3)))
                         staged (io/file (:repo-dir spec) "src/example.clj")]
                     (spit staged "STAGED")
                     (spit target "CONCURRENT")
                     {:exit 0 :stdout "" :stderr ""}))
            worker (executor fake {:mode "http" :worktree-dir wt})
            error (error-of #(worker (assoc node "model" "model-a") {} out))]
        (is (some? error) "promotion refuses when a declared target changed concurrently")
        (is (= "CONCURRENT" (slurp target)) "the concurrent edit is preserved")))))

(deftest http-workspace-rejects-symlink-inputs
  (fx/with-temp-dir
    (fn [root]
      (let [wt (str root "/repo") outside (io/file root "outside.txt")
            _ (.mkdirs (io/file wt))
            _ (spit outside "KEEP")
            link (.toPath (io/file wt "src"))
            calls (atom 0)
            _ (java.nio.file.Files/createSymbolicLink link (.toPath outside)
                                                       (make-array java.nio.file.attribute.FileAttribute 0))
            worker (executor (fn [_] (swap! calls inc) {:exit 0 :stdout "" :stderr ""})
                            {:mode "http" :worktree-dir wt})
            error (error-of #(worker (assoc node "model" "model-a") {} (str root "/out")))]
        (is (some? error) "symlinked worktree inputs fail closed")
        (is (zero? @calls) "the SWE process never receives a symlink escape path")
        (is (= "KEEP" (slurp outside)))))))

(deftest clean-http-success-is-repair-safe
  (fx/with-temp-dir
    (fn [root]
      (let [wt (str root "/repo") out (str root "/out")
            _ (.mkdirs (io/file wt "src"))
            _ (.mkdirs (io/file out))
            worker (executor (fn [{:keys [argv]}]
                               (let [spec (edn/read-string (slurp (nth argv 3)))
                                     target (io/file (:repo-dir spec) "src/example.clj")]
                                     (.mkdirs (.getParentFile target))
                                     (spit target "NEW")
                                 {:exit 0 :stdout "" :stderr ""}))
                              {:mode "http" :worktree-dir wt})
            error (error-of #(worker (assoc node "model" "model-a") {} out))]
        (is (nil? error))
        (is (= "NEW" (slurp (io/file wt "src/example.clj")))
            "verified declared output is promoted to the shared worktree")
        (is (false? (:repair-safe? (meta worker)))
            "SWE recovery is never enabled by a sticky executor-wide flag")))))

(deftest invalid-reviewed-tunables-fail-at-activation
  (doseq [[field value] [["effort" "ultra"] ["temperature" 3.0] ["max_tokens" 0] ["max_attempts" 0] ["max_attempts" 11] ["timeout_seconds" 60]]]
    (is (thrown-with-msg? clojure.lang.ExceptionInfo (re-pattern field)
                          (fx/with-temp-dir
                            (fn [dir] (run-swe-cli! dir []
                                                    (fn [_] {:exit 0})
                                                    ["src/example.clj"] "model-a"
                                                    {field value}))))
        (str "routing with " field "=" value " can never be reviewed/activated"))))

;; --- wave B: HTTP lane structured contract -----------------------------------

(deftest http-mode-parses-the-final-edn-contract
  (let [final-map {:status :done :model "model-a" :resolved-model "kimi-k2.8"
                   :usage {:input_tokens 7 :output_tokens 3}}
        worker (executor (fn [_] {:exit 0
                                  :stdout (str "Carregadas 1 tarefa(s) de task.edn\n"
                                               (pr-str {:status :progress})
                                               "\n" (pr-str final-map))
                                  :stderr ""})
                         {:mode "http"})]
    (fx/with-temp-dir
      (fn [dir]
        (let [result (worker (assoc node "model" "model-a") {} dir)
              md (slurp (str dir "/result.md"))]
          (is (= {"result" "result.md"} (get result "artifacts")))
          (is (= 7 (get-in result ["metrics" "input_tokens"])))
          (is (= 3 (get-in result ["metrics" "output_tokens"])))
          (is (nil? (get-in result ["metrics" "cost_usd"])))
          (is (str/includes? md "Model requested: model-a"))
          (is (str/includes? md "Model resolved (actual): kimi-k2.8"))
          (is (str/includes? md "Usage: input_tokens=7 output_tokens=3 cost_usd=unavailable")))))))

(deftest http-mode-usage-reads-openai-style-prompt-completion-keys
  (doseq [usage [{:prompt_tokens 893 :completion_tokens 167 :total_tokens 1060
                  :prompt_tokens_details {:cached_tokens 0}}
                 {"prompt_tokens" 893 "completion_tokens" 167}]]
    (let [worker (executor (fn [_] {:exit 0
                                    :stdout (pr-str {:status :done :model "model-a"
                                                     :resolved-model "kimi-k2.8" :usage usage})
                                    :stderr ""})
                           {:mode "http"})]
      (fx/with-temp-dir
        (fn [dir]
          (let [result (worker (assoc node "model" "model-a") {} dir)
                md (slurp (str dir "/result.md"))]
            (is (str/includes? md "Usage: input_tokens=893 output_tokens=167 cost_usd=unavailable"))
            (is (= 893 (get-in result ["metrics" "input_tokens"])))
            (is (= 167 (get-in result ["metrics" "output_tokens"])))))))))

(deftest http-mode-missing-resolved-model-is-unavailable
  (let [worker (executor (fn [_] {:exit 0 :stdout (pr-str {:status :done :model "model-a"}) :stderr ""})
                         {:mode "http"})]
    (fx/with-temp-dir
      (fn [dir]
        (let [result (worker (assoc node "model" "model-a") {} dir)
              md (slurp (str dir "/result.md"))]
          (is (str/includes? md "Model resolved (actual): unavailable")
              "a missing resolved model is reported honestly, never fabricated")
          (is (nil? (get-in result ["metrics" "input_tokens"])))))))
  (let [worker (executor (fn [_] {:exit 0 :stdout "no structured output at all" :stderr ""})
                         {:mode "http"})]
    (fx/with-temp-dir
      (fn [dir]
        (let [result (worker (assoc node "model" "model-a") {} dir)
              md (slurp (str dir "/result.md"))]
          (is (= {"result" "result.md"} (get result "artifacts")))
          (is (str/includes? md "Model requested: model-a"))
          (is (str/includes? md "Model resolved (actual): unavailable")))))))

(deftest last-edn-map-skips-unreadable-progress-text
  (let [last-edn-map #'dispatch/last-edn-map]
    (testing "map after progress text with invalid EDN (100%)"
      (is (= {:resolved-model "kimi-k2.7-code"
              :usage {:prompt_tokens 895 :completion_tokens 155}}
             (last-edn-map
              (str "TESTES PASSARAM COM SUCESSO (100% GREEN)\n"
                   "{:resolved-model \"kimi-k2.7-code\" :usage {:prompt_tokens 895 :completion_tokens 155}}\n")))))
    (testing "garbage only never throws and yields nil"
      (is (nil? (last-edn-map "(100% GREEN)\n%%% ))) {{\n"))))
    (testing "multi-line map after garbage; last map wins"
      (is (= {:b 2 :c {:d 3}}
             (last-edn-map "{:a 1}\nnoise 100% here\n{:b 2\n :c {:d 3}}\n"))))))

(deftest result-md-shows-the-subagent-error-message
  (fx/with-temp-dir
    (fn [dir]
      (let [evidence-with-message (pr-str {:status :error :error-kind :envelope-failed
                                           :message "cge produced an invalid CGE envelope: missing '=== STATIC CONTEXT ===' marker"
                                           :duration-ms 10 :gate {:cmd "make test" :exit 1}})
            worker-with-message (executor (fake-subagent evidence-with-message {:exit 10 :stdout "" :stderr ""}))]
        (error-of #(worker-with-message (assoc node "model" "model-a") {} dir))
        (let [md (slurp (str dir "/result.md"))]
          (is (str/includes? md "Error kind: envelope-failed"))
          (is (str/includes? md "Error message: cge produced an invalid CGE envelope: missing"))))))
  (fx/with-temp-dir
    (fn [dir]
      (let [evidence-without-message (pr-str {:status :error :error-kind :envelope-failed
                                              :duration-ms 10 :gate {:cmd "make test" :exit 1}})
            worker-without-message (executor (fake-subagent evidence-without-message {:exit 10 :stdout "" :stderr ""}))]
        (error-of #(worker-without-message (assoc node "model" "model-a") {} dir))
        (let [md2 (slurp (str dir "/result.md"))]
          (is (str/includes? md2 "Error kind: envelope-failed"))
          (is (not (str/includes? md2 "Error message:"))))))))

;; --- per-call identity evidence persisted in attempt metrics -----------------

(def ^:private reported-call
  {:call-id "n/1" :attempt 1 :requested-model "model-a" :provider-model "model-a"
   :identity :reported :status 200 :usage {:input_tokens 7 :output_tokens 3} :elapsed-ms 9})

(deftest http-mode-persists-call-evidence-in-metrics
  (let [worker (executor (fn [_] {:exit 0 :stderr ""
                                  :stdout (pr-str {:status :done :model "model-a"
                                                   :resolved-model "model-a"
                                                   :calls [reported-call]})})
                         {:mode "http"})]
    (fx/with-temp-dir
      (fn [dir]
        (let [metrics (get (worker (assoc node "model" "model-a") {} dir) "metrics")]
          (is (= "matched" (get metrics "identity_status")))
          (is (= ["n/1"] (mapv #(get % "call_id") (get metrics "calls"))))))))
  (testing "a failed node keeps every call's spend and identity in its error metrics"
    (let [retried {:call-id "n/1" :attempt 1 :requested-model "model-a" :provider-model nil
                   :identity :unknown :status 502 :usage {} :elapsed-ms 4}
          worker (executor (fn [_] {:exit 1 :stderr ""
                                    :stdout (pr-str {:status :failed :model "model-a"
                                                     :calls [retried (assoc reported-call :call-id "n/2" :attempt 2)]})})
                           {:mode "http"})]
      (fx/with-temp-dir
        (fn [dir]
          (let [metrics (try (worker (assoc node "model" "model-a") {} dir) nil
                             (catch clojure.lang.ExceptionInfo e (:metrics (ex-data e))))]
            (is (= "unknown" (get metrics "identity_status")))
            (is (= 2 (count (get metrics "calls"))))
            (is (= 7 (get metrics "call_input_tokens")))))))))

(deftest http-mode-token-metrics-cover-every-call-not-just-the-last
  (let [worker (executor (fn [_] {:exit 0 :stderr ""
                                  :stdout (pr-str {:status :done :model "model-a" :resolved-model "model-a"
                                                   :usage {:input_tokens 5 :output_tokens 1}
                                                   :calls [reported-call
                                                           (assoc reported-call :call-id "n/2" :attempt 2
                                                                  :usage {:input_tokens 5 :output_tokens 1})]})})
                         {:mode "http"})]
    (fx/with-temp-dir
      (fn [dir]
        (let [metrics (get (worker (assoc node "model" "model-a") {} dir) "metrics")]
          (is (= 12 (get metrics "input_tokens")) "spend of the retried call is not dropped")
          (is (= 4 (get metrics "output_tokens"))))))))

;; the producer's rendered cases, through the executor seam
(deftest rendered-context-contract
  (doseq [{:strs [Name Text Verdict]} (json/read-str (slurp "test/impl_dag/fixtures/cge_envelope/envelope-cases.json"))
          :when (str/starts-with? Name "rendered-")
          :let [Rendered Text Complete (= "pristine" Verdict)]]
    (fx/with-temp-dir
      (fn [dir]
        (let [repo (str dir "/repo")
              attempt (str dir "/attempts/attempt")
              calls (atom [])
              dispatch (indexed-process (atom []))
              run (fn [{:keys [argv] :as req}]
                    (swap! calls conj (nth argv 2 nil))
                    (if (= "context-pack" (nth argv 2 nil))
                      {:exit 0 :stdout Rendered :stderr ""}
                      (dispatch req)))
              worker (executor run {:worktree-dir repo :run-index (str dir "/attempts/index") :direct-cge? true})
              invoke #(worker (assoc node "model" "model-a") {} attempt)]
          (.mkdirs (io/file repo))
          (.mkdirs (io/file attempt))
          (if Complete
            (do (invoke)
                (let [spec (edn/read-string (slurp (io/file attempt "swe-spec.edn")))]
                  (is (= Rendered (:envelope spec)))
                  (is (= (sha256-bytes (.getBytes Rendered "UTF-8"))
                         (sha256-bytes (.getBytes (:envelope spec) "UTF-8"))))))
            (do (is (thrown? clojure.lang.ExceptionInfo (invoke)))
                (is (= ["context-pack"] @calls))
                (let [report (slurp (io/file attempt "result.md"))]
                  (is (str/includes? report "envelope-failed"))
                  (is (not (str/includes? report "STATIC CONTEXT")))))))))))
