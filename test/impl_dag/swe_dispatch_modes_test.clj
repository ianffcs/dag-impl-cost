(ns impl-dag.swe-dispatch-modes-test
  "What both SWE lanes promise about order: lock, spawn, receipt, promotion,
  cleanup, evidence files and typed errors.  Driven through make-executor."
  (:require [clojure.edn :as edn]
            [clojure.java.io :as io]
            [clojure.string :as str]
            [clojure.test :refer [deftest is testing]]
            [impl-dag.adaptive-fixtures :as fx]
            [impl-dag.swe :as swe]
            [impl-dag.swe-test :as swe-test]
            [impl-dag.swe-workspace :as workspace]))

(def ^:private node
  {"id" "node-1" "brief" "Implement one observable outcome" "model" "kimi-a"
   "attempt_id" "attempt-1" "revision_id" "revision-1"
   "writes" ["src/example.clj"] "deps" []})

(def ^:private envelope
  (str "=== STATIC CONTEXT ===\n#### src/example.clj\npriority: 1 | size: 8 bytes\n=== DYNAMIC CONTEXT ===\n"
       "# Everything below this line is appended by the runtime:\n"
       "# the current task, tool outputs and conversation history.\n"))

(defn- lock-held? [wt]
  (let [sha (apply str (map #(format "%02x" (bit-and % 0xff))
                            (.digest (java.security.MessageDigest/getInstance "SHA-1")
                                     (.getBytes (.getCanonicalPath (io/file wt)) "UTF-8"))))
        file (io/file (System/getProperty "java.io.tmpdir") "impl-dag-swe-locks" (str sha ".lock"))]
    (if-not (.exists file)
      false
      (with-open [ch (java.nio.channels.FileChannel/open
                      (.toPath file) (into-array java.nio.file.OpenOption
                                                 [java.nio.file.StandardOpenOption/WRITE]))]
        (try (if-let [lock (.tryLock ch)] (do (.release lock) false) true)
             (catch java.nio.channels.OverlappingFileLockException _ true))))))

(defn- with-run
  "Run `node` once in `mode`.  `respond` gets the dispatcher request and its
  spec.  Calls (f {:wt :out :events :files :error :result :staged}); every event
  is [name lock-held? evidence-files-present staged-workspace-present?]."
  [mode node options respond f]
  (fx/with-temp-dir
    (fn [root]
      (let [wt (str root "/repo") out (str root "/out")
            events (atom []) staged (atom nil)
            files #(set (filter (set ["swe-task.edn" "swe-spec.edn" "swe-result.edn" "result.md"])
                                (seq (.list (io/file out)))))
            event! (fn [k] (swap! events conj [k (lock-held? wt) (files)
                                               (boolean (some-> @staged io/file .exists))]))
            run (swe-test/fixture-receipts
                 (fn [{:keys [argv] :as request}]
                   (let [spec (edn/read-string (slurp (nth argv 3)))]
                     (when (= "http" mode) (reset! staged (:repo-dir spec)))
                     (event! :spawn)
                     (respond request spec))))
            _ (doseq [d [(str wt "/src") out]] (.mkdirs (io/file d)))
            _ (spit (io/file wt "src/example.clj") "ORIGINAL")
            _ (spit (io/file root "bb.edn") "{}")
            worker (swe/make-executor
                    (merge {:worktree-dir wt :dispatcher-dir root :mode mode
                            :test-command "make test"
                            :run-process (fn [request]
                                           (if (= "context-pack" (nth (:argv request) 2))
                                             (do (event! :context-pack)
                                                 {:exit 0 :stdout envelope :stderr ""})
                                             (run request)))
                            :move-file! (fn [from to]
                                          (event! :promote)
                                          (workspace/atomic-replace! from to))}
                           options))
            outcome (try {:result (worker node {} out)} (catch Throwable t {:error t}))]
        (event! :returned)
        (f (merge {:wt wt :out out :events @events :files (files) :staged @staged} outcome))))))

(defn- target [{:keys [wt]}] (slurp (io/file wt "src/example.clj")))

(defn- edit! [spec text]
  (spit (io/file (or (:worktree-dir spec) (:repo-dir spec)) "src/example.clj") text))

(def ^:private done (pr-str {:status :done :changed ["src/example.clj"]}))

(deftest http-success-order
  (with-run "http" node {}
    (fn [_ spec] (edit! spec "NEW") {:exit 0 :stdout "" :stderr ""})
    (fn [{:keys [events result files error] :as run}]
      (is (nil? error))
      (is (= [[:spawn true #{"swe-task.edn"} true]
              [:promote true #{"swe-task.edn"} true]
              [:returned false #{"swe-task.edn" "result.md" "swe-result.edn"} false]]
             events)
          "spec, lock, spawn, promotion, unlock, workspace removal, evidence")
      (is (= "NEW" (target run)))
      (is (= :http (get-in result [:receipt :mode])))
      (is (= {"result" "result.md"} (get result "artifacts")))
      (is (= #{"swe-task.edn" "result.md" "swe-result.edn"} files))
      (is (= {"requested_model" "kimi-a" "resolved_model" nil "input_tokens" nil}
             (select-keys (get result "metrics") ["requested_model" "resolved_model" "input_tokens"]))))))

(deftest subagent-success-order
  (with-run "subagent" node {}
    (fn [_ spec] (edit! spec "NEW") {:exit 0 :stdout done :stderr ""})
    (fn [{:keys [events result error] :as run}]
      (is (nil? error))
      (is (= [[:context-pack false #{} false]
              [:spawn true #{"swe-spec.edn"} false]
              [:returned false #{"swe-spec.edn" "result.md" "swe-result.edn"} false]]
             events)
          "the envelope is packed before the lock; the lane edits in place")
      (is (= "NEW" (target run)))
      (is (= :subagent (get-in result [:receipt :mode])))
      (is (not (contains? (get result "metrics") "requested_model"))))))

(defn- failure
  "Observable shape of one failed run."
  [mode respond]
  (with-run mode node {}
    respond
    (fn [{:keys [error events files out] :as run}]
      (let [[_ held? _ staged?] (last events)
            data (ex-data error)]
        {:message (str/replace (str (ex-message error)) (str out "/") "")
         :kind (:error-kind data)
         :keys (disj (set (keys data)) :impl-dag.error/type)
         :retryable (:retryable data)
         :files (disj files "swe-task.edn" "swe-spec.edn")
         :clean? (and (not held?) (not staged?))
         :target (target run)}))))

(defn- answer [m]
  (fn [_ spec] (edit! spec "NEW") (merge {:stdout "" :stderr ""} m)))

(deftest http-failure-matrix
  (doseq [[label respond expected]
          [["nonzero exit" (answer {:exit 7})
            {:message "SWE task node-1 exited 7; see result.md" :kind nil
             :keys #{:retryable :metrics :recovery-eligibility} :files #{"result.md"}}]
           ["killed" (answer {:exit 137})
            {:message "SWE task node-1 exited 137; see result.md" :kind :dispatcher-crashed
             :keys #{:retryable :metrics :recovery-eligibility :error-kind} :files #{"result.md"}}]
           ["timeout" (answer {:exit nil :timed-out? true})
            {:message "SWE task node-1 exited unknown, timed out; see result.md" :kind :dispatcher-timeout
             :keys #{:retryable :metrics :recovery-eligibility :error-kind} :files #{"result.md"}}]
           ["spawn failed" (answer {:exit nil :spawn-failed? true :spawn-error "boom"})
            {:message "SWE task node-1 exited unknown, spawn failed: boom; see result.md"
             :kind :dispatcher-spawn-failed
             :keys #{:retryable :metrics :recovery-eligibility :error-kind} :files #{"result.md"}}]
           ["start IOException" (fn [_ _] (throw (java.io.IOException. "no bb")))
            {:message "SWE task node-1 could not start the dispatcher: no bb; see result.md"
             :kind :dispatcher-spawn-failed
             :keys #{:retryable :metrics :error-kind} :files #{"result.md"}}]
           ["zero exit, survivors" (answer {:exit 0 :survivors [42]})
            {:message "SWE completion is uncertain; staged changes discarded" :kind :uncertain-completion
             :keys #{:retryable :error-kind :repair-safe?} :files #{}}]
           ["zero exit, timed out" (answer {:exit 0 :timed-out? true})
            {:message "SWE completion is uncertain; staged changes discarded" :kind :uncertain-completion
             :keys #{:retryable :error-kind :repair-safe?} :files #{}}]
           ["bad receipt" (answer {:exit 0 :stdout (pr-str {:status :done :receipt {:schema "wrong"}})})
            {:message "Unsupported SWE receipt" :kind :receipt-schema
             :keys #{:retryable :error-kind} :files #{}}]]]
    (testing label
      (is (= (assoc expected :retryable false :clean? true :target "ORIGINAL")
             (failure "http" respond))))))

(deftest subagent-failure-matrix
  (doseq [[label respond expected]
          [["nonzero exit" (answer {:exit 7})
            {:message "SWE subagent node-1 failed (exit 7); see result.md" :kind nil
             :keys #{:retryable :metrics} :files #{"result.md"}}]
           ["killed" (answer {:exit 137})
            {:message "SWE subagent node-1 failed (exit 137); see result.md" :kind nil
             :keys #{:retryable :metrics} :files #{"result.md"}}]
           ["timeout" (answer {:exit nil :timed-out? true})
            {:message "SWE subagent node-1 failed (exit unknown), timed out; see result.md"
             :kind :dispatcher-timeout
             :keys #{:retryable :metrics :error-kind} :files #{"result.md"}}]
           ["zero exit, no evidence" (answer {:exit 0})
            {:message "SWE subagent node-1 failed (exit 0); see result.md" :kind nil
             :keys #{:retryable :metrics} :files #{"result.md"}}]
           ["start IOException" (fn [_ spec] (edit! spec "NEW") (throw (java.io.IOException. "no bb")))
            {:message "SWE task node-1 could not start the dispatcher: no bb; see result.md"
             :kind :dispatcher-spawn-failed
             :keys #{:retryable :metrics :error-kind} :files #{"result.md"}}]
           ["bad receipt" (fn [{:keys [argv]} spec]
                            (edit! spec "NEW")
                            (spit (last argv) (pr-str {:status :done :receipt {:schema "wrong"}}))
                            {:exit 0 :stdout "" :stderr ""})
            {:message "Unsupported SWE receipt" :kind :receipt-schema
             :keys #{:retryable :error-kind} :files #{"result.md" "swe-result.edn"}}]]]
    (testing label
      (is (= (assoc expected :retryable false :clean? true :target "NEW")
             (failure "subagent" respond))
          "in place: the lane never rolls an edit back"))))

(deftest interruption-releases-everything
  (doseq [mode ["http" "subagent"]]
    (testing (str mode ": interrupted while the dispatcher runs")
      (with-run mode node {}
        (fn [_ _] (throw (InterruptedException. "stop")))
        (fn [{:keys [error events files]}]
          (is (instance? InterruptedException error) "not wrapped")
          (let [[_ held? _ staged?] (last events)]
            (is (false? held?))
            (is (false? staged?)))
          (is (not (contains? files "result.md"))))))
    (testing (str mode ": interrupted before the file lock is taken")
      (let [calls (atom 0)
            run (fn [] (.interrupt (Thread/currentThread))
                  (try (with-run mode node {:envelope envelope}
                         (fn [_ _] (swap! calls inc) {:exit 0 :stdout "" :stderr ""})
                         (fn [{:keys [error files]}]
                           {:kind (:error-kind (ex-data error)) :files files
                            :interrupted? (.isInterrupted (Thread/currentThread))}))
                       (finally (Thread/interrupted))))
            {:keys [kind files interrupted?]} (deref (future (run)) 30000 nil)]
        (is (zero? @calls) "nothing is spawned")
        (is (= :dispatcher-spawn-failed kind))
        (is (contains? files "result.md"))
        (is (true? interrupted?))))))

(deftest http-only-tunables-refused-before-any-effect
  (doseq [[k v] [["temperature" 0.5] ["max_tokens" 100] ["max_attempts" 2]]]
    (with-run "subagent" (assoc node k v) {}
      (fn [_ _] {:exit 0 :stdout done :stderr ""})
      (fn [{:keys [error events files]}]
        (is (= :http-only-tunables (:error-kind (ex-data error))))
        (is (= [:returned] (map first events)))
        (is (empty? files))))
    (with-run "http" (assoc node k v) {}
      (fn [_ spec] (edit! spec "NEW") {:exit 0 :stdout "" :stderr ""})
      (fn [{:keys [error]}] (is (nil? error))))))
