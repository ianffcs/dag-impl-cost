(ns impl-dag.speculation-test
  (:require [clojure.data.json :as json]
            [clojure.java.io :as jio]
            [clojure.string :as str]
            [clojure.test :refer [deftest is testing]]
            [impl-dag.adaptive-fixtures :as fixture]
            [impl-dag.cli :as cli]
            [impl-dag.executor :as executor]
            [impl-dag.revisions :as revisions]
            [impl-dag.run-store :as store]
            [impl-dag.speculation :as speculation]))

(defn- with-run [f]
  (fixture/with-temp-dir
   (fn [dir]
     (let [system (assoc (fixture/make-system) :env (into {} (System/getenv)))
           run (store/run-store system dir)
           dag (fixture/dag-of (fixture/node "source" []) (fixture/node "consumer" ["source"]))
           routing (fixture/routing-for "source" "consumer")
           bundle (fixture/reviewed dag routing)
           revision (revisions/activate! system run bundle nil)]
       (f {:dir dir :system system :store run :revision revision :dag dag :routing routing})))))

(defn- artifact-path [store id]
  (str (store/attempt-dir store id) "/result.txt"))

(defn- start-producer! [system run revision text]
  (let [producer (store/begin-attempt! system run "source" revision {"dependencies" {}} "exec-0")
        id (get producer "id")
        artifacts {"result" "result.txt"}]
    (fixture/write-file! (artifact-path run id) text)
    {"attempt_id" id "artifacts" artifacts
     "artifact_hashes" (store/fingerprint-artifacts system run (assoc producer "artifacts" artifacts))}))

(defn- accept-producer! [system run revision assumption]
  (let [id (get assumption "attempt_id")]
    (store/finish-attempt! system run id "done" {:artifacts (get assumption "artifacts")
                                                 :artifact-hashes (get assumption "artifact_hashes")})
    (store/accept-attempt! system run id revision {"dependencies" {}})))

(defn- done-attempt!
  "Begin, write result.md in the attempt dir, finish done; returns the record."
  [system store node-id revision inputs]
  (let [attempt (store/begin-attempt! system store node-id revision inputs "model-a")]
    (fixture/write-file! (str (store/attempt-dir store (get attempt "id")) "/result.md") "out")
    (store/finish-attempt! system store (get attempt "id") "done" {:artifacts {"result" "result.md"}})
    attempt))

;; ---------------------------------------------------------------------------
;; Injected fakes: a real isolated executor whose sandbox process is replaced
;; by an in-process fn, so no test needs with-redefs over executor/execute.
;; ---------------------------------------------------------------------------

(defn- recording-worker
  "An isolated executor with an injected capability probe and process runner.
  `respond` receives the parsed stdin request and the attempt cwd and returns
  the worker JSON map printed on stdout; every request is recorded in `calls`."
  [calls respond]
  (executor/make-executor ["/bin/sh" "-c" "worker"]
                          :probe (constantly {:ok? true})
                          :run-process
                          (fn [{:keys [stdin-path stdout-path cwd]}]
                            (let [request (json/read-str (slurp stdin-path))]
                              (swap! calls conj request)
                              (spit stdout-path (json/write-str (respond request cwd)))
                              {:exit 0}))))

(defn- candidate-response [_request cwd]
  (.mkdirs (jio/file cwd "output"))
  (spit (jio/file cwd "output" "result.txt") "candidate")
  {"artifacts" {"result" "result.txt"}
   "metrics" {"cost_usd" 0.25}})

(defn- candidate-worker [calls]
  (recording-worker calls candidate-response))

(deftest promotes-only-when-the-provisional-producer-becomes-accepted
  (with-run
    (fn [{:keys [system store revision]}]
      (let [assumption (start-producer! system store revision "input")
            calls (atom [])
            candidate (speculation/launch! system store (candidate-worker calls)
                                           "consumer" {"source" assumption} {})
            request (first @calls)]
        (is (= "consumer" (get-in request ["node" "id"])))
        (is (= (get assumption "attempt_id")
               (get-in request ["inputs" "source" "attempt_id"])))
        (is (str/starts-with? (get-in request ["inputs" "source" "artifacts" "result"]) "/inputs/")
            "the producer artifact is materialized as a hash-named owned input")
        (is (nil? (get-in (store/load-manifest system store) ["accepted" "consumer"])))
        (accept-producer! system store revision assumption)
        (is (= {"promoted" true "attempt_id" candidate} (speculation/promote! system store candidate)))
        (is (= candidate (get-in (store/load-manifest system store) ["accepted" "consumer"])))
        (is (thrown? clojure.lang.ExceptionInfo (speculation/promote! system store candidate)))
        (is (thrown? clojure.lang.ExceptionInfo (speculation/reject! system store candidate "late")))
        (is (= 0.25 (some #(when (= candidate (get % "attempt_id")) (get % "cost_usd"))
                          (store/metrics system store))))))))

(deftest refusal-preserves-cost-and-accepted-head
  (doseq [change [:producer-id :producer-content :candidate-content :review]]
    (testing (name change)
      (with-run
        (fn [{:keys [system store revision dag routing]}]
          (let [assumption (start-producer! system store revision "input")
                producer (get assumption "attempt_id")
                _ (accept-producer! system store revision assumption)
                calls (atom [])
                candidate (speculation/launch! system store (candidate-worker calls)
                                               "consumer" {"source" assumption} {})
                _ (is (= 1 (count @calls)) "exactly one worker dispatch, all fakes injected")]
            (case change
              :producer-id (accept-producer! system store revision
                                             (start-producer! system store revision "input"))
              :producer-content (spit (artifact-path store producer) "changed")
              :candidate-content (let [rel (get-in (store/load-manifest system store)
                                                  ["attempts" candidate "artifacts" "result"])]
                                   (spit (str (store/attempt-dir store candidate) "/" rel) "changed"))
              :review (revisions/activate! system store
                                           (fixture/reviewed
                                            (assoc-in dag ["nodes" 1 "brief"] "new brief")
                                            routing revision)
                                           revision))
            (let [before (get (store/load-manifest system store) "accepted")
                  result (speculation/promote! system store candidate)
                  manifest (store/load-manifest system store)]
              (is (false? (get result "promoted")))
              (is (seq (get result "reason")))
              (is (= before (get manifest "accepted")))
              (is (= (get result "reason")
                     (get-in manifest ["attempts" candidate "rejection_reason"])))
              (is (= 0.25 (get-in manifest ["attempts" candidate "metrics" "cost_usd"])))
              (is (thrown? clojure.lang.ExceptionInfo (speculation/promote! system store candidate))))))))))

(deftest admission-fails-before-worker-dispatch
  (with-run
    (fn [{:keys [system store revision]}]
      (let [assumption (start-producer! system store revision "input")
            args {"source" assumption}
            calls (atom [])
            worker (recording-worker calls
                                     (fn [_ _] (throw (AssertionError. "worker dispatched"))))]
        (is (thrown? clojure.lang.ExceptionInfo
                     (speculation/launch! system store {} "consumer" args {}))
            "a non-isolated executor is refused before dispatch")
        (is (thrown? clojure.lang.ExceptionInfo
                     (speculation/launch! system store worker "consumer" {} {}))
            "assumptions must name every dependency")
        (is (thrown? clojure.lang.ExceptionInfo
                     (speculation/launch! system store worker "consumer" args
                                          {:max-total-attempts 1}))
            "the default ceiling is spent on the producer")
        (is (thrown? clojure.lang.ExceptionInfo
                     (speculation/launch! system store worker "consumer"
                                          (assoc-in args ["source" "artifact_hashes"] {}) {}))
            "artifact provenance must carry hashes")
        (is (empty? @calls) "no worker dispatch on any refusal")
        (is (= 1 (count (get (store/load-manifest system store) "attempts"))))))))

(deftest simultaneous-promotion-and-rejection-have-one-winner
  (with-run
    (fn [{:keys [system store revision]}]
      (let [assumption (start-producer! system store revision "input")
            _ (accept-producer! system store revision assumption)
            previous (get (done-attempt! system store "consumer" revision
                                         {"dependencies" {"source" (get assumption "attempt_id")}})
                          "id")
            _ (store/accept-attempt! system store previous revision
                                     {"dependencies" {"source" (get assumption "attempt_id")}})
            candidate (speculation/launch! system store (candidate-worker (atom []))
                                           "consumer" {"source" assumption} {})
            start (promise)
            settle (fn [f]
                     (future @start
                             (try (f)
                                  (catch clojure.lang.ExceptionInfo _ ::refused))))
            promotion (settle #(speculation/promote! system store candidate))
            rejection (settle #(speculation/reject! system store candidate "discarded"))]
        (deliver start true)
        (let [results [(deref promotion 5000 ::timeout) (deref rejection 5000 ::timeout)]
              manifest (store/load-manifest system store)
              record (get-in manifest ["attempts" candidate])]
          (is (not-any? #{::timeout} results))
          (is (= 1 (count (filter map? results))))
          (is (= 1 (count (filter #{::refused} results))))
          (is (= (if (true? (get (first results) "promoted")) candidate previous)
                 (get-in manifest ["accepted" "consumer"])))
          (is (= 0.25 (get-in record ["metrics" "cost_usd"]))))))))

(deftest failed-worker-keeps-spend-and-cannot-be-promoted
  (with-run
    (fn [{:keys [system store revision]}]
      (let [assumption (start-producer! system store revision "input")
            calls (atom [])
            worker (recording-worker
                    calls (fn [_ _]
                            (throw (ex-info "worker failed" {:metrics {"cost_usd" 0.75}}))))]
        (is (thrown-with-msg? clojure.lang.ExceptionInfo #"worker failed"
                              (speculation/launch! system store worker
                                                   "consumer" {"source" assumption} {})))
        (is (= 1 (count @calls)) "the failing attempt was dispatched exactly once")
        (let [manifest (store/load-manifest system store)
              candidate (some #(when (= "consumer" (get % "node_id")) %)
                              (vals (get manifest "attempts")))]
          (is (= "failed" (get candidate "state")))
          (is (= 0.75 (get-in candidate ["metrics" "cost_usd"])))
          (is (thrown? clojure.lang.ExceptionInfo
                       (speculation/promote! system store (get candidate "id"))))
          (is (empty? (get manifest "accepted"))))))))

(deftest promotes-legacy-candidate-without-recorded-output-hashes
  (with-run
    (fn [{:keys [system store revision dag]}]
      (let [assumption (start-producer! system store revision "input")
            _ (accept-producer! system store revision assumption)
            candidate (store/begin-attempt!
                       system store "consumer" revision
                       {"dependencies" {"source" (get assumption "attempt_id")}
                        "assumptions" {"source" assumption}
                        "reviewed_node" (get-in dag ["nodes" 1])}
                       "exec-1" {:speculative true})
            id (get candidate "id")]
        (fixture/write-file! (artifact-path store id) "legacy output")
        (store/finish-attempt! system store id "done" {:artifacts {"result" "result.txt"}})
        (is (true? (get (speculation/promote! system store id) "promoted")))
        (is (re-matches #"[a-f0-9]{64}"
                        (get-in (store/load-manifest system store)
                                ["attempts" id "artifact_hashes" "result"])))))))

(defn- invoke-cli [system & args]
  (let [output (java.io.StringWriter.)
        errors (java.io.StringWriter.)
        code (binding [*out* output *err* errors]
               (cli/main (into ["adaptive"] args) system))]
    (is (= 0 code) (str errors))
    (when (zero? code) (json/read-str (str output)))))

(deftest ^:integration live-speculation-cli
  (when (= "1" (System/getenv "IMPL_DAG_OBS16_LIVE"))
    (with-run
      (fn [{:keys [system store revision dir]}]
        (let [assumption (start-producer! system store revision "input")
              assumptions-path (str dir "/assumptions.json")
              command ["/usr/bin/sh" "-ec"
                       (str "cat >/dev/null; set -- /inputs/*; "
                            "test \"$(cat \"$1\")\" = input; "
                            "if (printf changed > \"$1\") 2>/dev/null; then exit 9; fi; "
                            "printf '%s' candidate > /out/result; "
                            "printf '%s' '{\"artifacts\":{\"result\":\"result\"}}'")]
              _ (spit assumptions-path (json/write-str {"source" assumption}))
              candidate (invoke-cli system "speculate" "--out-dir" dir "--node" "consumer"
                                    "--assumptions" assumptions-path "--executor-argv"
                                    (json/write-str command))]
          (is (string? candidate))
          (when (string? candidate)
            (is (nil? (get-in (store/load-manifest system store) ["accepted" "consumer"])))
            (accept-producer! system store revision assumption)
            (is (= {"promoted" true "attempt_id" candidate}
                   (invoke-cli system "promote" "--out-dir" dir "--attempt" candidate)))
            (is (= "candidate" (slurp (str (store/attempt-dir store candidate) "/output/result"))))
            (is (= "input" (slurp (artifact-path store (get assumption "attempt_id")))))
            (is (= candidate (get-in (store/load-manifest system store) ["accepted" "consumer"])))
            (let [feature (json/read-str (slurp (str dir "/feature.json")))
                  status (json/read-str (slurp (str dir "/status.json")))]
              (is (= (get feature "id") (get (store/load-manifest system store) "feature_id")))
              (is (= candidate (get-in status ["nodes" "consumer" "attempt_id"]))))))))))
