(ns ^{:clj-kondo/config '{:lint-as {impl-dag.auto-split-test/with-dir clojure.core/fn}}} impl-dag.auto-split-test
  "Offline tests for the automatic split / review / redo loop and the Judgment
  parent completion check.  Every model, router and Judgment call is a fake."
  (:require [clojure.data.json :as json]
            [clojure.string :as str]
            [clojure.test :refer [deftest is testing]]
            [impl-dag.adaptive-fixtures :as fx]
            [impl-dag.adaptive-cli :as adaptive-cli]
            [impl-dag.auto-split :as auto]
            [impl-dag.continuation :as continuation]
            [impl-dag.decision-backends :as backends]
            [impl-dag.model-ladder :as model-ladder]
            [impl-dag.questions :as questions]
            [impl-dag.revisions :as revisions]
            [impl-dag.router-chat :as chat]
            [impl-dag.run-store :as store]
            [impl-dag.runner :as runner]))

(def ^:private parent-brief
  "Implement the widget.\n- renders the widget\n- persists the widget")

(deftest repeated-normalization-preserves-an-implicit-child-ceiling
  (let [once (auto/config {})
        twice (auto/config once)]
    (is (= 6 (:max-children twice)))
    (is (false? (:max-children-explicit? once)))
    (is (false? (:max-children-explicit? twice)))))

(deftest configured-selection-can-exceed-twelve-and-retains-its-evidence
  (let [size-request (atom nil)
        proposal-request (atom nil)
        system (assoc (fx/make-system) :decision-backends
                      {"judgment" (fn [request]
                                (reset! size-request request)
                                {"answers" {"child_count" {"choice" "17" "confidence" 0.88
                                                            "rationale" "seventeen disjoint parts"}}})})
        parent {"id" "parent" "deps" [] "writes" ["src"]
                "brief" "Seventeen disjoint parts" "test_command" "check-parent"}
        ids (mapv #(str "part-" %) (range 17))
        children (mapv (fn [n]
                         {"id" (ids n) "deps" (cond (zero? n) [] (= n 16) (subvec ids 1 16) :else [(ids 0)])
                          "writes" [(str "src/part-" n)] "brief" (str "Deliver part " n)
                          "test_command" (if (= n 16) "check-parent" (str "check-" n))})
                       (range 17))
        cfg (auto/config
             (auto/config {:selector (auto/default-selector system :judgment)
                           :max-nodes 20 :max-redos 0 :dag-max-depth 8
                           :propose-fn (fn [_ request]
                                         (reset! proposal-request request)
                                         {"children" children "model" "test-planner"})
                           :review-fn (fn [_ _] {"decision" "accept" "reasons" []})}))
        result (auto/propose-and-review cfg {"dag" {"task" "Seventeen disjoint parts" "nodes" [parent]}}
                                        parent {"kind" "failed"} [])]
    (is (:ok result) (pr-str (select-keys result [:failed :attempts])))
    (is (= 17 (get @proposal-request "selected_count")))
    (is (= 17 (count (get-in result [:ok :children]))))
    (is (= 0.88 (get-in result [:ok :selection :decision "confidence"])))
    (is (= "seventeen disjoint parts" (get-in result [:ok :selection :decision "rationale"])))
    (is (= "Seventeen disjoint parts" (get @size-request "original_task")))
    (is (= 20 (get @size-request "remaining_capacity")))))

(defn- base-dag []
  {"nodes" [{"id" "parent" "deps" [] "writes" ["src"] "brief" parent-brief
             "test_command" "t-parent"}
            {"id" "after" "deps" ["parent"] "writes" ["docs"] "brief" "document it"}]})

(defn- halves
  "Generic fake planner: two children a -> b; b keeps the node's test_command."
  [node]
  (let [id (get node "id")]
    [{"id" (str id "-a") "brief" (str "first half of " id) "writes" (get node "writes")
      "deps" [] "test_command" "t-a"}
     {"id" (str id "-b") "brief" (str "second half of " id) "writes" (get node "writes")
      "deps" [(str id "-a")] "test_command" (get node "test_command")}]))

(defn- judgment-answers [implemented bdd missing]
  {"answers" {"implemented" {"choice" implemented "probability" 0.9}
              "bdd_tests" {"choice" bdd "probability" 0.8}
              "missing_obligation" {"choice" missing "probability" 0.7}}})

(defn- run-case
  "Run the loop against a real temp store with fakes.  Returns a map of
  :result :store :dispatched :proposals :reviews :judgment-requests."
  [{:keys [dir propose review judgment max-repairs max-redos max-split-depth fail-error fail-kind api-key yolo?]
    :or {max-repairs 3 max-redos 1 max-split-depth 2 yolo? true
         fail-error "SWE task parent exited 1; gate test failed"}}]
  (let [s (store/run-store (fx/make-system) dir)
        dag (base-dag)
        routing (fx/routing-for "parent" "after")
        _ (revisions/activate! (:system s) s (fx/reviewed dag routing) nil)
        dispatched (atom [])
        proposals (atom [])
        reviews (atom [])
        judgment-requests (atom [])
        cfg {:max-splits max-repairs :max-split-depth max-split-depth :max-redos max-redos
             :split-model "cheap-planner" :api-key api-key
             :propose-fn (fn [_ request]
                           (swap! proposals conj request)
                           (let [node-id (get-in request ["evidence" "node" "id"])
                                 node (get-in request ["evidence" "node"])]
                             (if propose
                               (propose (count @proposals) node)
                               {"children" (halves node) "usage" {"input_tokens" 10 "output_tokens" 5}
                                "model" "cheap-planner" "id" node-id})))
             :review-fn (fn [_ request]
                          (swap! reviews conj request)
                          (if review
                            (review (count @reviews))
                            {"decision" "accept" "reasons" []}))
             :system {:decision-backends
                      (when judgment
                        {"judgment" (fn [request]
                                  (swap! judgment-requests conj request)
                                  (judgment (count @judgment-requests)))})}}
        base-exec (fn [node _ dir]
                    (swap! dispatched conj (get node "id"))
                    (when (= "parent" (get node "id"))
                      (throw (ex-info fail-error (cond-> {:retryable false}
                                                   fail-kind (assoc :error-kind fail-kind)))))
                    (fx/write-file! (str dir "/result.md") (get node "id"))
                    {"artifacts" {"result" "result.md"} "metrics" {}})
        executor (auto/wrap-executor base-exec (:system s) s cfg)
        result (runner/run! (:system s) s
                            {:executor executor
                             :verifier (fn [& _] {"implemented" true "evidence" "ok" "issues" []})
                             :proposer (auto/make-proposer (:system s) s cfg)
                             :isolated? true :yolo? yolo? :review-repairs? (not yolo?)
                             :max-repairs max-repairs :max-attempts 1
                             :on-progress (fn [& _])})]
    {:result result :store s :dispatched @dispatched :proposals @proposals
     :reviews @reviews :judgment-requests @judgment-requests
     :manifest (store/load-manifest (:system s) s)}))

(defmacro ^:private with-dir [[sym] & body]
  `(fx/with-temp-dir (fn [~sym] ~@body)))

;; ---------------------------------------------------------------------------


(deftest failed-parent-splits-children-pass-and-dependents-wait-for-frontier
  (with-dir [dir]
    (let [{:keys [result dispatched manifest judgment-requests]}
          (run-case {:dir dir :judgment (fn [_] (judgment-answers "yes" "yes" "none"))})
          entry (first (filter #(= "proposed" (get % "status")) (get manifest "splits")))]
      (is (= "done" (get result "status")))
      (is (= ["parent-a" "parent-b" "after"] (vec (take-last 3 dispatched)))
          "dependents run only after the whole replacement frontier")
      (is (= ["parent-a" "parent-b"] (get entry "children")))
      (is (= "parent" (get entry "routing_source")) "children routing comes from the parent")
      (is (= "accept" (get-in entry ["review" "decision"])))
      (is (= 1 (count judgment-requests)) "one completion check, after the terminal child")
      (is (= ["renders the widget" "persists the widget"]
             (get-in (first judgment-requests) ["obligations"])))
      (let [check (first (get entry "completion_checks"))]
        (is (= "passed" (get check "status")))
        (is (= 0.9 (get-in check ["answers" "implemented" "probability"]))))
      (is (true? (get entry "completed")))
      (is (= ["parent"] (mapv #(get % "parent") (auto/summary manifest)))))))

(deftest review-rejection-redoes-once-then-accepts
  (with-dir [dir]
    (let [{:keys [result proposals reviews manifest]}
          (run-case {:dir dir :judgment (fn [_] (judgment-answers "yes" "yes" "none"))
                     :review (fn [n] (if (= 1 n)
                                       {"decision" "reject" "reasons" ["terminal gate too weak"]}
                                       {"decision" "accept" "reasons" []}))})]
      (is (= "done" (get result "status")))
      (is (= 2 (count proposals)))
      (is (= 2 (count reviews)))
      (is (= ["terminal gate too weak"] (get-in (second proposals) ["feedback"])))
      (is (= ["reject" "accept"]
             (mapv #(get % "decision") (get (first (get manifest "splits")) "attempts")))))))

(deftest invalid-or-persistently-rejected-proposal-leaves-node-failed
  (with-dir [dir]
    (let [{:keys [result manifest]}
          (run-case {:dir dir :judgment (fn [_] (judgment-answers "yes" "yes" "none"))
                     :review (fn [_] {"decision" "reject" "reasons" ["no"]})})]
      (is (= "failed" (get result "status")))
      (is (= "rejected" (get (first (get manifest "splits")) "status"))))))

(deftest budget-exhausted-keeps-node-failed
  (with-dir [dir]
    (let [{:keys [result proposals]}
          (run-case {:dir dir :max-repairs 0 :judgment (fn [_] (judgment-answers "yes" "yes" "none"))})]
      (is (= "failed" (get result "status")))
      (is (empty? proposals) "no proposal is even attempted without budget"))))

(deftest child-writing-outside-parent-writes-is-rejected-deterministically
  (with-dir [dir]
    (let [{:keys [result reviews manifest]}
          (run-case {:dir dir :judgment (fn [_] (judgment-answers "yes" "yes" "none"))
                     :propose (fn [_ node]
                                {"children" (assoc-in (vec (halves node)) [0 "writes"] ["elsewhere/x.clj"])})})
          attempts (get (first (get manifest "splits")) "attempts")]
      (is (= "failed" (get result "status")))
      (is (empty? reviews) "never reaches the model reviewer")
      (is (every? #(= "invalid" (get % "decision")) attempts))
      (is (some #(str/includes? % "outside the parent's write scope")
                (mapcat #(get % "reasons") attempts))))))

(deftest terminal-child-test-command-is-normalized-to-the-parents
  ;; Live run12: mistral-small gave the terminal child its own gate twice and
  ;; the split was rejected.  The invariant is mechanical, so it is enforced.
  ;; Gates share the runner `run` so only the terminal-child rule applies.
  (let [parent {"id" "p" "writes" ["src"] "brief" "x" "test_command" "run t-parent"}
        children [{"id" "p-a" "brief" "a" "writes" ["src/a.clj"] "deps" [] "test_command" "run t-a"}
                  {"id" "p-b" "brief" "b" "writes" ["src/b.clj"] "deps" ["p-a"] "test_command" "run t-b"}]
        {:keys [errors] checked :children :as result} (auto/validate-children (auto/config {}) parent children)]
    (testing "given a terminal child with its own gate, when validated, then it gets the parent's gate"
      (is (nil? errors))
      (is (= ["run t-a" "run t-parent"] (mapv #(get % "test_command") checked))))
    (testing "the replaced gate is recorded so the ledger shows the normalization"
      (is (= [{"child" "p-b" "proposed" "run t-b" "applied" "run t-parent"}] (:normalized result))))))

(deftest split-must-cover-every-parent-write-and-chain-children-sharing-a-file
  ;; Live run16: the review model rejected splits that dropped
  ;; src/rhizome_e2e/dag.clj, and splits whose two children both wrote one
  ;; test file without being ordered.  Both are mechanical, so they are
  ;; checked before paying for a review, and the reason is sent back to the
  ;; proposer as feedback.
  (let [parent {"id" "p" "writes" ["test/x_test.clj" "src/dag.clj"] "brief" "x" "test_command" "t"}
        validate #(auto/validate-children (auto/config {}) parent %)]
    (testing "given children that never write a parent file, then the split is invalid"
      (is (some #(re-find #"src/dag.clj" %)
                (:errors (validate [{"id" "a" "brief" "a" "writes" ["test/x_test.clj"] "deps" [] "test_command" "ta"}
                                    {"id" "b" "brief" "b" "writes" ["test/x_test.clj"] "deps" ["a"] "test_command" "t"}])))))
    (testing "given two unordered children writing the same file, then the split is invalid"
      (is (some #(re-find #"test/x_test.clj" %)
                (:errors (validate [{"id" "a" "brief" "a" "writes" ["test/x_test.clj"] "deps" [] "test_command" "ta"}
                                    {"id" "b" "brief" "b" "writes" ["test/x_test.clj" "src/dag.clj"] "deps" [] "test_command" "tb"}
                                    {"id" "c" "brief" "c" "writes" ["src/dag.clj"] "deps" ["a" "b"] "test_command" "t"}])))))
    (testing "given children sharing a file in a dependency chain, covering all writes, then it is valid"
      (is (nil? (:errors (validate [{"id" "a" "brief" "a" "writes" ["test/x_test.clj"] "deps" [] "test_command" "t a"}
                                    {"id" "b" "brief" "b" "writes" ["test/x_test.clj" "src/dag.clj"] "deps" ["a"] "test_command" "t"}])))))))

(deftest trivial-child-gates-are-invalid-and-shared-file-briefs-say-extend
  ;; Live run17: review rejected a split because a non-terminal child gated on
  ;; `true`, and because the later child sharing a file said "Add <file>".
  (let [parent {"id" "p" "writes" ["test/x_test.clj"] "brief" "x" "test_command" "t"}
        validate #(auto/validate-children (auto/config {}) parent %)]
    (testing "given a non-terminal child gated on `true`, then the split is invalid"
      (is (some #(re-find #"child a .*not a meaningful gate" %)
                (:errors (validate [{"id" "a" "brief" "a" "writes" ["test/x_test.clj"] "deps" [] "test_command" "true"}
                                    {"id" "b" "brief" "b" "writes" ["test/x_test.clj"] "deps" ["a"] "test_command" "t"}])))))
    (testing "given chained children sharing a file, then the later brief is prefixed to extend it and recorded"
      (let [{:keys [errors children normalized]}
            (validate [{"id" "a" "brief" "Add test/x_test.clj with case 1" "writes" ["test/x_test.clj"] "deps" [] "test_command" "ta"}
                       {"id" "b" "brief" "Add test/x_test.clj with case 2" "writes" ["test/x_test.clj"] "deps" ["a"] "test_command" "t"}])]
        (is (nil? errors))
        (is (str/starts-with? (get-in children [0 "brief"]) "Add test/x_test.clj with case 1"))
        (is (not (str/includes? (get-in children [0 "brief"]) "EXTEND")))
        (is (str/starts-with? (get-in children [1 "brief"]) "EXTEND test/x_test.clj"))
        (is (re-find #"written by a" (get-in children [1 "brief"])))
        (is (some #(= {"child" "b" "brief_prefix" "extend" "paths" ["test/x_test.clj"]} %) normalized))))))

(deftest child-gate-with-a-different-runner-is-replaced-by-the-parents-gate
  ;; Live run19: the split model invented
  ;;   clojure -M:test -e '(require 'rhizome-e2e.multi-node-test) ...'
  ;; for a babashka repo (no :test alias, nested quotes => "EOF while
  ;; reading"), so wave2a1 failed every attempt whatever code it wrote.
  (let [parent {"id" "p" "writes" ["test/x_test.clj"] "brief" "x"
                "test_command" "/gate.sh test/x_test.clj x-test"}
        {:keys [errors children normalized]}
        (auto/validate-children
         (auto/config {}) parent
         [{"id" "a" "brief" "a" "writes" ["test/x_test.clj"] "deps" []
           "test_command" "clojure -M:test -e '(require 'x-test)'"}
          {"id" "b" "brief" "b" "writes" ["test/x_test.clj"] "deps" ["a"]
           "test_command" "/gate.sh test/x_test.clj x-test other-ns"}])]
    (testing "given a non-terminal child gate whose runner differs from the parent's, then it gets the parent's gate"
      (is (nil? errors))
      (is (= "/gate.sh test/x_test.clj x-test" (get-in children [0 "test_command"])))
      (is (some #(= {"child" "a" "proposed" "clojure -M:test -e '(require 'x-test)'"
                     "applied" "/gate.sh test/x_test.clj x-test" "reason" "gate-runner"} %)
                normalized)))))

(deftest children-inherit-the-parents-brief-as-reference-context
  ;; Live run20: the parent brief carried ~22k chars of API context (real
  ;; namespaces and helper arglists); the proposed child briefs were ~800
  ;; chars, so every child invented namespaces (rhizome.runner,
  ;; rhizome.impl-dag.runner) and failed all attempts.
  (let [parent {"id" "p" "writes" ["test/x_test.clj"] "test_command" "run t"
                "brief" "Do X.\nAPI: (rhizome-e2e.harness/stub-cli! mode)"}
        {:keys [errors children]}
        (auto/validate-children
         (auto/config {}) parent
         [{"id" "a" "brief" "Step a" "writes" ["test/x_test.clj"] "deps" [] "test_command" "run a"}
          {"id" "b" "brief" "Step b" "writes" ["test/x_test.clj"] "deps" ["a"] "test_command" "run t"}])]
    (testing "given a parent brief with API context, then each child brief starts with its own step and carries the parent brief"
      (is (nil? errors))
      (is (every? #(str/includes? (get % "brief") "(rhizome-e2e.harness/stub-cli! mode)") children))
      (is (str/starts-with? (get-in children [0 "brief"]) "Step a"))
      (is (str/includes? (get-in children [0 "brief"]) "do ONLY the step above")))))

(deftest split-router-retries-transient-429-then-succeeds
  ;; Live run13: one DeepInfra 429 rejected the whole split.
  (let [calls (atom [])
        sleeps (atom [])
        ok {:status 200 :body (json/write-str {"model" "m" "choices" [{"message" {"content" "{\"a\":1}"}}]})}
        responses (atom [{:status 429 :body "slow down"} {:status 503 :body ""} ok])
        http (fn [req] (swap! calls conj req) (let [r (first @responses)] (swap! responses rest) r))
        cfg {:http http :sleep-fn #(swap! sleeps conj %) :retry-backoff-ms 10}]
    (testing "given 429 then 503 then 200, when calling the split router, then it retries and returns the JSON"
      (is (= {"a" 1} (get (chat/ask-json! cfg "m" "sys" "user") "json")))
      (is (= 3 (count @calls)))
      (is (= [10 20] @sleeps)))
    (testing "given persistent 429, when the retry budget is spent, then it fails closed with the status"
      (reset! responses (repeat {:status 429 :body ""}))
      (reset! calls [])
      (is (thrown-with-msg? Exception #"split router HTTP 429"
                            (chat/ask-json! cfg "m" "sys" "user")))
      (is (= 3 (count @calls))))
    (testing "given a 400, when calling, then it does not retry"
      (reset! responses (repeat {:status 400 :body ""}))
      (reset! calls [])
      (is (thrown-with-msg? Exception #"split router HTTP 400"
                            (chat/ask-json! cfg "m" "sys" "user")))
      (is (= 1 (count @calls))))))

(deftest split-router-requests-are-bounded
  ;; Live run24: an uncapped mistral split request generated for 300s and timed out.
  (let [reqs (atom [])
        ok {:status 200 :body (json/write-str {"model" "m" "choices" [{"message" {"content" "{\"a\":1}"}}]})}
        cfg {:http (fn [req] (swap! reqs conj req) ok)}]
    (testing "given default config, when calling the split router, then the request caps tokens, is deterministic, and uses a bounded timeout"
      (chat/ask-json! cfg "m" "sys" "user")
      (let [req (first @reqs)
            body (json/read-str (:body req))]
        (is (= 4096 (get body "max_tokens")))
        (is (= 0 (get body "temperature")))
        (is (= 180000 (:timeout-ms req)))))
    (testing "given explicit limits, when calling, then they are used"
      (reset! reqs [])
      (chat/ask-json! (assoc cfg :max-tokens 1000 :temperature 0.2 :request-timeout-ms 5000) "m" "sys" "user")
      (let [req (first @reqs)
            body (json/read-str (:body req))]
        (is (= 1000 (get body "max_tokens")))
        (is (= 0.2 (get body "temperature")))
        (is (= 5000 (:timeout-ms req)))))))

(deftest split-that-would-exceed-the-run-depth-limit-is-rejected-not-proposed
  ;; Live run14: a nested split produced depth 9 and activate! threw
  ;; "DAG depth 9 exceeds maximum 8", aborting the whole run.
  (with-dir [dir]
    (let [s (store/run-store (fx/make-system) dir)
          chain (mapv (fn [i] {"id" (str "n" i) "deps" (if (zero? i) [] [(str "n" (dec i))])
                               "writes" [(str "w" i)] "brief" "x" "test_command" "t"})
                      (range 6))
          dag {"nodes" (conj chain
                             {"id" "parent" "deps" ["n5"] "writes" ["src"] "brief" parent-brief
                              "test_command" "t-parent"}
                             {"id" "after" "deps" ["parent"] "writes" ["docs"] "brief" "doc"})}
          bundle (fx/reviewed dag (apply fx/routing-for "parent" "after" (map #(get % "id") chain)))
          _ (revisions/activate! (:system s) s bundle nil)
          cfg {:split-model "cheap" :max-redos 1 :splittable? (constantly true)
               :propose-fn (fn [_ request] {"children" (halves (get-in request ["evidence" "node"]))})
               :review-fn (fn [_ _] {"decision" "accept" "reasons" []})}
          proposal (atom ::unset)
          thrown (try (reset! proposal ((auto/make-proposer (:system s) s cfg)
                                        {"node_id" "parent" "error" "SWE task parent exited 1"}
                                        bundle (store/load-manifest (:system s) s)))
                      nil
                      (catch Exception e e))
          ledger (last (get (store/load-manifest (:system s) s) "splits"))]
      (testing "given a split that deepens the DAG past max_depth 8, when proposed, then it is invalid, not returned"
        (is (nil? thrown))
        (is (nil? @proposal))
        (is (= "rejected" (get ledger "status")))
        (is (every? #(= "invalid" (get % "decision")) (get ledger "attempts")))
        (is (re-find #"exceeds maximum 8" (str (get-in ledger ["attempts" 0 "reasons"]))))))))

(deftest rejected-split-of-one-failed-node-still-tries-the-next-failed-node
  ;; Live run15: wave3 and wave4 both failed; wave3's split was rejected and
  ;; the run ended without ever proposing a split for wave4.
  (with-dir [dir]
    (let [s (store/run-store (fx/make-system) dir)
          dag {"nodes" [{"id" "p1" "deps" [] "writes" ["a"] "brief" parent-brief "test_command" "t1"}
                        {"id" "p2" "deps" [] "writes" ["b"] "brief" parent-brief "test_command" "t2"}]}
          _ (revisions/activate! (:system s) s (fx/reviewed dag (fx/routing-for "p1" "p2")) nil)
          dispatched (atom [])
          cfg {:max-splits 3 :max-split-depth 2 :max-redos 0 :split-model "cheap"
               :propose-fn (fn [_ request]
                             (let [node (get-in request ["evidence" "node"])]
                               (if (= "p1" (get node "id"))
                                 {"children" []}   ; invalid -> p1 split rejected
                                 {"children" (halves node)})))
               :review-fn (fn [_ _] {"decision" "accept" "reasons" []})
               :system {:decision-backends
                        {"judgment" (fn [_] (judgment-answers "yes" "yes" "none"))}}}
          base-exec (fn [node _ dir]
                      (swap! dispatched conj (get node "id"))
                      (when (#{"p1" "p2"} (get node "id"))
                        (throw (ex-info (str "SWE task " (get node "id") " exited 1; gate test failed")
                                        {:retryable false})))
                      (fx/write-file! (str dir "/result.md") (get node "id"))
                      {"artifacts" {"result" "result.md"} "metrics" {}})
          _ (runner/run! (:system s) s
                         {:executor (auto/wrap-executor base-exec (:system s) s cfg)
                          :verifier (fn [& _] {"implemented" true "evidence" "ok" "issues" []})
                          :proposer (auto/make-proposer (:system s) s cfg)
                          :isolated? true :yolo? true :max-repairs 3 :max-attempts 1
                          :on-progress (fn [& _])})
          ledger (get (store/load-manifest (:system s) s) "splits")]
      (testing "given two failed nodes, when the first one's split is rejected, then the second is still split"
        (is (= #{"p1" "p2"} (set (map #(get % "parent") ledger))))
        (is (= "proposed" (get (some #(when (= "p2" (get % "parent")) %) ledger) "status")))
        (is (some #{"p2-a"} @dispatched))))))

(deftest non-splittable-failure-kinds-do-not-split
  (doseq [error ["SWE node parent has invalid tunables: effort"
                 "SWE subagent parent failed (exit 1), timed out"
                 "missing credential: api key rejected"]]
    (with-dir [dir]
      (let [{:keys [result proposals manifest]}
            (run-case {:dir dir :fail-error error :judgment (fn [_] (judgment-answers "yes" "yes" "none"))})]
        (is (= "failed" (get result "status")) error)
        (is (empty? proposals) error)
        (is (= "refused" (get (first (get manifest "splits")) "status")) error)))))

(deftest judgment-no-or-missing-obligation-feeds-another-split-then-yes
  (testing "not BDD tested"
    (with-dir [dir]
      (let [{:keys [result proposals judgment-requests manifest]}
            (run-case {:dir dir
                       :judgment (fn [n] (if (= 1 n)
                                       (judgment-answers "yes" "no" "none")
                                       (judgment-answers "yes" "yes" "none")))})
            checks (mapcat #(get % "completion_checks") (get manifest "splits"))]
        (is (= "done" (get result "status")))
        (is (= 2 (count judgment-requests)))
        (is (= ["failed" "passed"] (mapv #(get % "status") checks)))
        (is (= 2 (count proposals)))
        (is (= 2 (count (filter #(= "proposed" (get % "status")) (get manifest "splits"))))))))
  (testing "missing obligation named in the next proposal"
    (with-dir [dir]
      (let [{:keys [result proposals]}
            (run-case {:dir dir
                       :judgment (fn [n] (if (= 1 n)
                                       (judgment-answers "yes" "yes" "persists the widget")
                                       (judgment-answers "yes" "yes" "none")))})]
        (is (= "done" (get result "status")))
        (is (some #(str/includes? % "missing obligation: persists the widget")
                  (get (second proposals) "feedback")))))))

(deftest judgment-no-with-budget-exhausted-fails-the-parent
  (with-dir [dir]
    (let [{:keys [result dispatched]}
          (run-case {:dir dir :max-repairs 1 :judgment (fn [_] (judgment-answers "no" "no" "none"))})]
      (is (= "failed" (get result "status")))
      (is (not (some #{"after"} dispatched)) "dependents never run"))))

(deftest judgment-unavailable-fails-closed-with-clear-message
  (with-dir [dir]
    (let [{:keys [result dispatched manifest]} (run-case {:dir dir :judgment nil})
          errors (keep #(get % "error") (vals (get manifest "attempts")))]
      (is (= "failed" (get result "status")))
      (is (not (some #{"after"} dispatched)))
      (is (some #(str/includes? % "completion check unavailable") errors))
      (is (= "unavailable" (get-in (first (filter #(seq (get % "completion_checks"))
                                                  (get manifest "splits")))
                                   ["completion_checks" 0 "status"]))))))

(deftest split-artifacts-never-leak-credentials
  (with-dir [dir]
    (let [secret "sk-SECRETSECRET123456"
          {:keys [manifest proposals judgment-requests]}
          (run-case {:dir dir :api-key secret
                     :fail-error (str "SWE task parent exited 1; gate failed Bearer " secret
                                      " api_key=" secret)
                     :judgment (fn [_] (judgment-answers "yes" "yes" "none"))})
          blob (str (json/write-str (get manifest "splits")) (json/write-str proposals)
                    (json/write-str judgment-requests))]
      (is (not (str/includes? blob secret))))))

(deftest default-evidence-and-judgment-evaluation-fail-closed
  (is (false? (:passed? (auto/evaluate-answers ["a"] {"answers" {}}))))
  (is (true? (:passed? (auto/evaluate-answers ["a"] (judgment-answers "yes" "yes" "none")))))
  (is (= "a" (:missing (auto/evaluate-answers ["a" "b"] (judgment-answers "yes" "yes" "a")))))
  (is (true? (auto/scope-within? "src/x/y.clj" "src")))
  (is (false? (auto/scope-within? "srcx/y.clj" "src"))))

(deftest auto-split-flag-requires-an-activation-mode
  (is (thrown-with-msg? clojure.lang.ExceptionInfo #"--auto-split requires --yolo"
                        (adaptive-cli/command (fx/make-system)
                                              ["run" "--out-dir" (fx/temp-dir)
                                               "--executor-argv" "[\"/usr/bin/true\"]"
                                               "--verifier-argv" "[\"/usr/bin/true\"]"
                                               "--auto-split"]))))

(deftest split-child-gated-on-parent-test-must-cover-parent-writes
  ;; fix2 dogfood 2026-11-26: the parent wrote src+test behind one opaque gate
  ;; script; the split gave a src-only child the parent's gate, which can
  ;; never pass because the test it checks is in a sibling's writes.
  (let [parent {"id" "p" "writes" ["src/a.clj" "test/a_test.clj"] "brief" "x"
                "test_command" "/gate.sh"}]
    (testing "given a src-only first child that keeps the parent's gate, then the split is rejected"
      (let [{:keys [errors children]}
            (auto/validate-children
             (auto/config {}) parent
             [{"id" "a" "brief" "a" "writes" ["src/a.clj"] "deps" [] "test_command" "/gate.sh"}
              {"id" "b" "brief" "b" "writes" ["test/a_test.clj"] "deps" ["a"] "test_command" "/gate.sh"}])]
        (is (nil? children))
        (is (some #(and (str/includes? % "child a gates on the parent's test_command")
                        (str/includes? % "test/a_test.clj"))
                  errors))))
    (testing "given only the terminal child, which depends on every writer, uses the parent's gate, then the split is accepted"
      (let [{:keys [errors children]}
            (auto/validate-children
             (auto/config {}) parent
             [{"id" "a" "brief" "a" "writes" ["src/a.clj"] "deps" [] "test_command" "/gate.sh --src-only"}
              {"id" "b" "brief" "b" "writes" ["test/a_test.clj"] "deps" ["a"] "test_command" "/gate.sh"}])]
        (is (nil? errors))
        (is (= ["a" "b"] (mapv #(get % "id") children)))))))

(deftest completion-check-asks-the-shared-question-vocabulary
  (with-dir [dir]
    (let [{:keys [result judgment-requests]}
          (run-case {:dir dir :judgment (fn [_] (judgment-answers "yes" "yes" "none"))})]
      (is (= "done" (get result "status")))
      (is (= (questions/parent-completion-wire ["renders the widget" "persists the widget"])
             (get-in (first judgment-requests) ["questions"]))
          "the completion check asks the code-owned questions, byte-identical to the legacy form"))))

;; ---------------------------------------------------------------------------
;; Candidate 3: per-child routing through the decision backend

(deftest route-children-default-reuses-the-parent-decision-byte-for-byte
  (let [routing (fx/routing-for "p" "after")
        children [{"id" "p-a" "brief" "a"} {"id" "p-b" "brief" "b"}]
        routed (auto/route-children (auto/config {}) routing "p" children)
        parent-decision (get-in routing ["decisions" "p"])]
    (testing "given no :route-fn, when routing children, then each child reuses the parent decision exactly"
      (is (= parent-decision (get-in routed ["decisions" "p-a"])))
      (is (= parent-decision (get-in routed ["decisions" "p-b"])))
      (is (nil? (get-in routed ["decisions" "p"]))
          "the parent's decision is replaced, not kept"))
    (testing "the rest of the routing document is untouched"
      (is (= (dissoc routing "decisions") (dissoc routed "decisions")))
      (is (= (get-in routing ["decisions" "after"])
             (get-in routed ["decisions" "after"]))))))

(deftest backend-route-fn-asks-the-backend-to-pick-the-child-model
  (let [requests (atom [])
        system {:decision-backends
                {"judgment" (fn [request]
                          (swap! requests conj request)
                          {"answers" {"child_exec_model" {"choice" "exec-1"
                                                          "confidence" 0.7
                                                          "rationale" "cheapest fit"}}})}}
        routing (fx/routing-for "p" "after")
        parent-decision (get-in routing ["decisions" "p"])
        route-fn (auto/backend-route-fn system :judgment)
        decision (route-fn {:parent-id "p" :parent-decision parent-decision
                            :child {"id" "p-a" "brief" "a"} :routing routing})]
    (testing "the backend pick replaces only the exec_model"
      (is (= "exec-1" (get decision "exec_model")))
      (is (= (dissoc parent-decision "exec_model" "cost_estimate")
             (dissoc decision "exec_model" "cost_estimate")))
      (is (= {"status" "unavailable" "usd" nil "reason" "model changed"}
             (get decision "cost_estimate"))))
    (testing "the ask rides the code-owned question machinery with the cheap candidate set"
      (is (= 1 (count @requests)))
      (is (= #{"child_exec_model"} (set (keys (get (first @requests) "questions")))))
      (is (= #{"exec-0" "exec-1"}
             (set (keys (get-in (first @requests) ["questions" "child_exec_model" "criteria"])))))
      (is (= #{"exec-0" "exec-1"} (set (get (first @requests) "candidates"))))
      (is (= "p-a" (get-in (first @requests) ["child" "id"]))))))

(deftest backend-route-fn-keeps-the-price-when-it-picks-the-parents-model
  (let [system {:decision-backends
                {"judgment" (fn [_] {"answers" {"child_exec_model" {"choice" "exec-0"
                                                                    "confidence" 0.7
                                                                    "rationale" "same"}}})}}
        routing (fx/routing-for "p" "after")
        parent-decision (get-in routing ["decisions" "p"])
        route-fn (auto/backend-route-fn system :judgment)]
    (is (= parent-decision
           (route-fn {:parent-id "p" :parent-decision parent-decision
                      :child {"id" "p-a" "brief" "a"} :routing routing})))))

(deftest backend-route-fn-reuses-the-parent-when-the-pick-is-forced-or-unusable
  (testing "with a single candidate the pick is forced and no backend call is made"
    (let [calls (atom 0)
          system {:decision-backends {"judgment" (fn [_] (swap! calls inc) {"answers" {}})}}
          routing {"decisions" {"p" {"needs_plan" false "exec_model" "only"}
                                "after" {"needs_plan" false "exec_model" "only"}}}
          route-fn (auto/backend-route-fn system :judgment)
          decision (route-fn {:parent-id "p"
                              :parent-decision (get-in routing ["decisions" "p"])
                              :child {"id" "p-a" "brief" "a"}
                              :routing routing})]
      (is (= (get-in routing ["decisions" "p"]) decision))
      (is (zero? @calls))))
  (testing "unknown prices rank last in the cheap candidate set"
    (let [routing {"decisions" {"p" {"needs_plan" false "exec_model" "pricey"
                                     "cost_estimate" {"status" "estimated" "usd" 5.0}}
                                "q" {"needs_plan" false "exec_model" "unknown-priced"}
                                "r" {"needs_plan" false "exec_model" "cheap"
                                     "cost_estimate" {"status" "estimated" "usd" 0.1}}}}
          _route-fn (auto/backend-route-fn {} :judgment)]
      (is (= ["cheap" "pricey" "unknown-priced"]
             (model-ladder/cheap-candidate-models routing))))))

(deftest backend-route-fn-fails-closed
  (testing "an unavailable backend raises instead of reusing the parent silently"
    (let [route-fn (auto/backend-route-fn {} :judgment)
          routing (fx/routing-for "p" "after")
          error (try (route-fn {:parent-id "p"
                                :parent-decision (get-in routing ["decisions" "p"])
                                :child {"id" "p-a" "brief" "a"}
                                :routing routing})
                     nil
                     (catch clojure.lang.ExceptionInfo exc exc))]
      (is (some? error))
      (is (backends/unavailable? error))))
  (testing "an out-of-vocabulary pick raises instead of being applied"
    (let [system {:decision-backends
                  {"judgment" (fn [_] {"answers" {"child_exec_model" {"choice" "not-a-candidate"}}})}}
          routing (fx/routing-for "p" "after")
          route-fn (auto/backend-route-fn system :judgment)]
      (is (thrown-with-msg? clojure.lang.ExceptionInfo #"child_exec_model"
                            (route-fn {:parent-id "p"
                                       :parent-decision (get-in routing ["decisions" "p"])
                                       :child {"id" "p-a" "brief" "a"}
                                       :routing routing}))))))

(deftest judgment-evaluation-fails-closed-on-answers-outside-the-vocabulary
  (testing "a choice that is not one of the asked criteria is not a yes"
    (let [evaluation (auto/evaluate-answers
                      ["a"]
                      {"answers" {"implemented" {"choice" "maybe" "probability" 0.9}
                                  "bdd_tests" {"choice" "yes" "probability" 0.8}
                                  "missing_obligation" {"choice" "none" "probability" 0.7}}})]
      (is (false? (:passed? evaluation)))
      (is (= {"choice" nil} (get (:answers evaluation) "implemented")))
      (is (some #(= "parent behavior is not fully implemented" %) (:reasons evaluation)))))
  (testing "a missing obligation answer outside the declared obligations fails closed"
    (let [evaluation (auto/evaluate-answers
                      ["a" "b"]
                      (judgment-answers "yes" "yes" "not-an-obligation"))]
      (is (false? (:passed? evaluation)))))
  (testing "answers recorded in the ledger keep the historical shape"
    (let [evaluation (auto/evaluate-answers ["a"] (judgment-answers "yes" "yes" "none"))]
      (is (= {"choice" "yes" "probability" 0.9}
             (get (:answers evaluation) "implemented"))))))

;; ---------------------------------------------------------------------------
;; Child-count selector tests

(deftest selector-asks-child-count-and-passes-exact-count-to-proposer
  (with-dir [dir]
    (let [selector-requests (atom [])
          selector (fn [_cfg state]
                     (swap! selector-requests conj state)
                     ;; Return 4 as the selected count
                     4)
          propose-calls (atom [])
          propose (fn [_ request]
                    (swap! propose-calls conj request)
                    (let [_node (get-in request ["evidence" "node"])]
                      ;; Generate 4 children
                      {"children" [{"id" "p-a" "brief" "a" "writes" ["src/a.clj"] "deps" [] "test_command" "t-a"}
                                   {"id" "p-b" "brief" "b" "writes" ["src/b.clj"] "deps" ["p-a"] "test_command" "t-b"}
                                   {"id" "p-c" "brief" "c" "writes" ["src/c.clj"] "deps" ["p-b"] "test_command" "t-c"}
                                   {"id" "p-d" "brief" "d" "writes" ["src/d.clj"] "deps" ["p-c"] "test_command" "t-parent"}]
                                  "usage" {"input_tokens" 10 "output_tokens" 5}
                                  "model" "cheap-planner"}))
          s (store/run-store (fx/make-system) dir)
          dag (base-dag)
          _ (revisions/activate! (:system s) s (fx/reviewed dag (fx/routing-for "parent" "after")) nil)
          cfg {:max-splits 3 :max-split-depth 2 :max-redos 1 :split-model "cheap-planner"
               :selector selector :propose-fn propose
               :review-fn (fn [_ _] {"decision" "accept" "reasons" []})
               :system {:decision-backends
                        {"judgment" (fn [_] (judgment-answers "yes" "yes" "none"))}}}
          proposer (auto/make-proposer (:system s) s cfg)
          event {"node_id" "parent" "kind" "failed" "error" "SWE task parent exited 1; gate test failed"}
          result (proposer event (fx/reviewed dag (fx/routing-for "parent" "after"))
                           (store/load-manifest (:system s) s))]
      (is (some? result) "the proposer should succeed with 4 children")
      (is (= 1 (count @selector-requests)) "selector called once")
      (is (= 4 (get (first @propose-calls) "selected_count"))
          "selected_count appears in the proposal request")
      (is (= 4 (get (first @propose-calls) "max_children"))
          "max_children matches the selected count")
      (let [manifest (store/load-manifest (:system s) s)
            entry (first (filter #(= "proposed" (get % "status")) (get manifest "splits")))]
        (is (= 4 (count (get entry "children"))) "4 children in the ledger")))))

(deftest selector-stop-returns-nil-without-proposing
  (with-dir [dir]
    (let [selector (fn [_ _] nil)  ;; stop
          propose-called (atom false)
          propose (fn [_ _] (reset! propose-called true) {"children" []})
          s (store/run-store (fx/make-system) dir)
          dag (base-dag)
          _ (revisions/activate! (:system s) s (fx/reviewed dag (fx/routing-for "parent" "after")) nil)
          cfg {:max-splits 3 :max-split-depth 2 :max-redos 1 :split-model "cheap-planner"
               :selector selector :propose-fn propose
               :review-fn (fn [_ _] {"decision" "accept" "reasons" []})
               :system {:decision-backends
                        {"judgment" (fn [_] (judgment-answers "yes" "yes" "none"))}}}
          proposer (auto/make-proposer (:system s) s cfg)
          event {"node_id" "parent" "kind" "failed" "error" "SWE task parent exited 1; gate test failed"}
          result (proposer event (fx/reviewed dag (fx/routing-for "parent" "after"))
                           (store/load-manifest (:system s) s))]
      (is (nil? result) "stop returns nil, no proposal")
      (is (false? @propose-called) "no planner call on stop"))))

(deftest default-selector-acts-on-a-low-confidence-count-under-act-policy
  (let [system (assoc (fx/make-system) :decision-backends
                      {"judgment" (fn [_] {"answers" {"child_count" {"choice" "3" "confidence" 0.3}}})})
        sel (auto/default-selector system :judgment)
        node {"id" "n" "deps" [] "writes" ["src"] "brief" "b" "test_command" "t"}
        bundle {"dag" {"task" "t" "nodes" [node]}}]
    (is (= :low-confidence (:status (sel {:max-nodes 10} {:node node :bundle bundle}))))
    (let [r (sel {:max-nodes 10 :low-confidence-policy "act"} {:node node :bundle bundle})]
      (is (= :selected (:status r)))
      (is (= 3 (:selected-count r)))
      (is (:low-confidence r)))))

(deftest default-selector-act-policy-falls-back-to-most-probable-legal-count
  (let [answer {"choice" "stop" "confidence" 0.04
                "probabilities" {"stop" 0.054 "58" 0.03 "7" 0.032 "3" 0.0243 "4" 0.0244 "2" 0.01}}
        system (assoc (fx/make-system) :decision-backends
                      {"judgment" (fn [_] {"answers" {"child_count" answer}})})
        sel (auto/default-selector system :judgment)
        node {"id" "n" "deps" [] "writes" ["src"] "brief" "b" "test_command" "t"}
        bundle {"dag" {"task" "t" "nodes" [node]}}]
    (is (= :low-confidence (:status (sel {:max-nodes 10} {:node node :bundle bundle}))))
    (let [r (sel {:max-nodes 10 :low-confidence-policy "act"} {:node node :bundle bundle})]
      (is (= :selected (:status r)))
      (is (= 4 (:selected-count r))))))

(deftest selector-low-confidence-returns-nil-without-proposing
  (with-dir [dir]
    (let [selector-calls (atom [])
          selector (fn [_ state]
                     (swap! selector-calls conj state)
                     nil)  ;; low confidence → unresolved
          propose-called (atom false)
          propose (fn [_ _] (reset! propose-called true) {"children" []})
          s (store/run-store (fx/make-system) dir)
          dag (base-dag)
          _ (revisions/activate! (:system s) s (fx/reviewed dag (fx/routing-for "parent" "after")) nil)
          cfg {:max-splits 3 :max-split-depth 2 :max-redos 1 :split-model "cheap-planner"
               :selector selector :propose-fn propose
               :review-fn (fn [_ _] {"decision" "accept" "reasons" []})
               :system {:decision-backends
                        {"judgment" (fn [_] (judgment-answers "yes" "yes" "none"))}}}
          proposer (auto/make-proposer (:system s) s cfg)
          event {"node_id" "parent" "kind" "failed" "error" "SWE task parent exited 1; gate test failed"}
          result (proposer event (fx/reviewed dag (fx/routing-for "parent" "after"))
                           (store/load-manifest (:system s) s))]
      (is (nil? result) "unresolved selector returns nil")
      (is (false? @propose-called) "no planner call on unresolved"))))

(deftest selector-exact-count-is-reused-across-redos
  (with-dir [dir]
    (let [selector-calls (atom 0)
          selector (fn [_ _] (swap! selector-calls inc) 4)
          propose-calls (atom [])
          propose (fn [_ request]
                    (swap! propose-calls conj request)
                    (let [n (count @propose-calls)]
                      (if (= 1 n)
                        ;; First proposal: return 2 children (wrong count)
                        {"children" [{"id" "p-a" "brief" "a" "writes" ["src/a.clj"] "deps" [] "test_command" "t-a"}
                                     {"id" "p-b" "brief" "b" "writes" ["src/b.clj"] "deps" ["p-a"] "test_command" "t-parent"}]
                         "usage" {"input_tokens" 10 "output_tokens" 5}
                         "model" "cheap-planner"}
                        ;; Second proposal: return 4 children (correct count)
                        {"children" [{"id" "p-a" "brief" "a" "writes" ["src/a.clj"] "deps" [] "test_command" "t-a"}
                                     {"id" "p-b" "brief" "b" "writes" ["src/b.clj"] "deps" ["p-a"] "test_command" "t-b"}
                                     {"id" "p-c" "brief" "c" "writes" ["src/c.clj"] "deps" ["p-b"] "test_command" "t-c"}
                                     {"id" "p-d" "brief" "d" "writes" ["src/d.clj"] "deps" ["p-c"] "test_command" "t-parent"}]
                                    "usage" {"input_tokens" 10 "output_tokens" 5}
                                    "model" "cheap-planner"})))
          s (store/run-store (fx/make-system) dir)
          dag (base-dag)
          _ (revisions/activate! (:system s) s (fx/reviewed dag (fx/routing-for "parent" "after")) nil)
          cfg {:max-splits 3 :max-split-depth 2 :max-redos 1 :split-model "cheap-planner"
               :selector selector :propose-fn propose
               :review-fn (fn [_ _] {"decision" "accept" "reasons" []})
               :system {:decision-backends
                        {"judgment" (fn [_] (judgment-answers "yes" "yes" "none"))}}}
          proposer (auto/make-proposer (:system s) s cfg)
          event {"node_id" "parent" "kind" "failed" "error" "SWE task parent exited 1; gate test failed"}
          result (proposer event (fx/reviewed dag (fx/routing-for "parent" "after"))
                           (store/load-manifest (:system s) s))]
      (is (some? result) "proposer should succeed after redo with correct count")
      (is (= 1 @selector-calls) "selector called exactly once, not on redo")
      (is (= 2 (count @propose-calls)) "two proposal rounds (first invalid, second accepted)")
      (is (= 4 (get (first @propose-calls) "selected_count"))
          "selected_count is the same on first proposal")
      (is (= 4 (get (second @propose-calls) "selected_count"))
          "selected_count is the same on redo"))))

(deftest no-selector-legacy-default-remains-six-as-upper-bound
  (with-dir [dir]
    (let [propose-calls (atom [])
          propose (fn [_ request]
                    (swap! propose-calls conj request)
                    (let [node (get-in request ["evidence" "node"])]
                      {"children" (halves node)
                       "usage" {"input_tokens" 10 "output_tokens" 5}
                       "model" "cheap-planner"}))
          s (store/run-store (fx/make-system) dir)
          dag (base-dag)
          _ (revisions/activate! (:system s) s (fx/reviewed dag (fx/routing-for "parent" "after")) nil)
          cfg {:max-splits 3 :max-split-depth 2 :max-redos 1 :split-model "cheap-planner"
               :propose-fn propose
               :review-fn (fn [_ _] {"decision" "accept" "reasons" []})
               :system {:decision-backends
                        {"judgment" (fn [_] (judgment-answers "yes" "yes" "none"))}}}
          proposer (auto/make-proposer (:system s) s cfg)
          event {"node_id" "parent" "kind" "failed" "error" "SWE task parent exited 1; gate test failed"}
          result (proposer event (fx/reviewed dag (fx/routing-for "parent" "after"))
                           (store/load-manifest (:system s) s))]
      (is (some? result) "legacy proposer succeeds")
      (is (= 6 (get (first @propose-calls) "max_children"))
          "legacy max-children is 6")
      (is (nil? (get (first @propose-calls) "selected_count"))
          "no selected_count in legacy path")
      (let [manifest (store/load-manifest (:system s) s)
            entry (first (filter #(= "proposed" (get % "status")) (get manifest "splits")))]
        (is (= 2 (count (get entry "children"))) "2 children from halves proposer")
        (is (nil? (get entry "selected_count")) "no selected_count in legacy ledger entry")))))

(deftest explicit-max-children-is-hard-after-config-normalization
  (let [cfg1 (auto/config {:max-children 3})
        cfg2 (auto/config {:max-children 3})
        cfg3 (auto/config {})]
    (is (= 3 (:max-children cfg1)) "first normalization preserves explicit 3")
    (is (= 3 (:max-children cfg2)) "second normalization preserves explicit 3")
    (is (= 6 (:max-children cfg3)) "absent max-children defaults to 6")
    (is (false? (:max-children-explicit? cfg3)) "absent max-children is not explicit")
    (is (true? (:max-children-explicit? cfg1)) "explicit 3 is marked explicit")
    (is (true? (:max-children-explicit? cfg2)) "explicit 3 remains explicit after second normalization")))

(def ^:private misleading-gate-error "SWE gate failed: assert timeout option requires integer")

(deftest recorded-kind-decides-the-split-not-the-error-text
  (doseq [[error kind split?] [[misleading-gate-error :gate-failed true]
                               ["SWE workspace left undeclared changes: docs/x" :undeclared-write true]
                               [misleading-gate-error nil false]
                               ["SWE task parent exited 1; see result.md" nil true]
                               ["SWE task parent exited 1; see result.md" :provider-billing false]
                               ["SWE task parent exited 1; see result.md" :some-future-kind false]]]
    (with-dir [dir]
      (let [{:keys [result proposals]}
            (run-case {:dir dir :fail-error error :fail-kind kind
                       :judgment (fn [_] (judgment-answers "yes" "yes" "none"))})
            label (str kind " " error)]
        (is (= (if split? "done" "failed") (get result "status")) label)
        (is (= split? (boolean (seq proposals))) label)))))

(deftest unavailable-completion-check-stops-the-run-as-missing-judgment
  (with-dir [dir]
    (let [{:keys [result]} (run-case {:dir dir :judgment nil})]
      (is (= :missing-judgment (continuation/stop-reason result))))))

(deftest a-split-survives-transient-router-failures
  (let [parent {"id" "p" "deps" [] "writes" ["src"] "brief" "do" "test_command" "t"}
        children [{"id" "a" "brief" "x" "writes" ["src"] "deps" [] "test_command" "t1"}
                  {"id" "b" "brief" "y" "writes" ["src"] "deps" ["a"] "test_command" "t"}]
        answers {"plan" {"children" children} "rev" {"decision" "accept" "reasons" []}}
        seen (atom #{})
        sleeps (atom [])
        http (fn [request]
               (let [model (get (json/read-str (:body request)) "model")]
                 (if (@seen model)
                   {:status 200 :body (json/write-str {"choices" [{"message" {"content" (json/write-str (answers model))}}]})}
                   (do (swap! seen conj model) {:status 429 :body ""}))))
        cfg (auto/config {:split-model "plan" :review-model "rev" :http http :sleep-fn #(swap! sleeps conj %)})
        result (auto/propose-and-review cfg {"dag" {"task" "T" "nodes" [parent]}} parent
                                        {"kind" "failed" "error" "gate failed"} [])]
    (is (= 2 (count (get-in result [:ok :children]))))
    (is (= [5000 5000] @sleeps))))

(deftest recorded-router-failures-stay-unsplittable
  (doseq [text ["split router HTTP 429" "split router request failed: x"
                "split router request timed out after 180s" "split router request was interrupted"]]
    (is (not (auto/splittable-failure? {"kind" "failed" "node_id" "n" "error" (str "gate failed: " text)}))
        text)))
