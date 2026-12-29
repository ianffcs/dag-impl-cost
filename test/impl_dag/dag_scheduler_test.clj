(ns impl-dag.dag-scheduler-test
  "OBS-14 wave 1A: run-dag parity with dag_scheduler.py.  Golden cases from
  test/fixtures/python-contracts/dag_scheduler.json that are run_dag-level are
  reproduced with fake run-node fns; concurrency is proven with latches, not
  sleeps.  cmd_run/ScriptedAgent-level cases are deferred to wave 2."
  (:require [clojure.data.json :as json]
            [clojure.java.io :as io]
            [clojure.string :as str]
            [clojure.test :refer [deftest is testing]]
            [impl-dag.errors :as errors]
            [impl-dag.run :as run]
            [impl-dag.scheduler :as sched]
            [impl-dag.scripted-agent :as sa]
            [impl-dag.system :as system])
  (:import (java.util.concurrent CountDownLatch TimeUnit)))

(def golden
  (json/read-str (slurp "test/fixtures/python-contracts/dag_scheduler.json")))

(defn- nodes [& specs]
  (into {} (map (fn [[id deps]] [id {:deps (vec deps)}])) (partition 2 specs)))

(defn- harness
  "Runs run-dag collecting transitions and progress.  `f` is run-node."
  [dag f workers & [opts]]
  (let [transitions (atom [])
        progress (atom [])
        counts (sched/run-dag dag f workers
                              (fn [id state extra] (swap! transitions conj [id state extra]))
                              (merge {:on-progress (fn [line failed?] (swap! progress conj [line failed?]))}
                                     opts))]
    {:counts counts :transitions @transitions :progress @progress}))

(defn- final-states [{:keys [transitions]}]
  (reduce (fn [m [id s _]] (assoc m id s)) {} transitions))

(defn- await! [^CountDownLatch l] (.await l 5 TimeUnit/SECONDS))

;; ---- golden cases ----

(deftest dependency-order-golden
  (let [order (atom [])
        r (harness (nodes "a" [] "b" ["a"] "c" ["a"] "d" ["b" "c"])
                   (fn [id] (swap! order conj id) "ok") 2)
        g (get golden "dependency_order")
        idx #(.indexOf ^java.util.List @order %)]
    (is (= (get g "node_states") (final-states r)))
    (is (= {:done 4 :failed 0 :blocked 0} (:counts r)))
    (is (= (get g "a_before_b") (< (idx "a") (idx "b"))))
    (is (= (get g "a_before_c") (< (idx "a") (idx "c"))))
    (is (= (get g "d_after_b_and_c") (and (< (idx "b") (idx "d")) (< (idx "c") (idx "d")))))))

(deftest failure-blocks-descendants-golden
  (let [started (atom #{})
        r (harness (nodes "a" [] "b" ["a"] "c" ["a"] "d" ["b"])
                   (fn [id] (swap! started conj id)
                     (if (= id "b") (throw (ex-info "boom" {})) "ok")) 2)
        g (get golden "failure_blocks_descendants")
        d-event (first (filter #(= "d" (first %)) (:transitions r)))]
    (is (= (get g "states") (final-states r)))
    (is (= (get g "d_reason") (:reason (nth d-event 2))))
    (is (= (get g "d_never_started") (not (contains? @started "d"))))))

(deftest blocked-propagates-golden
  (let [r (harness (nodes "a" [] "b" ["a"] "c" ["b"])
                   (fn [id] (if (= id "a") (throw (ex-info "x" {})) "ok")) 1)
        fs (final-states r)]
    (is (= (get-in golden ["blocked_propagates" "states"]) [(fs "a") (fs "b") (fs "c")]))))

(deftest resume-completed-golden
  (let [called (atom [])
        r (harness (nodes "a" [] "b" ["a"])
                   (fn [id] (swap! called conj id) "ok") 2
                   {:completed {"a" "attempt-a"}})
        g (get golden "resume_completed")
        states-of #(mapv second (filter (fn [[id]] (= id %)) (:transitions r)))]
    (is (= (get g "called_nodes") @called))
    (is (= (get g "a_state_transitions") (states-of "a")))
    (is (= (get g "b_state_transitions") (states-of "b")))
    (is (= {:done 2 :failed 0 :blocked 0} (:counts r)))))

(deftest dependent-overlapping-writes-golden
  ;; Oracle: overlapping writes are serialised by dependency only.
  (let [active (atom 0) peak (atom 0) order (atom [])
        r (harness (nodes "b" [] "c" ["b"])
                   (fn [id]
                     (let [n (swap! active inc)]
                       (swap! peak max n)
                       (swap! order conj id)
                       (swap! active dec)
                       "ok")) 2)
        g (get golden "dependent_overlapping_writes")]
    (is (= (get g "c_state") ((final-states r) "c")))
    (is (= (get g "b_before_c") (= ["b" "c"] @order)))
    (is (= (get g "peak_concurrency") @peak))))

(deftest scheduler-stall-golden
  (let [e (try (harness (nodes "a" ["b"] "b" ["a"]) (fn [_] "ok") 2)
               nil
               (catch Exception ex ex))]
    (is (some? e))
    (is (= (get-in golden ["scheduler_stall" "error"]) (ex-message e)))
    (is (sched/scheduler-stalled? e))
    (is (errors/feature-run-error? e) "SchedulerStalled is a FeatureRunError")))

(deftest state-and-progress-golden
  (let [r (harness (nodes "a" []) (fn [_] "ok") 1)
        g (get golden "state_and_progress")]
    (is (= (get g "state_transitions") (mapv (comp vec (partial take 2)) (:transitions r))))
    (is (= (get g "progress_lines") (mapv vec (:progress r))))))

;; ---- ports of tests/test_dag_scheduler.py (run_dag-direct) ----

(deftest all-done-counts-transitions-and-running-extra
  (let [r (harness (nodes "a" [] "b" ["a"]) (fn [id] id) 1
                   {:running-extra (fn [_] {:model "m"})})]
    (is (= {:done 2 :failed 0 :blocked 0} (:counts r)))
    (is (= [["a" "running" {:model "m"}] ["a" "done" {:result "a"}]
            ["b" "running" {:model "m"}] ["b" "done" {:result "b"}]]
           (:transitions r)))))

(deftest failure-blocks-descendants-only
  (let [r (harness (nodes "a" [] "b" ["a"] "c" ["b"] "d" ["b"] "e" ["a"])
                   (fn [id] (if (= id "b") (throw (ex-info "boom" {})) id)) 1)
        by-node (fn [id] (filterv #(= id (first %)) (:transitions r)))]
    (is (= {:done 2 :failed 1 :blocked 2} (:counts r)))
    (is (= [["b" "running" {}] ["b" "failed" {:error "boom"}]] (by-node "b")))
    (is (= ["blocked"] (map second (by-node "d"))))
    (is (= ["running" "done"] (map second (by-node "e"))))
    (is (= [["failed: b: boom" true]] (filterv second (:progress r))))
    (is (some #{["done: e -> e" false]} (:progress r)))))

(deftest worker-cap-peak-equals-workers
  (doseq [w [1 3]]
    (let [active (atom 0) peak (atom 0)
          gate (CountDownLatch. 1)
          never (CountDownLatch. 1)
          started (atom 0)
          dag (nodes "a" [] "b" [] "c" [] "d" [] "e" [])
          f (fn [_]
              (let [n (swap! active inc)]
                (swap! peak max n)
                (swap! started inc)
                ;; first wave blocks until `w` are in flight (or timeout), then all proceed
                (when (= n w) (.countDown gate))
                (await! gate)
                ;; bounded window so any over-cap dispatch has time to show up in peak
                (.await never 100 TimeUnit/MILLISECONDS)
                (swap! active dec)
                "ok"))
          r (harness dag f w)]
      (is (= {:done 5 :failed 0 :blocked 0} (:counts r)))
      (is (= w @peak) (str "workers=" w)))))

(deftest dispatch-in-sorted-order
  (let [order (atom [])]
    (harness (nodes "c" [] "a" [] "b" []) (fn [id] (swap! order conj id) "ok") 1)
    (is (= ["a" "b" "c"] @order))))

(deftest stall-on-cycle-raises
  (is (thrown-with-msg? clojure.lang.ExceptionInfo #"scheduler stalled with pending nodes"
                        (harness (nodes "a" ["b"] "b" ["a"]) (fn [_] "ok") 2))))

(deftest ancestors-and-scopes-overlap
  (let [dag (nodes "a" [] "b" ["a"] "c" ["b"] "d" [])]
    (is (= #{"a" "b"} (sched/ancestors dag "c")))
    (is (= #{} (sched/ancestors dag "d"))))
  (is (sched/scopes-overlap "src" "src"))
  (is (sched/scopes-overlap "src" "src/x.py"))
  (is (sched/scopes-overlap "src/x.py" "src"))
  (is (sched/scopes-overlap "./src/" "src"))
  (is (sched/scopes-overlap "a/b/../c" "a/c"))
  (is (not (sched/scopes-overlap "src" "srcx")))
  (is (not (sched/scopes-overlap "src/a" "src/b")))
  (is (not (sched/scopes-overlap "a/c" "a/b/../d"))))

(deftest reverse-named-failure-chain-blocks-without-stall
  (let [r (harness (nodes "z" [] "b" ["z"] "a" ["b"])
                   (fn [id] (if (= id "z") (throw (ex-info "bad" {})) id)) 1)]
    (is (= {:done 0 :failed 1 :blocked 2} (:counts r)))
    (is (= [["z" "running"] ["z" "failed"] ["b" "blocked"] ["a" "blocked"]]
           (mapv (comp vec (partial take 2)) (:transitions r)))
        "z runs then fails; b then a are only blocked (a waits for b's blocked state)")))

(deftest seeded-completed-not-dispatched
  (let [called (atom [])
        r (harness (nodes "a" [] "b" ["a"]) (fn [id] (swap! called conj id) "ok") 2
                   {:completed {"a" "attempt-a"}})]
    (is (= ["b"] @called))
    (is (= [["b" "running"] ["b" "done"]] (mapv (comp vec (partial take 2)) (:transitions r))))
    (is (= [["done: b -> ok" false]] (:progress r)))))

;; ---- additional deterministic scenarios ----

(deftest parallel-disjoint-nodes-actually-overlap
  (let [both-in (CountDownLatch. 2)
        f (fn [id]
            (.countDown both-in)
            (if (await! both-in) "overlapped" (str id "-serial")))
        r (harness (nodes "a" [] "b" []) f 2)]
    (is (= #{["done: a -> overlapped" false] ["done: b -> overlapped" false]}
           (set (:progress r))))))

(deftest workers-1-is-serial
  (let [b-started (CountDownLatch. 1)
        saw-b-while-a-running (atom nil)
        f (fn [id]
            (if (= id "a")
              (do (reset! saw-b-while-a-running (.await b-started 300 TimeUnit/MILLISECONDS)) "a")
              (do (.countDown b-started) "b")))
        r (harness (nodes "a" [] "b" []) f 1)]
    (is (= {:done 2 :failed 0 :blocked 0} (:counts r)))
    (is (false? @saw-b-while-a-running) "b must not start while a is still running")))

(deftest failed-sibling-does-not-block-unrelated-branch
  (let [r (harness (nodes "a" [] "b" [] "c" ["a"] "d" ["b"])
                   (fn [id] (if (= id "a") (throw (ex-info "nope" {})) id)) 2)]
    (is (= {"a" "failed" "b" "done" "c" "blocked" "d" "done"} (final-states r)))))

(deftest blocked-descendants-are-transitive
  (let [r (harness (nodes "a" [] "b" ["a"] "c" ["b"] "d" ["c"])
                   (fn [id] (if (= id "a") (throw (ex-info "nope" {})) id)) 3)]
    (is (= {"a" "failed" "b" "blocked" "c" "blocked" "d" "blocked"} (final-states r)))
    (is (= {:done 0 :failed 1 :blocked 3} (:counts r)))))

(deftest unknown-dependency-is-an-error-not-a-hang
  (is (thrown? clojure.lang.ExceptionInfo
               (harness (nodes "a" ["ghost"]) (fn [_] "ok") 2))))

(deftest run-node-throwing-is-recorded-as-failure
  (let [r (harness (nodes "a" []) (fn [_] (throw (RuntimeException. "kaboom"))) 1)]
    (is (= {:done 0 :failed 1 :blocked 0} (:counts r)))
    (is (= [["a" "running" {}] ["a" "failed" {:error "kaboom"}]] (:transitions r)))
    (is (= [["failed: a: kaboom" true]] (:progress r)))))

(deftest seeded-failed-emits-failed-state-and-blocks-dependents
  (let [r (harness (nodes "a" [] "b" ["a"]) (fn [_] (throw (AssertionError. "unreachable"))) 1
                   {:failed {"a" "earlier error"}})]
    (is (= [["a" "failed" {:error "earlier error"}]
            ["b" "blocked" {:reason "dependency failed or was blocked"}]]
           (:transitions r)))
    (is (= {:done 0 :failed 1 :blocked 1} (:counts r)))))

(deftest seeded-validation
  (testing "unknown seeded node"
    (is (thrown-with-msg? clojure.lang.ExceptionInfo #"seeded nodes must belong to the DAG and have one state"
                          (harness (nodes "a" []) (fn [_] "ok") 1 {:completed {"zz" "x"}}))))
  (testing "node both completed and failed"
    (is (thrown-with-msg? clojure.lang.ExceptionInfo #"seeded nodes must belong to the DAG and have one state"
                          (harness (nodes "a" []) (fn [_] "ok") 1 {:completed {"a" "x"} :failed {"a" "y"}})))))

(deftest on-state-called-from-dispatching-thread-only
  (let [caller (Thread/currentThread)
        threads (atom #{})]
    (sched/run-dag (nodes "a" [] "b" ["a"]) (fn [_] "ok") 2
                   (fn [_ _ _] (swap! threads conj (Thread/currentThread)))
                   {:on-progress (fn [_ _] nil)})
    (is (= #{caller} @threads))))

(deftest default-progress-routes-stdout-and-stderr
  (let [out (java.io.StringWriter.) err (java.io.StringWriter.)]
    (binding [*out* out *err* err]
      (sched/run-dag (nodes "a" [] "b" ["a"] "c" [])
                     (fn [id] (if (= id "a") (throw (ex-info "boom" {})) id))
                     1 (fn [_ _ _] nil) {}))
    (is (= "done: c -> c\n" (str out)))
    (is (= "failed: a: boom\n" (str err)))))

;; ---- OBS-14 wave 2: test_dag_scheduler.py Part 1 through the real `run` command ----

(defn- run-with-agent
  "Run `run` against a built out-dir with `agent`; returns {:exit/:error :out}."
  [dir agent & more]
  (let [sys (assoc (system/make-system {:env {} :fetch (fn [] sa/default-models)}) :agent agent)
        out (java.io.StringWriter.)]
    (binding [*out* out *err* (java.io.StringWriter.)]
      (try {:exit (run/command (assoc sys :worktree dir) (into ["--profile" "cost" "--out-dir" dir "--routing" "routing.json"] more))
            :out (str out)}
           (catch clojure.lang.ExceptionInfo e {:error (ex-message e) :out (str out)})))))

(defn- tracking-agent
  "Wraps a scripted agent; records start/end events and peak in-flight exec stages."
  [events peak inflight gate]
  (let [{:keys [agent]} (sa/scripted-agent)]
    (fn [prompt model resume jp lp]
      (let [exec? (str/starts-with? (.getName (io/file jp)) "exec.")
            node (.getName (.getParentFile (io/file jp)))]
        (when exec?
          (swap! events conj [:start node])
          (let [n (swap! inflight inc)] (swap! peak max n))
          (when gate (gate node)))
        (try (agent prompt model resume jp lp)
             (finally (when exec? (swap! inflight dec) (swap! events conj [:end node]))))))))

(defn- build [dir-nodes mode]
  (let [dec (fn [id] [id {"needs_plan" false "exec_model" "em"
                          "time_estimates" {"cost" 5 "fast" 5}
                          "cost_estimate" {"status" "unavailable" "usd" nil "reason" "t"}}])]
    (sa/build-out-dir! (sa/temp-dir) :nodes dir-nodes :mode mode
                       :decisions (into {} (map #(dec (get % "id"))) dir-nodes))))

(deftest run-diamond-order-and-serial-mode
  (let [ns' [(sa/node "a") (sa/node "b" :deps ["a"]) (sa/node "c" :deps ["a"]) (sa/node "d" :deps ["b" "c"])]
        dir (build ns' "serial")
        events (atom []) peak (atom 0)
        r (run-with-agent dir (tracking-agent events peak (atom 0) nil) "--max-parallel" "4")
        starts (vec (keep (fn [[k n]] (when (= k :start) n)) @events))]
    (is (= 0 (:exit r)) (str r))
    (is (= "a" (first starts)))
    (is (= "d" (last starts)))
    (is (= 1 @peak) "serial dispatch ignores --max-parallel")))

(deftest run-unrelated-overlapping-writes-rejected-before-dispatch
  (let [dir (build [(sa/node "b" :writes ["src"]) (sa/node "c" :writes ["src/x.clj"])] "parallel")
        calls (atom 0)
        r (run-with-agent dir (fn [& _] (swap! calls inc) 0))]
    (is (str/includes? (:error r) "unrelated nodes b and c have overlapping writes"))
    (is (zero? @calls))))

(deftest run-dependent-overlapping-writes-never-overlap-in-time
  (let [dir (build [(sa/node "a" :writes ["src"]) (sa/node "b" :deps ["a"] :writes ["src/x.clj"])] "parallel")
        events (atom []) peak (atom 0)
        r (run-with-agent dir (tracking-agent events peak (atom 0) nil) "--max-parallel" "2")]
    (is (= 0 (:exit r)) (str r))
    (is (= 1 @peak))
    (is (= [[:start "a"] [:end "a"] [:start "b"] [:end "b"]]
           (filterv #(#{"a" "b"} (second %)) @events)))))

(deftest run-disjoint-nodes-run-concurrently-with-two-workers-and-cap
  (let [dir (build [(sa/node "a") (sa/node "b") (sa/node "c")] "parallel")
        events (atom []) peak (atom 0) inflight (atom 0)
        latch (CountDownLatch. 2)
        gate (fn [node] (when (#{"a" "b"} node)
                          (.countDown latch)
                          (is (await! latch) "a and b were in flight together")))
        r (run-with-agent dir (tracking-agent events peak inflight gate) "--max-parallel" "2")]
    (is (= 0 (:exit r)) (str r))
    (is (= 2 @peak) "peak concurrency equals the cap")))

(deftest run-failed-sibling-blocks-only-descendants
  (let [dir (build [(sa/node "a") (sa/node "b") (sa/node "c" :deps ["a"]) (sa/node "d" :deps ["c"])] "parallel")
        {:keys [agent]} (sa/scripted-agent {["a" "exec"] {:exit-code 1}})
        r (run-with-agent dir agent "--max-parallel" "2")
        st (json/read-str (slurp (str dir "/status.json")))]
    (is (= "DAG did not complete with passing independent verification" (:error r)))
    (is (= ["failed" "done" "blocked" "blocked"]
           (mapv #(get-in st ["nodes" % "state"]) ["a" "b" "c" "d"])))
    (is (= "dependency failed or was blocked" (get-in st ["nodes" "d" "reason"])))))

;; ---- topological-order tests ----

(deftest topological-order-validates-vector-nodes
  (let [nodes [{"id" "root" "deps" []}
               {"id" "child" "deps" ["root"]}
               {"id" "leaf" "deps" ["child"]}]]
    (is (= ["root" "child" "leaf"] (sched/topological-order nodes)))
    (is (thrown-with-msg? clojure.lang.ExceptionInfo #"duplicate node ids"
                          (sched/topological-order (conj nodes (first nodes)))))
    (is (thrown-with-msg? clojure.lang.ExceptionInfo #"unknown dependency missing"
                          (sched/topological-order [{"id" "node" "deps" ["missing"]}])))
    (is (thrown-with-msg? clojure.lang.ExceptionInfo #"dependency cycle"
                          (sched/topological-order [{"id" "a" "deps" ["b"]}
                                                    {"id" "b" "deps" ["a"]}])))))

(deftest opt-in-scheduler-dispatches-through-adaptive-selector
  (let [seen (atom [])
        dag (-> (nodes "z" [] "a" [])
                (assoc "z" {:deps [] :evidence-quality 2 :estimated-cost 1})
                (assoc "a" {:deps [] :evidence-quality 1 :estimated-cost 1}))
        result (harness dag
                        (fn [id] (swap! seen conj id) id)
                        1
                        {:adaptive-schedule {:remaining-budget 2}})]
    (is (= {:done 2 :failed 0 :blocked 0} (:counts result)))
    (is (= ["z" "a"] @seen))))


(deftest adaptive-scheduler-holds-resources-until-task-completes
  (let [first-started (CountDownLatch. 1)
        second-started (CountDownLatch. 1)
        release-first (CountDownLatch. 1)
        active (atom 0)
        peak-active (atom 0)
        dag (-> (nodes "a" [] "b" [])
                (assoc "a" {:deps [] :evidence-quality 2 :estimated-cost 1 :resources {:lock 1}})
                (assoc "b" {:deps [] :evidence-quality 1 :estimated-cost 1 :resources {:lock 1}}))
        result (future
                 (harness dag
                          (fn [id]
                            (let [n (swap! active inc)]
                              (swap! peak-active max n)
                              (if (= id "a")
                                (do (.countDown first-started)
                                    (.await release-first 5 TimeUnit/SECONDS))
                                (.countDown second-started))
                              (swap! active dec)
                              id))
                          2
                          {:adaptive-schedule {:remaining-budget 2
                                               :resource-capacities {:lock 1}}}))]
    (is (.await first-started 5 TimeUnit/SECONDS))
    (is (not (.await second-started 100 TimeUnit/MILLISECONDS)))
    (.countDown release-first)
    (is (.await second-started 5 TimeUnit/SECONDS))
    (is (= {:done 2 :failed 0 :blocked 0} (:counts @result)))
    (is (= 1 @peak-active))))


(deftest adaptive-selector-respects-and-retries-admission-hook
  (let [allowed (atom #{"b"})
        seen (atom [])
        dag (-> (nodes "a" [] "b" [])
                (assoc "a" {:deps [] :evidence-quality 2 :estimated-cost 1})
                (assoc "b" {:deps [] :evidence-quality 1 :estimated-cost 1}))
        result (harness dag
                        (fn [id] (swap! seen conj id) id)
                        1
                        {:adaptive-schedule {:remaining-budget 2}
                         :admission-allowed? #(contains? @allowed %)
                         :await-admission! #(reset! allowed #{"a" "b"})})]
    (is (= {:done 2 :failed 0 :blocked 0} (:counts result)))
    (is (= ["b" "a"] @seen))))

(deftest adaptive-write-scopes-are-reserved-across-wave-and-running-work
  (let [first-started (CountDownLatch. 1)
        second-started (CountDownLatch. 1)
        release-first (CountDownLatch. 1)
        active (atom 0)
        peak (atom 0)
        dag (-> (nodes "a" [] "b" [])
                (assoc "a" {:deps [] :estimated-cost 1 :writes ["src/x"]})
                (assoc "b" {:deps [] :estimated-cost 1 :writes ["src/x/file"]}))
        result (future
                 (harness dag
                          (fn [id]
                            (let [n (swap! active inc)] (swap! peak max n))
                            (if (= id "a")
                              (do (.countDown first-started)
                                  (.await release-first 5 TimeUnit/SECONDS))
                              (.countDown second-started))
                            (swap! active dec)
                            id)
                          2
                          {:adaptive-schedule {:remaining-budget 2}}))]
    (is (.await first-started 5 TimeUnit/SECONDS))
    (is (not (.await second-started 100 TimeUnit/MILLISECONDS)))
    (.countDown release-first)
    (is (.await second-started 5 TimeUnit/SECONDS))
    (is (= {:done 2 :failed 0 :blocked 0} (:counts @result)))
    (is (= 1 @peak))))

(deftest adaptive-write-scopes-allow-disjoint-work
  (let [both-started (CountDownLatch. 2)
        release (CountDownLatch. 1)
        dag (-> (nodes "a" [] "b" [])
                (assoc "a" {:deps [] :estimated-cost 1 :writes ["src/x"]})
                (assoc "b" {:deps [] :estimated-cost 1 :writes ["src/y"]}))
        result (future
                 (harness dag
                          (fn [id] (.countDown both-started)
                            (.await release 5 TimeUnit/SECONDS) id)
                          2
                          {:adaptive-schedule {:remaining-budget 2
                                               :reserve-write-scopes? true}}))]
    (is (.await both-started 5 TimeUnit/SECONDS))
    (.countDown release)
    (is (= {:done 2 :failed 0 :blocked 0} (:counts @result)))))

(deftest adaptive-terminally-ineligible-nodes-block-with-descendants
  (doseq [[budget capacities node] [[0 {} {:estimated-cost 1}]
                                    [2 {:lock 0} {:estimated-cost 1 :resources {:lock 1}}]]]
    (let [dag (-> (nodes "a" [] "b" ["a"])
                  (assoc "a" (merge {:deps []} node)))]
      (is (= {:done 0 :failed 0 :blocked 2}
             (:counts (harness dag (fn [_] (throw (ex-info "must not run" {}))) 1
                               {:adaptive-schedule {:remaining-budget budget
                                                    :resource-capacities capacities}})))))))

(deftest adaptive-outcome-does-not-depend-on-worker-count
  (doseq [workers [1 2]]
    (let [dag {"a" {:deps [] :evidence-quality 2 :estimated-cost 0.6}
               "b" {:deps [] :evidence-quality 1 :estimated-cost 1.1}}]
      (is (= {:done 2 :failed 0 :blocked 0}
             (:counts (harness dag identity workers
                               {:adaptive-schedule {:remaining-budget 1.7}})))
          (str "workers=" workers)))))

(defn- run-budget-loser []
  (harness {"a" {:deps [] :evidence-quality 2 :estimated-cost 2}
            "b" {:deps [] :evidence-quality 1 :estimated-cost 2}}
           identity 2
           {:adaptive-schedule {:remaining-budget 3}}))

(deftest budget-loser-is-deferred-then-blocked
  (is (= [["a" "running"] ["a" "done"] ["b" "blocked"]]
         (mapv (comp vec (partial take 2)) (:transitions (run-budget-loser))))))

(deftest blocked-reason-states-the-limit
  (is (= "ineligible under adaptive schedule: estimated cost 2 exceeds the remaining budget 1"
         (some (fn [[id state extra]] (when (= ["b" "blocked"] [id state]) (:reason extra)))
               (:transitions (run-budget-loser))))))

(deftest stall-names-deferred-nodes
  (is (thrown-with-msg? clojure.lang.ExceptionInfo #"a \(resource :lock held by"
                        (harness {"a" {:deps [] :resources {:lock 1}}}
                                 identity 1
                                 {:adaptive-schedule {:resource-capacities {:lock 1}
                                                      :resource-in-use {:lock 1}}}))))

(deftest adaptive-scheduler-rejects-negative-budget-before-clamping
  (is (thrown-with-msg? clojure.lang.ExceptionInfo #"remaining budget must be non-negative"
                        (harness (nodes "a" []) (fn [_] "ok") 1
                                 {:adaptive-schedule {:remaining-budget -1}}))))

(deftest admission-retries-transient-denial-without-await-hook
  (let [calls (atom 0)
        seen (atom [])
        result (harness (nodes "a" [])
                        (fn [id] (swap! seen conj id) "ok") 1
                        {:admission-allowed? (fn [_] (= 2 (swap! calls inc)))})]
    (is (= {:done 1 :failed 0 :blocked 0} (:counts result)))
    (is (= ["a"] @seen))))

(deftest admission-retry-limit-is-opt-in
  (is (thrown-with-msg? clojure.lang.ExceptionInfo
                        #"admission remained blocked after bounded retries"
                        (harness (nodes "a" []) (fn [_] "must not run") 1
                                 {:admission-allowed? (constantly false)
                                  :max-admission-retries 2}))))
