(ns impl-dag.scheduler
  "OBS-14: port of dag_scheduler.py.  Which nodes are ready, how many run at
  once, how a failure blocks the rest.

  (run-dag nodes run-node workers on-state opts) -> {:done n :failed n :blocked n}
    nodes        {node-id {:deps [...] ...}}  (a \"deps\" string key also works)
    run-node     (fn [id]) does the work, returns a result string, throws on failure
    on-state     (fn [id state extra-map]) called for every transition:
                 running (+ running-extra), done {:result}, failed {:error},
                 blocked {:reason}.  Calls come from the dispatching thread only.
    opts         :running-extra (fn [id] -> map), :completed {id result},
                 :failed {id error}, :on-progress (fn [line failed?]).

  Write-scope safety is not a dispatch rule: as in the oracle, load_dag rejects
  unrelated nodes with overlapping writes (via ancestors/scopes-overlap), so
  ready nodes never need serialising here."
  (:refer-clojure :rename {ancestors core-ancestors})
  (:require [clojure.set]
            [clojure.string :as str]
            [impl-dag.adaptive-schedule :as adaptive-schedule]
            [impl-dag.errors :as errors])
  (:import (java.util.concurrent Executors LinkedBlockingQueue ThreadFactory TimeUnit)))

(defn scheduler-stalled
  "A SchedulerStalled: a FeatureRunError subtype marked :impl-dag.scheduler/stalled."
  [message]
  (errors/feature-run-error message {:impl-dag.scheduler/stalled true}))

(defn scheduler-stalled? [x]
  (boolean (and (errors/feature-run-error? x)
                (:impl-dag.scheduler/stalled (ex-data x)))))

(defn- node-deps
  "Dependencies of `node-id`; an unknown id is the oracle's KeyError."
  [nodes node-id]
  (if (contains? nodes node-id)
    (let [n (get nodes node-id)]
      (vec (or (:deps n) (get n "deps"))))
    (throw (ex-info (str "unknown node: " node-id)
                    {:impl-dag.scheduler/error :key-error :node node-id}))))

(defn ancestors
  "Transitive dependencies of `node-id` as a set."
  [nodes node-id]
  (loop [found #{}
         stack (node-deps nodes node-id)]
    (if (empty? stack)
      found
      (let [current (peek stack)
            stack (pop stack)]
        (if (contains? found current)
          (recur found stack)
          (recur (conj found current)
                 (into stack (node-deps nodes current))))))))

(defn- normpath
  "POSIX os.path.normpath."
  [path]
  (let [absolute? (str/starts-with? path "/")
        parts (reduce (fn [acc seg]
                        (cond
                          (or (= seg "") (= seg ".")) acc
                          (= seg "..") (cond
                                         (and (seq acc) (not= (peek acc) "..")) (pop acc)
                                         absolute? acc
                                         :else (conj acc ".."))
                          :else (conj acc seg)))
                      []
                      (str/split path #"/" -1))
        joined (str/join "/" parts)]
    (cond
      absolute? (str "/" joined)
      (str/blank? joined) "."
      :else joined)))

(defn scopes-overlap
  "True when two write scopes are equal or one contains the other."
  [left right]
  (let [l (normpath left)
        r (normpath right)]
    (or (= l r)
        (str/starts-with? l (str r "/"))
        (str/starts-with? r (str l "/")))))

(defn topological-order
  "Return vector-node ids in dependency order; reject duplicates, unknown
  dependencies, and cycles with the established pass-DAG error contract."
  [nodes]
  (let [by-id (into {} (map (juxt #(get % "id") identity)) nodes)
        ids (mapv #(get % "id") nodes)]
    (when-not (= (count ids) (count by-id))
      (errors/throw-error "pass DAG contains duplicate node ids"))
    (doseq [[id node] by-id
            dep (get node "deps" [])]
      (when-not (contains? by-id dep)
        (errors/throw-error (str "pass node " id " has unknown dependency " dep))))
    (loop [remaining (set ids) emitted []]
      (if (empty? remaining)
        emitted
        (let [ready (filterv (fn [id]
                               (clojure.set/subset? (set (get-in by-id [id "deps"]))
                                                    (set emitted)))
                             remaining)]
          (when (empty? ready)
            (errors/throw-error "pass DAG contains a dependency cycle"))
          (recur (clojure.set/difference remaining (set ready))
                 (into emitted ready)))))))

(defn print-progress
  "Default progress sink: successes to stdout, failures to stderr."
  [line failed?]
  (if failed?
    (binding [*out* *err*] (println line) (flush))
    (do (println line) (flush))))

(defn- thread-factory []
  (let [n (atom 0)]
    (reify ThreadFactory
      (newThread [_ r]
        (doto (Thread. ^Runnable r (str "impl-dag-scheduler-" (swap! n inc)))
          (.setDaemon true))))))

(defn- stall-message
  "The stall error, naming what the last wave `selection` deferred, if anything."
  [selection]
  (let [deferred (for [[id v] (sort-by key (:verdicts selection))
                       :when (= :deferred (:verdict v))]
                   (str id " (" (adaptive-schedule/describe-verdict v) ")"))]
    (cond-> "scheduler stalled with pending nodes"
      (seq deferred) (str ": " (str/join ", " deferred)))))

(defn run-dag
  "Dispatch a DAG, optionally seeding nodes already completed/failed by durable
  state.  See the namespace docstring."
  [nodes run-node workers on-state
   {:keys [running-extra completed failed on-progress on-schedule adaptive-schedule
           admission-allowed? await-admission! max-admission-retries]
    :or {on-progress print-progress}}]
  (let [completed (or completed {})
        failed (or failed {})
        ids (set (keys nodes))]
    (when (or (seq (clojure.set/difference (into (set (keys completed)) (keys failed)) ids))
              (seq (clojure.set/intersection (set (keys completed)) (set (keys failed)))))
      (throw (ex-info "seeded nodes must belong to the DAG and have one state"
                      {:impl-dag.scheduler/error :value-error})))
    (let [states (atom (into {} (map (fn [id] [id (cond (contains? completed id) "done"
                                                        (contains? failed id) "failed"
                                                        :else "pending")]))
                             ids))
          set-state (fn [id state extra]
                      (swap! states assoc id state)
                      (on-state id state extra))
          pending (atom (-> ids (clojure.set/difference (set (keys completed))) (clojure.set/difference (set (keys failed)))))
          running (atom 0)
          admission-blocked (volatile! false)
          candidate-jobs (atom [])
          budget-spent (atom 0)
          diversity-history (atom (or (:diversity-history adaptive-schedule) {}))
          diversity-ordinal (atom (reduce max -1 (filter number? (vals @diversity-history))))
          resource-in-use (atom (or (:resource-in-use adaptive-schedule) {}))
          resource-reservations (atom {})
          write-reservations (atom {})
          admission-retries (atom 0)
          queue (LinkedBlockingQueue.)
          pool (Executors/newFixedThreadPool (int (max 1 workers)) (thread-factory))]
      (when adaptive-schedule
        ;; Validate the original configured budget before any remaining-budget
        ;; calculation can clamp it to zero.
        (adaptive-schedule/select-wave [] (assoc adaptive-schedule :slots 0)))
      (when (and (some? max-admission-retries)
                 (not (and (integer? max-admission-retries) (not (neg? max-admission-retries)))))
        (throw (ex-info "max-admission-retries must be a non-negative integer or nil"
                        {:max-admission-retries max-admission-retries})))
      (doseq [[id error] failed]
        (on-state id "failed" {:error error}))
      (try
        (loop []
          (vreset! admission-blocked false)
          (swap! candidate-jobs #(vec (remove future-done? %)))
          (when (or (seq @pending) (pos? @running) (seq @candidate-jobs))
            (let [selection (when adaptive-schedule
                              (let [ready (keep (fn [id]
                                                  (when (every? #{"done"} (map #(get @states %) (node-deps nodes id)))
                                                    (if (or (nil? admission-allowed?) (admission-allowed? id))
                                                      (assoc (get nodes id) :id id)
                                                      (do (vreset! admission-blocked true) nil))))
                                                (sort @pending))
                                    slots (max 0 (- workers @running (count @candidate-jobs)))
                                    base-budget (:remaining-budget adaptive-schedule)]
                                (adaptive-schedule/select-wave
                                  (vec ready)
                                  (assoc adaptive-schedule
                                         :slots slots
                                         :remaining-budget (when (some? base-budget)
                                                             (max 0 (- base-budget @budget-spent)))
                                         :resource-in-use @resource-in-use
                                         :reserve-write-scopes? true
                                         :write-scopes-in-use (vec (mapcat val @write-reservations))
                                         :diversity-history @diversity-history))))
                  selected (when selection (:selected selection))
                  selected-ids (when selection (set (map :id selected)))
                  _ (when selection
                      (swap! budget-spent + (:budget-reserved selection))
                      (doseq [{:keys [id resources diversity-key]} selected]
                        (let [resources (or resources {})]
                          (swap! resource-reservations assoc id resources)
                          (swap! resource-in-use #(merge-with + % resources))
                          (swap! diversity-ordinal inc)
                          (swap! diversity-history assoc (or diversity-key id) @diversity-ordinal)))
                      (doseq [{:keys [id writes]} selected]
                        (swap! write-reservations assoc id (vec (or writes []))))
                      (doseq [[id {:keys [verdict] :as v}] (:verdicts selection)
                              :when (and (= :never verdict) (contains? @pending id))]
                        (swap! pending disj id)
                        (set-state id "blocked" {:reason (str "ineligible under adaptive schedule: "
                                                              (adaptive-schedule/describe-verdict v))})))
                  made-progress
                  (loop [todo (if selection
                                (concat (remove selected-ids (sort @pending)) (map :id selected))
                                (sort @pending))
                         progress false]
                    (if (or (empty? todo) (>= (+ @running (count @candidate-jobs)) workers))
                      progress
                      (let [id (first todo)
                            dep-states (mapv #(if (contains? @states %)
                                                (get @states %)
                                                (throw (ex-info (str "unknown node: " %)
                                                                {:impl-dag.scheduler/error :key-error :node %})))
                                             (node-deps nodes id))]
                        (cond
                          (some #{"failed" "blocked"} dep-states)
                          (do (swap! pending disj id)
                              (set-state id "blocked" {:reason "dependency failed or was blocked"})
                              (recur (rest todo) true))

                          (every? #{"done"} dep-states)
                          (if (and selection (not (contains? selected-ids id)))
                            (recur (rest todo) progress)
                            (if (and (nil? selection) admission-allowed? (not (admission-allowed? id)))
                            (do (vreset! admission-blocked true)
                                (recur (rest todo) progress))
                            (do (swap! pending disj id)
                                (set-state id "running" (if running-extra (running-extra id) {}))
                                (swap! running inc)
                                (.submit pool ^Runnable
                                         (fn []
                                           (.put queue
                                                 (try [id :ok (run-node id)]
                                                      (catch Throwable t [id :error t])))))
                                (recur (rest todo) true))))

                          :else (recur (rest todo) progress)))))]
              (when (and on-schedule (< (+ @running (count @candidate-jobs)) workers))
                (let [jobs (on-schedule {:pending @pending :states @states
                                         :running (set (keep (fn [[id state]]
                                                               (when (= "running" state) id))
                                                             @states))
                                         :slots (- workers @running (count @candidate-jobs))})]
                  (when (seq jobs) (swap! candidate-jobs into jobs))))
              (if (zero? @running)
                (cond
                  (and (seq @pending) made-progress) (recur)
                  (and (seq @pending) @admission-blocked)
                  (if await-admission!
                    (do (await-admission!) (reset! admission-retries 0) (recur))
                    (if (and max-admission-retries (>= @admission-retries max-admission-retries))
                      (throw (scheduler-stalled "admission remained blocked after bounded retries"))
                      (do (swap! admission-retries inc) (Thread/sleep 25) (recur))))
                  (and (seq @pending) (seq @candidate-jobs)) (do (Thread/sleep 25) (recur))
                  (seq @pending) (throw (scheduler-stalled (stall-message selection)))
                  (seq @candidate-jobs) (do (Thread/sleep 25) (recur))
                  :else nil)
                (let [first-done (if on-schedule
                                   (.poll queue 25 TimeUnit/MILLISECONDS)
                                   (.take queue))]
                  (if-not first-done
                    (recur)
                    (let [finished
                      (cons first-done (loop [acc []]
                                         (if-let [more (.poll queue)]
                                           (recur (conj acc more))
                                           acc)))]
                  (doseq [[id kind value] finished]
                    (swap! running dec)
                    (when-let [resources (get @resource-reservations id)]
                      (swap! resource-in-use
                             (fn [used]
                               (reduce-kv (fn [m resource amount]
                                            (let [left (- (get m resource 0) amount)]
                                              (if (pos? left) (assoc m resource left) (dissoc m resource))))
                                          used resources)))
                      (swap! resource-reservations dissoc id))
                      (swap! write-reservations dissoc id)
                    (if (= kind :ok)
                      (do (set-state id "done" {:result value})
                          (on-progress (str "done: " id " -> " value) false))
                      (do (when-not (instance? Exception value) (throw value))
                          (let [msg (or (ex-message value) (str value))]
                            (set-state id "failed" {:error msg})
                            (on-progress (str "failed: " id ": " msg) true)))))
                      (recur))))))))
        (finally
          (.shutdownNow pool)
          (.awaitTermination pool 5 TimeUnit/SECONDS)))
      (let [vs (vals @states)]
        {:done (count (filter #{"done"} vs))
         :failed (count (filter #{"failed"} vs))
         :blocked (count (filter #{"blocked"} vs))}))))
