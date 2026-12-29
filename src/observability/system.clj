(ns observability.system
  "OBS-02: Closeable-map system kernel for the observability subsystem.

  Provides a closeable map-like system container (closeable-map),
  a dependency-ordered system builder (start-system), JVM shutdown
  hook registration, and an async worker primitive."
  (:import [java.io Closeable]
           [clojure.lang ILookup Associative IPersistentMap MapEntry RT]))

;; ---------------------------------------------------------------------------
;; Closeable map
;; ---------------------------------------------------------------------------

(defn closeable-map
  "Create a closeable map-like value.

  Returns a value implementing `clojure.lang.ILookup` (get, valAt),
  `clojure.lang.Associative` (assoc, containsKey, entryAt) and
  `java.io.Closeable`.  `close-fn` is called at most once (atom-guarded);
  subsequent calls are no-ops.  `assoc` and `dissoc` return a new
  closeable-map sharing the same close guard."
  ([m close-fn]
   (closeable-map m close-fn (atom false)))
  ([m close-fn guard]
   (let [guard guard]
     (reify
      ILookup
      (valAt [_ k] (get m k))
      (valAt [_ k not-found] (get m k not-found))

      Associative
      (containsKey [_ k] (contains? m k))
      (entryAt [_ k]
        (when (contains? m k)
          (MapEntry/create k (get m k))))
      (assoc [_ k v]
        (closeable-map (assoc m k v) close-fn guard))

      IPersistentMap
      (assocEx [_ k v]
        (if (contains? m k)
          (throw (IllegalArgumentException. (str "Key already present: " k)))
          (closeable-map (assoc m k v) close-fn guard)))
      (without [_ k]
        (closeable-map (dissoc m k) close-fn guard))

      clojure.lang.Seqable
      (seq [_] (seq m))

      Iterable
      (iterator [_] (RT/iter (seq m)))

      Object
      (equals [_ other]
        (and (instance? Associative other)
             (= (seq m) (seq other))))
      (hashCode [_] (hash (seq m)))

      Closeable
      (close [_]
        (when (compare-and-set! guard false true)
          (close-fn)))))))

;; ---------------------------------------------------------------------------
;; System builder
;; ---------------------------------------------------------------------------

(defn- close-component!
  "Close a single component if it is closeable.  Returns nil."
  [comp]
  (cond
    (instance? java.lang.AutoCloseable comp) (.close ^java.lang.AutoCloseable comp)
    (and (map? comp) (fn? (:close comp))) ((:close comp))))

(defn- close-all!
  "Close components in reverse order, collecting failures.
  Throws if any close failed."
  [components]
  (let [failures (volatile! [])]
    (doseq [[k comp] (reverse components)]
      (try
        (close-component! comp)
        (catch Exception e
          (vswap! failures conj {:key k :exception e}))))
    (when (seq @failures)
      (let [ex (ex-info "system close failed"
                        {:type :close-failed
                         :failures @failures})]
        (doseq [f @failures]
          (.addSuppressed ex (:exception f)))
        (throw ex)))))

(defn start-system
  "Build a closeable system from dependency-ordered steps.

  `steps` is a vector of `[k (fn [partial-system] component)]`.
  Each step receives the partial system accumulated so far and returns
  a component value.  Returns a closeable-map of all components.

  On close, components are closed in reverse construction order.
  A component is closed if it is `java.lang.AutoCloseable` or a map
  with a `:close` fn value.  All closes are attempted; if any throw,
  `(ex-info \"system close failed\" {:type :close-failed :failures [...]})`
  is thrown with each exception also added via `.addSuppressed`.

  On rollback (step N's ctor throws), components 1..N-1 are closed in
  reverse order.  Close exceptions are added as suppressed onto the
  ORIGINAL exception, which is rethrown wrapped as
  `(ex-info \"system start failed\" {:type :start-failed :key k} original)`."
  [steps]
  (let [components (volatile! [])]
    (try
      (doseq [[k ctor-fn] steps]
        (let [partial (into {} @components)
              comp (ctor-fn partial)]
          (vswap! components conj [k comp])))
      ;; Wrap in closeable-map with shared guard
      (let [built @components]
        (closeable-map (into {} built)
                       (fn [] (close-all! built))))
      (catch Exception original
        ;; Rollback: close components in reverse order
        (close-all! @components)
        (throw (ex-info "system start failed"
                        {:type :start-failed
                         :key (first (nth steps (count @components) [nil]))}
                        original))))))

;; ---------------------------------------------------------------------------
;; Shutdown hook
;; ---------------------------------------------------------------------------

(defn register-shutdown-hook!
  "Register a JVM shutdown hook that calls `.close` on `system`.

  Returns a zero-arg fn that deregisters the hook (catching
  IllegalStateException during JVM shutdown)."
  [^Closeable system]
  (let [hook (Thread. (fn [] (.close system)))]
    (.addShutdownHook (Runtime/getRuntime) hook)
    (fn []
      (try
        (.removeShutdownHook (Runtime/getRuntime) hook)
        (catch IllegalStateException _)))))

;; ---------------------------------------------------------------------------
;; Async worker
;; ---------------------------------------------------------------------------

(defn async-worker
  "Create an async worker component.

  Options:
  - `:step-fn` — a zero-arg fn called in a loop until interrupted.
  - `:join-timeout-ms` — max ms to wait for the thread to stop after
    interrupt.

  Returns a map {:closeable <AutoCloseable> :thread <Thread>}.
  Close interrupts the worker thread and joins with the given timeout.
  If the thread is still alive afterwards, throws
  `(ex-info \"worker stop timed out\" {:type :worker-stop-timeout})`."
  [{:keys [step-fn join-timeout-ms]}]
  (let [thread (Thread. (fn []
                          (while (not (Thread/interrupted))
                            (step-fn))))]
    (.start thread)
    {:closeable
     (reify
       java.lang.AutoCloseable
       (close [_]
         (.interrupt thread)
         (.join thread join-timeout-ms)
         (when (.isAlive thread)
           (throw (ex-info "worker stop timed out"
                           {:type :worker-stop-timeout})))))
     :thread thread}))

(defn worker-alive?
  "Return true if the async worker thread is still alive."
  [{:keys [thread]}]
  (.isAlive ^Thread thread))
