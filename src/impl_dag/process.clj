(ns impl-dag.process
  "OBS-14: real process adapter for agent stages.

  `run-process` runs one argv (never a shell string or pipeline) with an
  explicit environment, cwd, closed stdin, stdout/stderr redirected to files,
  a wall-time timeout and an injected cancel signal.

  Cleanup uses an explicit host capability: Linux starts the child through
  `setsid` so it leads its own process group (pid == pgid); FreeBSD starts it
  as a job-control background job of a wrapper sh (its own process group,
  members found with ps); macOS tracks the direct child and observed
  descendants. On timeout, cancel, and
  after a normal exit, every reachable process in the selected cleanup scope
  is stopped: TERM, a grace period (members spawned during the grace
  period are seen on each poll and signalled too), then KILL.  The descendant
  walk (ProcessHandle) is kept as a second net for processes that created a new
  session while their parent is still alive.  Members are found by scanning
  /proc on Linux, so orphans reparented to init are still reached there.
  Detached children that escape observation can survive.
  LIMITATION: a
  process that `setsid`s through an intermediate parent that has already
  exited is in a new session and no longer a descendant, so it is unreachable
  and is NOT reported in `:survivors`.  `:survivors` only lists processes the
  adapter observed (group members and live descendants, held as start-time
  aware ProcessHandles; pids recycled after capture are not signalled, and
  candidates older than the child are dropped, but a newer reused pgid is
  still accepted) that are still alive
  after KILL plus a short wait.  A non-zero exit code is always reported as
  `:exit`; it is never masked.  An argv0 that is not found throws
  java.io.IOException (classified as :missing-binary); other start failures
  return :spawn-failed? (see `run-process`)."
  (:require [clojure.java.io :as io]
            [clojure.string :as str]
            [impl-dag.process.cleanup :as cleanup])
  (:import [java.io IOException]
           [java.lang ProcessBuilder ProcessBuilder$Redirect ProcessHandle]
           [java.nio.file Files]
           [java.nio.file.attribute FileAttribute]
           [java.util.concurrent TimeUnit]))

(def ^:private poll-ms 20)

(defn- sleep-ms [ms] (Thread/sleep (long ms)))

(def ^:private read-attempts
  "Bounded tries for one process-table read, `read-retry-ms` apart."
  5)
(def ^:private read-retry-ms 10)

(defn- process-read
  "(f), or nil when the JVM could not read the process table.  On FreeBSD it
  sizes the table and reads it in two steps, so new processes in between make
  it throw a plain RuntimeException \"Cannot allocate memory\", which says
  nothing about the process asked for.  Any other error is thrown."
  [f]
  (try (f)
       (catch RuntimeException e
         (when-not (= RuntimeException (class e)) (throw e)))))

(defn- process-read-retrying
  "`process-read`, tried up to `read-attempts` times; nil when none worked."
  [f]
  (loop [n 1]
    (if-some [found (process-read f)]
      found
      (when (< n read-attempts)
        (sleep-ms read-retry-ms)
        (recur (inc n))))))

(defn- process-info [^ProcessHandle h] (.info h))

(defn- tree-descendants [^ProcessHandle h]
  (-> (.descendants h) (.iterator) iterator-seq vec))

(defn descendants-now
  "Live descendants of `h`, reading the process table again when that fails;
  nil when no read worked."
  [^ProcessHandle h]
  (process-read-retrying #(tree-descendants h)))

(defn- handle-of [pid]
  (.orElse (ProcessHandle/of (long pid)) nil))

(defn- start-instant
  "Start instant of a ProcessHandle, or nil when the OS does not report it."
  [^ProcessHandle h]
  (when-some [info (process-read-retrying #(process-info h))]
    (.orElse (.startInstant ^java.lang.ProcessHandle$Info info) nil)))

(defn- signal!
  "Signal through the ProcessHandle captured at first sight.  A handle's
  destroy checks the start time, so a pid recycled after capture is not
  signalled (a handle captured after reuse is only screened by `not-before`:
  a newer reused pid/pgid is still accepted)."
  [^ProcessHandle h force?]
  (if force? (.destroyForcibly h) (.destroy h)))

(defn- descendants-of
  "Descendants of `pid` now, or nil when they could not be listed."
  [pid]
  (if-let [h (handle-of pid)]
    (process-read #(tree-descendants h))
    []))

(defn not-before
  "Pure pid-reuse filter.  `pid->start` maps pid -> start Instant (or nil when
  unknown); returns the pids that did NOT start before `child-start`.  A
  process that predates the child cannot belong to it, so a recycled pid
  that now names an older, unrelated process is dropped.  A nil `child-start`
  or a nil start instant cannot be judged and is kept."
  [pid->start child-start]
  (into #{}
        (comp (remove (fn [[_ start]]
                        (and child-start start (.isBefore ^java.time.Instant start ^java.time.Instant child-start))))
              (map key))
        pid->start))

(defn survivors
  "Pure: sorted pids of `victims` ({pid handle}) for which `(alive? handle)`."
  [victims alive?]
  (vec (sort (keep (fn [[pid h]] (when (alive? h) pid)) victims))))

(declare kill-tree!*)

(defn- kill-tree!
  "Stop every process in group `pgid` plus `known` handles and their
  descendants: TERM, wait up to `grace-ms` (re-snapshotting so late spawns are
  caught), then KILL until none are left or 3s pass.  Victims are held as
  ProcessHandles captured at first sight and candidates that started before
  `child-start` are discarded (pid reuse).  Returns {:killed [pids]
  :survivors [pids]}; :survivors is computed from the live set after KILL.
  Optional `opts` {:start-instant f :alive? f :signal! f} replace the
  production seams (handle start instant, liveness, signalling) for tests.
  A failed process listing is retried a bounded number of times: :listed? is
  true when some listing worked, :unlisted? when one kept failing, in which
  case an empty :survivors does not prove the tree is gone."
  ([pgid known grace-ms child-start] (kill-tree! pgid known grace-ms child-start nil))
  ([pgid known grace-ms child-start opts]
   (let [adapter (or (:adapter opts) (if pgid cleanup/linux-process-group cleanup/portable-descendant-tree))
         start-instant (get opts :start-instant start-instant)
         handle-alive? (get opts :alive? (:alive? adapter))
         signal! (get opts :signal! signal!)]
     (kill-tree!* adapter pgid known grace-ms child-start start-instant handle-alive? signal!))))

(defn- kill-tree!*
  [adapter pgid known grace-ms child-start start-instant handle-alive? signal!]
  (let [victims (atom {})
        admit! (fn [handles]
                 (let [fresh (into {} (comp (remove #(contains? @victims (.pid ^ProcessHandle %)))
                                            (map (fn [^ProcessHandle h] [(.pid h) h])))
                                   handles)
                       ok (not-before (update-vals fresh start-instant) child-start)]
                   (swap! victims into (select-keys fresh ok))))
        listed? (atom false)
        unlisted (atom #{})
        listing (fn [k f]
                  (if-some [found (process-read-retrying f)]
                    (do (reset! listed? true) (swap! unlisted disj k) found)
                    (do (swap! unlisted conj k) nil)))
        live-handles (fn [] (filterv handle-alive? (vals @victims)))
        refresh! (fn []
                   (when pgid
                     (admit! (keep handle-of (listing :group #((:group-pids adapter) pgid)))))
                   (admit! (into [] (mapcat (fn [^ProcessHandle h]
                                              (listing (.pid h) #(tree-descendants h))))
                                 (live-handles)))
                   (mapv #(.pid ^ProcessHandle %) (live-handles)))
        _ (admit! known)
        initial (refresh!)
        termed (atom #{})
        ;; TERM oldest first (parents before children): a child that dies
        ;; first can let its parent finish normally before its own TERM
        ;; lands, so the parent's TERM trap never runs.
        oldest-first (fn [pids]
                       (sort-by (fn [pid] (or (some-> (get @victims pid) start-instant) java.time.Instant/MAX))
                                pids))
        term-new! (fn [live]
                    (doseq [pid (oldest-first live) :when (not (@termed pid))]
                      (swap! termed conj pid)
                      (signal! (get @victims pid) false)))]
    (term-new! initial)
    (let [deadline (+ (System/nanoTime) (* grace-ms 1000000))]
      (loop []
        (let [live (refresh!)]
          (when (and (seq live) (< (System/nanoTime) deadline))
            (term-new! live)
            (sleep-ms 10)
            (recur)))))
    (let [deadline (+ (System/nanoTime) 3000000000)]
      (loop []
        (let [live (refresh!)]
          (when (seq live)
            (doseq [pid live] (signal! (get @victims pid) true))
            (when (< (System/nanoTime) deadline)
              (sleep-ms 10)
              (recur))))))
    (refresh!)
    {:killed (vec (sort initial))
     :survivors (survivors @victims handle-alive?)
     :listed? @listed?
     :unlisted? (boolean (seq @unlisted))}))

(defn- redirect-to [path]
  (ProcessBuilder$Redirect/to (io/file path)))

(def ^:private setsid-candidates ["/usr/bin/setsid" "/bin/setsid" "/usr/local/bin/setsid"])

(defn- executable-file? [^String p]
  (let [f (io/file p)] (and (.isFile f) (.canExecute f))))

(defn- find-on-path
  "Bare-name lookup.  `path` is the PATH string to search (nil -> the JVM's)."
  ([^String name] (find-on-path name nil))
  ([^String name path]
   (let [dirs (concat (str/split (or path (System/getenv "PATH") "") #":")
                      ["/usr/local/bin" "/usr/bin" "/bin"])]
     (some (fn [d] (when-not (str/blank? d)
                     (let [p (str d "/" name)] (when (executable-file? p) p))))
           dirs))))

(defn- resolve-program
  "Path of argv[0] or throw IOException (like a failed exec).  A relative
  path containing `/` is resolved against `cwd` when given (the child runs
  there), not against the JVM's working directory.  A bare name is searched
  on the child's PATH (`env`'s \"PATH\" when present, else the JVM's)."
  ([prog] (resolve-program prog nil nil))
  ([prog cwd] (resolve-program prog cwd nil))
  ([^String prog cwd env]
   (if (str/includes? prog "/")
     (let [p (if (and cwd (not (.isAbsolute (io/file prog))))
               (str (.getAbsolutePath (io/file cwd prog)))
               prog)]
       (if (executable-file? p)
         p
         (throw (IOException. (str "Cannot run program \"" prog "\": No such file or executable")))))
     (or (find-on-path prog (some-> (or (get env "PATH") (get env :PATH)) str))
         (throw (IOException. (str "Cannot run program \"" prog "\": not found on PATH")))))))

(defn exec-problem
  "Pre-validate what the setsid wrapper would exec, because a failed exec
  inside the wrapper is indistinguishable from the program exiting 126/127
  (verified: /bin/sh here is bash and neither `trap EXIT` nor `exec ... ||`
  observes a failed exec).  Returns a message when `path` is a script whose
  `#!` interpreter is missing or not executable, else nil.  Residual: an
  interpreter that itself fails at runtime (e.g. `#!/usr/bin/env missing`)
  still surfaces as exit 126/127."
  ([path] (exec-problem path nil))
  ([^String path cwd]
   (try
     (with-open [in (java.io.FileInputStream. (io/file path))]
       (let [head (byte-array 256)
             n (.read in head)
             s (when (pos? n) (String. head 0 (int n) "ISO-8859-1"))]
         (when (and s (str/starts-with? s "#!"))
           ;; raw first line: the kernel keeps a trailing \r as part of the
           ;; interpreter name (CRLF shebang), so do not trim it away.
           (let [line (first (str/split s #"\n" 2))
                 interp (first (str/split (str/triml (subs line 2)) #"[ \t]+"))
                 resolved (if (and cwd interp (not (.isAbsolute (io/file interp))))
                            (str (io/file cwd interp))
                            interp)]
             (when (and (not (str/blank? interp)) (not (executable-file? resolved)))
               (str "Cannot run program \"" path "\": bad interpreter " (pr-str interp)))))))
     (catch IOException _ nil))))

(defn- setsid-path []
  (or (some #(when (executable-file? %) %) setsid-candidates)
      (find-on-path "setsid")
      (throw (IOException. "impl-dag.process requires the `setsid` command (util-linux) to isolate agent process groups, but it was not found"))))

;; `setsid` forks when the caller is already a group leader (the JVM's child
;; may be), so the Java pid is not reliably the group id.  The wrapper records
;; its own pid (== pgid, it is the session leader) before exec'ing the program.
(def ^:private wrapper-script "echo $$ > \"$1\"; shift; exec \"$@\"")

(defn- read-pgid
  "Wait (bounded) for the wrapper to write its pid; nil if it never did."
  [^Process proc pidfile]
  (let [deadline (+ (System/nanoTime) 5000000000)]
    (loop []
      (let [s (slurp pidfile)]
        (cond
          (re-matches #"\d+\n" s) (parse-long (str/trim s))
          (or (not (.isAlive proc)) (> (System/nanoTime) deadline))
          (let [s2 (slurp pidfile)] (when (re-matches #"\d+\n" s2) (parse-long (str/trim s2))))
          :else (do (sleep-ms 2) (recur)))))))

(declare run-started)

(defn run-process
  "Run `:argv` (vector of strings).  Options:

    :argv         [string]   program and arguments (no shell string)
    :env          {s s}      the child's ENTIRE environment (nothing inherited)
    :cwd          string     working directory
    :stdin-path   string     file read on stdin; nil -> closed stdin
    :stdout-path  string     file receiving stdout (truncated); nil -> captured
    :stderr-path  string     file receiving stderr (truncated); nil -> captured
    :timeout-ms   long       wall-time limit; nil -> none
    :cancel       promise    delivering it cancels the run
    :grace-ms     long       wait between terminate and force-kill (default 2000)
    :temp-dir     string     directory for internal temp files; nil -> java.io.tmpdir

  Returns {:exit :timed-out? :cancelled? :duration-ms :pid :stdout-path
  :stderr-path :stdout :stderr :killed :survivors :orphans-killed}.  :stdout and
  :stderr are strings only when the matching path was nil.  :exit is the child's
  exit code, or nil when it was never obtained (also when the run was cancelled
  before it started: nothing is spawned and :pid is nil).

  :tree-unverified? true is added when the process table could not be listed,
  so an empty :survivors does not prove that the tree is gone.  A listing that
  fails while the child runs is retried at the next poll.

  When the child cannot be started (setsid missing on Linux, bad :cwd, temp-file
  failure, or argv0 a script whose #! interpreter is missing/not executable)
  the result carries :spawn-failed? true and :spawn-error, :exit nil, and temp
  files are removed.  Only an argv0 that is not found throws IOException."
  [{:keys [argv env cwd stdin-path stdout-path stderr-path timeout-ms cancel grace-ms temp-dir]
    :or {grace-ms 2000}}]
  (if (and cancel (realized? cancel))
    (cond-> {:exit nil :timed-out? false :cancelled? true :duration-ms 0 :pid nil
             :stdout-path stdout-path :stderr-path stderr-path
             :killed [] :survivors [] :orphans-killed []}
      (nil? stdout-path) (assoc :stdout "")
      (nil? stderr-path) (assoc :stderr ""))
    (let [prog (resolve-program (first argv) cwd env)   ; argv0 not found -> throws IOException
          spawn-failed (fn [msg]
                         (cond-> {:exit nil :timed-out? false :cancelled? false :duration-ms 0 :pid nil
                                  :stdout-path stdout-path :stderr-path stderr-path
                                  :killed [] :survivors [] :orphans-killed []
                                  :spawn-failed? true :spawn-error msg}
                           (nil? stdout-path) (assoc :stdout "")
                           (nil? stderr-path) (assoc :stderr "")))
          bad-exec (exec-problem prog cwd)]
      (if bad-exec
        (spawn-failed bad-exec)
        (let [temps (atom [])
              temp! (fn [prefix] (let [p (str (if temp-dir
                                                (Files/createTempFile (.toPath (io/file temp-dir)) prefix ".txt" (make-array FileAttribute 0))
                                                (Files/createTempFile prefix ".txt" (make-array FileAttribute 0))))]
                                   (swap! temps conj p) p))
              cleanup! (fn [] (doseq [p @temps] (io/delete-file p true)))
              started-proc
              (try
                (let [adapter (cleanup/for-os (System/getProperty "os.name"))
                      pidfile (when (:pid-file? adapter) (temp! "implproc-pgid"))
                      command ((:command adapter)
                               {:prog prog :args (rest argv) :pidfile pidfile
                                :setsid-path setsid-path :resolve-program resolve-program
                                :wrapper-script wrapper-script})
                      tmp-out (when-not stdout-path (temp! "implproc-out"))
                      tmp-err (when-not stderr-path (temp! "implproc-err"))
                      out-path (or stdout-path tmp-out)
                      err-path (or stderr-path tmp-err)
                      pb (doto (ProcessBuilder. ^java.util.List command)
                           (.redirectOutput (redirect-to out-path))
                           (.redirectError (redirect-to err-path)))]
                  (doto (.environment pb) (.clear)
                    (.putAll (into {} (map (fn [[k v]] [(str k) (str v)])) env)))
                  (when cwd (.directory pb (io/file cwd)))
                  (when stdin-path (.redirectInput pb (io/file stdin-path)))
                  {:proc (.start pb) :pidfile pidfile :tmp-out tmp-out :tmp-err tmp-err
                   :cleanup-adapter adapter})
                (catch IOException e
                  (cleanup!)
                  (spawn-failed (ex-message e)))
                (catch Throwable t
                  (cleanup!)
                  (throw t)))]
          (if (:spawn-failed? started-proc)
            started-proc
            (run-started (assoc started-proc :stdout-path stdout-path :stderr-path stderr-path
                                :timeout-ms timeout-ms :cancel cancel :grace-ms grace-ms :cleanup! cleanup!))))))))

(defn- run-started
  [{:keys [^Process proc pidfile tmp-out tmp-err stdout-path stderr-path timeout-ms cancel grace-ms cleanup! cleanup-adapter]}]
  (let [started (System/nanoTime)
        _ (.close (.getOutputStream proc))              ; stdin closed
        child (.toHandle proc)
        pid (long ((:process-id cleanup-adapter) proc pidfile read-pgid))
        pgid (when (:pid-file? cleanup-adapter) pid)
        child-start (start-instant child)
        deadline (when timeout-ms (+ started (* timeout-ms 1000000)))]
    (try
        (let [known (atom ((:initial-known cleanup-adapter) child))
              start-ok? (fn [h] (let [s (start-instant h)] (or (nil? s) (nil? child-start) (not (.isBefore ^java.time.Instant s ^java.time.Instant child-start)))))
              polls (atom #{})
              poll! (fn []
                      (let [found (descendants-of pid)]
                        (swap! polls conj (if found :listed :failed))
                        (swap! known into (filter start-ok?) found)))
              reason
              (loop []
                (cond
                  (and cancel (realized? cancel)) :cancelled
                  (and deadline (>= (System/nanoTime) deadline)) :timed-out
                  (.waitFor proc poll-ms TimeUnit/MILLISECONDS) :exited
                  :else (do (poll!) (recur))))
              killed (kill-tree! pgid @known grace-ms child-start {:adapter cleanup-adapter})
              _ (.waitFor proc 5 TimeUnit/SECONDS)
              exit (when-not (.isAlive proc) (.exitValue proc))]
          (cond-> {:exit exit
                   :timed-out? (= reason :timed-out)
                   :cancelled? (= reason :cancelled)
                   :duration-ms (quot (- (System/nanoTime) started) 1000000)
                   :pid pid
                   :stdout-path stdout-path
                   :stderr-path stderr-path
                   :killed (if (= reason :exited) [] (:killed killed))
                   :survivors (vec (:survivors killed))
                   :orphans-killed (if (= reason :exited) (vec (:killed killed)) [])}
          (or (:unlisted? killed)
              (and (= #{:failed} @polls) (not (:listed? killed))))
          (assoc :tree-unverified? true)
            tmp-out (assoc :stdout (slurp tmp-out))
            tmp-err (assoc :stderr (slurp tmp-err))))
        (finally
          (when (.isAlive proc)
            (kill-tree! pgid (if pgid [] [child]) 500 child-start {:adapter cleanup-adapter}))
          (cleanup!)))))
