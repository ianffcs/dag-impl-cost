(ns impl-dag.executor
  "OBS-15: the isolated bubblewrap command worker (port of isolated_executor.py).

  Worker protocol: an explicit argv receives one JSON document on stdin with
  `node`, `inputs` (dependency records whose artifacts were copied under
  /inputs), `workdir` (/work) and `output_dir` (/out), and prints one JSON
  object `{\"artifacts\": {label: relative-path}, \"metrics\": {...}}` on
  stdout.  The worker runs under bubblewrap with no network, a read-only
  /usr, read-only copied inputs and a writable output directory.

  Fail closed: if bwrap is missing or cannot create namespaces the executor
  throws a SpeculationError; the worker is never run unisolated.  No
  first-party interpreter is spawned: the only child is bwrap itself (via
  impl-dag.process/run-process, which owns timeout and process-group cleanup).

  Maps handed to / returned from `execute` are JSON-shaped and string-keyed
  (keyword keys are accepted on input and converted)."
  (:require [clojure.data.json :as json]
            [clojure.java.io :as io]
            [clojure.string :as str]
            [impl-dag.errors :as errors]
            [impl-dag.process :as process]
            [impl-dag.revisions :as revisions])
  (:import [java.io PushbackReader StringReader]
           [java.nio.channels Channels]
           [java.nio.file CopyOption FileVisitResult Files LinkOption OpenOption Path
            SimpleFileVisitor StandardOpenOption]
           [java.nio.file.attribute FileAttribute]
           [java.security MessageDigest]))

;; ---------------------------------------------------------------------------
;; errors

(defn speculation-error?
  "True when `x` is a SpeculationError (also a FeatureRunError)."
  [x]
  (and (errors/feature-run-error? x)
       (true? (::speculation (ex-data x)))))

(defn- speculation-error
  ([message] (speculation-error message nil))
  ([message metrics]
   (errors/feature-run-error message {::speculation true :metrics metrics})))

(defn- fail! [message] (throw (speculation-error message)))

;; ---------------------------------------------------------------------------
;; small helpers

(def ^:private no-links (make-array LinkOption 0))
(def ^:private nofollow (into-array LinkOption [LinkOption/NOFOLLOW_LINKS]))
(def ^:private no-attrs (make-array FileAttribute 0))

(defn- ->path ^Path [s] (Path/of (str s) (make-array String 0)))

(defn- symlink? [p] (Files/isSymbolicLink (->path p)))
(defn- regular-file? [p] (Files/isRegularFile (->path p) no-links))
(defn- directory? [p] (Files/isDirectory (->path p) no-links))

(defn- sha256-file [p]
  (let [md (MessageDigest/getInstance "SHA-256")
        buf (byte-array 65536)]
    (with-open [in (Files/newInputStream (->path p) no-links)]
      (loop []
        (let [n (.read in buf)]
          (when (pos? n) (.update md buf 0 n) (recur)))))
    (apply str (map #(format "%02x" (bit-and % 0xff)) (.digest md)))))

(defn- delete-tree!
  "Recursively delete `p` without ever following symlinks."
  [p]
  (when (Files/exists (->path p) nofollow)
    (Files/walkFileTree
     (->path p)
     (proxy [SimpleFileVisitor] []
       (visitFile [f _] (Files/deleteIfExists f) FileVisitResult/CONTINUE)
       (postVisitDirectory [d _] (Files/deleteIfExists d) FileVisitResult/CONTINUE)))))

(defn- stringify
  "Convert keyword keys/values to strings, recursively (JSON shape)."
  [x]
  (cond
    (map? x) (into {} (map (fn [[k v]] [(if (keyword? k) (name k) k) (stringify v)])) x)
    (keyword? x) (name x)
    (sequential? x) (mapv stringify x)
    :else x))

(defn- elapsed [started] (/ (- (System/nanoTime) started) 1e9))

(defn- find-exe
  "Python's shutil.which: first executable regular file named `name`."
  [^String name ^String path-var]
  (let [ok? (fn [f] (let [f (io/file f)] (and (.isFile f) (.canExecute f))))]
    (if (str/includes? name "/")
      (let [f (io/file name)]
        (when (ok? f) (.getPath (.getAbsoluteFile f))))
      (some (fn [d] (let [f (io/file (if (str/blank? d) "." d) name)]
                      (when (ok? f) (.getPath (.getAbsoluteFile f)))))
            (str/split (or path-var "") #":")))))

;; ---------------------------------------------------------------------------
;; capability

(defn isolated?
  "The one rule for the isolation capability: an explicit `:isolated true`."
  [executor]
  (and (map? executor) (true? (:isolated executor))))

(def ^:private probe-flags
  ["--unshare-user" "--unshare-pid" "--unshare-net"
   "--ro-bind" "/usr" "/usr" "--symlink" "usr/bin" "/bin"
   "--symlink" "usr/lib" "/lib" "--symlink" "usr/lib64" "/lib64"
   "--proc" "/proc" "--dev" "/dev"])

(defn default-capability-probe
  "Run a trivial command under bwrap with the same namespace flags the worker
  will use.  Returns {:ok? true} or {:ok? false :reason string}.  Any failure
  (not installed, cannot create namespaces, timeout) is not-ok."
  ([bwrap] (default-capability-probe bwrap process/run-process))
  ([bwrap run-process]
   (let [tmp (Files/createTempDirectory "bwrap-probe" no-attrs)]
     (try
       (let [out (str tmp "/out") err (str tmp "/err")
             r (try
                 (run-process {:argv (into [bwrap] (concat probe-flags ["--" "/usr/bin/true"]))
                                       :env {"PATH" "/usr/bin:/bin"}
                                       :cwd "/"
                                       :stdout-path out :stderr-path err
                                       :timeout-ms 15000 :grace-ms 1000})
                 (catch java.io.IOException e {:error (str bwrap " cannot be executed: " (ex-message e))}))
             tail (fn [p] (when (.exists (io/file p)) (str/trim (slurp p))))]
         (cond
           (:error r) {:ok? false :reason (:error r)}
           (:spawn-failed? r) {:ok? false :reason (str bwrap " failed to start: " (:spawn-error r))}
           (:timed-out? r) {:ok? false :reason (str bwrap " capability probe timed out")}
           (zero? (or (:exit r) -1)) {:ok? true}
           :else {:ok? false
                  :reason (str bwrap " cannot create the sandbox (exit " (:exit r) "): " (tail err))}))
       (finally (delete-tree! tmp))))))

;; ---------------------------------------------------------------------------
;; venv resolution

(defn- real-or-normal
  "Python Path.resolve() (non-strict): real path if it exists, else normalized absolute."
  ^Path [p]
  (let [pa (.normalize (.toAbsolutePath (->path p)))]
    (try (.toRealPath pa no-links)
         (catch java.io.IOException _ pa))))

(defn- narrow-prefix?
  "Only a dedicated runtime or virtualenv directory may become an extra mount."
  [^Path prefix]
  (let [absolute (.normalize (.toAbsolutePath prefix))
        real (real-or-normal absolute)]
    (and (or (= real (->path "/usr"))
             (>= (.getNameCount real) 3)
             (and (>= (.getNameCount real) 2)
                  (some #(.startsWith real (->path %)) ["/tmp" "/opt" "/usr"])))
         (not-any? #(.startsWith real (->path %))
                   ["/proc" "/sys" "/dev" "/etc" "/run" "/inputs" "/work" "/out"])
         (or (= real (->path "/usr"))
             (not (.startsWith (real-or-normal ".") real))))))

(defn- parse-cfg [text]
  (into {} (keep (fn [line]
                   (let [line (str/trim line)
                         i (str/index-of line "=")]
                     (when i [(str/trim (subs line 0 i)) (str/trim (subs line (inc i)))]))))
        (str/split-lines text)))

(defn resolve-venv-executable
  "Validate a Python virtualenv executable.  Returns
  {:venv-root :home-parent :base-prefix-parent} (strings) or nil.  Never
  accepts arbitrary home, checkout, script or other executable paths."
  [executable]
  (let [exe (->path executable)
        parent (.getParent exe)]
    (when (and (.isAbsolute exe) parent (= "bin" (str (.getFileName parent))))
      (let [venv-root (.getParent parent)
            cfg (when venv-root (.resolve venv-root "pyvenv.cfg"))]
        (when (and cfg (regular-file? cfg) (not (symlink? cfg)))
          (let [resolved (real-or-normal exe)
                text (try (slurp (str cfg)) (catch java.io.IOException _ nil))]
            (when (and text (regular-file? resolved)
                       (re-matches #"python(?:[0-9.]+)?" (str (.getFileName resolved))))
              (let [{cfg-exec "executable" cfg-home "home"} (parse-cfg text)]
                (when (and (not (str/blank? cfg-exec)) (not (str/blank? cfg-home))
                           (.isAbsolute (->path cfg-exec))
                           (= resolved (real-or-normal cfg-exec)))
                  (let [home (->path cfg-home)
                        runtime-bin (.getParent resolved)
                        prefixes [venv-root (.getParent home) (.getParent runtime-bin)]]
                    (when (and (.isAbsolute home) (directory? home)
                               (= runtime-bin (real-or-normal home))
                               (every? #(and % (narrow-prefix? %)) prefixes))
                      {:venv-root (str venv-root)
                       :home-parent (str (.getParent home))
                       :base-prefix-parent (str (.getParent runtime-bin))})))))))))))

;; ---------------------------------------------------------------------------
;; constructor

(defn make-executor
  "Build an isolated command executor.  Options: :timeout-seconds (default
  300), :bwrap (default \"bwrap\"), :cancel (promise), and for tests/embedding
  :probe (fn [bwrap] -> {:ok? ..}), :run-process (fn [opts]), :path (PATH used
  to look up executables)."
  [argv & {:keys [timeout-seconds bwrap cancel probe run-process path]
           :or {timeout-seconds 300 bwrap "bwrap"}}]
  (when-not (and (sequential? argv) (seq argv) (every? #(and (string? %) (seq %)) argv))
    (throw (IllegalArgumentException. "argv must be a non-empty list of strings")))
  (when-not (and (number? timeout-seconds)
                 (Double/isFinite (double timeout-seconds))
                 (pos? timeout-seconds)
                 (< timeout-seconds (/ Long/MAX_VALUE 1000000000)))
    (throw (IllegalArgumentException. "timeout_seconds must be positive")))
  (let [path (or path (System/getenv "PATH"))
        run-process (or run-process process/run-process)]
    {:isolated true
     :argv (vec argv)
     :timeout-seconds timeout-seconds
     :bwrap (or (find-exe bwrap "/usr/bin:/bin:/usr/local/bin") bwrap)
     :cancel (or cancel (promise))
     :probe (or probe #(default-capability-probe % run-process))
     :run-process run-process
     :path path
     :probe-ok (atom false)}))

(defn cancel!
  "Signal the running worker (if any) to stop; later runs are cancelled too."
  [executor]
  (deliver (:cancel executor) true)
  nil)

;; ---------------------------------------------------------------------------
;; inputs

(defn copy-inputs
  "Copy each dependency artifact under `root` as a hash-named read-only-to-be
  input.  Returns the request `inputs` with /inputs/<name> paths."
  [inputs root]
  (Files/createDirectories (->path root) no-attrs)
  (reduce-kv
   (fn [copied dep record]
     (let [expected (get record "artifact_hashes")
           _ (when (and (some? expected) (not (map? expected)))
               (fail! (str "invalid expected artifact fingerprints for " dep)))
           arts (reduce-kv
                 (fn [acc label raw]
                   (let [src (->path raw)]
                     (when (or (symlink? src) (not (regular-file? src))
                               (not= (.normalize (.toAbsolutePath src)) (real-or-normal src)))
                       (fail! (str "invalid declared input artifact: " src)))
                     (let [target (.resolve (->path root) (revisions/sha256-hex (str dep "\u0000" label)))]
                       (with-open [channel (Files/newByteChannel
                                            src (into-array OpenOption [StandardOpenOption/READ
                                                                       LinkOption/NOFOLLOW_LINKS]))
                                   stream (Channels/newInputStream channel)]
                         (Files/copy stream target (make-array CopyOption 0)))
                       (when (some? expected)
                         (when (not= (get expected label) (sha256-file target))
                           (fail! (str "assumed input artifact changed before materialization: " dep "/" label))))
                       (assoc acc label (str "/inputs/" (.getFileName target))))))
                 {} (or (get record "artifacts") {}))]
       (assoc copied dep {"attempt_id" (get record "attempt_id") "model" (get record "model") "artifacts" arts})))
   {} (or inputs {})))

;; ---------------------------------------------------------------------------
;; artifacts

(defn- walk-files
  "{relative-path snapshot-fn-result} for every non-directory entry under dir, never following links."
  [dir f]
  (let [root (->path dir)
        acc (volatile! {})]
    (when (directory? root)
      (Files/walkFileTree
       root
       (proxy [SimpleFileVisitor] []
         (visitFile [file _]
           (vswap! acc assoc (str (.relativize root file)) (f file))
           FileVisitResult/CONTINUE))))
    @acc))

(defn snapshot-output
  "Fingerprint (sha256 + mtime) of every regular file in the output directory,
  taken before a run so artifacts left by a previous attempt can be detected."
  [output-dir]
  (walk-files output-dir
              (fn [f] (if (Files/isRegularFile f nofollow)
                        {:sha (sha256-file f)
                         :mtime (.toMillis (Files/getLastModifiedTime f nofollow))}
                        {:other true}))))

(defn- snapshot-inputs [dir]
  (walk-files dir (fn [f] (if (Files/isRegularFile f nofollow) (sha256-file f) :non-regular))))

(defn- posix-parts [raw]
  (remove #(or (= "" %) (= "." %)) (str/split raw #"/")))

(defn validate-artifacts
  "Validate the worker response `data` against `output` and return
  {\"artifacts\" {label \"output/<path>\"} \"metrics\" m}.  With a `pre`
  snapshot (see `snapshot-output`) a declared file untouched since before the
  run is rejected as stale."
  ([data output] (validate-artifacts data output nil))
  ([data output pre]
   (let [artifacts (get data "artifacts")
         metrics (if (contains? data "metrics") (get data "metrics") {})]
     (when-not (and (map? artifacts) (map? metrics))
       (fail! "worker response must contain artifact and metrics objects"))
     (let [out (->path output)
           out-real (try (.toRealPath out no-links) (catch java.io.IOException _ nil))
           rels (reduce-kv
                 (fn [acc label raw]
                   (when-not (and (string? label) (seq label) (string? raw) (seq raw))
                     (fail! "invalid artifact label or path"))
                   (let [parts (vec (posix-parts raw))]
                     (when (or (str/starts-with? raw "/") (some #{".."} parts))
                       (fail! (str "artifact path escapes output directory: " raw)))
                     (loop [cur out [p & more] parts]
                       (when p
                         (let [nxt (.resolve cur ^String p)]
                           (when (symlink? nxt)
                             (fail! (str "artifact path contains symlink: " raw)))
                           (recur nxt more))))
                     (let [target (reduce #(.resolve ^Path %1 ^String %2) out parts)
                           real (try (.toRealPath ^Path target no-links) (catch java.io.IOException _ nil))]
                       (when-not (and real out-real (.startsWith real out-real))
                         (fail! (str "artifact is missing or escapes output directory: " raw)))
                       (when-not (regular-file? target)
                         (fail! (str "artifact is not a regular file: " raw)))
                       (let [rel (str/join "/" parts)]
                         (when-let [before (and pre (get pre rel))]
                           (when (and (:sha before)
                                      (= (:sha before) (sha256-file target))
                                      (= (:mtime before) (.toMillis (Files/getLastModifiedTime target nofollow))))
                             (fail! (str "stale artifact from a previous attempt: " raw))))
                         (assoc acc label (if (seq parts) (str "output/" rel) "output"))))))
                 {} artifacts)]
       {"artifacts" rels "metrics" metrics}))))

;; ---------------------------------------------------------------------------
;; bwrap argv

(defn bwrap-argv
  "Build the full bwrap command line.  `venv` is the map from
  `resolve-venv-executable` (extra read-only mounts) or nil for a system binary."
  [{:keys [bwrap staged work output resolved args venv]}]
  (let [{:keys [venv-root home-parent base-prefix-parent]} venv
        ro (fn [p] ["--ro-bind" p p])]
    (vec (concat
          [bwrap "--die-with-parent" "--new-session" "--unshare-user" "--unshare-pid" "--unshare-net"
           "--ro-bind" "/usr" "/usr" "--symlink" "usr/bin" "/bin"
           "--symlink" "usr/lib" "/lib" "--symlink" "usr/lib64" "/lib64"
           "--proc" "/proc" "--dev" "/dev" "--tmpfs" "/tmp"
           "--dir" "/work" "--dir" "/out" "--ro-bind" (str staged) "/inputs"
           "--bind" (str work) "/work" "--bind" (str output) "/out"
           "--chdir" "/work" "--clearenv" "--setenv" "PATH" "/usr/bin:/bin"
           "--setenv" "HOME" "/nonexistent" "--setenv" "TMPDIR" "/tmp"]
          (when venv
            (concat (ro venv-root)
                    (when (and (not= home-parent venv-root) (not= home-parent base-prefix-parent))
                      (ro home-parent))
                    (when (not= base-prefix-parent venv-root)
                      (ro base-prefix-parent))))
          ["--" resolved]
          args))))

;; ---------------------------------------------------------------------------
;; execute

(defn- system-binary? [resolved]
  (or (str/starts-with? resolved "/usr/") (str/starts-with? resolved "/bin/")))

(defn- node-timeout-seconds [executor node]
  (let [v (get node "timeout_seconds")
        n (cond (number? v) (double v)
                (string? v) (try (Double/parseDouble v) (catch NumberFormatException _ nil))
                :else nil)]
    (when (and (some? v) (not (and n (Double/isFinite n) (pos? n))))
      (fail! "timeout_seconds must be positive"))
    (min (or n (double (:timeout-seconds executor))) (double (:timeout-seconds executor)))))

(defn- check-capability! [executor]
  (when-not @(:probe-ok executor)
    (let [r (try ((:probe executor) (:bwrap executor))
                 (catch Exception e {:ok? false :reason (or (ex-message e) (str e))}))]
      (if (:ok? r)
        (reset! (:probe-ok executor) true)
        (fail! (str "isolation unavailable: " (or (:reason r) "bwrap cannot create namespaces")))))))

(defn- resolve-worker [executor]
  (let [argv0 (first (:argv executor))
        resolved (if (str/starts-with? argv0 "/") argv0 (find-exe argv0 (:path executor)))]
    (when-not resolved (fail! "worker executable not found"))
    (let [normal (str (.normalize (->path resolved)))]
      (if (and (system-binary? normal)
               (system-binary? (str (real-or-normal normal)))
               (regular-file? normal))
        {:resolved normal :venv nil}
        (if-let [venv (resolve-venv-executable normal)]
          {:resolved normal :venv venv}
          (fail! (str "worker executable must be a system binary under /usr or /bin, "
                      "or a valid Python virtualenv executable")))))))

(defn- tail-chars [^String s n]
  (if (> (count s) n) (subs s (- (count s) n)) s))

(defn- read-worker-json [text]
  (with-open [reader (PushbackReader. (StringReader. text) 64)]
    (let [response (json/read reader)]
      (when-not (map? response) (throw (ex-info "response is not an object" {})))
      (loop []
        (let [c (.read reader)]
          (cond
            (neg? c) response
            (#{9 10 13 32} c) (recur)
            :else (throw (ex-info "trailing content" {}))))))))

(defn- run-attempt [executor node inputs attempt output started]
  (check-capability! executor)
  (let [{:keys [resolved venv]} (resolve-worker executor)
        pre (snapshot-output output)
        work (str (Files/createTempDirectory (->path attempt) "worker-" no-attrs))
        staged (str (Files/createTempDirectory (->path attempt) "inputs-" no-attrs))
        io-dir (str (Files/createTempDirectory (->path attempt) "io-" no-attrs))]
    (try
      (let [copied (copy-inputs inputs staged)
            staged-before (snapshot-inputs staged)
            request (json/write-str {"node" node "inputs" copied "workdir" "/work" "output_dir" "/out"})
            stdin-path (str io-dir "/stdin.json")
            stdout-path (str io-dir "/stdout")
            stderr-path (str io-dir "/stderr")
            _ (spit stdin-path request)
            argv (bwrap-argv {:bwrap (:bwrap executor) :staged staged :work work :output output
                              :resolved resolved :args (rest (:argv executor)) :venv venv})
            r ((:run-process executor)
               {:argv argv :env {"PATH" "/usr/bin:/bin"} :cwd attempt
                :stdin-path stdin-path :stdout-path stdout-path :stderr-path stderr-path
                :timeout-ms (max 1 (Math/round (* 1000.0 (node-timeout-seconds executor node))))
                :cancel (:cancel executor) :grace-ms 1000})
            read-file (fn [p] (if (.exists (io/file p)) (slurp p) ""))]
        (cond
          (:cancelled? r) (fail! "worker cancelled")
          (:timed-out? r) (fail! "worker timed out")
          (seq (:survivors r)) (fail! "sandbox process tree did not stop")
          (:tree-unverified? r) (fail! "could not verify that the sandbox process tree stopped")
          (:spawn-failed? r) (fail! (str "worker failed to start: " (:spawn-error r)))
          (not (and (:exit r) (zero? (:exit r))))
          (fail! (str "worker exited " (:exit r) ": " (tail-chars (read-file stderr-path) 2000))))
        (when (not= staged-before (snapshot-inputs staged))
          (fail! "input artifacts were mutated by the worker"))
        (let [data (try (read-worker-json (read-file stdout-path))
                        (catch Exception e
                          (fail! (str "invalid worker JSON response: " (ex-message e)))))
              result (validate-artifacts data output pre)
              duration (elapsed started)]
          (update result "metrics"
                  (fn [m] (reduce (fn [m [k v]] (if (contains? m k) m (assoc m k v)))
                                  m [["duration_seconds" duration] ["input_tokens" nil]
                                     ["output_tokens" nil] ["cost_usd" nil]])))))
      (finally
        (delete-tree! work)
        (delete-tree! staged)
        (delete-tree! io-dir)))))

(defn execute
  "Run one attempt (Python `__call__`).  `node` and `inputs` are JSON-shaped
  maps; returns {\"artifacts\" {label \"output/<path>\"} \"metrics\" {...}} or
  throws a SpeculationError (with :metrics in ex-data)."
  [executor node inputs attempt-dir]
  (let [started (System/nanoTime)
        node (stringify node)
        inputs (stringify inputs)]
    (try
      (when (not= (.normalize (.toAbsolutePath (->path attempt-dir))) (real-or-normal attempt-dir))
        (fail! "attempt directory cannot contain a symlink"))
      (let [attempt (str (.toRealPath (->path attempt-dir) no-links))
            output (str attempt "/output")]
        (when (symlink? output) (fail! "output directory cannot be a symlink"))
        (Files/createDirectories (->path output) no-attrs)
        (run-attempt executor node inputs attempt output started))
      (catch java.io.IOException e
        (throw (speculation-error (str "cannot execute isolated worker: " (ex-message e))
                                  {"duration_seconds" (elapsed started)
                                   "input_tokens" nil "output_tokens" nil "cost_usd" nil})))
      (catch clojure.lang.ExceptionInfo e
        (if (and (speculation-error? e) (nil? (:metrics (ex-data e))))
          (throw (ex-info (ex-message e)
                          (assoc (ex-data e) :metrics {"duration_seconds" (elapsed started)
                                                       "input_tokens" nil "output_tokens" nil "cost_usd" nil})
                          e))
          (throw e))))))
