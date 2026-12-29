(ns repl-eval
  "Evaluate code in the project nREPL: bb scripts/repl_eval.clj SOCKET [CODE],
  or clojure -M:repl-eval SOCKET [CODE] where babashka is missing.
  Without CODE, read it from stdin. Exits 1 when the evaluation fails.
  bin/impl-dag also calls it, with
    --usable SOCKET ROOT [ARG...]         exit 0 if the REPL can answer `impl-dag
                                          state-tracking ARG...` as the code now in
                                          ROOT does, 3 if that reads no stdin
    --state-tracking SOCKET DIR [ARG...]  run `impl-dag state-tracking ARG...` for DIR;
                                          exit 75 if nothing was sent to the REPL
  Speaks bencode itself: nrepl.core takes babashka half a second to connect."
  (:require [clojure.edn :as edn]
            [clojure.string :as str]
            [nrepl.bencode :as bencode])
  (:import [java.io IOException PushbackInputStream]
           [java.net SocketException UnixDomainSocketAddress]
           [java.nio.channels Channels SocketChannel]))

(defn- text [^bytes value]
  (some-> value (String. "UTF-8")))

(defn- evaluate! [^SocketChannel channel code]
  (let [in (PushbackInputStream. (Channels/newInputStream channel))]
    (bencode/write-bencode (Channels/newOutputStream channel) {"op" "eval" "code" code})
    (loop [failed? false]
      (let [{:strs [out err value status]} (bencode/read-bencode in)
            status (set (map text status))
            failed? (or failed? (boolean (some status ["eval-error" "error"])))]
        (when out (print (text out)))
        (when value (println (text value)))
        (flush)
        (when err (binding [*out* *err*] (print (text err)) (flush)))
        (if (status "done") failed? (recur failed?))))))

(defn- die [& message]
  (binding [*out* *err*] (println (apply str "repl.sh: " message)))
  (System/exit 1))

(defn- connect! [^String socket]
  (SocketChannel/open (UnixDomainSocketAddress/of socket)))

(defn- within
  "What `f` returns, or nil when it throws or takes longer than `ms`."
  [ms f]
  (deref (future (try (f) (catch Exception _ nil))) ms nil))

(defn- ask!
  "Evaluate `form`, which finds the strings `data` under :impl-dag in its nREPL
  message. Returns the printed :value, if any, and what went to :err."
  [^SocketChannel channel form data]
  (let [in (PushbackInputStream. (Channels/newInputStream channel))]
    (bencode/write-bencode (Channels/newOutputStream channel)
                           {"op" "eval" "code" (pr-str form) "impl-dag" data})
    (loop [answer {}]
      (let [{:strs [err value status]} (bencode/read-bencode in)
            answer (cond-> answer
                     value (assoc :value (text value))
                     err (update :err str (text err)))]
        (if (some #{"done"} (map text status)) answer (recur answer))))))

(def ^:private usable
  "Answers only in a REPL whose sources are those of the checkout, none of them
  changed since it started: an older definition could still be loaded. ctime also
  notices a file that was moved into place. It then sets up the command as the
  CLI does, from the caller's IMPL_DAG_ variables and .env: where that fails, or
  would depend on a directory, the usual route is left to do it."
  '(let [[root env & args] (:impl-dag nrepl.middleware.interruptible-eval/*msg*)
         env (update-keys env name) ; nREPL sends the keys of a map as keywords
         started (.getStartTime (java.lang.management.ManagementFactory/getRuntimeMXBean))
         path (fn [lib] (str (clojure.string/escape (str lib) {\. "/" \- "_"}) ".clj"))
         source (fn [lib] (clojure.java.io/file root "src" (path lib)))
         required (fn [file]
                    (with-open [in (java.io.PushbackReader. (clojure.java.io/reader file))]
                      (doall (for [[clause & specs] (filter seq? (read in)) :when (= :require clause)
                                   spec specs]
                               (if (vector? spec) (first spec) spec)))))
         unchanged? (fn [file]
                      (<= (.toMillis (java.nio.file.Files/getAttribute
                                      (.toPath file) "unix:ctime"
                                      (make-array java.nio.file.LinkOption 0)))
                          started))
         current? (loop [seen #{} [lib & more] '[impl-dag.state-tracking impl-dag.system observability.filesystem]]
                    (cond
                      (nil? lib) (unchanged? (clojure.java.io/file root "deps.edn"))
                      (or (seen lib) (not (.exists (source lib)))) (recur seen more)
                      :else (and (= (.getCanonicalPath (source lib))
                                    (.getCanonicalPath (clojure.java.io/file (clojure.java.io/resource (path lib)))))
                                 (unchanged? (source lib))
                                 (recur (conj seen lib) (into (vec more) (required (source lib)))))))]
     (when current?
       (let [env-file (get env "IMPL_DAG_ENV_FILE")
             ;; A decision memory store would keep its lock for as long as the REPL runs.
             loaded (:env ((requiring-resolve 'impl-dag.system/make-system)
                           {:env env :load-env? true :decision-memory-store nil}))]
         (when (and (or (clojure.string/blank? env-file) (.isAbsolute (clojure.java.io/file env-file)))
                    (not ((requiring-resolve 'impl-dag.decision-memory/memory-root) loaded)))
           (if ((requiring-resolve 'impl-dag.state-tracking/reads-input?) args) :reads-input :no-input))))))

(def ^:private state-tracking
  '(let [[dir input & args] (:impl-dag nrepl.middleware.interruptible-eval/*msg*)
         command (requiring-resolve 'impl-dag.state-tracking/command)
         fs ((requiring-resolve 'observability.filesystem/real-filesystem))
         out (java.io.StringWriter.)
         err (java.io.StringWriter.)
         exit (binding [*in* (java.io.StringReader. input) *out* out *err* err]
                (command {:fs fs :cwd dir} args))]
     [exit (str out) (str err)]))

(defn- usable? [socket root args]
  (let [env (into {} (filter #(str/starts-with? (key %) "IMPL_DAG_")) (System/getenv))]
    (case (within 2000 #(:value (ask! (connect! socket) usable (into [root env] args))))
      ":reads-input" 0
      ":no-input" 3
      1)))

(def ^:private nothing-sent
  "An exit code that the command never has, so that bin/impl-dag runs it itself."
  75)

(defn- run-state-tracking! [socket dir args]
  ;; Connect first: stdin must be left for the usual route when no REPL answers.
  (if-let [channel (within 2000 #(connect! socket))]
    (let [input (if (#{"-h" "--help"} (first args)) "" (slurp *in*))
          {:keys [value err]} (try (ask! channel state-tracking (into [dir input] args))
                                   (catch IOException _ {:err "it closed the connection"}))]
      (if value
        (let [[exit out err] (edn/read-string value)]
          (doseq [[^java.io.PrintStream stream ^String printed] [[System/out out] [System/err err]]]
            (.write stream (.getBytes printed "UTF-8"))
            (.flush stream))
          exit)
        (do (binding [*out* *err*]
              (println (str "impl-dag: the project REPL failed after it got the request, which may have "
                            "saved state, so it was not run again: " err)))
            1)))
    nothing-sent))

(defn- run-code! [socket code]
  (let [code (or code (slurp *in*))
        channel (try (connect! socket)
                     (catch SocketException _
                       (die "no nREPL answers on " socket "; start it with: repl.sh serve")))
        failed? (try (evaluate! channel code)
                     (catch IOException _
                       (die "the nREPL on " socket " closed the connection before it finished")))]
    (if failed? 1 0)))

(let [[mode socket dir & args] *command-line-args*]
  (System/exit
   (case mode
     "--usable" (usable? socket dir args)
     "--state-tracking" (run-state-tracking! socket dir args)
     (run-code! mode socket))))
