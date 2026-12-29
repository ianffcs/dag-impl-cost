(ns impl-dag.process-test
  "OBS-14: real-process tests for impl-dag.process (sh scripts only; no model,
  no network)."
  (:require [clojure.java.io :as io]
            [clojure.string :as str]
            [clojure.test :refer [deftest is use-fixtures]]
            [impl-dag.process :as process]
            [impl-dag.process.cleanup :as cleanup])
  (:import [java.nio.file Files]
           [java.nio.file.attribute FileAttribute]))

(def ^:private made-dirs (atom []))

(defn- tmp-dir []
  (let [d (str (Files/createTempDirectory "implproc" (make-array FileAttribute 0)))]
    (swap! made-dirs conj d)
    d))

(defn- delete-tree! [path]
  (doseq [^java.io.File f (reverse (file-seq (io/file path)))]
    (.delete f)))

(use-fixtures :once
  (fn [t] (try (t) (finally (run! delete-tree! @made-dirs) (reset! made-dirs [])))))

(defn- script!
  "Write `body` to <dir>/<name>.sh and return its path."
  [dir name body]
  (let [path (str dir "/" name ".sh")]
    (spit path body)
    path))

(defn- run [dir body & {:as opts}]
  (let [sh (script! dir "s" body)]
    (process/run-process
     (merge {:argv ["/bin/sh" sh]
             :env {}
             :cwd dir
             :stdout-path (str dir "/out.txt")
             :stderr-path (str dir "/err.txt")
             :timeout-ms 20000
             :grace-ms 300}
            opts))))

(defn- zombie? [pid]
  (if (.exists (io/file "/proc/self/stat"))
    ;; slurp fails on procfs ("Invalid argument"), which would make every pid look dead
    (try (let [s (String. (java.nio.file.Files/readAllBytes
                           (java.nio.file.Path/of (str "/proc/" pid "/stat") (make-array String 0))))
               rest (subs s (inc (.lastIndexOf ^String s ")")))]
           (contains? #{"Z" "X"} (second (str/split (str/trim rest) #"\s+"))))
         (catch Exception _ true))
    ;; no Linux procfs (FreeBSD, macOS): ask ps; a vanished pid prints nothing
    (let [p (.start (ProcessBuilder. ^java.util.List ["/bin/ps" "-o" "stat=" "-p" (str pid)]))
          st (str/trim (slurp (.getInputStream p)))]
      (.waitFor p)
      (or (str/blank? st) (str/starts-with? st "Z")))))

(defn- alive? [pid]
  (let [h (.orElse (java.lang.ProcessHandle/of pid) nil)]
    (boolean (and h (.isAlive h) (not (zombie? pid))))))

(defn- wait-for-file [path]
  (loop [n 0]
    (cond
      (and (.exists (io/file path)) (not (str/blank? (slurp path)))) (slurp path)
      (> n 200) (throw (ex-info (str "pid file never appeared " path) {}))
      :else (do (Thread/sleep 25) (recur (inc n))))))

(defn- pids [s] (mapv #(Long/parseLong %) (str/split-lines (str/trim s))))

(deftest exit-codes-pass-through
  (let [dir (tmp-dir)]
    (doseq [code [0 1 3 42]]
      (let [r (run dir (str "exit " code))]
        (is (= code (:exit r)))
        (is (false? (:timed-out? r)))
        (is (false? (:cancelled? r)))
        (is (number? (:duration-ms r)))))))

(deftest stdout-and-stderr-go-to-their-files
  (let [dir (tmp-dir)
        r (run dir "echo to-out; echo to-err 1>&2; exit 3")]
    (is (= 3 (:exit r)))
    (is (= "to-out\n" (slurp (:stdout-path r))))
    (is (= "to-err\n" (slurp (:stderr-path r))))))

(deftest stdin-is-closed
  (let [dir (tmp-dir)
        r (run dir "if read line; then echo got-input; else echo eof; fi")]
    (is (= "eof\n" (slurp (:stdout-path r))))))

(deftest cwd-is-honoured
  (let [dir (tmp-dir)
        sub (str dir "/sub")
        _ (.mkdirs (io/file sub))
        r (run dir "pwd" :cwd sub)]
    (is (= (.getCanonicalPath (io/file sub))
           (str/trim (slurp (:stdout-path r)))))))

(deftest env-is-exactly-the-given-map
  (let [dir (tmp-dir)
        r (run dir "env" :env {"ONLY_ME" "yes"})
        lines (set (str/split-lines (slurp (:stdout-path r))))]
    (is (contains? lines "ONLY_ME=yes"))
    (is (not-any? #(str/starts-with? % "HOME=") lines))
    (is (not-any? #(str/starts-with? % "JAVA_") lines))
    (is (not-any? #(str/starts-with? % "USER=") lines))
    (is (not-any? #(str/starts-with? % "CLASSPATH=") lines))))

(deftest missing-binary-throws
  (let [dir (tmp-dir)]
    (is (thrown? java.io.IOException
                 (process/run-process {:argv ["/nonexistent/binary-xyz"]
                                       :env {} :cwd dir
                                       :stdout-path (str dir "/o") :stderr-path (str dir "/e")
                                       :timeout-ms 1000})))))

(deftest timeout-kills-child-and-grandchild
  (let [dir (tmp-dir)
        pf (str dir "/pids")
        inner (script! dir "inner" (str "sleep 300 &\necho $! >> " pf "\nwait\n"))
        r (run dir (str "echo $$ >> " pf "\n/bin/sh " inner " &\nsleep 300 &\necho $! >> " pf "\nwait\n")
               :timeout-ms 1500)
        ids (pids (slurp pf))]
    (is (true? (:timed-out? r)))
    (is (false? (:cancelled? r)))
    (is (>= (count ids) 3))
    (is (empty? (:survivors r)))
    (is (not-any? alive? ids))))

(deftest timeout-escalates-to-force-kill-when-term-is-ignored
  (let [dir (tmp-dir)
        pf (str dir "/pids")
        r (run dir (str "trap '' TERM\nsleep 300 &\necho $! >> " pf "\nwait\nwait\n")
               :timeout-ms 1200 :grace-ms 300)
        ids (pids (slurp pf))]
    (is (true? (:timed-out? r)))
    (is (empty? (:survivors r)))
    (is (not-any? alive? ids))))

(deftest cancellation-kills-the-tree
  (let [dir (tmp-dir)
        pf (str dir "/pids")
        cancel (promise)
        fut (future (run dir (str "sleep 300 &\necho $! >> " pf "\nsleep 300\n")
                         :cancel cancel :timeout-ms 60000))]
    (wait-for-file pf)
    (deliver cancel :stop)
    (let [r (deref fut 20000 ::hung)
          ids (pids (slurp pf))]
      (is (not= ::hung r))
      (is (true? (:cancelled? r)))
      (is (false? (:timed-out? r)))
      (is (empty? (:survivors r)))
      (is (not-any? alive? ids)))))

(deftest already-cancelled-never-leaves-a-process
  (let [dir (tmp-dir)
        pf (str dir "/pids")
        cancel (doto (promise) (deliver :stop))
        r (run dir (str "echo $$ > " pf "\nsleep 300\n") :cancel cancel)]
    (is (true? (:cancelled? r)))
    (when (.exists (io/file pf))
      (is (not-any? alive? (pids (slurp pf)))))))

(deftest non-zero-exit-never-masked-by-timeout-flags
  (let [dir (tmp-dir)
        r (run dir "exit 7" :timeout-ms 5000)]
    (is (= 7 (:exit r)))
    (is (false? (:timed-out? r)))))

(deftest orphaned-background-process-is-cleaned-up-on-normal-exit
  (let [dir (tmp-dir)
        pf (str dir "/pids")
        r (run dir (str "sleep 300 &\necho $! >> " pf "\nsleep 0.5\nexit 0\n"))
        ids (pids (slurp pf))]
    (is (= 0 (:exit r)))
    (is (not-any? alive? ids))))

;; ---- OBS-14 wave 3 M4: process-group cleanup

(deftest immediate-orphan-after-exit-0-is-killed
  (let [dir (tmp-dir)
        pf (str dir "/pids")
        r (run dir (str "sleep 300 &\necho $! >> " pf "\nexit 0\n"))
        ids (pids (slurp pf))]
    (is (= 0 (:exit r)))
    (is (not-any? alive? ids))
    (is (empty? (:survivors r)))
    (is (= (set ids) (set (:orphans-killed r))))))

(deftest double-forked-process-reparented-to-init-dies-on-timeout
  (let [dir (tmp-dir)
        pf (str dir "/pids")
        r (run dir (str "( sleep 300 & echo $! >> " pf " )\nsleep 300\n") :timeout-ms 1000)
        ids (pids (slurp pf))]
    (is (true? (:timed-out? r)))
    (is (seq ids))
    (is (not-any? alive? ids))
    (is (empty? (:survivors r)))))

(deftest child-spawned-by-term-trap-during-grace-dies
  (let [dir (tmp-dir)
        pf (str dir "/pids")
        r (run dir (str "trap 'sleep 301 & echo $! >> " pf "; exit 0' TERM\n"
                        "sleep 300 &\nwait\nwait\n")
               :timeout-ms 800 :grace-ms 500)
        ids (pids (slurp pf))]
    (is (true? (:timed-out? r)))
    (is (seq ids))
    (is (not-any? alive? ids))
    (is (empty? (:survivors r)))))

(deftest survivors-are-reported-truthfully-when-a-process-escapes
  ;; a descendant in its own session AND its own group, whose parent is gone
  ;; before the kill, is unreachable; that is documented, not asserted dead.
  ;; Here we assert the weaker truthful property: whatever :survivors lists
  ;; is really alive, and everything else in the tree is dead.
  (let [dir (tmp-dir)
        pf (str dir "/pids")
        r (run dir (str "sleep 300 &\necho $! >> " pf "\nsleep 300\n") :timeout-ms 800)
        ids (pids (slurp pf))]
    (is (every? alive? (:survivors r)))
    (is (not-any? alive? (remove (set (:survivors r)) ids)))))

(deftest pre-cancelled-run-never-starts-the-process
  (let [dir (tmp-dir)
        marker (str dir "/started")
        cancel (doto (promise) (deliver :stop))
        r (run dir (str "echo hi > " marker "\nsleep 300\n") :cancel cancel)]
    (is (true? (:cancelled? r)))
    (is (nil? (:exit r)))
    (is (not (.exists (io/file marker))))))

(deftest spawn-failure-with-nil-paths-leaks-no-temp-files
  ;; A private :temp-dir, not the shared java.io.tmpdir: other JVMs running
  ;; the suite concurrently create implproc-* files there and made a global
  ;; count flaky.
  (let [dir (tmp-dir)]
    (dotimes [_ 3]
      (is (thrown? java.io.IOException
                   (process/run-process {:argv ["/nonexistent/binary-xyz"] :env {}
                                         :timeout-ms 1000 :temp-dir dir}))))
    (is (empty? (.listFiles (io/file dir))))))

;; ---- OBS-14 wave 4

(deftest w4-start-failure-leaks-no-temp-files-and-is-spawn-failed
  (let [dir (tmp-dir)
        rs (doall (repeatedly 3 #(process/run-process {:argv ["/bin/sh" "-c" "true"] :env {}
                                                       :cwd "/nonexistent-implproc-cwd"
                                                       :timeout-ms 1000 :temp-dir dir})))]
    (doseq [r rs]
      (is (true? (:spawn-failed? r)))
      (is (nil? (:exit r)))
      (is (string? (:spawn-error r)))
      (is (= "" (:stdout r))))
    (is (empty? (.listFiles (io/file dir))))))

(deftest temp-dir-option-places-and-removes-internal-temp-files
  (let [dir (tmp-dir)
        seen (atom nil)
        r (process/run-process {:argv ["/bin/sh" "-c" (str "ls " dir)] :env {"PATH" "/usr/bin:/bin"}
                                :timeout-ms 5000 :temp-dir dir})]
    (reset! seen (:stdout r))
    (is (= 0 (:exit r)))
    (is (str/includes? @seen "implproc-out") "captured stdout went through a temp file in :temp-dir")
    (is (empty? (.listFiles (io/file dir))) "temp files are removed afterwards")))

(deftest w4-bad-shebang-is-spawn-failed-not-nonzero-exit
  (let [dir (tmp-dir)
        bad (script! dir "bad" "#!/nonexistent/interp\necho hi\n")
        _ (.setExecutable (io/file bad) true)
        r (process/run-process {:argv [bad] :env {} :cwd dir :timeout-ms 5000})]
    (is (true? (:spawn-failed? r)))
    (is (nil? (:exit r)))
    (is (str/includes? (:spawn-error r) "bad interpreter"))))

(deftest w4-legit-exit-126-from-a-valid-script-is-not-spawn-failed
  (let [dir (tmp-dir)
        ok (script! dir "ok" "#!/bin/sh\nexit 126\n")
        _ (.setExecutable (io/file ok) true)
        r (process/run-process {:argv [ok] :env {} :cwd dir :timeout-ms 5000})]
    (is (not (:spawn-failed? r)))
    (is (= 126 (:exit r)))))

(deftest w4-relative-argv0-resolves-against-cwd
  (let [dir (tmp-dir)
        sub (str dir "/sub")
        _ (.mkdirs (io/file sub))
        rel (script! sub "rel" "#!/bin/sh\necho rel-ran\n")
        _ (.setExecutable (io/file rel) true)
        r (process/run-process {:argv ["./sub/rel.sh"] :env {} :cwd dir :timeout-ms 5000})]
    (is (not (:spawn-failed? r)))
    (is (= 0 (:exit r)))
    (is (= "rel-ran\n" (:stdout r)))))

(deftest w4-survivors-is-computed-from-the-live-set
  (let [victims {10 :a 11 :b 12 :c}]
    (is (= [10 12] (process/survivors victims #{:a :c})))
    (is (= [] (process/survivors victims #{})))
    (is (= [10 11 12] (process/survivors victims (constantly true))))))

(deftest w4-pid-reuse-filter-drops-processes-that-predate-the-child
  (let [t0 (java.time.Instant/parse "2026-01-01T00:00:10Z")
        before (.minusSeconds t0 5)
        after (.plusSeconds t0 5)]
    (is (= #{2 3 4} (process/not-before {1 before 2 t0 3 after 4 nil} t0)))
    (is (= #{1 2} (process/not-before {1 before 2 t0} nil)) "unknown child start filters nothing")))

;; ---- OBS-14 wave 5

(def ^:private kill-tree! @#'process/kill-tree!)

(deftest w5-kill-tree-never-signals-a-handle-older-than-the-child
  (let [signalled (atom [])
        t0 (java.time.Instant/parse "2026-01-01T00:00:10Z")
        me (java.lang.ProcessHandle/current)
        r (kill-tree! 2147483646 [me] 20 t0
                      {:start-instant (fn [_] (.minusSeconds t0 5))
                       :alive? (constantly true)
                       :signal! (fn [h force?] (swap! signalled conj [(.pid ^java.lang.ProcessHandle h) force?]))})]
    (is (= [] @signalled) "a pre-child (pid-reuse) handle is never signalled")
    (is (= [] (:survivors r)))
    (is (= [] (:killed r)))))

(deftest w5-kill-tree-reports-survivors-from-the-live-set
  (let [signalled (atom [])
        me (java.lang.ProcessHandle/current)
        mypid (.pid me)
        r (kill-tree! 2147483646 [me] 20 nil
                      {:start-instant (fn [_] nil)
                       :alive? (fn [h] (= mypid (.pid ^java.lang.ProcessHandle h)))
                       :signal! (fn [h force?] (swap! signalled conj [(.pid ^java.lang.ProcessHandle h) force?]))})]
    (is (= [mypid] (:survivors r)) "an unkillable live victim is reported")
    (is (some #(= [mypid false] %) @signalled) "TERM was sent")
    (is (some #(= [mypid true] %) @signalled) "KILL was escalated")))

(deftest w5-crlf-shebang-is-spawn-failed
  (let [dir (tmp-dir)
        bad (script! dir "crlf" "#!/bin/sh\r\necho hi\r\n")
        _ (.setExecutable (io/file bad) true)
        r (process/run-process {:argv [bad] :env {} :cwd dir :timeout-ms 5000})]
    (is (true? (:spawn-failed? r)))
    (is (nil? (:exit r)))
    (is (str/includes? (str (:spawn-error r)) "bad interpreter"))))

(deftest w5-bare-argv0-resolves-on-the-childs-env-path
  (let [dir (tmp-dir)
        bin (str dir "/bin")
        _ (.mkdirs (io/file bin))
        tool (script! bin "w5uniquetool" "#!/bin/sh\necho tool-ran\n")
        _ (.setExecutable (io/file tool) true)
        _ (.renameTo (io/file tool) (io/file bin "w5uniquetool"))
        r (try (process/run-process {:argv ["w5uniquetool"] :env {"PATH" bin} :cwd dir :timeout-ms 5000})
               (catch java.io.IOException e {:threw (ex-message e)}))
        empty-dir (str dir "/empty")
        _ (.mkdirs (io/file empty-dir))
        r2 (try (process/run-process {:argv ["w5uniquetool"] :env {"PATH" empty-dir} :cwd dir :timeout-ms 5000})
                (catch java.io.IOException e {:threw (ex-message e)}))]
    (is (nil? (:threw r)))
    (is (= 0 (:exit r)))
    (is (= "tool-ran\n" (:stdout r)))
    (is (string? (:threw r2)) "not on the child's PATH -> missing binary")))

(deftest w5-relative-shebang-interpreter-resolves-against-cwd
  (let [dir (tmp-dir)
        interp (script! dir "interp" "#!/bin/sh\nexec /bin/sh \"$1\"\n")
        _ (.setExecutable (io/file interp) true)
        _ (.renameTo (io/file interp) (io/file dir "interp"))
        main (script! dir "main" "#!./interp\necho via-interp\n")
        _ (.setExecutable (io/file main) true)
        r (process/run-process {:argv [main] :env {} :cwd dir :timeout-ms 5000})]
    (is (not (:spawn-failed? r)) (str (:spawn-error r)))
    (is (= 0 (:exit r)))
    (is (= "via-interp\n" (:stdout r)))))

(deftest w4-direct-setsid-child-of-a-live-parent-is-killed-by-the-descendant-net
  ;; the child leaves the group (new session) while its parent stays alive, so
  ;; only the descendant walk can reach it.
  ;; needs setsid(1) (util-linux); FreeBSD and macOS have none.
  (when (some #(.canExecute (io/file % "setsid")) ["/usr/bin" "/bin" "/usr/local/bin"])
  (let [dir (tmp-dir)
        pf (str dir "/pids")
        r (run dir (str "setsid sh -c 'echo $$ >> " pf "; exec sleep 300' &\nsleep 300\n")
               :timeout-ms 1500)
        ids (pids (slurp pf))]
    (try
      (is (true? (:timed-out? r)))
      (is (= 1 (count ids)))
      (is (not-any? alive? ids))
      (finally
        (doseq [pid ids :when (alive? pid)]
          (.destroyForcibly ^java.lang.ProcessHandle (.get (java.lang.ProcessHandle/of pid)))))))))

;; ---- listing failures (FreeBSD: the process table grew between two sysctls)

(def ^:private listing-error
  "What ProcessHandle.descendants() throws on FreeBSD during a spawn burst."
  #(RuntimeException. "Cannot allocate memory"))

(def ^:private real-descendants @#'process/tree-descendants)

(deftest a-failed-listing-while-polling-does-not-end-the-stage
  (let [calls (atom 0)]
    (with-redefs [process/tree-descendants
                  (fn [h] (if (odd? (swap! calls inc)) (throw (listing-error)) (real-descendants h)))]
      (let [r (run (tmp-dir) "sleep 0.3\nexit 3\n")]
        (is (< 1 @calls))
        (is (= 3 (:exit r)))
        (is (false? (:timed-out? r)))
        (is (= [] (:survivors r)))
        (is (not (:tree-unverified? r)))))))

(deftest descendants-seen-before-listing-fails-are-still-killed
  (let [dir (tmp-dir)
        pf (str dir "/pids")
        seen (atom #{})
        broken? (atom false)
        signalled (atom #{})
        real-signal @#'process/signal!]
    ;; no process group: only the remembered descendants reach the sleeper
    (with-redefs [cleanup/for-os (constantly cleanup/portable-descendant-tree)
                  process/tree-descendants
                  (fn [h]
                    (when @broken? (throw (listing-error)))
                    (let [found (real-descendants h)]
                      (when (seq found)
                        (swap! seen into (map #(.pid ^java.lang.ProcessHandle %)) found)
                        (reset! broken? true))
                      found))
                  process/signal! (fn [^java.lang.ProcessHandle h force?]
                                    (swap! signalled conj (.pid h))
                                    (real-signal h force?))]
      (let [r (run dir (str "sleep 300 &\necho $! > " pf "\nwait\n") :timeout-ms 1500)
            pid (first (pids (slurp pf)))]
        (try
          (is (true? (:timed-out? r)))
          (is (contains? @seen pid))
          (is (contains? @signalled pid))
          (is (not (alive? pid)))
          (is (true? (:tree-unverified? r)) "no listing worked at cleanup")
          (finally
            (when (alive? pid)
              (.destroyForcibly ^java.lang.ProcessHandle (.get (java.lang.ProcessHandle/of pid))))))))))

(deftest a-tree-that-was-never-listed-is-not-called-clean
  ;; the child stays until a listing has been tried: one that ends before the
  ;; first poll was never listed for a reason this test does not cover
  (let [dir (tmp-dir)
        tried (io/file dir "tried")]
    (with-redefs [cleanup/for-os (constantly cleanup/portable-descendant-tree)
                  process/tree-descendants
                  (fn [_]
                    (spit tried "listing was tried")
                    (throw (listing-error)))]
      (let [r (run dir "while [ ! -e tried ]; do sleep 0.05; done\nexit 0\n")]
        (is (= 0 (:exit r)))
        (is (true? (:tree-unverified? r)))))))

(deftest cleanup-retries-a-failed-listing-a-bounded-number-of-times
  (let [me (java.lang.ProcessHandle/current)
        opts {:start-instant (fn [_] nil) :alive? (constantly true) :signal! (fn [_ _])
              :adapter (assoc cleanup/portable-descendant-tree :group-pids (constantly nil))}
        calls (atom 0)]
    (with-redefs [process/tree-descendants
                  (fn [_] (if (< (swap! calls inc) 3) (throw (listing-error)) []))]
      (let [r (kill-tree! nil [me] 0 nil (assoc opts :alive? (fn [_] (< @calls 3))))]
        (is (= 3 @calls))
        (is (false? (:unlisted? r)))))))

(deftest an-unrelated-listing-error-is-not-swallowed
  (with-redefs [process/tree-descendants (fn [_] (throw (UnsupportedOperationException. "no process API")))]
    (is (thrown-with-msg? UnsupportedOperationException #"no process API"
                          (run (tmp-dir) "sleep 0.2\n")))))

(deftest freebsd-liveness-does-not-need-ps
  (let [me (java.lang.ProcessHandle/current)]
    (with-redefs [cleanup/ps-table (constantly nil)]
      (is (true? ((:alive? cleanup/freebsd-process-group) me))
          "a live process is not reported dead because ps failed")
      (is (nil? ((:group-pids cleanup/freebsd-process-group) 1))))))

(deftest a-failed-process-info-read-does-not-end-the-stage
  (let [calls (atom 0) real @#'process/process-info]
    (with-redefs [process/process-info
                  (fn [h] (if (odd? (swap! calls inc)) (throw (listing-error)) (real h)))]
      (let [r (run (tmp-dir) "sleep 0.2\nexit 4\n")]
        (is (< 1 @calls))
        (is (= 4 (:exit r)))
        (is (= [] (:survivors r)))))))
