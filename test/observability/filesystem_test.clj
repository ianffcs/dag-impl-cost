(ns observability.filesystem-test
  "OBS-13 fix wave 3 (X1, m2): the REAL filesystem adapter must give true
  mutual exclusion.  POSIX fcntl locks are per-process, so closing any
  descriptor on a lock file releases the process's lock; these tests run
  against the real adapter (never fakes) and an external fcntl.lockf probe."
  (:require [clojure.string :as str]
            [clojure.test :refer [deftest is testing]]
            [observability.events :as events]
            [observability.filesystem :as rfs]
            [observability.io :as io]
            [observability.fakes :as fakes])
  (:import [java.io File]
           [java.nio.file Files Paths]
           [java.nio.file.attribute FileAttribute PosixFilePermissions]))

(defn- temp-dir ^File []
  (.toFile (Files/createTempDirectory "obs-fs-test" (make-array FileAttribute 0))))

(defn- acquire-spin
  "Spin on the non-blocking protocol acquire until a handle is obtained."
  [fs path]
  (loop []
    (or (io/acquire-lock! fs path)
        (do (Thread/sleep 0 100000) (recur)))))

(deftest owned-payload-list-and-delete
  (let [fs (rfs/real-filesystem)
        root (str (temp-dir) "/attempt")]
    (io/mkdirs! fs (str root "/nested/deeper"))
    (io/write-atomic! fs (str root "/z.bin") "z")
    (io/write-atomic! fs (str root "/nested/a.bin") "a")
    (io/write-atomic! fs (str root "/nested/deeper/m.bin") "m")
    (is (= ["nested/a.bin" "nested/deeper/m.bin" "z.bin"]
           (io/list-owned-payloads fs root)))
    (is (= [(str root "/nested/a.bin") (str root "/z.bin")]
           (io/delete-owned-payloads! fs root ["nested/a.bin" "z.bin"])))
    (is (= ["nested/deeper/m.bin"] (io/list-owned-payloads fs root)))))

(deftest owned-payload-delete-validates-before-mutating
  (let [fs (rfs/real-filesystem)
        root (str (temp-dir) "/attempt")]
    (io/mkdirs! fs root)
    (io/write-atomic! fs (str root "/keep.bin") "keep")
    (is (thrown? Exception
                 (io/delete-owned-payloads! fs root ["keep.bin" "../outside"])))
    (is (= ["keep.bin"] (io/list-owned-payloads fs root)))
    (is (thrown? Exception
                 (io/delete-owned-payloads! fs root ["missing.bin"])))
    (is (= ["keep.bin"] (io/list-owned-payloads fs root)))))

(deftest owned-payload-walk-and-delete-reject-symlinks
  (let [fs (rfs/real-filesystem)
        dir (temp-dir)
        root (.toPath dir)
        outside (Files/createTempFile "obs-fs-outside" ".bin" (make-array FileAttribute 0))]
    (try
      (Files/createSymbolicLink (.resolve root "link.bin") outside (make-array FileAttribute 0))
      (is (thrown? Exception (io/list-owned-payloads fs (str root))))
      (is (thrown? Exception (io/delete-owned-payloads! fs (str root) ["link.bin"])))
      (is (Files/exists (.resolve root "link.bin") (make-array java.nio.file.LinkOption 0)))
      (finally
        (Files/deleteIfExists (.resolve root "link.bin"))
        (Files/deleteIfExists outside)))))

(deftest fake-owned-payload-methods
  (let [{fs :filesystem state :state} (fakes/fake-filesystem)
        root "/attempt"]
    (io/mkdirs! fs root)
    (io/write-atomic! fs (str root "/b") "b")
    (io/write-atomic! fs (str root "/nested/a") "a")
    (is (= ["b" "nested/a"] (io/list-owned-payloads fs root)))
    (is (= [(str root "/nested/a")] (io/delete-owned-payloads! fs root ["nested/a"])))
    (is (= #{(str root "/b")} (set (keys (:files @state)))))))

(deftest real-lock-counter-is-exact
  (testing "8 threads x 500 lock/read/yield/write increments lose nothing"
    (let [fs (rfs/real-filesystem)
          lp (str (temp-dir) "/x.lock")
          counter (atom 0)
          overlap (atom 0)
          inside (atom 0)
          futs (doall
                 (for [_ (range 8)]
                   (future
                     (dotimes [_ 500]
                       (let [h (acquire-spin fs lp)]
                         (when (> (swap! inside inc) 1) (swap! overlap inc))
                         (let [v @counter]
                           (Thread/yield)
                           (reset! counter (inc v)))
                         (swap! inside dec)
                         (io/release-lock! fs h))))))]
      (run! deref futs)
      (is (= 0 @overlap))
      (is (= 4000 @counter)))))

(declare python-lockf-probe)

(deftest real-lock-counter-is-exact-across-many-paths
  (testing "8 threads x 500 increments spread over 10 lock paths lose nothing"
    (let [fs (rfs/real-filesystem)
          dir (temp-dir)
          paths (vec (for [i (range 10)] (str dir "/p" i ".lock")))
          counters (vec (repeatedly 10 #(atom 0)))
          futs (doall
                 (for [t (range 8)]
                   (future
                     (dotimes [i 500]
                       (let [k (mod (+ t i) 10)
                             h (acquire-spin fs (paths k))
                             c (counters k)
                             v @c]
                         (Thread/yield)
                         (reset! c (inc v))
                         (io/release-lock! fs h))))))]
      (run! deref futs)
      (is (= 4000 (reduce + (map deref counters))))
      (is (= 0 (rfs/open-lock-count))))))

(deftest lock-registry-fds-are-bounded
  (testing "after N distinct lock paths are acquired and released, no channel stays open"
    (let [fs (rfs/real-filesystem)
          dir (temp-dir)
          before (rfs/open-lock-count)]
      (dotimes [i 200]
        (io/release-lock! fs (io/acquire-lock! fs (str dir "/l" i ".lock"))))
      (is (= before (rfs/open-lock-count)))))
  (testing "a held lock keeps its channel; release drops it"
    (let [fs (rfs/real-filesystem)
          lp (str (temp-dir) "/held.lock")
          before (rfs/open-lock-count)
          h (io/acquire-lock! fs lp)]
      (is (= (inc before) (rfs/open-lock-count)))
      (is (nil? @(future (io/acquire-lock! fs lp))))
      (is (= (inc before) (rfs/open-lock-count)))
      (io/release-lock! fs h)
      (is (= before (rfs/open-lock-count)))))
  (testing "a failed acquire leaks nothing and does not release the held fcntl lock"
    (let [fs (rfs/real-filesystem)
          lp (str (temp-dir) "/held2.lock")
          h (io/acquire-lock! fs lp)]
      (dotimes [_ 50] (is (nil? @(future (io/acquire-lock! fs lp)))))
      (is (= "BLOCKED EAGAIN" (python-lockf-probe lp)))
      (io/release-lock! fs h)
      (is (= "ACQUIRED" (python-lockf-probe lp))))))

(deftest real-emit-event-concurrent-sequences-unique
  (testing "8 threads x 25 emit-event on a real outbox yield exactly 1..200"
    (let [fs (rfs/real-filesystem)
          outbox (str (temp-dir) "/outbox")
          futs (doall
                 (for [t (range 8)]
                   (future
                     (doall
                       (for [i (range 25)]
                         (events/emit-event fs outbox "run:x:evt" "run-1" "user-1"
                                            (str "fk:" t ":" i) {:t t :i i}))))))
          seqs (vec (mapcat deref futs))
          on-disk (sort (map #(get % "sequence_number") (events/read-events fs outbox)))]
      (is (= (range 1 201) (sort seqs)))
      (is (= (range 1 201) on-disk)))))

(defn- python-lockf-probe
  "Run python3 -I fcntl.lockf(LOCK_EX|LOCK_NB) on `path`; return trimmed stdout."
  [path]
  (let [code (str "import errno, fcntl\n"
                  "f=open(" (pr-str path) ",'r+')\n"
                  "try:\n"
                  " fcntl.lockf(f,fcntl.LOCK_EX|fcntl.LOCK_NB); print('ACQUIRED')\n"
                  "except OSError as e: print('BLOCKED', errno.errorcode.get(e.errno, e.errno))\n")
        p (.start (ProcessBuilder. ["python3" "-I" "-c" code]))]
    (.waitFor p)
    (str/trim (slurp (.getInputStream p)))))

(deftest cross-process-lock-excludes-python-lockf
  (let [fs (rfs/real-filesystem)
        lp (str (temp-dir) "/outbox.lock")]
    (testing "held lock blocks an external fcntl.lockf (EAGAIN: 11 on Linux, 35 on BSD)"
      (let [h (io/acquire-lock! fs lp)]
        (is (some? h))
        (is (= "BLOCKED EAGAIN" (python-lockf-probe lp)))
        (io/release-lock! fs h)))
    (testing "still blocked after a FAILED second in-JVM acquire"
      (let [h (io/acquire-lock! fs lp)]
        (is (some? h))
        (is (nil? @(future (io/acquire-lock! fs lp))))
        (is (= "BLOCKED EAGAIN" (python-lockf-probe lp)))
        (io/release-lock! fs h)))
    (testing "free after release"
      (is (= "ACQUIRED" (python-lockf-probe lp))))))

(deftest write-atomic-concurrent-writers-never-throw
  (testing "concurrent writers to one target: no exception, final content is one of the writes"
    (let [fs (rfs/real-filesystem)
          target (str (temp-dir) "/state.json")
          contents (mapv #(str "writer-" % "-" (apply str (repeat 200 "x"))) (range 8))
          futs (doall (for [c contents]
                        (future (dotimes [_ 100] (io/write-atomic! fs target c)))))]
      (run! deref futs)
      (is (some #{(slurp target)} contents)))))

(defn- perms-str [path]
  (PosixFilePermissions/toString
    (Files/getPosixFilePermissions (Paths/get path (make-array String 0))
                                   (make-array java.nio.file.LinkOption 0))))

(deftest write-atomic-permissions
  (let [fs (rfs/real-filesystem)
        dir (temp-dir)]
    (testing "fresh file gets the same mode as spit in the same dir (ambient umask)"
      (let [p (str dir "/fresh.json")
            q (str dir "/spit.json")]
        (io/write-atomic! fs p "x")
        (spit q "x")
        (is (= (perms-str q) (perms-str p)))))
    (testing "existing target permissions are preserved"
      (let [p (str dir "/existing.json")]
        (spit p "old")
        (Files/setPosixFilePermissions (Paths/get p (make-array String 0))
                                       (PosixFilePermissions/fromString "rw-rw-r--"))
        (io/write-atomic! fs p "new")
        (is (= "new" (slurp p)))
        (is (= "rw-rw-r--" (perms-str p)))))))

(deftest write-atomic-new-file-honours-umask-077
  (testing "under umask 077 a new file is rw------- (as spit / Python write_text)"
    (let [dir (temp-dir)
          p (str dir "/fresh.json")
          code (str "(require 'observability.filesystem 'observability.io)"
                    "(observability.io/write-atomic! (observability.filesystem/real-filesystem) "
                    (pr-str p) " \"x\")")
          cmd (str "umask 077 && exec java -cp " (pr-str (System/getProperty "java.class.path"))
                   " clojure.main -e " (pr-str code))
          pb (doto (ProcessBuilder. ["sh" "-c" cmd]) (.redirectErrorStream true))
          proc (.start pb)
          out (slurp (.getInputStream proc))]
      (is (= 0 (.waitFor proc)) out)
      (is (= "rw-------" (perms-str p))))))

(deftest private-directory-creation
  (testing "real filesystem"
    (let [fs (rfs/real-filesystem)
          dir (temp-dir)
          nested (str dir "/a/b")]
      (is (true? (io/private-directory! fs nested)))
      (is (= ["rwx------" "rwx------"] (map perms-str [(str dir "/a") nested])))
      (testing "an existing directory keeps its mode, and access by others is reported"
        (doseq [[mode private?] {"rwxr-xr-x" false "rwxr-x---" false "rwx--x--x" false "rwx------" true}]
          (Files/setPosixFilePermissions (Paths/get nested (make-array String 0))
                                         (PosixFilePermissions/fromString mode))
          (is (= private? (io/private-directory! fs nested)) mode)
          (is (= mode (perms-str nested)))))
      (spit (str dir "/file") "")
      (is (thrown? java.io.IOException (io/private-directory! fs (str dir "/file"))))))
  (testing "fake filesystem"
    (let [{fs :filesystem state :state} (fakes/fake-filesystem)]
      (is (true? (io/private-directory! fs "/run")))
      (is (contains? (:dirs @state) "/run"))
      (swap! state assoc-in [:files "/file"] "")
      (is (thrown? java.io.IOException (io/private-directory! fs "/file"))))))

(deftest release-lock-is-idempotent-per-handle
  (let [fs (rfs/real-filesystem)
        lp (str (temp-dir) "/idem.lock")
        h (io/acquire-lock! fs lp)]
    (io/release-lock! fs h)
    (io/release-lock! fs h)
    (let [started (promise) done (promise)
          t2 (future (let [h2 (io/acquire-lock! fs lp)]
                       (deliver started (some? h2))
                       @done
                       (io/release-lock! fs h2)
                       :ok))]
      (is (true? (deref started 5000 :timeout)))
      (is (nil? @(future (io/acquire-lock! fs lp))))
      (deliver done true)
      (is (= :ok @t2)))))

(deftest nested-acquire-same-thread-fails-fast
  (let [fs (rfs/real-filesystem)
        lp (str (temp-dir) "/outbox.lock")
        h (io/acquire-lock! fs lp)]
    (try
      (testing "same-thread re-acquire throws immediately, not after 30 s"
        (let [t0 (System/nanoTime)
              ex (try (io/acquire-lock! fs lp) nil (catch Exception e e))]
          (is (some? ex))
          (is (= :observability.filesystem/reentrant-lock (:type (ex-data ex))))
          (is (< (/ (- (System/nanoTime) t0) 1e9) 1.0))))
      (testing "emit-event inside a held outbox lock fails fast"
        (let [outbox (str (temp-dir) "/outbox")
              _ (io/mkdirs! fs outbox)
              lock-h (io/acquire-lock! fs (str outbox "/outbox.lock"))
              t0 (System/nanoTime)
              ex (try (events/emit-event fs outbox "run:x:evt" "r" "u" "fk" {})
                      nil (catch Exception e e))]
          (io/release-lock! fs lock-h)
          (is (some? ex))
          (is (< (/ (- (System/nanoTime) t0) 1e9) 1.0))))
      (finally (io/release-lock! fs h)))
    (testing "other threads still get nil while held; reacquire works after release"
      (let [h2 (io/acquire-lock! fs lp)]
        (is (nil? @(future (io/acquire-lock! fs lp))))
        (io/release-lock! fs h2))
      (let [h3 (io/acquire-lock! fs lp)]
        (is (some? h3))
        (io/release-lock! fs h3)))))

(deftest lock-survives-directory-delete-recreate
  (let [fs (rfs/real-filesystem)
        dir (temp-dir)
        lp (str dir "/sub/outbox.lock")]
    (io/release-lock! fs (io/acquire-lock! fs lp))
    (doseq [f (reverse (file-seq (File. (str dir "/sub"))))] (.delete ^File f))
    (let [h (io/acquire-lock! fs lp)]
      (is (some? h))
      (is (.exists (File. lp)))
      (is (= "BLOCKED EAGAIN" (python-lockf-probe lp)))
      (io/release-lock! fs h))))
