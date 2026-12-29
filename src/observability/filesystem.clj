(ns observability.filesystem
  "OBS-08: Real-filesystem adapter implementing observability.io/FileSystem.

  Atomic writes use a temp file in the same directory followed by an atomic
  rename, so a reader never observes a partially written artifact.  Locks are
  process-safe: an exclusive java.nio FileLock is held on a sidecar lock file
  for the duration of a critical section, so two JVMs (or two threads) cannot
  create the same run concurrently.

  Lock registry (OBS-14 fd bound): the process-wide registry holds an entry
  only while a lock is HELD (one open FileChannel per held lock, zero for idle
  paths).  POSIX fcntl locks are per-process, so closing ANY descriptor on a
  lock file drops the process's lock; hence a channel is closed only inside
  release-lock!, after the FileLock is released, and every acquire/release
  decision runs under (locking lock-registry).  A contended acquire finds the
  entry and returns nil without opening a descriptor; a path free in this JVM
  gets a fresh channel (and so handles dir delete/recreate), which is closed
  at once if another process holds the fcntl lock (this process holds no lock
  on that file, so the close drops nothing).  Limitation: two different
  canonical paths hard-linked to one inode are not coordinated in-JVM."
  (:require [clojure.java.io :as io]
            [observability.io :as obs-io])
  (:import [java.io File]
           [java.nio ByteBuffer]
           [java.nio.channels Channels FileChannel FileLock]
           [java.nio.charset StandardCharsets]
           [java.nio.file Files LinkOption Path SecureDirectoryStream StandardCopyOption StandardOpenOption]
           [java.nio.file.attribute BasicFileAttributeView BasicFileAttributes FileAttribute
            PosixFilePermissions]
           [java.security DigestInputStream MessageDigest]
           [java.util HexFormat]))

(defn- parent-dir
  "Return the parent directory string for a path, or nil."
  [path]
  (some-> (io/file path) .getParentFile))

(defn- ensure-parents!
  "Create the parent directories of `path` when present."
  [path]
  (when-let [parent (parent-dir path)]
    (.mkdirs parent)))

(defn- lock-file-path
  "Return the lock file path for a lock path.  The path IS the lock file
  (OBS-13 B3): callers pass Python's lock paths (outbox.lock, identity.lock)
  and no suffix is added, so the on-disk names equal the oracle's."
  [path]
  (str path))

(defonce ^{:private true
           :doc "Process-wide registry of HELD locks only: canonical lock path
  -> {:channel :holder}.  An entry exists exactly while some thread holds the
  lock, so the registry retains one fd per currently-held lock and none for
  idle paths (OBS-14).  Every read-modify-write of the registry, and every
  channel open/close, happens inside (locking lock-registry), so no two
  threads can both believe they hold a path, and a channel is closed only by
  its holder's release, after the fcntl lock is released."}
  lock-registry
  (atom {}))

(defn open-lock-count
  "Number of lock channels (file descriptors) the process-wide registry
  currently retains.  Diagnostic/test hook for the OBS-14 fd bound."
  []
  (count @lock-registry))

(defn- open-lock-channel! [^File file]
  (FileChannel/open (.toPath file)
                    (into-array java.nio.file.OpenOption
                                [StandardOpenOption/CREATE StandardOpenOption/WRITE LinkOption/NOFOLLOW_LINKS])))

(defn- try-lock!
  "Non-blocking acquire of `lock-path`.  Returns a handle, or nil when the
  lock is held (by another thread here, or another process).  Throws
  ::reentrant-lock when the calling thread already holds it.

  The whole decision runs under (locking lock-registry):
  - registry entry present => held in this JVM: nil (or throw if by us),
    without opening any descriptor;
  - absent => open a fresh channel on the live file (so a deleted/recreated
    lock dir is handled for free), tryLock; on failure close that channel
    (this process holds no fcntl lock on the file, so closing drops nothing)
    and return nil; on success register it."
  [lock-path]
  (let [file (File. ^String lock-path)
        _ (ensure-parents! lock-path)
        canonical (.getCanonicalPath file)
        me (Thread/currentThread)]
    (locking lock-registry
      (if-let [held (get @lock-registry canonical)]
        (if (identical? (:holder held) me)
          (throw (ex-info (str "re-entrant lock acquire on a path this thread already holds: " lock-path)
                          {:type ::reentrant-lock :path (str lock-path)}))
          nil)
        (let [^FileChannel channel (open-lock-channel! file)]
          (try
            (if-let [lock (.tryLock channel)]
              (do (swap! lock-registry assoc canonical {:channel channel :holder me})
                  {:canonical canonical :channel channel :file-lock lock
                   :released (atom false)})
              (do (.close channel) nil))
            (catch Throwable t
              (try (.close channel) (catch Exception _ nil))
              (throw t))))))))

(defn- preserve-permissions!
  "Give `tmp` the existing target's POSIX permissions.  For a fresh target
  nothing is done: `tmp` was created with default attributes, so the OS applied
  the umask (0666 & ~umask), as spit / Python write_text do.  Silent no-op off
  POSIX."
  [tmp target]
  (try
    (when (Files/exists target (make-array LinkOption 0))
      (Files/setPosixFilePermissions
        tmp (Files/getPosixFilePermissions target (make-array LinkOption 0))))
    (catch UnsupportedOperationException _ nil)))

(defn- create-temp-file
  "Create a uniquely named empty file in `dir` with default attributes (mode
  0666 & ~umask), retrying on name collision."
  [dir prefix suffix]
  (loop [n 0]
    (let [path (.resolve ^java.nio.file.Path dir
                         (str prefix (Long/toUnsignedString (.nextLong (java.util.concurrent.ThreadLocalRandom/current))) suffix))
          created (try (Files/createFile path (make-array FileAttribute 0))
                       (catch java.nio.file.FileAlreadyExistsException e
                         (when (>= n 100) (throw e))
                         nil))]
      (or created (recur (inc n))))))

(def ^:private nofollow (into-array LinkOption [LinkOption/NOFOLLOW_LINKS]))
(def ^:private noattrs (make-array FileAttribute 0))

(def ^:private ^java.util.Set owner-only (PosixFilePermissions/fromString "rwx------"))

(defn- create-private-directory! [^Path path]
  (if (contains? (.supportedFileAttributeViews (.getFileSystem path)) "posix")
    (do (Files/createDirectories
          path (into-array FileAttribute [(PosixFilePermissions/asFileAttribute owner-only)]))
        (.containsAll owner-only (Files/getPosixFilePermissions path (make-array LinkOption 0))))
    (do (Files/createDirectories path noattrs)
        nil)))

(defn- force-directory! [^Path path]
  (with-open [channel (FileChannel/open path
                                         (into-array java.nio.file.OpenOption
                                                     [StandardOpenOption/READ LinkOption/NOFOLLOW_LINKS]))]
    (.force channel true)))

(defn- write-file-atomic! [path content synced?]
  (ensure-parents! path)
  (let [target (.toPath (File. ^String path))
        parent (.getParent (.toAbsolutePath target))
        tmp (create-temp-file parent (str (.getFileName target) ".") ".tmp")]
    (try
      (with-open [writer (if synced?
                           (Files/newBufferedWriter tmp StandardCharsets/UTF_8 (make-array java.nio.file.OpenOption 0))
                           (io/writer (.toFile tmp)))]
        (.write writer ^String content))
      (preserve-permissions! tmp target)
      (when synced?
        (with-open [channel (FileChannel/open tmp
                                               (into-array java.nio.file.OpenOption [StandardOpenOption/WRITE]))]
          (.force channel true)))
      (Files/move tmp target
                  (into-array java.nio.file.CopyOption
                              [StandardCopyOption/REPLACE_EXISTING StandardCopyOption/ATOMIC_MOVE]))
      (when synced?
        (force-directory! parent))
      (finally
        (Files/deleteIfExists tmp))))
  path)

(defn- secure-artifact [^SecureDirectoryStream directory [^Path child & remaining] hash?]
  (if (seq remaining)
    (with-open [next-directory (.newDirectoryStream directory child nofollow)]
      (secure-artifact next-directory remaining hash?))
    (let [view (.getFileAttributeView directory child BasicFileAttributeView nofollow)
          attrs (.readAttributes view)]
      (when-not (.isRegularFile attrs)
        (throw (java.io.IOException. "artifact is not a regular file")))
      (when hash?
        (let [digest (MessageDigest/getInstance "SHA-256")
              options #{StandardOpenOption/READ LinkOption/NOFOLLOW_LINKS}]
          (with-open [channel (.newByteChannel directory child options noattrs)
                      input (DigestInputStream. (Channels/newInputStream channel) digest)]
            (.transferTo input (java.io.OutputStream/nullOutputStream))
            (when (instance? FileChannel channel)
              (.force ^FileChannel channel true)))
          (.formatHex (HexFormat/of) (.digest digest)))))))

(defn- owned-relative-path ^Path [relative]
  (when-not (and (string? relative) (not (empty? relative)))
    (throw (java.io.IOException. (str "invalid owned relative path: " relative))))
  (let [path (.toPath (io/file relative))]
    (when (or (.isAbsolute path)
              (some #{"." ".." ""} (map str (iterator-seq (.iterator path)))))
      (throw (java.io.IOException. (str "invalid owned relative path: " relative))))
    path))

(defn- with-owned-directory
  "Open each root component relative to a pinned descriptor without following links."
  [^SecureDirectoryStream directory components f]
  (if-let [^Path child (first components)]
    (with-open [next-directory (.newDirectoryStream directory child nofollow)]
      (with-owned-directory next-directory (next components) f))
    (f directory)))

(defn- with-owned-root [root f]
  (let [path (.normalize (.toAbsolutePath (.toPath (io/file root))))]
    (with-open [directory (Files/newDirectoryStream (.getRoot path))]
      (when-not (instance? SecureDirectoryStream directory)
        (throw (java.io.IOException. "secure owned directory access is unavailable")))
      (with-owned-directory directory (iterator-seq (.iterator path)) #(f % path)))))

(defn- owned-attributes ^BasicFileAttributes [^SecureDirectoryStream directory ^Path child]
  (.readAttributes (.getFileAttributeView directory child BasicFileAttributeView nofollow)))

(defn- owned-payloads [^SecureDirectoryStream directory prefix]
  (reduce
    (fn [paths ^Path entry]
      (let [child (.getFileName entry)
            relative (if prefix (str prefix "/" child) (str child))
            attrs (owned-attributes directory child)]
        (cond
          (.isRegularFile attrs) (conj paths relative)
          (.isDirectory attrs)
          (with-open [nested (.newDirectoryStream directory child nofollow)]
            (into paths (owned-payloads nested relative)))
          :else (throw (java.io.IOException. (str "not an owned payload or directory: " relative))))))
    [] (iterator-seq (.iterator directory))))

(defn- with-owned-payload [^SecureDirectoryStream root ^Path relative f]
  (let [parts (vec (iterator-seq (.iterator relative)))]
    (with-owned-directory
      root (butlast parts)
      (fn [^SecureDirectoryStream directory]
        (let [child (last parts)]
          (when-not (.isRegularFile (owned-attributes directory child))
            (throw (java.io.IOException. (str "not an owned regular payload: " relative))))
          (f directory child))))))

(defn real-filesystem
  "Create a FileSystem adapter backed by the real filesystem."
  []
  (reify obs-io/FileSystem
    (mkdirs! [_ path]
      (.mkdirs (File. path))
      path)

    (write-atomic! [_ path content]
      (write-file-atomic! path content false))

    (read-file [_ path]
      (let [f (File. path)]
        (when (.exists f)
          (slurp f))))

    (exists? [_ path]
      (.exists (File. path)))

    (delete! [_ path]
      (.delete (File. path)))

    (last-modified [_ path]
      (.lastModified (File. path)))

    (append-line! [_ path line]
      (ensure-parents! path)
      (spit (File. path) (str line "\n") :append true)
      path)

    ;; Non-blocking (nil when held), as the FileSystem protocol promises and
    ;; callers spin with their own deadlines.  See try-lock!.
    (acquire-lock! [_ path]
      (try-lock! (lock-file-path path)))

    ;; Idempotent per handle.  Under the registry monitor: release the fcntl
    ;; lock, close the channel (safe: lock already released), drop the entry.
    ;; Only then can another thread's acquire see the path as free.
    (release-lock! [_ handle]
      (when handle
        (let [{:keys [canonical ^FileChannel channel ^FileLock file-lock released]} handle]
          (when (compare-and-set! released false true)
            (locking lock-registry
              (try
                (when (.isValid file-lock) (.release file-lock))
                (finally
                  (try (.close channel) (catch Exception _ nil))
                  (swap! lock-registry dissoc canonical)))))))
      nil)

    (list-dir [_ path]
      (let [f (io/file path)]
        (when (.isDirectory f)
          (let [children (.listFiles f)]
            (when children
              (reduce (fn [acc child]
                        (if (.isDirectory child)
                          (update acc :dirs conj (.getName child))
                          (update acc :files conj (.getName child))))
                      {:dirs [] :files []}
                      (sort-by #(.getName %) (seq children))))))))

    obs-io/AdaptiveFileSystem
    (canonical-path [_ path]
      (.getCanonicalPath (io/file path)))
    (private-directory! [_ path]
      (create-private-directory! (.toPath (io/file path))))
    (owned-directory! [_ parent name exclusive?]
      (let [path (.toPath (io/file parent name))]
        (when-not (Files/isDirectory (.getParent path) nofollow)
          (throw (java.io.IOException. (str "not an owned parent directory: " parent))))
        (try
          (Files/createDirectory path noattrs)
          (force-directory! (.getParent path))
          (catch java.nio.file.FileAlreadyExistsException exc
            (when (or exclusive? (not (Files/isDirectory path nofollow)))
              (throw exc))))
        (str path)))
    (owned-directory? [_ path]
      (Files/isDirectory (.toPath (io/file path)) nofollow))
    (read-owned-file [_ path]
      (let [path (.toPath (io/file path))]
        (try
          (when-not (Files/isRegularFile path nofollow)
            (throw (java.io.IOException. (str "not an owned regular file: " path))))
          (with-open [in (Files/newInputStream path
                                              (into-array java.nio.file.OpenOption
                                                          [StandardOpenOption/READ LinkOption/NOFOLLOW_LINKS]))]
            (str (.decode (.newDecoder StandardCharsets/UTF_8)
                          (ByteBuffer/wrap (.readAllBytes in)))))
          (catch java.nio.file.NoSuchFileException _ nil)
          (catch java.io.IOException exc
            (when-not (Files/notExists path nofollow)
              (throw exc))))))
    (write-synced! [_ path content]
      (write-file-atomic! path content true))
    (artifact-fingerprint [_ root relative hash?]
      (let [root-path (.toAbsolutePath (.toPath (io/file root)))]
        (with-open [directory (Files/newDirectoryStream (.getRoot root-path))]
          (when-not (instance? SecureDirectoryStream directory)
            (throw (java.io.IOException. "secure artifact directory access is unavailable")))
          (secure-artifact directory (concat (iterator-seq (.iterator root-path))
                                             (iterator-seq (.iterator (.normalize (.toPath (io/file relative))))))
                           hash?))))
    (list-owned-payloads [_ root]
      (with-owned-root root (fn [directory _] (vec (sort (owned-payloads directory nil))))))
    (delete-owned-payloads! [_ root relative-paths]
      (let [paths (mapv owned-relative-path (distinct relative-paths))]
        (with-owned-root
          root
          (fn [directory ^Path root-path]
            ;; Complete validation before the first mutation. Recheck each file
            ;; at deletion time; descriptor-relative unlink cannot follow a link.
            (doseq [path paths]
              (with-owned-payload directory path (fn [_ _] nil)))
            (mapv (fn [^Path path]
                    (with-owned-payload directory path
                      (fn [^SecureDirectoryStream parent ^Path child]
                        (.deleteFile parent child)))
                    (str (.resolve root-path path)))
                  paths)))))))
