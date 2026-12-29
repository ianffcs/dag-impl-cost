(ns observability.private-root
  "The per-user directory that holds observability data when no path is configured."
  (:require [clojure.string :as str])
  (:import [com.sun.security.auth.module UnixSystem]
           [java.nio.file FileAlreadyExistsException Files LinkOption Path Paths]
           [java.nio.file.attribute FileAttribute PosixFilePermission PosixFilePermissions]))

(def ^:private nofollow (into-array LinkOption [LinkOption/NOFOLLOW_LINKS]))

(def ^:private owner-only
  (into-array FileAttribute
              [(PosixFilePermissions/asFileAttribute
                (PosixFilePermissions/fromString "rwx------"))]))

(def ^:private owner-permissions
  #{PosixFilePermission/OWNER_READ PosixFilePermission/OWNER_WRITE
    PosixFilePermission/OWNER_EXECUTE})

(defn- absolute? [path]
  (.isAbsolute (Paths/get path (make-array String 0))))

(defn default-root
  "Resolve the default root without touching the filesystem: under
  XDG_STATE_HOME when it is an absolute path, else under ~/.local/state."
  [environment]
  (let [state-home (some-> (get environment "XDG_STATE_HOME") str/trim)]
    (str (if (and (not (str/blank? state-home)) (absolute? state-home))
           state-home
           (str (System/getProperty "user.home") "/.local/state"))
         "/dag-impl-cost-obs")))

(defn- owner-uid [^Path path]
  (Integer/toUnsignedLong (Files/getAttribute path "unix:uid" nofollow)))

(defn- current-uid []
  ;; JDK 27 cannot construct UnixSystem for an account with no passwd entry, as
  ;; in a container; on Linux the owner of /proc/self is the same account
  (let [self (Paths/get "/proc/self" (make-array String 0))]
    (if (Files/exists self (make-array LinkOption 0))
      (Integer/toUnsignedLong (Files/getAttribute self "unix:uid" (make-array LinkOption 0)))
      (.getUid (UnixSystem.)))))

(defn- refuse! [root reason]
  (throw (ex-info (str "unsafe observability directory " root ": " reason)
                  {:type ::unsafe-root :root root})))

(defn prepare!
  "Create `root` with mode 0700, or verify that an existing one is private to
  the current account. Missing parents are created 0700 too. Returns `root`;
  throws ::unsafe-root otherwise."
  ([root] (prepare! root {}))
  ([root {:keys [owner-uid] :or {owner-uid owner-uid}}]
   (when-not (absolute? root)
     (refuse! root "not an absolute path"))
   (let [path (Paths/get root (make-array String 0))]
     (Files/createDirectories (.getParent path) owner-only)
     (try (Files/createDirectory path owner-only)
          (catch FileAlreadyExistsException _))
     (when-not (Files/isDirectory path nofollow)
       (refuse! root "not a real directory"))
     (when-not (= (owner-uid path) (current-uid))
       (refuse! root "owned by another account"))
     (when-not (every? owner-permissions (Files/getPosixFilePermissions path nofollow))
       (refuse! root (str "open to other accounts; run chmod 700 " root)))
     root)))
