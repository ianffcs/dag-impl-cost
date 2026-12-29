(ns observability.private-root-test
  (:require [clojure.java.io :as io]
            [clojure.test :refer [deftest is testing]]
            [observability.private-root :as sut])
  (:import [java.nio.file Files LinkOption Path]
           [java.nio.file.attribute FileAttribute PosixFilePermissions]))

(def ^:private nofollow (into-array LinkOption [LinkOption/NOFOLLOW_LINKS]))

(defn- with-temp-dir [f]
  (let [dir (Files/createTempDirectory "private-root-test" (make-array FileAttribute 0))]
    (try (f dir)
         (finally
           (doseq [file (reverse (file-seq (.toFile dir)))]
             (Files/deleteIfExists (.toPath ^java.io.File file)))))))

(defn- mode [path]
  (PosixFilePermissions/toString
   (Files/getPosixFilePermissions (.toPath (io/file path)) nofollow)))

(defn- directory! [^Path path permissions]
  (Files/createDirectory path (make-array FileAttribute 0))
  (Files/setPosixFilePermissions path (PosixFilePermissions/fromString permissions))
  (str path))

(deftest the-default-root-follows-the-state-home
  (is (= "/srv/state/dag-impl-cost-obs" (sut/default-root {"XDG_STATE_HOME" "/srv/state"})))
  (doseq [environment [{} {"XDG_STATE_HOME" ""} {"XDG_STATE_HOME" "relative/state"}]]
    (is (= (str (System/getProperty "user.home") "/.local/state/dag-impl-cost-obs")
           (sut/default-root environment)))))

(deftest a-missing-root-and-its-parents-are-created-private
  (with-temp-dir
    (fn [dir]
      (let [root (str dir "/state/obs")]
        (is (= root (sut/prepare! root)))
        (is (= "rwx------" (mode root)))
        (is (= "rwx------" (mode (str dir "/state"))))
        (testing "a second start accepts the same root"
          (is (= root (sut/prepare! root))))))))

(deftest a-root-other-accounts-can-use-is-refused
  (doseq [permissions ["rwxrwx---" "rwx----w-" "rwxr-x---" "rwx-----x"]]
    (with-temp-dir
      (fn [^Path dir]
        (let [root (directory! (.resolve dir "obs") permissions)]
          (is (thrown-with-msg? clojure.lang.ExceptionInfo #"open to other accounts.*chmod 700"
                                (sut/prepare! root)))
          (is (= permissions (mode root))))))))

(deftest a-root-owned-by-another-account-is-refused
  (with-temp-dir
    (fn [^Path dir]
      (let [root (directory! (.resolve dir "obs") "rwx------")]
        (is (thrown-with-msg? clojure.lang.ExceptionInfo #"owned by another account"
                              (sut/prepare! root {:owner-uid (constantly -1)})))))))

(deftest a-root-that-is-not-a-real-directory-is-refused
  (with-temp-dir
    (fn [^Path dir]
      (let [target (.resolve dir "target")
            link (.resolve dir "link")
            dangling (.resolve dir "dangling")
            file (.resolve dir "file")]
        (directory! target "rwx------")
        (Files/createSymbolicLink link target (make-array FileAttribute 0))
        (Files/createSymbolicLink dangling (.resolve dir "absent") (make-array FileAttribute 0))
        (spit (str file) "")
        (doseq [root [link dangling file]]
          (is (thrown-with-msg? clojure.lang.ExceptionInfo #"not a real directory"
                                (sut/prepare! (str root)))))
        (is (not (Files/exists (.resolve dir "absent") nofollow)))))))

(deftest a-relative-root-is-refused
  (is (thrown-with-msg? clojure.lang.ExceptionInfo #"not an absolute path"
                        (sut/prepare! "?/.local/state/dag-impl-cost-obs"))))
