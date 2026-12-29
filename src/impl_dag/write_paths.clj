(ns impl-dag.write-paths
  "Where a node's declared `writes` live.

  The planner prompt asks for relative paths and the agents run in the target
  git worktree, so a relative write is relative to that worktree, never to the
  run directory. An absolute write is used as it is."
  (:require [clojure.java.io :as jio]
            [impl-dag.document :as document])
  (:import [java.nio.file Files LinkOption Path]))

(defn find-git-root
  "Walk up from `start` looking for a `.git` entry.

  `.git` is a directory in a main checkout and a file (gitdir pointer) in a
  linked worktree, so existence is the test, not directory-ness.

  Returns the absolute path to the git root, or nil when no `.git` is found
  (not a git repository)."
  [start]
  (loop [dir (.getAbsoluteFile (java.io.File. (str start)))]
    (if (.exists (java.io.File. dir ".git"))
      (.getAbsolutePath dir)
      (let [parent (.getParentFile dir)]
        (when (and parent (not= parent dir))
          (recur parent))))))

(defn worktree
  "The worktree the agents of `system` write in: an explicit `:worktree`, else
  the git root of the directory they run in. nil when that is no worktree."
  [system]
  (or (:worktree system)
      (find-git-root (or (:cwd system) (System/getProperty "user.dir")))))

(defn absolute? [write]
  (.isAbsolute (jio/file write)))

(defn- real-path
  "`path` with links followed in the part that exists."
  ^Path [^Path path]
  (if (Files/exists path (make-array LinkOption 0))
    (.toRealPath path (make-array LinkOption 0))
    ;; a dangling link exists only when links are not followed
    (if (Files/isSymbolicLink path)
      (real-path (.normalize (.resolveSibling path (Files/readSymbolicLink path))))
      (if-let [parent (.getParent path)]
        (.resolve (real-path parent) (.getFileName path))
        path))))

(defn- inside?
  "True when `path` is `root` or below it, by name and after links."
  [^Path root ^Path path]
  (and (.startsWith path root)
       (.startsWith (real-path path) (real-path root))))

(defn resolve-write
  "Absolute path of the declared `write`. A relative one is resolved against
  `root`; it raises a DagError when `root` is unknown (nil) or when `..` or a
  link leads outside of it."
  [root node-id write]
  (cond
    (absolute? write) write
    (nil? root)
    (throw (document/dag-error
            (str "node " node-id " declared relative write '" write
                 "' but the target worktree is unknown; run impl-dag from inside the"
                 " target git worktree, or write the absolute path in dag.json")))
    :else
    (let [base (.normalize (.toAbsolutePath (.toPath (jio/file root))))
          path (.normalize (.resolve base ^String write))]
      (when-not (inside? base path)
        (throw (document/dag-error
                (str "node " node-id " declared write '" write
                     "' which leaves the worktree " root))))
      (str path))))

(defn check-writes!
  "Refuse a declared write that `resolve-write` cannot place."
  [root nodes]
  (doseq [[node-id node] nodes
          write (get node "writes" [])]
    (resolve-write root node-id write)))
