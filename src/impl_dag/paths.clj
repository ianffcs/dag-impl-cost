(ns impl-dag.paths
  "Resolve the three path domains used by the CLI.

  Skill assets follow the installed skill, mutable state follows the user,
  and relative project inputs/outputs follow the invoking process CWD."
  (:require [clojure.java.io :as io]
            [clojure.string :as str]))

(defn- checkout-root
  [^java.io.File start]
  (let [start (.getAbsoluteFile start)]
    (loop [dir (if (.isDirectory start) start (.getParentFile start))]
      (cond
        (nil? dir) nil
        (.isFile (java.io.File. dir "deps.edn")) (.getPath dir)
        :else (recur (.getParentFile dir))))))

(defn- resource-root
  []
  (when-let [url (or (io/resource "impl_dag/paths__init.class")
                     (io/resource "impl_dag/paths.clj"))]
    (case (.getProtocol url)
      "file" (checkout-root (java.io.File. (.toURI url)))
      "jar" (let [uri-text (subs (.getPath url) 0 (.indexOf (.getPath url) "!/"))
                  jar (java.io.File. (java.net.URI. uri-text))
                  parent (.getParentFile jar)
                  parent-name (some-> parent .getName)]
              (if (#{"lib" "target"} parent-name)
                (some-> parent .getParentFile .getPath)
                (some-> parent .getPath)))
      nil)))

(def ^:private discovered-skill-root
  (or (resource-root) (System/getProperty "user.dir")))

(defn skill-root
  "Return the immutable skill asset root. IMPL_DAG_HOME explicitly overrides
  the code/checkout location; blank overrides are ignored."
  [env]
  (or (not-empty (some-> (get env "IMPL_DAG_HOME") str str/trim))
      discovered-skill-root))

(defn state-root
  "Return the user state directory. Explicit IMPL_DAG_STATE_DIR wins, then
  XDG_STATE_HOME, then ~/.local/state/impl-dag."
  [env]
  (or (not-empty (some-> (get env "IMPL_DAG_STATE_DIR") str str/trim))
      (str (or (not-empty (some-> (get env "XDG_STATE_HOME") str str/trim))
               (str (System/getProperty "user.home") java.io.File/separator
                    ".local" java.io.File/separator "state"))
           java.io.File/separator "impl-dag")))

(defn packaged-skill?
  "True when the skill root has the packaged JAR layout."
  [env]
  (.isFile (java.io.File. (str (skill-root env) java.io.File/separator
                               "lib" java.io.File/separator "impl-dag.jar"))))
