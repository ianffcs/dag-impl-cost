(ns impl-dag.stack-manifest
  "Defaults from the Rhizome stack manifest, beside the frozen settings table.

  The manifest is JSON at RHIZOME_STACK_MANIFEST, else
  .config/rhizome/stack.json under HOME.  Flags and env vars are consulted first
  by the callers; without a manifest every lookup is nil."
  (:require [clojure.data.json :as json]
            [clojure.java.io :as io]
            [clojure.string :as str]))

(defn- present [value]
  (when-not (str/blank? value) value))

(defn swe-dispatcher-dir
  "Declared swe checkout, or nil."
  [env]
  (let [home (present (get env "HOME"))
        path (or (present (get env "RHIZOME_STACK_MANIFEST"))
                 (some-> home (str "/.config/rhizome/stack.json")))]
    (when (and path (.isFile (io/file path)))
      (when-let [dir (present (get-in (json/read-str (slurp path)) ["checkouts" "swe" "dir"]))]
        (if (str/starts-with? dir "~/") (str home (subs dir 1)) dir)))))
