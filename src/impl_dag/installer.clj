(ns impl-dag.installer
  "OBS-19: Clojure port of scripts/install_skills.py — reversibly activate
  this checkout's skill for local coding clients.

  Mirrors install(home, source, apply, verify): a JSON report over six
  symlink targets, defaulting to a non-mutating dry run. Existing targets
  are moved under ~/.local/state/impl-dag/skill-backups/<run-id>/."
  (:require [clojure.data.json :as json]
            [clojure.string :as str]
            [impl-dag.balanced-routing :as balanced]
            [impl-dag.config :as config]
            [impl-dag.decision-backends :as decision-backends]
            [impl-dag.errors :as errors]
            [impl-dag.paths :as paths]
            [impl-dag.roles :as roles]
            [impl-dag.settings :as settings])
  (:import [java.nio.file Files LinkOption Paths]
           [java.util UUID]))

(def ^:private skill-name "impl-dag-opt-cost")

(defn- path->str [p]
  (str (.toAbsolutePath ^java.nio.file.Path p)))

(defn- exists? [^java.nio.file.Path p]
  (try (Files/exists p (make-array LinkOption 0))
       (catch Exception _ false)))

(defn- resolve-lenient [p]
  (try
    (.toAbsolutePath
     (.normalize
      (.toRealPath ^java.nio.file.Path p (make-array LinkOption 0))))
    (catch Exception _
      (.toAbsolutePath (.normalize ^java.nio.file.Path p)))))

(defn- linked? [path desired]
  (and (Files/isSymbolicLink ^java.nio.file.Path path)
       (= (resolve-lenient path) (resolve-lenient desired))))

(defn- validate-source! [source]
  (doseq [name ["SKILL.md" "WORKFLOW.md"]]
    (when-not (Files/isRegularFile (.resolve ^java.nio.file.Path source name)
                                  (make-array LinkOption 0))
      (errors/throw-error (str "source is missing " name))))
  (when-not (or (Files/isRegularFile (.resolve ^java.nio.file.Path source "deps.edn")
                                    (make-array LinkOption 0))
                (every? #(Files/isRegularFile (.resolve ^java.nio.file.Path source ^String %)
                                              (make-array LinkOption 0))
                        ["bin/impl-dag" "lib/impl-dag.jar" "pricing.json"]))
    (errors/throw-error "source must be a checkout or a packaged skill with its launcher, JAR, and pricing.json"))
  (let [text (slurp (path->str (.resolve ^java.nio.file.Path source "SKILL.md")))
        fm (re-matches #"(?s)\A---\s*\n(.*?)\n---(?:\s|$).*" text)]
    (when (or (nil? fm)
              (not (re-find #"(?m)^name:\s*[\"']?impl-dag-opt-cost[\"']?\s*$"
                            (nth fm 1))))
      (errors/throw-error "SKILL.md frontmatter name must be impl-dag-opt-cost"))))

(defn- check-config!
  "Refuse a source whose local `.env` its own CLI cannot load.  The package
  never contains that file, but the CLI reads it from the skill root, so one
  copied there by hand would make every command of the new version fail.

  The `.env` text is read through the injected filesystem seam when one is
  provided (install accepts an :fs FileSystem adapter), falling back to the
  real filesystem otherwise; parsing is `impl-dag.config/parse-env`."
  [source fs]
  (let [file (.resolve ^java.nio.file.Path source ".env")
        file-str (path->str file)
        exists? (if fs (.exists? fs file-str) (exists? file))]
    (when exists?
      (try
        (let [text (if fs (.read-file fs file-str) (slurp file-str))
              env (config/parse-env text ".env")]
          (decision-backends/configured-backend env)
          (balanced/provider-policy env)
          (settings/int-setting env "IMPL_DAG_MAX_NODES")
          (roles/config-from-env env))
        (catch Exception exc
          (errors/throw-error
           (str "this version cannot load " file-str ": " (ex-message exc)
                "; correct or remove that file and install again")))))))

(defn- targets [home]
  (let [canonical (.resolve ^java.nio.file.Path home
                            (str ".agents/skills/" skill-name))]
    [[canonical :source]
     [(.resolve ^java.nio.file.Path home (str ".codex/skills/" skill-name)) :canonical]
     [(.resolve ^java.nio.file.Path home (str ".hermes/skills/" skill-name)) :canonical]
     [(.resolve ^java.nio.file.Path home (str ".claude/skills/" skill-name)) :canonical]
     [(.resolve ^java.nio.file.Path home (str ".kimi-code/skills/" skill-name)) :canonical]
     [(.resolve ^java.nio.file.Path home (str ".qwen/skills/" skill-name)) :canonical]
     [(.resolve ^java.nio.file.Path home ".kimi-code/impl-dag") :source]]))

(defn install
  "Return the JSON-serializable report map. Defaults to a non-mutating dry run.

  Accepts an optional `:fs` (an observability.io/FileSystem adapter) used to
  read the source's local `.env` for validation; when omitted the real
  filesystem is used, as before."
  [{:keys [home source apply verify fs]}]
  (let [home (-> (Paths/get (str home) (make-array String 0))
                 .toAbsolutePath
                 .normalize)
        source (resolve-lenient (Paths/get (str source) (make-array String 0)))]
    (validate-source! source)
    (check-config! source fs)
    (let [plan (targets home)
          canonical (first plan)
          run-id (str/replace (str (UUID/randomUUID)) "-" "")
          backup-root (.resolve ^java.nio.file.Path home
                                (str ".local/state/impl-dag/skill-backups/" run-id))
          rows
          (mapv (fn [[path kind]]
                  (let [desired (case kind :source source (first canonical))
                        linked? (linked? path desired)
                        present? (or (Files/isSymbolicLink ^java.nio.file.Path path)
                                     (exists? path))
                        backup (when (and present? (or apply verify))
                                 (.resolve backup-root
                                           (str (.relativize ^java.nio.file.Path home path))))
                        status
                        (cond
                          verify (if linked? "verified" "mismatch")
                          linked? "already-linked"
                          apply
                          (do
                            (when present?
                              (Files/createDirectories (.getParent backup) (make-array java.nio.file.attribute.FileAttribute 0))
                              (Files/move path backup (make-array java.nio.file.CopyOption 0)))
                            (Files/createDirectories (.getParent path) (make-array java.nio.file.attribute.FileAttribute 0))
                            (let [tmp (.resolve (.getParent ^java.nio.file.Path path)
                                                (str "." (.getFileName path) "." run-id ".tmp"))]
                              (try
                                (Files/createSymbolicLink tmp desired (make-array java.nio.file.attribute.FileAttribute 0))
                                (Files/move tmp path (make-array java.nio.file.CopyOption 0))
                                (finally
                                  (when (or (Files/isSymbolicLink ^java.nio.file.Path tmp)
                                            (exists? tmp))
                                    (Files/delete tmp)))))
                            (if present? "backed-up-and-linked" "linked"))
                          present? "would-backup-and-link"
                          :else "would-link")]
                    {"target" (path->str path)
                     "status" status
                     "backup" (when backup (path->str backup))}))
                plan)
          ok? (if verify (every? #(= "verified" (get % "status")) rows) true)]
      {"ok" ok?
       "mode" (cond verify "verify" apply "apply" :else "dry-run")
       "source" (path->str source)
       "targets" rows})))

(defn command
  "CLI handler: [system args] -> exit code. Prints the JSON report; exit 1
  on a failed verify or an error, as scripts/install_skills.py does."
  [system args]
  (let [apply? (some #(= "--apply" %) args)
        verify? (some #(= "--verify" %) args)
        home (or (second (drop-while #(not= % "--home") args))
                 (System/getProperty "user.home"))
        source (or (second (drop-while #(not= % "--source") args))
                   (paths/skill-root (:env system)))]
    (try
      (let [report (install {:home home :source source :apply apply? :verify verify?
                             :fs (:fs system)})]
        (println (json/write-str report {:sort-keys true}))
        (if (get report "ok") 0 1))
      (catch Exception exc
        (println (json/write-str {"ok" false "error" (str (ex-message exc))}))
        1))))
