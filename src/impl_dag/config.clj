(ns impl-dag.config
  "OBS-12: the `config` command handler and the owner of configuration-file
  parsing and loading.

  `impl-dag.config` owns both configuration formats:
  - `.env` files keep the historical shell-style grammar (`export`, quotes,
    inline comments) with Python-parity error text.
  - `.properties` files parse through `java.util.Properties` over an
    in-memory reader (standard separators, escapes, and Unicode handling).

  The two formats deliberately do NOT share quoting rules: format selection
  comes from an explicit `:format` option or the file's `.properties` suffix.

  Loading is system-first: `load-config` takes the injected system
  `{:fs ... :env ...}` and returns {:env <merged> :from-file <contributed>
  :loaded-path <path-or-nil>} with raw string values and shell-over-file
  precedence (setdefault semantics).  Pure text parsers take text plus a
  label and never touch a system or filesystem.

  Mirrors `impl_dag.cmd_config` (impl_dag.py:595): prints the settings rows
  with their source, the env-file path and whether it exists, plus the
  judgment contract fixed values.  `--json` prints {env_file, env_file_exists,
  settings, fixed} with indent 2; text mode prints grouped rows and the fixed
  line."
  (:require [impl-dag.args :as cli-args]
            [clojure.data.json :as json]
            [clojure.string :as str]
            [impl-dag.errors :as errors]
            [impl-dag.settings :as settings])
  (:import [java.io StringReader]
           [java.util Map$Entry Properties]))

(def time-buckets
  "The judgment contract's TIME_BUCKETS (impl-dag.judgment/time-buckets)."
  [5 15 30 60])

;; ---------------------------------------------------------------------------
;; Pure text parsers: text + label only, no system or filesystem.
;; ---------------------------------------------------------------------------

(defn- valid-name?
  "Python: `name.replace('_','A').isalnum() and not name[0].isdigit()`."
  [name]
  (and (seq name)
       (not (Character/isDigit (first name)))
       (every? (fn [c] (or (Character/isLetterOrDigit c) (= c \_))) name)))

(defn parse-env
  "Parse env-file `text` into a {name value} map.  Raises a FeatureRunError
  with Python's message text on a malformed line.  `label` names the source
  (usually the file path) for the error message."
  [text label]
  (reduce
   (fn [values [number raw]]
     (let [line (str/trim raw)]
       (cond
         (or (str/blank? line) (str/starts-with? line "#"))
         values

         :else
         (let [line (if (or (str/starts-with? line "export ") (str/starts-with? line "export\t"))
                      (str/replace-first line #"^export[ \t]+" "")
                      line)
               eq (str/index-of line "=")
               name (if eq (str/trim (subs line 0 eq)) (str/trim line))
               sep? (some? eq)]
           (if (or (not sep?) (not (valid-name? name)))
             (throw (errors/feature-run-error
                     (str "malformed line, expected KEY=VALUE (" label ":" number ")")))
             (let [value (str/trim (subs line (inc eq)))
                   value
                   (if (contains? #{"'" "\""} (subs value 0 (min 1 (count value))))
                     (let [q (subs value 0 1)
                           end (str/index-of value q 1)]
                       (if (or (nil? end)
                               (not (str/blank? (-> (subs value (inc end))
                                                    (str/split #"#" 2) first str/trim))))
                         (throw (errors/feature-run-error
                                 (str "unterminated or trailing text after quote (" label ":" number ")")))
                         (subs value 1 end)))
                     (if (str/includes? value " #")
                       (str/trimr (first (str/split value #" #" 2)))
                       value))]
               (assoc values name value)))))))
   {}
   (map-indexed (fn [i line] [(inc i) line]) (str/split-lines text))))

(defn parse-properties
  "Parse `.properties` `text` through `java.util.Properties` over an in-memory
  reader: standard separators (=, :, whitespace), escapes (\\t \\n \\\\ and
  escaped separators), continuation lines, #/! comments, and \\uxxxx Unicode
  escapes.  Returns a {name value} map with raw string values.  Malformed
  input raises a FeatureRunError naming `label`, mirroring parse-env."
  [text label]
  (let [properties (Properties.)]
    (try
      (.load properties (StringReader. (str text)))
      (catch Exception exc
        (throw (errors/feature-run-error
                (str "malformed properties input (" label ": " (ex-message exc) ")")))))
    (into {} (for [^Map$Entry entry (.entrySet properties)]
               [(str (.getKey entry)) (str (.getValue entry))]))))

;; ---------------------------------------------------------------------------
;; Format selection and system-first loading.
;; ---------------------------------------------------------------------------

(defn- normalize-format
  "Coerce an explicit format option (keyword or string) to :env or
  :properties.  Throws a FeatureRunError for anything else."
  [fmt path]
  (let [kw (if (keyword? fmt) fmt (keyword (str/lower-case (str fmt))))]
    (when-not (contains? #{:env :properties} kw)
      (throw (errors/feature-run-error
              (str "unsupported config format: " (if (keyword? fmt) (name fmt) fmt)
                   " (expected env or properties for "
                   (or path "<implicit env file>") ")"))))
    kw))

(defn- config-format
  "Select the parser: an explicit `:format` option wins; otherwise a
  `.properties` suffix selects :properties and everything else keeps the
  :env grammar."
  [path opts]
  (if-let [fmt (:format opts)]
    (normalize-format fmt path)
    (if (str/ends-with? (str/lower-case (str path)) ".properties")
      :properties
      :env)))

(defn load-config
  "Load a config file over the shell environment, system-first.

  ([system]) resolves the env-file path from `system`'s :env (an explicit
  path or IMPL_DAG_ENV_FILE, else <base>/.env); ([system path]) loads `path`
  directly.  `opts` (third arity) may force the parser with `:format`
  (:env/:properties or \"env\"/\"properties\").

  Returns {:env <merged map> :from-file <values the file contributed>
  :loaded-path <path-or-nil>}.  The shell environment always wins
  (setdefault semantics); values stay raw strings.  A missing file is a
  no-op."
  ([system] (load-config system nil nil))
  ([system path] (load-config system path nil))
  ([system path opts]
   (let [env (:env system)
         fs (:fs system)
         target (settings/env-file-path env path)
         format (config-format target opts)]
     (if-not (and fs (.exists? fs target))
       {:env env :from-file {} :loaded-path nil}
       (let [values (case format
                      :env (parse-env (.read-file fs target) target)
                      :properties (parse-properties (.read-file fs target) target))
             [env' from-file]
             (reduce (fn [[e ff] [name value]]
                       (if (contains? e name)
                         [e ff]
                         [(assoc e name value) (assoc ff name value)]))
                     [env {}]
                     values)]
         {:env env' :from-file from-file :loaded-path target})))))

;; ---------------------------------------------------------------------------
;; The `config` command (unchanged CLI contract).
;; ---------------------------------------------------------------------------

(defn- py-list-repr
  "Render a vector the way Python's `str(list)` does: `[5, 15, 30, 60]`.
  Used so the text-mode fixed line matches the oracle byte-for-byte."
  [coll]
  (str "[" (str/join ", " coll) "]"))

(defn- load-state
  "Load the env file over the shell env, returning {:env .. :from-file ..}."
  [system]
  (if (contains? system :env-from-file)
    {:env (:env system) :from-file (:env-from-file system)}
    (load-config system)))

(defn run
  "Run the config command.  `args` is the argv after the command name."
  [system args]
  (let [json? (boolean (some #{"--json"} args))
        {:keys [env from-file]} (load-state system)
        rows (settings/config-rows env from-file)
        env-file (settings/env-file-path (:env system))
        env-file-exists (boolean (and (:fs system) (.exists? (:fs system) env-file)))
        fixed {"time_buckets" time-buckets}]
    (if json?
      (println (json/write-str {"env_file" env-file
                                "env_file_exists" env-file-exists
                                "settings" rows
                                "fixed" fixed}
                               :indent 2
                               :escape-slash false))
      (do
        (println (str "env file: " env-file (if env-file-exists "" " (missing)")))
        (loop [rows rows group nil]
          (when-let [row (first rows)]
            (let [g (get row "group")]
              (when (not= g group)
                (println (str "[" g "]")))
              (let [value (get row "value")
                    value (if (nil? value) "(unset)" value)]
                (println (str "  " (get row "name") "=" value "  (" (get row "source") ")")))
              (recur (rest rows) g))))
        (println (str "fixed by the Judgment contract: TIME_BUCKETS=" (py-list-repr time-buckets))))))
  0)

(def ^:private cli-spec
  "argparse-equivalent options for `config`."
  {"--json" {:flag true}})

(defn command
  "CLI handler entry point: [system args] -> exit code.  Rejects unknown,
  missing-required, and out-of-choice arguments with exit 2, as argparse does."
  [system args]
  (run system (cli-args/canonical "config" cli-spec args)))
