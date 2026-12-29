(ns impl-dag.audit-copy
  "TM-11: checkpoints of the ledger and outbox, and their later verification.

  A checkpoint holds a running SHA-256 for every line, so a comparison can name
  the first line that differs. It protects nothing while it stays in the account
  that writes the files: see docs/security/audit-copy.md."
  (:require [clojure.data.json :as json]
            [clojure.string :as str]
            [impl-dag.args :as cli-args]
            [impl-dag.errors :as errors]
            [impl-dag.ledger :as ledger]
            [impl-dag.revisions :as revisions]
            [malli.core :as m]
            [observability.io :as io]))

(def ^:private schema-version "impl_dag_audit_checkpoint/v1")

(def ^:private digest [:re #"^[0-9a-f]{64}$"])

(def ^:private checkpoint-schema
  [:map {:closed true}
   ["schema_version" [:= schema-version]]
   ["created_at" :string]
   ["files" [:vector {:min 1}
             [:map {:closed true}
              ["kind" [:enum "ledger" "outbox"]]
              ["path" :string]
              ["lines" nat-int?]
              ["hash" digest]
              ["line_hashes" [:vector digest]]]]]])

(def ^:private empty-hash (revisions/sha256-hex ""))

(defn- whole-lines
  "Lines of `text` that end in a newline. A crash can leave an unfinished last
  line, which the next outbox append removes."
  [text]
  (pop (str/split text #"\n" -1)))

(defn- running-hashes [lines]
  (vec (rest (reductions #(revisions/sha256-hex (str %1 %2)) empty-hash lines))))

(defn checkpoint-text
  "Line count, final running hash and the running hash after each line."
  [text]
  (let [hashes (running-hashes (whole-lines text))]
    (array-map "lines" (count hashes)
               "hash" (or (peek hashes) empty-hash)
               "line_hashes" hashes)))

(defn compare-text
  "Compare `text` with an earlier checkpoint. Lines after the checkpoint are
  accepted; otherwise \"line\" is the first position that differs."
  [{:strs [lines line_hashes]} text]
  (let [current (running-hashes (whole-lines text))
        same (count (take-while true? (map = line_hashes current)))]
    (cond
      (= same lines) (array-map "status" "ok" "lines" lines "new_lines" (- (count current) lines))
      (= same (count current)) (array-map "status" "truncated" "lines" lines "line" (inc same))
      :else (array-map "status" "changed" "lines" lines "line" (inc same)))))

(defn- read-locked
  "Content of `path` under the lock its writer takes, or nil when it is missing."
  [fs kind path]
  (when (io/exists? fs path)
    (if (= "ledger" kind)
      (ledger/with-ledger-lock fs path #(io/read-file fs path))
      (ledger/with-lock fs (str (subs path 0 (str/last-index-of path "/")) "/outbox.lock")
        #(io/read-file fs path)))))

(defn- checkpoint-file [fs [kind path]]
  (let [path (io/canonical-path fs path)
        text (or (read-locked fs kind path)
                 (errors/throw-error (str "file not found: " path)))]
    (when-not (or (= "" text) (str/ends-with? text "\n"))
      (binding [*out* *err*]
        (println (str "WARN: the unfinished last line of " path " is not covered"))))
    (into (array-map "kind" kind "path" path) (checkpoint-text text))))

(defn- outbox-file [dir]
  ["outbox" (str (str/replace dir #"/+$" "") "/outbox.jsonl")])

(defn- selected-files [env {:strs [--ledger --outbox]}]
  (if (or --ledger --outbox)
    (concat (map #(vector "ledger" %) --ledger) (map outbox-file --outbox))
    (cons ["ledger" (ledger/ledger-path env)]
          (some-> (errors/blank->nil (get env "OBS_OUTBOX_DIR")) outbox-file list))))

(defn checkpoint-command
  "Print a checkpoint of the selected files to standard output."
  [{:keys [fs clock env]} args]
  (let [options (cli-args/parse "audit-checkpoint"
                                {"--ledger" {:repeat true} "--outbox" {:repeat true}} args)
        files (mapv #(checkpoint-file fs %) (selected-files env options))]
    (println (json/write-str (array-map "schema_version" schema-version
                                        "created_at" (str (io/now clock))
                                        "files" files)))
    0))

(defn- consistent? [{:strs [lines hash line_hashes]}]
  (and (= lines (count line_hashes))
       (= hash (or (peek line_hashes) empty-hash))))

(defn- read-checkpoint [fs path]
  (let [document (try (json/read-str (or (io/read-file fs path) ""))
                      (catch Exception _ nil))]
    (when-not (and (m/validate checkpoint-schema document)
                   (every? consistent? (get document "files")))
      (errors/throw-error (str "missing or invalid audit checkpoint: " path)))
    document))

(defn- verify-file [fs {:strs [kind path lines] :as checkpoint}]
  (into (array-map "path" path)
        (if-let [text (read-locked fs kind path)]
          (compare-text checkpoint text)
          (array-map "status" "missing" "lines" lines))))

(defn verify-command
  "Compare files with a saved checkpoint. Exit 1 when any of them differs."
  [{:keys [fs]} args]
  (let [options (cli-args/parse "audit-verify" {"--checkpoint" {:required true}} args)
        checkpoint (read-checkpoint fs (get options "--checkpoint"))
        results (mapv #(verify-file fs %) (get checkpoint "files"))]
    (println (json/write-str (array-map "checkpoint_created_at" (get checkpoint "created_at")
                                        "files" results)))
    (if (every? #(= "ok" (get % "status")) results) 0 1)))
