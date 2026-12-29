(ns impl-dag.check-runs
  "Did the verifier run the commands its verdict lists?

  Pure comparison of a verdict's checks with the tool calls in the verifier's
  own session output: the JSON event list of the Qwen CLI, whose shape Claude
  Code shares. A shell call counts only with its result. Each check gets

    \"yes\"          a shell call contains the command, or every part of it
    \"no\"           the log is complete and shows no such call
    \"not checked\"  the log cannot tell

  Only a positive check is ever \"no\". Verifiers describe the setup of a
  negative check in prose (\"delete the route line, then ...\"), so a missing one
  proves nothing. An `echo` of a command is not told apart from a run."
  (:require [clojure.string :as str]))

(def ^:private silent-tools
  "Tools that cannot run a command. After any other tool than these and the
  shell, a command missing from the shell calls may have run there."
  #{"read_file" "read_many_files" "edit" "write_file" "grep_search" "glob"
    "list_directory" "todo_write" "web_fetch" "web_search" "save_memory"
    "Read" "Edit" "MultiEdit" "Write" "Grep" "Glob" "LS" "TodoWrite" "WebFetch" "WebSearch"})

(defn- blocks [events type]
  (for [event events :when (map? event)
        :let [content (get-in event ["message" "content"])]
        :when (sequential? content)
        block content
        :when (and (map? block) (= type (get block "type")))]
    block))

(defn- executed?
  "A call whose result came back. An error result without an exit code is a
  call that was refused or never started."
  [result]
  (and result
       (or (not (true? (get result "is_error")))
           (str/includes? (str (get result "content")) "Exit Code:"))))

(defn- squeeze [s] (str/trim (str/replace (str s) #"\s+" " ")))

(defn- parts
  "The steps of a command line, without `cd`, `export` and output trimming."
  [command]
  (->> (str/split command #"&&|;|\n")
       (map #(squeeze (str/replace % #"(\s*2>&1)?(\s*\|\s*(tail|head)\b[^|]*)?\s*$" "")))
       (remove #(or (str/blank? %) (re-find #"^(cd|export)\s" %)))))

(defn- within? [command shell-calls]
  (let [seen? (fn [text] (some #(str/includes? % text) shell-calls))
        steps (parts command)]
    (boolean (or (seen? (squeeze command))
                 (and (seq steps) (every? seen? steps))))))

(defn compare-checks
  "Compare normalized `checks` ({\"kind\" \"command\"}) with `events`, the parsed
  session output. A call that names one of `own-paths` (the verdict and the
  documents the verifier writes) is no evidence: it may only quote the command.
  Returns {\"status\" \"checked\" | \"partly checked\" | \"not checked\"
           \"reason\" .. (when not fully checked)
           \"commands\" [{\"kind\" \"command\" \"ran\"} ..]}."
  [events checks own-paths]
  (let [events (when (sequential? events) events)
        results (into {} (map (juxt #(get % "tool_use_id") identity)) (blocks events "tool_result"))
        calls (blocks events "tool_use")
        quoting? (fn [text] (some #(str/includes? text %) own-paths))
        shell? #(string? (get-in % ["input" "command"]))
        shell-calls (for [call calls
                          :when (and (shell? call) (executed? (get results (get call "id"))))
                          :let [text (get-in call ["input" "command"])]
                          :when (not (quoting? text))]
                      (squeeze text))
        ;; a script the verifier wrote may run the command, and so may a call
        ;; that also names an own path, unless that call writes the verdict
        other-text (for [call calls
                         :let [input (get call "input")
                               texts (filter string? (tree-seq coll? #(if (map? %) (vals %) (seq %)) input))]
                         :when (or (and (not (shell? call)) (not-any? quoting? texts))
                                   (and (shell? call) (quoting? (get input "command"))
                                        (not (str/includes? (get input "command") "\"command\""))))
                         text texts]
                     (squeeze text))
        doubt (cond
                (empty? calls) "the session output holds no tool calls"
                (not= "result" (get (last events) "type")) "the session output is incomplete"
                :else (when-let [tools (seq (remove silent-tools
                                                    (map #(get % "name") (remove shell? calls))))]
                        (str "tools that may run commands were used: "
                             (str/join ", " (sort (distinct (map str tools)))))))
        ran (fn [{:strs [kind command]}]
              (cond (within? command shell-calls) "yes"
                    (or doubt (= "negative" kind) (within? command other-text)) "not checked"
                    :else "no"))
        commands (mapv #(assoc (select-keys % ["kind" "command"]) "ran" (ran %)) checks)
        open (count (filter #(= "not checked" (get % "ran")) commands))]
    (cond-> {"status" (cond (zero? open) "checked"
                            (= open (count commands)) "not checked"
                            :else "partly checked")
             "commands" commands}
      (pos? open) (assoc "reason" (or doubt "the log does not show the command as it is listed")))))

(defn never-ran
  "Commands of the comparison that the log shows were never run."
  [comparison]
  (mapv #(get % "command") (filter #(= "no" (get % "ran")) (get comparison "commands"))))
