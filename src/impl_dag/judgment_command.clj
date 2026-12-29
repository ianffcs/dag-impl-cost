(ns impl-dag.judgment-command
  "OBS-12: the `judgment-command` command handler.

  Mirrors the oracle's `impl_dag.cmd_laya_command` (impl_dag.py:614): prints the judgment-model MCP
  launch command.  `--json` prints {command, args, env} with indent 2; text
  mode prints the shell line."
  (:require [impl-dag.args :as cli-args]
            [clojure.data.json :as json]
            [impl-dag.settings :as settings]))

(defn run
  "Run the judgment-command command.  `args` is the argv after the command name."
  [system args]
  (let [json? (boolean (some #{"--json"} args))
        result (settings/judgment-command (:env system))]
    (if json?
      (println (json/write-str {"command" (get result "command")
                                "args" (get result "args")
                                "env" (get result "env")}
                               :indent 2
                               :escape-slash false))
      (println (get result "line"))))
  0)

(def ^:private cli-spec
  "argparse-equivalent options for `judgment-command`."
  {"--json" {:flag true}})

(defn command
  "CLI handler entry point: [system args] -> exit code.  Rejects unknown,
  missing-required, and out-of-choice arguments with exit 2, as argparse does."
  [system args]
  (run system (cli-args/canonical "judgment-command" cli-spec args)))
