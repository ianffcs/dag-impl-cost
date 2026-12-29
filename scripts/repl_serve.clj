;; The nREPL server of `repl.sh serve`; the arguments are those of nrepl.cmdline.
;; It loads the command before the socket opens: the first `impl-dag
;; state-tracking` would otherwise load it within its time limit and, too slow,
;; use the JAR.
(require 'nrepl.cmdline)

(doseq [lib '[impl-dag.system impl-dag.state-tracking observability.filesystem]]
  (try
    (require lib)
    (catch Throwable e
      ;; The REPL is most needed when a source does not load.
      (binding [*out* *err*]
        (println (str "repl.sh: cannot load " lib ": " (ex-message e)
                      (some->> (ex-cause e) ex-message (str " "))))))))

(apply (resolve 'nrepl.cmdline/-main) *command-line-args*)
