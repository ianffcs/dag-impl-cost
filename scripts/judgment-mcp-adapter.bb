#!/usr/bin/env bb
;; Judgment/Kev adapter for `adaptive run --auto-split --judgment-command`.
;;
;; Usage: --judgment-command "/abs/bb /abs/scripts/judgment-mcp-adapter.bb /abs/judgment-server.edn"
;;
;; impl-dag runs the command with an EMPTY environment, the completion-check
;; request JSON on stdin, and expects {"answers" {id {"choice" c "probability" p}}}
;; on stdout.  judgment-server.edn holds the argv vector of a stdio MCP server that
;; exposes `judgment_predict` (for example an ssh command to a remote
;; judgment-mcp-server).  This script speaks minimal MCP JSON-RPC to it, converts the
;; request's questions to Judgment `choice` questions, and maps the answers back.
;; It never executes model output.
(require '[babashka.process :as p]
         '[cheshire.core :as json]
         '[clojure.edn :as edn]
         '[clojure.java.io :as io])

(defn- die [msg]
  (binding [*out* *err*] (println "judgment-mcp-adapter:" msg))
  (System/exit 2))

(defn ->judgment-questions [questions]
  (into {}
        (for [{:strs [id question choices]} questions]
          [id {"type" "choice"
               "instructions" question
               "criteria" (into {} (map (fn [c] [c c])) choices)}])))

(defn ->answers [judgment-result]
  {"answers"
   (into {}
         (for [[id a] (get judgment-result "answers")]
           [id {"choice" (get a "choice")
                "probability" (get-in a ["probabilities" (get a "choice")])}]))})

(defn- rpc [w id method params]
  (.write w (str (json/generate-string (cond-> {"jsonrpc" "2.0" "method" method}
                                         id (assoc "id" id)
                                         params (assoc "params" params)))
                 "\n"))
  (.flush w))

(defn- read-response [rdr id]
  (loop []
    (let [line (.readLine rdr)]
      (when (nil? line) (die "MCP server closed stdout"))
      (let [msg (try (json/parse-string line) (catch Exception _ nil))]
        (if (and (map? msg) (= id (get msg "id")))
          msg
          (recur))))))

(defn call-judgment [server-argv state questions]
  (let [env {"PATH" "/usr/local/bin:/usr/bin:/bin" "HOME" (System/getProperty "user.home")}
        proc (p/process server-argv {:env env :err :inherit})
        w (io/writer (:in proc))
        rdr (io/reader (:out proc))]
    (try
      (rpc w 1 "initialize" {"protocolVersion" "2024-11-05" "capabilities" {}
                             "clientInfo" {"name" "impl-dag-judgment-adapter" "version" "1"}})
      (read-response rdr 1)
      (rpc w nil "notifications/initialized" nil)
      (rpc w 2 "tools/call" {"name" "judgment_predict"
                             "arguments" {"state" state "questions" questions}})
      (let [resp (read-response rdr 2)
            result (get resp "result")
            text (some #(get % "text") (get result "content"))]
        (when (or (get resp "error") (get result "isError") (nil? text))
          (die (str "judgment_predict failed: " (or (get resp "error") text))))
        (let [inner (json/parse-string text)
              inner (if (string? (get inner "result")) (json/parse-string (get inner "result")) inner)]
          (when-not (map? (get inner "answers")) (die "judgment_predict returned no answers"))
          inner))
      (finally (.close w) (p/destroy-tree proc)))))

(defn -main [& [server-edn]]
  (when-not server-edn (die "usage: judgment-mcp-adapter.bb <judgment-server.edn>"))
  (let [server-argv (edn/read-string (slurp server-edn))
        _ (when-not (and (vector? server-argv) (every? string? server-argv) (seq server-argv))
            (die "server edn must be a non-empty vector of strings"))
        request (json/parse-string (slurp *in*))
        questions (get request "questions")
        _ (when-not (seq questions) (die "request has no questions"))
        state (dissoc request "questions")]
    (println (json/generate-string (->answers (call-judgment server-argv state (->judgment-questions questions)))))))

(when (= *file* (System/getProperty "babashka.file"))
  (apply -main *command-line-args*))
