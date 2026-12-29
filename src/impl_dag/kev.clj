(ns impl-dag.kev
  "Kev's existing stdio MCP transport. Configuration is a JSON argv vector;
  no shell evaluates it and no model output is executed."
  (:require [clojure.data.json :as json]
            [clojure.java.io :as io]
            [clojure.string :as str]
            [impl-dag.decision-contract :as contract]
            [impl-dag.errors :as errors]
            [impl-dag.process :as process])
  (:import [java.lang ProcessHandle]))

(defn- rpc! [writer id method params]
  (.write ^java.io.Writer writer
          (str (json/write-str (cond-> {"jsonrpc" "2.0" "method" method "params" params}
                                id (assoc "id" id))) "\n"))
  (.flush ^java.io.Writer writer))

(defn- response! [reader id]
  (loop []
    (let [line (.readLine ^java.io.BufferedReader reader)]
      (when-not line (throw (errors/feature-run-error "Kev MCP closed stdout")))
      (let [message (json/read-str line)]
        (if (= id (get message "id"))
          (if (get message "error")
            (throw (errors/feature-run-error "Kev MCP returned an RPC error"))
            (get message "result"))
          (recur))))))

(defn invoke
  "One bounded MCP session per request; return the original decision document."
  [argv timeout-ms request]
  (let [builder (ProcessBuilder. ^java.util.List argv)
        _ (.redirectError builder java.lang.ProcessBuilder$Redirect/DISCARD)
        process (.start builder)
        task (future
               (with-open [writer (io/writer (.getOutputStream process))
                           reader (io/reader (.getInputStream process))]
                 (rpc! writer 1 "initialize" {"protocolVersion" "2024-11-05"
                                             "capabilities" {}
                                             "clientInfo" {"name" "impl-dag-kev" "version" "1"}})
                 (response! reader 1)
                 (rpc! writer nil "notifications/initialized" {})
                 (rpc! writer 2 "tools/call"
                       {"name" "laya_predict"
                        "arguments" {"state" (or (get request "state")
                                                  (dissoc request "questions"))
                                     "questions" (get request "questions")}})
                 (let [result (response! reader 2)
                       text (some #(when (= "text" (get % "type")) (get % "text"))
                                  (get result "content"))]
                   (when (or (get result "isError") (nil? text))
                     (throw (errors/feature-run-error "Kev laya_predict failed")))
                   (let [document (json/read-str text)
                         document (if (string? (get document "result"))
                                    (json/read-str (get document "result")) document)]
                     (when-not (map? (get document "answers"))
                       (throw (errors/feature-run-error "Kev returned no answers object" {:decision-status "invalid"})))
                     document))))]
    (try
      (let [result (deref task timeout-ms ::timeout)]
        (when (= ::timeout result)
          (throw (errors/feature-run-error "Kev MCP request timed out" {:decision-status "timeout"})))
        result)
      (catch java.util.concurrent.ExecutionException exc
        (if (errors/feature-run-error? (.getCause exc))
          (throw (.getCause exc))
          (throw (errors/feature-run-error "Kev MCP returned an invalid response"))))
      (finally
        (try
          (doseq [child (process/descendants-now (.toHandle process))]
            (.destroyForcibly ^ProcessHandle child))
          (finally
            (.destroyForcibly process)
            (future-cancel task)))))))

(defn adapter
  "Build an adapter only when IMPL_DAG_KEV_MCP_ARGV explicitly configures it."
  [env]
  (when-let [raw (not-empty (str/trim (get env "IMPL_DAG_KEV_MCP_ARGV" "")))]
    (let [argv (try (json/read-str raw)
                    (catch Exception _
                      (throw (errors/feature-run-error "IMPL_DAG_KEV_MCP_ARGV must be a JSON argv vector"))))]
      (when-not (and (vector? argv) (seq argv) (every? #(and (string? %) (not (str/blank? %))) argv))
        (throw (errors/feature-run-error "IMPL_DAG_KEV_MCP_ARGV must be a non-empty JSON argv vector")))
      (fn [request] (invoke argv 180000 request)))))

(defn decision-adapter [argv model]
  (fn [request]
    (contract/adapt request "kev" model
                    #(invoke argv (min 180000 (get request "deadline_ms")) %))))
