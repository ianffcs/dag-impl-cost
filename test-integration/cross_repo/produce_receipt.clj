#!/usr/bin/env bb
(ns cross-repo.produce-receipt
  (:require [clojure.edn :as edn]
            [clojure.java.io :as io]
            [clojure.string :as str]
            [swe.execution-receipt :as receipt]
            [swe-call-evidence :as call-evidence]))

(defn- fail! [message data]
  (throw (ex-info message data)))

(defn- read-edn-file [path]
  (edn/read-string {:readers {}}
                   (slurp path :encoding "UTF-8")))

(def ^:private required-identity-keys
  [:task-id :node-id :attempt-id :revision-id :artifact-id :context-digest])

(def ^:private required-test-command "grep -qx verified probe.txt")

(defn- valid-digest? [value]
  (and (string? value) (boolean (re-matches #"[0-9a-f]{64}" value))))

(defn- validate-task! [task]
  (when-not (and (map? task)
                 (= ["probe.txt"] (:target-files task))
                 (= required-test-command (:test-cmd task)))
    (fail! "Task must target only probe.txt and use the exact verified test command"
           {:target-files (:target-files task) :test-cmd (:test-cmd task)}))
  (doseq [key required-identity-keys]
    (when-not (and (string? (get task key))
                   (not (str/blank? (get task key))))
      (fail! "Dispatched task is missing required receipt identity" {:key key})))
  (when-not (valid-digest? (:context-digest task))
    (fail! "Dispatched :context-digest must be a SHA-256 hex digest"
           {:context-digest (:context-digest task)}))

  (when-not (and (string? (:envelope task)) (not (str/blank? (:envelope task)))
                 (string? (:model task)) (not (str/blank? (:model task)))
                 (string? (:repo-dir task)) (.isDirectory (io/file (:repo-dir task))))
    (fail! "Task requires its exact envelope, model, and existing repo directory" {})))

(defn -main [task-path response-id-path]
  (let [task (read-edn-file task-path)
        _ (validate-task! task)
        repo-dir (:repo-dir task)]
    (when-not (and (string? repo-dir) (.isDirectory (io/file repo-dir)))
      (fail! "SWE task requires an existing disposable :repo-dir" {:repo-dir repo-dir}))
    (let [repo (.getCanonicalFile (io/file repo-dir))
          probe (.toPath (io/file repo "probe.txt"))]
      (when (or (java.nio.file.Files/isSymbolicLink probe)
                (java.nio.file.Files/exists probe (make-array java.nio.file.LinkOption 0)))
        (fail! "Refusing to overwrite or follow existing probe.txt" {:path (str probe)}))
      ;; CREATE_NEW is the final race-safe check; the gate runs only on this file.
      (try
        (java.nio.file.Files/write probe (.getBytes "verified\n" "UTF-8")
                                   (into-array java.nio.file.OpenOption
                                               [java.nio.file.StandardOpenOption/CREATE_NEW
                                                java.nio.file.StandardOpenOption/WRITE]))
        (catch java.nio.file.FileAlreadyExistsException _
          (fail! "Refusing to overwrite or follow existing probe.txt" {:path (str probe)})))
      (let [process (-> (ProcessBuilder. ^java.util.List ["grep" "-qx" "verified" "probe.txt"])
                        (.directory repo)
                        (.redirectErrorStream true)
                        (.start))
            output (slurp (.getInputStream process) :encoding "UTF-8")
            exit (.waitFor process)]
        (when-not (zero? exit)
          (fail! "SWE verification command failed"
                 {:command required-test-command :exit exit :output output}))
        (let [response-id (str/trim (slurp response-id-path :encoding "UTF-8"))]
          (when (str/blank? response-id)
            (fail! "Mock-router response-id sidecar is blank" {:path response-id-path}))
          (let [call (call-evidence/call-record
                      {:task-id (:task-id task)
                       ;; One dispatcher call, distinct from the outer runner's :attempt-id.
                       :attempt 1
                       :requested-model (:model task)
                       :status 200
                       :body {:model (:model task)}
                       :router-request-id response-id
                       :started-ms 0
                       :finished-ms 0})
                request (select-keys task required-identity-keys)
                request-ref {:request-id (:router-request-id call)
                             :attempt (:attempt call)
                             :attempt-id (:attempt-id request)
                             :source :router-response-header}
                envelope-text (:envelope task)
                envelope-digest (receipt/context-digest envelope-text)
                receipt-map (receipt/make-receipt
                             {:mode :http
                              :request request
                              :status :done
                              :scope {:targets ["probe.txt"] :changed ["probe.txt"] :violations []}
                              :gate {:command required-test-command :exit exit}
                              :context {:envelope-digest envelope-digest}
                              :api-request-refs [request-ref]
                              :artifacts (receipt/artifact-manifest repo ["probe.txt"])})]
            (println (pr-str {:status :done :receipt receipt-map}))))))))

(apply -main *command-line-args*)
