(ns impl-dag.process.cleanup
  "Explicit cleanup capabilities for child processes.

  A process group expands cleanup beyond observed descendants on Linux
  (setsid + /proc) and FreeBSD (sh job-control group + ps). The
  portable adapter (macOS) only tracks the direct child and descendants observed via
  ProcessHandle; it does not provide isolation or a descendant guarantee."
  (:require [clojure.java.io :as io]
            [clojure.string :as str])
  (:import [java.io File]
           [java.lang ProcessHandle]
           [java.nio.file Files]))

(defn- proc-stat [pid]
  (try
    (let [s (String. (Files/readAllBytes (java.nio.file.Path/of (str "/proc/" pid "/stat") (make-array String 0))))
          rest-s (subs s (inc (.lastIndexOf ^String s ")")))
          [state ppid pgrp] (str/split (str/trim rest-s) #"\s+")]
      {:state state :ppid (parse-long ppid) :pgrp (parse-long pgrp)})
    (catch Exception _ nil)))

(defn- group-pids [pgid]
  (into #{}
        (comp (map #(.getName ^File %))
              (filter #(re-matches #"\d+" %))
              (map parse-long)
              (filter (fn [pid] (let [st (proc-stat pid)]
                                  (and st (= pgid (:pgrp st)) (not= "Z" (:state st)))))))
        (.listFiles (io/file "/proc"))))

(defn process-group-alive? [^ProcessHandle h]
  (and (.isAlive h) (let [st (proc-stat (.pid h))]
                      (and st (not= "Z" (:state st))))))

(defn- ps-table
  "FreeBSD: {pid {:pgrp n :state s}} from one `ps` snapshot (no Linux /proc),
  or nil when ps failed (a working ps lists at least itself)."
  []
  (try
    (let [p (.start (doto (ProcessBuilder. ^java.util.List ["/bin/ps" "-ax" "-o" "pid=" "-o" "pgid=" "-o" "stat="])
                      (.redirectErrorStream false)))
          out (slurp (.getInputStream p))]
      (.waitFor p)
      (not-empty (into {}
            (keep (fn [line]
                    (let [[pid pgrp state] (str/split (str/trim line) #"\s+")]
                      (when (and pid pgrp state (re-matches #"\d+" pid) (re-matches #"\d+" pgrp))
                        [(parse-long pid) {:pgrp (parse-long pgrp) :state state}]))))
            (str/split-lines out))))
    (catch Exception _ nil)))

(defn- bsd-group-pids
  "Live pids of group `pgid`, or nil when ps failed."
  [pgid]
  (when-let [table (ps-table)]
    (into #{}
          (keep (fn [[pid {:keys [pgrp state]}]]
                  (when (and (= pgid pgrp) (not (str/starts-with? state "Z"))) pid)))
          table)))

(defn- bsd-alive? [^ProcessHandle h]
  (and (.isAlive h)
       (let [table (ps-table) st (get table (.pid h))]
         ;; without ps the handle is the only evidence, and it says alive
         (or (nil? table) (and st (not (str/starts-with? (:state st) "Z")))))))

;; FreeBSD has no setsid(1).  A non-interactive sh with job control enabled
;; (`set -m`) starts each background job in its own process group
;; (pgid == job pid); the wrapper records that pid and waits for its status.
;; The program inherits the redirected stdin/stdout/stderr unchanged.
(def ^:private bsd-wrapper-script
  "pf=$1; shift; set -m; \"$@\" & echo $! > \"$pf\"; wait $!")

(defn- bsd-command [{:keys [prog args pidfile resolve-program]}]
  (into [(resolve-program "sh") "-c" bsd-wrapper-script "sh" pidfile prog] args))

(defn- linux-command [{:keys [prog args pidfile setsid-path resolve-program wrapper-script]}]
  (into [(setsid-path) "-w" (resolve-program "sh") "-c"
         wrapper-script "sh" pidfile prog]
        args))

(defn- portable-command [{:keys [prog args]}]
  (into [prog] args))

(defn- linux-process-id [proc pidfile read-pgid]
  (or (read-pgid proc pidfile) (.pid ^ProcessHandle (.toHandle proc))))

(defn- direct-process-id [proc _ _]
  (.pid ^ProcessHandle (.toHandle proc)))

(defn- linux-initial-known [_] [])
(defn- portable-initial-known [child] [child])

(def linux-process-group
  {:name :linux-process-group
   :pid-file? true
   :command linux-command
   :process-id linux-process-id
   :initial-known linux-initial-known
   :group-pids group-pids
   :alive? process-group-alive?})

(def freebsd-process-group
  {:name :freebsd-process-group
   :pid-file? true
   :command bsd-command
   :process-id linux-process-id
   :initial-known portable-initial-known
   :group-pids bsd-group-pids
   :alive? bsd-alive?})

(def portable-descendant-tree
  {:name :portable-descendant-tree
   :pid-file? false
   :command portable-command
   :process-id direct-process-id
   :initial-known portable-initial-known
   :group-pids (constantly #{})
   :alive? (fn [^ProcessHandle h] (.isAlive h))})

(defn for-os
  "Select the cleanup capability from the host OS name."
  [os-name]
  (case os-name
    "FreeBSD" freebsd-process-group
    "Mac OS X" portable-descendant-tree
    linux-process-group))
