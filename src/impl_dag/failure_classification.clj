(ns impl-dag.failure-classification
  "What a recorded node failure says, for the split, escalation and stop owners.

  The recorded error_kind decides.  The error text is read only for a failure
  that has none: a manifest written before failure events carried the kind, or
  a worker error that never had one.  Pure; each policy stays with its owner."
  (:require [clojure.string :as str]))

(def ^:private work-kinds
  ;; "attempts-exhausted": the SWE HTTP worker ran out of its own retries on
  ;; failing tests, bad patches or scope breaches.
  #{"gate-failed" "completion-check" "undeclared-write" "attempts-exhausted" "scope-violation"})

(def ^:private not-work-text
  [#"(?i)invalid tunables" #"(?i)http-only" #"(?i)out-dir" #"(?i)\brequires\b"
   #"(?i)spawn" #"(?i)credential|api[ _-]?key|unauthori[sz]ed|forbidden|\bauth\b"
   #"(?i)worktree" #"(?i)SWE model" #"(?i)timed out|timeout"
   #"(?i)budget|max-total-attempts|attempt limit|refus"
   #"(?i)completion check unavailable|decision backend"
   #"(?i)router (request|HTTP)|interrupted"])

(def ^:private work-text
  [#"(?i)failed \(exit" #"(?i)\bexited\b" #"(?i)gate" #"(?i)test(s)? (failed|failing)"
   #"(?i)completion check failed" #"(?i)max_tokens|context (length|window)|too large"
   #"(?i)assert" #"(?i)verification"])

(def ^:private infrastructure-text
  ;; impl-dag.executor's own wording, anchored at the start: everything after
  ;; "worker exited N: " is the worker's stderr, a project's test output included.
  #"^(worker (exited 127: |timed out$|failed to start: |executable )|isolation unavailable: |cannot execute isolated worker: )")

(defn recorded-kind
  "The error_kind of `event`, else of the last failed attempt in `manifest` with
  the same node and error.  Nil when neither recorded one."
  [manifest event]
  (or (get event "error_kind")
      (->> (vals (get manifest "attempts"))
           (filter #(and (= (get event "node_id") (get % "node_id"))
                         (= "failed" (get % "state"))
                         (= (get event "error") (get % "error"))))
           (sort-by #(str (get % "finished_at")))
           last
           (#(get % "error_kind")))))

(defn classify
  "Facts about `failure`, a failure event or attempt with \"error\" and an
  optional \"error_kind\":
  :work?                 the node's own work failed its checks or left its scope
  :infrastructure?       the provider, worker or environment failed instead
  :judgment-unavailable? no judgment model answered the completion check
  An unlisted kind is infrastructure.  Text can support neither of the first two."
  [failure]
  (let [kind (get failure "error_kind")
        error (str (get failure "error"))]
    (if kind
      {:work? (contains? work-kinds kind)
       :infrastructure? (not (contains? work-kinds kind))
       :judgment-unavailable? (= "completion-unavailable" kind)}
      {:work? (boolean (and (not-any? #(re-find % error) not-work-text)
                            (some #(re-find % error) work-text)))
       :infrastructure? (boolean (re-find infrastructure-text error))
       :judgment-unavailable? (str/includes? error "completion check unavailable")})))
