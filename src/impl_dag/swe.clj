(ns impl-dag.swe
  "Adaptive executor backed by SWE's headless subagent CLI.

  Explicit :subagent mode (the final wiring): one write-bearing DAG node runs
  in place through `bb swe subagent <spec.edn> --out <result.edn>` (K1's
  swe-dispatcher).  The reviewed DAG model is forwarded as the subagent
  :route-override so the dispatcher's placeholder route models are never
  used.  SWE generates its CGE envelope via repo-index when the spec carries
  no :envelope.  The CLI prints one structured EDN evidence map; the executor
  parses it (result file first, stdout as fallback), propagates usage tokens
  when present, and keeps cost_usd honestly nil.

  :http mode preserves the previous direct harness lane (`bb swe run <task.edn>`,
  small-router direct dispatch) for compatibility.  The concurrent SWE agent
  emits a final EDN map there (:status, :model requested, :resolved-model
  actual, optional :usage and per-HTTP-attempt :calls); the executor parses it,
  persists redacted swe-result.edn, reports both models in result.md, and
  propagates usage tokens plus call evidence.

  Dispatch tunables: a reviewed routing decision may carry optional effort,
  temperature, max_tokens, max_attempts and timeout_seconds; the executor's
  CLI defaults (:effort :temperature :max-tokens :max-attempts
  :timeout-seconds) fill what the review leaves open, and the effective
  values are copied onto the node at dispatch.
  The node's timeout_seconds governs both the effective inner budget
  (:timeout-secs + :gate-timeout-secs) and the outer process timeout; that
  one budget covers all HTTP-lane attempts (max_attempts, integer 1..10,
  default 3; each retry feeds the gate output back to the model).
  temperature/max_tokens/max_attempts are HTTP-lane only: explicitly setting
  them in subagent mode fails closed before spawn.

  HTTP execution does not roll back by rewriting shared files. The task runs in a
  disposable attempt workspace. Only a certain clean process completion with no
  undeclared residue can promote declared writes after content and concurrent-
  change checks; failures and uncertain outcomes discard the workspace.

  This namespace never asks SWE to create a worktree, commit, branch, push,
  open a PR, or reload a service, and has no OMH runtime dependency.
  Read-only nodes require the isolated fallback worker; generic isolated
  workers remain available outside this executor."
  (:require [clojure.java.io :as io]
            [clojure.string :as str]
            [impl-dag.errors :as errors]
            [impl-dag.process :as process]
            [impl-dag.swe-wire :as wire]
            [impl-dag.swe-workspace :as workspace]
            [impl-dag.swe-dispatch :as dispatch]))

(defn make-executor
  "Build the non-isolated SWE executor.  Options:

    :worktree-dir        in-place git worktree the node may write (required)
    :repo-dir            main repo for SWE's main-tree guard (default: worktree)
    :dispatcher-dir      swe-dispatcher checkout used as the CLI cwd (required)
    :mode                :subagent (default, `bb swe subagent`) or :http
                         (legacy `bb swe run` direct harness)
    :backend             subagent route, \"kimi\" (default) or \"sonnet\"
    :routes              optional route map or EDN (file path or inline) passed
                         through to the subagent spec
    :test-command        default gate; node \"test_command\" wins
    :profile             default repo-index profile; node \"context_profile\" wins
    :artifacts-dir       optional SWE artifacts dir (else dispatcher temp dir)
    :run-index           optional shared CGE run-index directory
    :timeout-seconds     wall-time budget (default 300; integral >= 90; a
                         reviewed node timeout_seconds overrides it)
    :model-aliases       router-id -> CLI model id map; router ids need one
    :effort              default effort (low|medium|high|xhigh|max)
    :temperature         default temperature, finite in [0, 2] (HTTP lane only)
    :max-tokens          default positive integer (HTTP lane only)
    :max-attempts        default implement/test attempts, integer 1..10, default
                         3 (HTTP lane only; node max_attempts wins).  All attempts
                         share the one timeout budget.
    :envelope            optional :envelope spec value (default: SWE generates
                         the CGE envelope via repo-index)
    :fallback            isolated executor for read-only nodes (required by the
                         caller when the DAG has read-only nodes)
    :env                 explicit environment for the CLI child process
    :run-process         process seam for tests (default impl-dag.process)"
  [{:keys [dispatcher-dir timeout-seconds mode backend routes envelope]
    :or {timeout-seconds wire/default-timeout-seconds}
    :as options}]
  (wire/required options :worktree-dir)
  (wire/required options :dispatcher-dir)
  (wire/validate-timeout-budget! "SWE timeout-seconds" timeout-seconds)
  (dispatch/validate-tunable-values! "executor defaults" (:effort options) (:temperature options) (:max-tokens options)
                          (:max-attempts options))
  (wire/validate-model-aliases! (or (:model-aliases options) {}))
  (when-not (.isFile (io/file (str dispatcher-dir) "bb.edn"))
    (errors/throw-error (str "SWE dispatcher-dir must exist and contain bb.edn: " dispatcher-dir)))
  (let [mode (dispatch/parse-mode mode)
        backend (dispatch/parse-backend backend)
        run-process (or (:run-process options) process/run-process)
        move-file! (or (:move-file! options) workspace/atomic-replace!)
        routes (if (and (string? routes) (not (str/blank? routes))
                        (not (str/starts-with? (str/triml routes) "{"))
                        (.exists (io/file routes)))
                 (.getAbsolutePath (io/file routes))
                 routes)
        options (-> options
                    (assoc :worktree-dir (wire/canonical (:worktree-dir options))
                           :repo-dir (some-> (:repo-dir options) (io/file) (.getAbsoluteFile) (str))
                           :run-index (some-> (:run-index options) (io/file) (.getAbsoluteFile) (str))
                           :backend backend
                           :mode mode
                           :routes (when-not (str/blank? (str routes)) routes)
                           :envelope envelope
                           :timeout-seconds timeout-seconds)
                    (update :env #(into {} (or % {}))))]
    (with-meta
      (fn [node _inputs attempt-dir]
        (if (empty? (get node "writes"))
          (if (:fallback options)
            ((:fallback options) node _inputs attempt-dir)
            (errors/throw-error (str "SWE cannot execute read-only node " (get node "id")
                                     "; configure an isolated executor fallback")))
          (dispatch/run! (assoc options :run-process run-process :move-file! move-file!) node attempt-dir)))
      ;; SWE has no executor-wide repair permission: recovery requires an
      ;; isolated executor or a future per-attempt safety receipt.
      {:isolated false :isolated? false :repair-safe false :repair-safe? false
       :recovery-capability (when (= :http mode) :attempt-receipt)})))
