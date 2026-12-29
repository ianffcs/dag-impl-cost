(ns impl-dag.ralph
  "Post-DAG Ralph loop (after snarktank/ralph).

  Once a Feature run's DAG is done, the active revision's nodes become the
  user stories of a Ralph `prd.json` (dependency order = priority; a node
  already accepted by the runner starts `passes: true`).  Each iteration
  spawns a FRESH agent process with the Ralph prompt on stdin, in the repo
  directory; the agent implements one story, runs the checks, commits, flips
  `passes`, and appends learnings to `progress.txt`.

  Cost ladder.  Iterations start on the cheapest model.  An iteration that
  does not raise the number of passing stories is a failed try for the
  current model; after `:retries-per-model` failed tries the loop escalates
  to the next, pricier model (progress resets the try count).  The loop
  stops when every story passes, the ladder is exhausted, or
  `:max-iterations` is reached.

  Completion is decided from prd.json, never from the agent's word alone: a
  `<promise>COMPLETE</promise>` while stories still fail is recorded and the
  loop continues.  Every iteration is appended to `ralph/iterations.jsonl`."
  (:require [clojure.data.json :as json]
            [clojure.string :as str]
            [impl-dag.errors :as errors]
            [impl-dag.feature :as feature]
            [impl-dag.pass-controller :as pass-controller]
            [observability.io :as io]))

(def complete-signal "<promise>COMPLETE</promise>")

(def defaults
  {:max-iterations 30
   :retries-per-model 5
   :timeout-ms (* 30 60 1000)})

;; ---------------------------------------------------------------- PRD

(defn- story-description [node]
  (or (some-> (get node "brief") str str/trim not-empty)
      (get node "title")
      (get node "id")))

(defn- acceptance-criteria [node]
  (let [given (get node "acceptance")]
    (cond-> (cond (sequential? given) (mapv str given)
                  (and (string? given) (not (str/blank? given))) [given]
                  :else [])
      (some-> (get node "test_command") str not-empty)
      (conj (str "`" (get node "test_command") "` passes"))
      true (conj "Project checks (lint, unit tests) pass"))))

(defn prd
  "Pure: the Ralph prd.json for `dag` (the active revision's DAG).
  `accepted` is the set of node ids the runner already accepted."
  [{:keys [project branch description]} dag accepted]
  (let [nodes (get dag "nodes")
        by-id (into {} (map (juxt #(get % "id") identity)) nodes)
        order (pass-controller/topological-order nodes)]
    {"project" (or project "impl-dag")
     "branchName" (or branch "ralph/impl-dag")
     "description" (or description "")
     "userStories"
     (vec (map-indexed
           (fn [i id]
             (let [node (by-id id)]
               {"id" id
                "title" (or (get node "title") id)
                "description" (story-description node)
                "acceptanceCriteria" (acceptance-criteria node)
                "dependsOn" (vec (get node "deps" []))
                "priority" (inc i)
                "passes" (contains? (set accepted) id)
                "notes" ""}))
           order))}))

(defn passing-count [prd-doc]
  (count (filter #(true? (get % "passes")) (get prd-doc "userStories"))))

(defn complete? [prd-doc]
  (let [stories (get prd-doc "userStories")]
    (and (seq stories) (every? #(true? (get % "passes")) stories))))

(defn merge-progress
  "Keep `passes`/`notes` an earlier Ralph run already recorded for stories
  that still exist, so a restarted loop resumes instead of redoing work."
  [fresh prior]
  (let [old (into {} (map (juxt #(get % "id") identity)) (get prior "userStories"))]
    (update fresh "userStories"
            (fn [stories]
              (mapv (fn [s]
                      (if-let [o (old (get s "id"))]
                        (assoc s
                               "passes" (or (true? (get s "passes")) (true? (get o "passes")))
                               "notes" (or (not-empty (get o "notes")) (get s "notes")))
                        s))
                    stories)))))

;; ---------------------------------------------------------------- prompt

(defn prompt
  "The Ralph agent prompt.  Paths are absolute so the agent may run in the
  repo directory while the PRD lives under the Feature run."
  [prd-path progress-path]
  (str "# Ralph Agent Instructions\n\n"
       "You are an autonomous coding agent working on a software project.\n\n"
       "## Your Task\n\n"
       "1. Read the PRD at `" prd-path "`.\n"
       "2. Read the progress log at `" progress-path "` (check the Codebase Patterns section first).\n"
       "3. Check you are on the branch named by the PRD `branchName`; if not, check it out or create it from the current HEAD.\n"
       "4. Pick the **highest priority** user story where `passes: false` and every `dependsOn` story passes.\n"
       "5. Implement that single user story.\n"
       "6. Run the quality checks the project requires (typecheck, lint, tests) and every acceptance criterion.\n"
       "7. If checks pass, commit ALL changes with message: `feat: [Story ID] - [Story Title]`.\n"
       "8. Update the PRD to set `passes: true` for the completed story. Never set it without passing checks.\n"
       "9. APPEND your progress to the progress log: date/time and story id, what was implemented, "
       "files changed, and **Learnings for future iterations**. Add general reusable patterns to a "
       "`## Codebase Patterns` section at the top.\n\n"
       "If you cannot finish the story, leave `passes: false` and record what blocked you in the "
       "story's `notes` and the progress log, so the next iteration starts from there.\n\n"
       "## Stop Condition\n\n"
       "After completing a story, check whether ALL stories have `passes: true`. If so, reply with:\n"
       complete-signal "\n\n"
       "Otherwise end your response normally; another iteration picks up the next story.\n\n"
       "## Important\n\n- Work on ONE story per iteration\n- Commit frequently\n- Keep CI green\n"))

;; ---------------------------------------------------------------- ladder

(defn ladder-step
  "Pure ladder transition after one iteration.  `state` is
  {:model-index i :tries n}; `progressed?` true when passing stories rose.
  Returns the next state, or {:exhausted? true ...} past the last model."
  [{:keys [model-index tries] :as state} progressed? retries-per-model model-count]
  (cond
    progressed? (assoc state :tries 0)
    (< (inc tries) retries-per-model) (assoc state :tries (inc tries))
    (< (inc model-index) model-count) {:model-index (inc model-index) :tries 0 :escalated? true}
    :else (assoc state :tries (inc tries) :exhausted? true)))

(defn agent-argv
  "Substitute `{model}` in the configured argv template."
  [template model]
  (mapv #(str/replace % "{model}" (str model)) template))

(def default-agent-argv
  ["claude" "--dangerously-skip-permissions" "--print" "--model" "{model}"])

;; ---------------------------------------------------------------- loop

(defn- read-json [fs path]
  (some-> (io/read-file fs path) str/trim not-empty
          (json/read-str :extra-data-fn json/on-extra-throw)))

(defn paths [out-dir]
  (let [dir (str out-dir "/ralph")]
    {:dir dir
     :prd (str dir "/prd.json")
     :progress (str dir "/progress.txt")
     :prompt (str dir "/prompt.md")
     :iterations (str dir "/iterations.jsonl")
     :logs (str dir "/logs")}))

(defn prepare!
  "Write prd.json (merged with any earlier Ralph progress), progress.txt and
  prompt.md under `<out-dir>/ralph`.  Returns the paths map plus :prd-doc."
  [system out-dir prd-doc]
  (let [fs (:fs system)
        {:keys [dir prd progress logs] :as p} (paths out-dir)
        _ (io/mkdirs! fs logs)
        prior (try (read-json fs prd)
                   (catch Exception e
                     (errors/throw-error (str "cannot read earlier Ralph progress " prd ": " (ex-message e)))))
        doc (if prior (merge-progress prd-doc prior) prd-doc)]
    (feature/write-json system prd doc)
    (when-not (io/exists? fs progress)
      (io/write-atomic! fs progress "# Ralph Progress Log\n---\n"))
    (io/write-atomic! fs (:prompt p) (prompt prd progress))
    (assoc p :dir dir :prd-doc doc)))

(defn run-loop!
  "Run Ralph iterations until the PRD is complete.  Options:
    :out-dir            Feature run directory (required)
    :repo               agent working directory (default: :out-dir's PWD)
    :models             model ladder, cheapest first (required, non-empty)
    :agent-argv         argv template, `{model}` substituted
    :retries-per-model  failed tries per model before escalating (default 5)
    :max-iterations     hard iteration cap (default 30)
    :timeout-ms         per-iteration wall time (default 30m)
  Returns {\"status\" \"complete\"|\"exhausted\"|\"max_iterations\" ...}."
  [system prepared options]
  (let [{:keys [repo models retries-per-model max-iterations timeout-ms] argv-template :agent-argv}
        (merge defaults (into {} (remove (comp nil? val)) options))
        fs (:fs system)
        run (:process system)
        models (vec models)
        template (or (seq argv-template) default-agent-argv)
        {:keys [prd prompt iterations logs]} prepared
        record! (fn [entry] (io/append-line! fs iterations (json/write-str entry)))
        result (fn [status i state doc]
                 {"status" status
                  "iterations" i
                  "model" (get models (:model-index state))
                  "passing" (passing-count doc)
                  "stories" (count (get doc "userStories"))
                  "prd" prd})]
    (when (empty? models)
      (errors/throw-error "ralph loop needs at least one model (--ralph-models)"))
    (loop [i 0 state {:model-index 0 :tries 0} doc (read-json fs prd)]
      (cond
        (complete? doc) (result "complete" i state doc)
        (>= i max-iterations) (result "max_iterations" i state doc)
        :else
        (let [n (inc i)
              model (get models (:model-index state))
              before (passing-count doc)
              out (str logs "/iteration-" n ".out")
              err (str logs "/iteration-" n ".err")
              proc (try (run (cond-> {:argv (agent-argv template model)
                                      :env (assoc (:env system) "RALPH_MODEL" (str model))
                                      :stdin-path prompt :stdout-path out :stderr-path err
                                      :timeout-ms timeout-ms}
                               repo (assoc :cwd repo)))
                        (catch java.io.IOException e {:exit nil :spawn-error (ex-message e)}))
              [doc' prd-error] (try [(or (read-json fs prd) doc) nil]
                                    (catch Exception e [doc (ex-message e)]))
              after (passing-count doc')
              claimed? (str/includes? (or (io/read-file fs out) "") complete-signal)
              state' (ladder-step state (> after before) retries-per-model (count models))]
          (record! {"iteration" n "model" model "exit" (:exit proc)
                    "timed_out" (boolean (:timed-out? proc))
                    "spawn_error" (:spawn-error proc)
                    "prd_error" prd-error
                    "passing_before" before "passing_after" after
                    "claimed_complete" claimed?
                    "claim_unverified" (and claimed? (not (complete? doc')))
                    "tries_on_model" (:tries state')
                    "escalated_to" (when (:escalated? state') (get models (:model-index state')))})
          (if (and (:exhausted? state') (not (complete? doc')))
            (result "exhausted" n state doc')
            (recur n (dissoc state' :escalated?) doc')))))))
