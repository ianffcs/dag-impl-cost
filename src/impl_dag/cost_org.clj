(ns impl-dag.cost-org
  "`cost-org` command: write a run's avoided-cost projection into the Org TODO
  file. The rows are the same `impl-dag.manifest-attempts/projection` the
  review TUI's Cost tab renders, so both views agree. Re-running replaces each
  node's block in place (idempotent); notes outside the blocks are kept."
  (:require [clojure.data.json :as json]
            [clojure.string :as str]
            [impl-dag.args :as cli-args]
            [impl-dag.cost :as cost]
            [impl-dag.errors :as errors]
            [impl-dag.manifest-attempts :as manifest-attempts]
            [impl-dag.org-cost :as org-cost]
            [impl-dag.revisions :as revisions]
            [observability.io :as io]))

(defn org-file
  "Return --org-file or IMPL_DAG_ORG_FILE; Org integration is explicit opt-in."
  [_fs env explicit]
  (or (not-empty explicit)
      (not-empty (some-> (get env "IMPL_DAG_ORG_FILE") str/trim))))

(defn- read-manifest [fs out-dir]
  (let [path (str (io/canonical-path fs out-dir) "/.adaptive/manifest.json")
        raw (io/read-file fs path)]
    (when-not raw (errors/throw-error (str "adaptive manifest does not exist: " path)))
    (try (json/read-str raw)
         (catch Exception e
           (errors/throw-error (str "invalid adaptive manifest " path ": " (ex-message e)))))))

(defn- routing-premium [manifest]
  (try (get-in (revisions/checked-active manifest) [0 "routing" "premium_model"])
       (catch Exception _ nil)))

(defn run
  "Project the run in --out-dir and upsert its rows into the Org file.
  Returns an exit code."
  [system args]
  (let [fs (:fs system)
        env (:env system)
        manifest (read-manifest fs (cli-args/value-after args "--out-dir"))
        target (or (org-file fs env (cli-args/value-after args "--org-file"))
                   (errors/throw-error
                    "no Org file: pass --org-file or set IMPL_DAG_ORG_FILE"))
        premium (or (not-empty (cli-args/value-after args "--premium-model"))
                    (not-empty (get env "IMPL_DAG_PREMIUM_MODEL"))
                    (routing-premium manifest))
        rows (manifest-attempts/projection manifest (cost/pricing-table fs env) premium)
        before (or (io/read-file fs target) "")
        after (org-cost/upsert-cost before rows)]
    (when-not (= before after) (io/write-atomic! fs target after))
    (println (str "Org: " target " (" (count rows) " node rows"
                  (when-not premium "; no premium model, repricing unpriced")
                  (when (= before after) "; unchanged") ")"))
    0))

(def ^:private cli-spec
  {"--out-dir" {:required true} "--org-file" {} "--premium-model" {}})

(defn command
  "CLI handler entry point: [system args] -> exit code."
  [system args]
  (run system (cli-args/canonical "cost-org" cli-spec args)))
