(ns impl-dag.swe-contract
  "Producer checks from contract/a1-node-contract. SWE owns swe_node/v1."
  (:require [clojure.string :as str]
            [impl-dag.judgment :as judgment]))

(defn- non-blank? [value]
  (and (string? value) (not (str/blank? value))))

(defn- target? [path]
  (and (non-blank? path) (not (re-find #"^[A-Za-z]:|[\\\x00-\x1f]" path))
       (not-any? #{"" "." ".." ".git"} (str/split path #"/" -1))))

(defn validate-spec
  "Return a diagnostic keyword without leaking the spec, nil on success."
  [mode spec]
  (let [v1? (contains? spec :version)
        http? (= mode :http)
        targets (:target-files spec)]
    (cond
      (and v1? (not= 1 (:version spec))) :unsupported-swe-node-version
      (and v1? (not (non-blank? (:task-id spec)))) :bad-spec
      (and (or v1? (not http?) (:receipt-required? spec) (contains? spec :test-cmd))
           (not (non-blank? (:test-cmd spec)))) :bad-test-cmd
      (not (non-blank? (get spec (if http? :repo-dir :worktree-dir)))) :bad-worktree-dir
      (not (non-blank? (get spec (if http? :spec-instruction :objective)))) :bad-objective
      (and v1? (not (non-blank? (get spec (if http? :model :backend))))) :bad-route
      (and (some? (:effort spec))
           (not (contains? judgment/effort-levels (cond-> (:effort spec) (keyword? (:effort spec)) name)))) :bad-effort
      (and v1? (contains? spec (if http? :objective :spec-instruction))) :bad-spec
      (some #(and (contains? spec %) (not (boolean? (get spec %))))
            [:receipt-required? :allow-unscoped :in-place]) :bad-spec
      (and http? (or v1? (:receipt-required? spec)) (not (:in-place spec))) :bad-spec
      (and (or v1? (:receipt-required? spec)) (:allow-unscoped spec)) :bad-spec
      (and (not (:allow-unscoped spec))
           (not (and (sequential? targets) (seq targets)
                     (every? (if v1? target? non-blank?) targets)))) :targets-required
      (and v1? (not (and (vector? targets) (apply distinct? targets)))) :bad-spec
      (some #(and (contains? spec %) (not (pos-int? (get spec %))))
            [:timeout-secs :gate-timeout-secs :max-attempts :max-tokens]) :bad-spec
      (and (:receipt-required? spec)
           (not-every? #(non-blank? (get spec %))
                       [:task-id :node-id :attempt-id :revision-id :context-digest :artifact-id]))
      :missing-receipt-identity
      (and (:receipt-required? spec) (not (re-matches #"[0-9a-f]{64}" (:context-digest spec))))
      :invalid-receipt-identity)))
