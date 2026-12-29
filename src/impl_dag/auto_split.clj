(ns impl-dag.auto-split
  "Automatic split / review / redo loop for failed nodes (`adaptive run --auto-split`).

  Where it lives.  The runner already turns a node failure into a *repair
  proposal* through its injected `:proposer` (budgeted by `:max-repairs`
  backward rounds, activated through `revisions/activate!`, reviewed or YOLO).
  `make-proposer` is such a proposer: it turns the failure into a bounded,
  redacted evidence request, asks a cheap planner for 2..N children, validates
  them deterministically (write-scope containment, a gate on every child, one
  terminal child that keeps the parent's test command, then
  `revisions/split-dag` for ids/acyclicity/depth/frontier), asks a cheap
  reviewer for an accept/reject verdict, and on rejection feeds the reasons
  back for a bounded number of redo proposals.  Model output is parsed and
  validated, never executed.

  Splittable failures (`splittable-failure?`): a node whose own work failed a
  gate, test or scope check.  The recorded error_kind decides, the error text
  only without one.  NOT splittable: invalid tunables, missing credentials/auth,
  spawn/environment problems, timeouts (infra),
  budget/attempt-limit refusals, verifier rejections without a node, and a
  Judgment-model-unavailable completion check.

  Completion check.  The terminal child of every split is wrapped by
  `wrap-executor`: after it succeeds, the judgment model (via `decision-backends`, a finite
  yes/no/choice classifier) is asked whether the ORIGINAL parent idea is fully
  implemented and covered by behaviour-driven tests.  Only then is the terminal
  child, and therefore the parent, complete and its dependents released.  A
  `no` or a missing obligation fails the child (fed back into the loop under
  the same budget); an unavailable judgment model stops the run.

  Everything injectable lives in the config map `cfg` (see `config`)."
  (:require [clojure.data.json :as json]
            [clojure.java.io :as io]
            [clojure.string :as str]
            [impl-dag.decision-backends :as backends]
            [impl-dag.errors :as errors]
            [impl-dag.failure-classification :as failure-classification]
            [impl-dag.model-ladder :as model-ladder]
            [impl-dag.questions :as questions]
            [impl-dag.revisions :as revisions]
            [impl-dag.router-chat :as chat]
            [impl-dag.router-verifier :as router-verifier]
            [impl-dag.run-store :as store]
            [impl-dag.split-lineage :as sl])
  (:import [java.nio.file Paths]))

;; ---------------------------------------------------------------------------
;; configuration

(defn config
  "Normalize auto-split options.  Keys:
    :max-splits        split budget (backward rounds), default 3
    :max-split-depth   max lineage depth of a split node, default 2
    :max-children      explicit operator ceiling (nil = absent, no hard limit
                       beyond the legacy upper bound of 6 for no-selector paths)
    :max-redos         review/redo proposals after the first, default 1
    :split-model       cheap planner router model id
    :review-model      cheap reviewer router model id (default :split-model)
    :url :api-key :http  Small Router base URL, bearer key, HTTP seam
    :propose-fn        (fn [cfg request]) -> {\"children\" [...] \"usage\" {...}}
    :review-fn         (fn [cfg request]) -> {\"decision\" \"accept\"|\"reject\" \"reasons\" [...]}
    :selector          (fn [cfg state]) -> count-or-nil
                       injected hook that asks the child_count question through
                       the decision backend and returns an exact proposal count,
                       or nil for stop/unresolved; nil preserves legacy behavior
    :route-fn          (fn [{:keys [parent-id parent-decision child routing]}]) -> decision
                       (hook for a per-node routing backend such as the judgment model; the
                       default reuses the parent's routing decision)
    :splittable?       (fn [event]) -> boolean, replaces `splittable-failure?`
    :evidence-fn       (fn [{:keys [node cfg]}]) -> {\"files\" [...] \"tests\" [...]}
    :repo-dir          directory searched by the default evidence-fn
    :system            system map holding the judgment-model adapter (:decision-backends)
    :judgment-backend      decision backend name, default :judgment"
  [options]
  (let [;; Honor an already-present explicitness marker (from a previous
        ;; normalization), otherwise derive it from the raw options.
        already-explicit? (:max-children-explicit? options)
        has-explicit? (if (contains? options :max-children-explicit?)
                        (true? already-explicit?)
                        (some? (:max-children options)))
        max-children (get options :max-children)
        explicit-max (if has-explicit? max-children 6)]
    (merge {:max-splits 3 :max-split-depth 2 :max-children 6 :max-redos 1
            :split-model model-ladder/default-split-model :judgment-backend :judgment}
           (dissoc options :max-children-explicit?)
           {:review-model (or (:review-model options) (:split-model options) model-ladder/default-split-model)
            :max-children explicit-max
            :max-children-explicit? has-explicit?})))

;; ---------------------------------------------------------------------------
;; redaction / bounds

(defn- clean [cfg cap text] (router-verifier/bounded cap (router-verifier/redact (:api-key cfg) text)))

(defn- deep-clean
  "Redact and bound every string inside a JSON-shaped value."
  [cfg cap x]
  (cond (string? x) (clean cfg cap x)
        (map? x) (into {} (map (fn [[k v]] [(str k) (deep-clean cfg cap v)])) x)
        (sequential? x) (mapv #(deep-clean cfg cap %) x)
        :else x))

;; ---------------------------------------------------------------------------
;; child-count selector

(defn with-run-limits
  "Apply the durable run ceilings; looser caller options cannot enlarge them."
  [cfg manifest]
  (let [nodes (or (get-in manifest ["directional_limits" "max_nodes"]) 64)
        depth (or (get-in manifest ["directional_limits" "max_depth"]) 8)]
    (assoc cfg
           :max-nodes (min nodes (or (:max-nodes cfg) nodes))
           :dag-max-depth (min depth (or (:dag-max-depth cfg) depth)))))

(defn- selection-limits [cfg bundle]
  (let [explicit? (if (contains? cfg :max-children-explicit?)
                    (:max-children-explicit? cfg)
                    (some? (:max-children cfg)))
        explicit (when explicit? (:max-children cfg))
        max-nodes (or (:max-nodes cfg) 64)
        _ (when-not (and (integer? max-nodes) (pos? max-nodes)
                         (or (nil? explicit) (and (integer? explicit) (pos? explicit))))
            (errors/throw-error "split node and child limits must be positive integers"))
        capacity (inc (- max-nodes (count (get-in bundle ["dag" "nodes"]))))]
    {:minimum 2 :maximum (min capacity (or explicit capacity))
     :capacity capacity :max-nodes max-nodes :explicit-max explicit}))

(defn selection-fields
  "Additive persisted evidence. Custom selectors never acquire invented scores."
  [selection]
  (when selection
    (cond-> {"selection_status" (name (:status selection))
             "selection_limits" {"max_nodes" (get-in selection [:limits :max-nodes])
                                 "remaining_capacity" (get-in selection [:limits :capacity])
                                 "max_children" (get-in selection [:limits :maximum])}}
      (some? (:selected-count selection)) (assoc "selected_count" (:selected-count selection))
      (:decision selection) (assoc "child_count" (:decision selection))
      (:reason selection) (assoc "selection_reason" (:reason selection)))))

(defn default-selector
  "Construct a real backend selector. Return a structured decision including
  count or refusal and actual confidence/evidence; the shared proposal path
  also accepts existing custom integer/nil selectors. No selection is a verdict
  that the implementation is complete."
  [system backend]
  (fn [cfg {:keys [node event bundle extra-feedback]}]
    (let [{:keys [minimum maximum capacity max-nodes] :as limits} (selection-limits cfg bundle)]
      (if (< maximum minimum)
        {:status :limit :limits limits :reason "fewer than two children fit the run limits"}
        (try
          (let [request {"task" "child_count"
                         "original_task" (clean cfg 2000 (get-in bundle ["dag" "task"]))
                         "node" (deep-clean cfg 2000 (select-keys node ["id" "brief" "writes" "test_command"]))
                         "dag_context" (mapv #(select-keys % ["id" "deps" "writes"])
                                              (take 64 (get-in bundle ["dag" "nodes"])))
                         "obligations" (sl/obligations node)
                         "error" (clean cfg 1000 (get event "error"))
                         "diagnosis" (deep-clean cfg 500 (get event "diagnosis"))
                         "max_children" maximum "max_nodes" max-nodes
                         "remaining_capacity" capacity
                         "feedback" (deep-clean cfg 1000 (vec extra-feedback))}
                decision (get (questions/ask system backend
                                             (questions/child-count minimum maximum) request)
                              "child_count")
                choice (get decision "choice")
                confidence (get decision "confidence")
                threshold (or (:low-confidence-threshold cfg) 0.5)
                base {:limits limits :decision decision}]
            (cond
              (not (and (number? confidence) (Double/isFinite (double confidence))
                        (<= 0.0 (double confidence) 1.0)))
              (assoc base :status :low-confidence :reason "child_count confidence is missing or below threshold")

              ;; "act" policy (breaking gate): a numeric but low-confidence
              ;; legal count still drives the split; split_review and the
              ;; split budget bound it
              (< (double confidence) threshold)
              (let [legal? #(and % (<= minimum % maximum))
                    parse #(try (Long/parseLong (str %)) (catch Exception _ nil))
                    n (parse choice)
                    ;; a near-uniform answer may put "stop" on top; act on
                    ;; the most probable small legal count instead (ties ->
                    ;; fewer).  Small: a flat distribution over 2..62 once
                    ;; picked 31 children, which no proposer can honour.
                    small? #(and (legal? %) (<= % (min maximum 4)))
                    n (if (legal? n)
                        n
                        (some->> (get decision "probabilities")
                                 (keep (fn [[k p]] (let [c (parse k)]
                                                     (when (and (small? c) (number? p)) [c p]))))
                                 seq
                                 (sort-by (fn [[c p]] [(- (double p)) c]))
                                 ffirst))]
                (if (and (= "act" (:low-confidence-policy cfg)) (legal? n))
                  (assoc base :status :selected :selected-count n :low-confidence true)
                  (assoc base :status :low-confidence :reason "child_count confidence is missing or below threshold")))

              (= "stop" choice)
              (assoc base :status :stopped :reason "selector chose stop")

              :else
              (let [n (try (Long/parseLong (str choice)) (catch Exception _ nil))]
                (if (and n (<= minimum n maximum))
                  (assoc base :status :selected :selected-count n)
                  (assoc base :status :invalid :reason "child_count is outside the legal range")))))
          (catch Exception e
            {:status (if (backends/unavailable? e) :unavailable :invalid)
             :limits limits :reason (str "child_count decision failed: " (clean cfg 500 (ex-message e)))}))))))

(defn- normalize-selection [raw limits]
  (let [selection (cond
                    (integer? raw) {:status :selected :selected-count raw}
                    (nil? raw) {:status :refused :reason "selector refused or unavailable"}
                    (map? raw) (cond-> raw
                                 (:stop raw) (assoc :status :stopped :reason "selector chose stop")
                                 (and (nil? (:status raw)) (integer? (:selected-count raw)))
                                 (assoc :status :selected))
                    :else {:status :invalid :reason "selector must return an integer or a decision"})
        selection (assoc selection :limits limits)
        n (:selected-count selection)]
    (if (= :selected (:status selection))
      (if (and (integer? n) (<= (:minimum limits) n (:maximum limits)))
        selection
        (assoc selection :status :invalid :reason "selected child count exceeds the run or operator limits"))
      (update selection :status #(or % :refused)))))

;; ---------------------------------------------------------------------------
;; failure classification

(defn splittable-failure?
  "True for a terminal node failure that a smaller node could plausibly fix."
  [event]
  (and (= "failed" (get event "kind"))
       (string? (get event "node_id"))
       (:work? (failure-classification/classify event))))

;; ---------------------------------------------------------------------------
;; obligations / scopes

(def obligations
  "Delegates to split-lineage/obligations."
  sl/obligations)

(defn- norm [p] (str (.normalize (Paths/get (str p) (make-array String 0)))))

(defn scope-within?
  "True when write scope `child` is the same path as, or below, scope `parent`."
  [child parent]
  (let [c (norm child) p (norm parent)]
    (or (= c p) (str/starts-with? c (str p java.io.File/separator)))))

(defn- node-of [bundle id]
  (some #(when (= id (get % "id")) %) (get-in bundle ["dag" "nodes"])))

;; ---------------------------------------------------------------------------
;; ledger

(def ^:private ledger-update! sl/ledger-update!)

(def summary
  "Delegates to split-lineage/summary."
  sl/summary)

;; ---------------------------------------------------------------------------
;; cheap model calls (Small Router chat completions)

(def ^:private propose-prompt
  (str "You split ONE failed software task node into 2 to N smaller child nodes. "
       "Reply with ONLY a JSON object {\"children\":[{\"id\":str,\"brief\":str,\"writes\":[paths],"
       "\"deps\":[sibling ids],\"test_command\":str}]}. Rules: every child writes only inside the "
       "parent's writes; every child gate uses the SAME runner/script as the parent's test_command "
       "(only its arguments may change; a different runner is replaced by the parent's gate); "
       "every child has its own test_command gate that really runs tests covering "
       "its writes (never `true` or a no-op); exactly one terminal child "
       "(nothing depends on it) and it MUST use the parent's test_command; child deps may only "
       "name sibling ids; cover every obligation of the parent; every parent write path must be "
       "written by at least one child; prefer splitting work across different files; when two "
       "children must touch the same file, chain them with deps and tell the later child to EXTEND "
       "the existing file (keep earlier tests, add new ones), never to recreate it; if feedback lists a missing "
       "obligation or review reasons, fix them."))

(def ^:private review-prompt
  (str "You review a proposed split of a failed software task node. Reply with ONLY JSON "
       "{\"decision\":\"accept\"|\"reject\",\"reasons\":[str]}. The STRUCTURE has already been "
       "validated by code and is not yours to judge: dependency order, a single terminal child, "
       "the terminal child reusing the parent's test_command, intermediate children reusing that "
       "same test_command, the first child creating a file that later chained children EXTEND, "
       "and file ownership are all acceptable as given. Judge ONLY substance: reject only if some "
       "parent obligation is covered by no child brief, or a brief asks for something the parent "
       "never asked for. Do not reject for efficiency, style or wording. When in doubt, accept."))

(defn- default-propose [cfg request]
  (let [r (chat/ask-json! cfg (:split-model cfg) propose-prompt
                          (json/write-str request))]
    {"children" (get-in r ["json" "children"]) "usage" (get r "usage") "model" (get r "model")}))

(defn- default-review [cfg request]
  (let [r (chat/ask-json! cfg (:review-model cfg) review-prompt (json/write-str request))
        v (get r "json")]
    {"decision" (get v "decision") "reasons" (get v "reasons") "usage" (get r "usage")
     "model" (get r "model")}))

;; ---------------------------------------------------------------------------
;; deterministic validation

(def ^:private child-keys ["id" "brief" "writes" "deps" "test_command"])

(def ^:private final-child sl/final-child)

(defn validate-children
  "Deterministic checks of model-proposed `children` against `parent`.  Returns
  {:children [...clean maps...]} or {:errors [reason ...]}.

  When `:selected-count` is provided (a positive integer), the proposal must
  contain exactly that many children — no fewer, no more.  Without it, legacy
  behavior applies: any valid count from 2 up to `:max-children` is accepted."
  [cfg parent children & {:keys [selected-count]}]
  (let [errs (atom [])
        err! #(swap! errs conj %)
        parent-writes (get parent "writes" [])
        cap (or (:max-children cfg) 6)
        effective-max (if selected-count
                        (if (false? (:max-children-explicit? cfg))
                          selected-count
                          (min cap selected-count))
                        (if (false? (:max-children-explicit? cfg)) (min 6 cap) cap))]
    (cond
      (and selected-count (not= (count children) selected-count))
      (err! (str "proposal must contain exactly " selected-count " children, got " (count children)))

      (not (and (sequential? children) (<= 2 (count children) effective-max)))
      (err! (str "proposal must contain 2.." effective-max " children"))
      (not-every? map? children) (err! "children must be JSON objects")
      :else
      (let [ids (mapv #(get % "id") children)
            idset (set ids)]
        (doseq [child children
                :let [id (get child "id")
                      writes (get child "writes" [])
                      deps (get child "deps" [])]]
          (when-not (and (string? id) (re-matches #"[A-Za-z0-9_-]+" id))
            (err! (str "invalid child id " (pr-str id))))
          (when-not (and (string? (get child "brief")) (not (str/blank? (get child "brief"))))
            (err! (str "child " id " needs a brief")))
          (when-not (and (string? (get child "test_command")) (not (str/blank? (get child "test_command"))))
            (err! (str "child " id " needs its own test_command gate")))
          (if-not (and (sequential? writes) (every? string? writes))
            (err! (str "child " id " writes must be a list of paths"))
            (doseq [w writes
                    :when (not-any? #(scope-within? w %) parent-writes)]
              (err! (str "child " id " writes outside the parent's write scope: " w))))
          (if-not (and (sequential? deps) (every? string? deps))
            (err! (str "child " id " deps must be a list of ids"))
            (doseq [d deps :when (not (contains? idset d))]
              (err! (str "child " id " depends on non-sibling " d)))))
        (when (empty? @errs)
          (let [internal (into #{} (mapcat #(get % "deps" [])) children)
                leaves (remove internal ids)]
            (when-not (= 1 (count leaves))
              (err! (str "exactly one terminal child is required, got " (count leaves))))
            ;; A non-terminal child's gate must actually test something; the
            ;; terminal child's gate is replaced by the parent's below.
            (doseq [child children
                    :let [id (get child "id")
                          gate (str/trim (str (get child "test_command")))]
                    :when (and (not= [id] (vec leaves))
                               (contains? #{"true" ":" "exit 0" "echo ok" "/bin/true"} gate))]
              (err! (str "child " id " gate `" gate "` is not a meaningful gate; run the tests that cover its writes")))
            ;; Every parent write must be written by some child, or the split
            ;; silently drops an obligation.
            (doseq [pw parent-writes
                    :when (not-any? (fn [child] (some #(or (scope-within? % pw) (scope-within? pw %))
                                                      (get child "writes" [])))
                                    children)]
              (err! (str "no child writes parent path " pw)))
            ;; Children sharing a path must be ordered by deps, so a later child
            ;; extends what an earlier one wrote instead of racing/overwriting it.
            (let [by-id (into {} (map (juxt #(get % "id") identity)) children)
                  ancestors (fn ancestors [id seen]
                              (reduce (fn [acc d] (if (acc d) acc (ancestors d (conj acc d))))
                                      seen (get-in by-id [id "deps"] [])))
                  ordered? (fn [a b] (or (contains? (ancestors a #{}) b)
                                         (contains? (ancestors b #{}) a)))]
              (doseq [[a b] (for [x ids y ids :when (neg? (compare x y))] [x y])
                      :let [shared (filter (set (get-in by-id [a "writes"]))
                                           (get-in by-id [b "writes"]))]
                      :when (and (seq shared) (not (ordered? a b)))]
                (err! (str "children " a " and " b " both write " (first shared)
                           " but neither depends on the other; chain them and make the later one extend the file"))))))))
    (if (seq @errs)
      {:errors @errs}
      ;; The terminal child must gate on the parent's test_command.  That is a
      ;; mechanical invariant, so it is enforced here (and recorded) instead of
      ;; rejecting a proposal whose model wrote a different command.
      (let [parent-test (get parent "test_command")
            leaf (final-child children)
            ;; A child sharing a path with an earlier (ancestor) child must
            ;; extend, not recreate, that file.  Mechanical, so the brief is
            ;; prefixed here and recorded instead of rejecting the split.
            by-id (into {} (map (juxt #(get % "id") identity)) children)
            ancestors (fn ancestors [id seen]
                        (reduce (fn [acc d] (if (acc d) acc (ancestors d (conj acc d))))
                                seen (get-in by-id [id "deps"] [])))
            extends (into {}
                          (keep (fn [child]
                                  (let [id (get child "id")
                                        earlier (sort (ancestors id #{}))
                                        owners (for [p (get child "writes" [])
                                                     a earlier
                                                     :when (some #{p} (get-in by-id [a "writes"]))]
                                                 [p a])]
                                    (when (seq owners)
                                      [id {:paths (vec (distinct (map first owners)))
                                           :owners (vec (distinct (map second owners)))}]))))
                          children)
            ;; A non-terminal child gate must use the parent's runner (first
            ;; argv token); an invented runner (e.g. `clojure -M:test` in a bb
            ;; repo) fails every attempt whatever code is written.
            runner (fn [cmd] (first (str/split (str/trim (str cmd)) #"\s+")))
            regated (if (string? parent-test)
                      (into {}
                            (keep (fn [child]
                                    (let [id (get child "id") gate (get child "test_command")]
                                      (when (and (not= leaf id)
                                                 (not= (runner parent-test) (runner gate)))
                                        [id gate]))))
                            children)
                      {})
            normalized (concat
                        (for [[id gate] regated]
                          {"child" id "proposed" gate "applied" parent-test "reason" "gate-runner"})
                        (when (string? parent-test)
                          (keep (fn [child]
                                  (when (and (= leaf (get child "id"))
                                             (not= parent-test (get child "test_command")))
                                    {"child" leaf "proposed" (get child "test_command")
                                     "applied" parent-test}))
                                children))
                        (for [child children
                              :let [e (get extends (get child "id"))]
                              :when e]
                          {"child" (get child "id") "brief_prefix" "extend" "paths" (:paths e)}))
            prefix-brief (fn [child]
                           (if-let [{:keys [paths owners]} (get extends (get child "id"))]
                             (update child "brief"
                                     #(str "EXTEND " (str/join ", " paths) " (already written by "
                                           (str/join ", " owners)
                                           "): keep every existing test and definition, only add or "
                                           "change what this step needs; do not recreate the file.\n\n" %))
                             child))
            ;; Child briefs written by the split model are short; keep the
            ;; parent's brief (API context, helper arglists) as reference so
            ;; children do not invent namespaces.
            inherit-context (fn [child]
                              (if-let [pb (not-empty (get parent "brief"))]
                                (update child "brief"
                                        #(str % "\n\n--- Parent task brief (reference context only; "
                                              "do ONLY the step above) ---\n" pb))
                                child))
            children (mapv (comp inherit-context prefix-brief) children)
            final (mapv (fn [child]
                          (merge (dissoc parent "id" "brief" "writes" "deps" "test_command"
                                         "implementation_plan" "obligations")
                                 (cond-> (-> (select-keys child child-keys)
                                             (update "writes" #(vec (or % [])))
                                             (update "deps" #(vec (or % []))))
                                   (and (string? parent-test)
                                        (or (= leaf (get child "id")) (contains? regated (get child "id"))))
                                   (assoc "test_command" parent-test))))
                        children)
            ;; SPLIT-GATE: a child that gates on the parent's test_command can
            ;; only pass once it and its ancestors have written every parent
            ;; path; otherwise the gate checks files no one has written yet.
            covered? (fn [writes pw] (some #(or (scope-within? % pw) (scope-within? pw %)) writes))
            gate-errors (for [child final
                              :let [id (get child "id")
                                    scope (into (vec (get child "writes" []))
                                                (mapcat #(get-in by-id [% "writes"] []))
                                                (ancestors id #{}))
                                    missing (remove #(covered? scope %) parent-writes)]
                              :when (and (string? parent-test)
                                         (= parent-test (get child "test_command"))
                                         (seq missing))]
                          (str "child " id " gates on the parent's test_command but it and its"
                               " ancestors do not write " (str/join ", " missing)
                               "; that gate cannot pass for this child. Make the child that uses the"
                               " parent's test_command depend on every child writing those paths, and"
                               " give earlier children their own gate covering only their writes"))]
        (if (seq gate-errors)
          {:errors (vec gate-errors)}
          (cond-> {:children final}
            (seq normalized) (assoc :normalized (vec normalized))))))))

;; ---------------------------------------------------------------------------
;; routing

(defn route-children
  "Routing document with the parent's decision replaced by one decision per
  child.  Default: reuse the parent's decision; `:route-fn` may override
  (see `backend-route-fn` for a decision-backend pick of each child's
  `exec_model`)."
  [cfg routing parent-id children]
  (let [parent-decision (get-in routing ["decisions" parent-id])
        route (or (:route-fn cfg) (fn [{:keys [parent-decision]}] parent-decision))
        child-decisions (into {} (map (fn [child]
                                        [(get child "id")
                                         (route {:parent-id parent-id :parent-decision parent-decision
                                                 :child child :routing routing})]))
                              children)]
    (when-not (map? parent-decision)
      (errors/throw-error (str "no routing decision for split node " parent-id)))
    (update routing "decisions" #(merge (dissoc % parent-id) child-decisions))))

(defn backend-route-fn
  "A `:route-fn` for `route-children` that asks the decision backend, through
  the code-owned question ask/parse machinery, to pick the child's
  `exec_model` from the cheap candidate set
  (`model-ladder/cheap-candidate-models`, or
  `:route-candidates` when the caller supplies one).  With fewer than two
  candidates the pick is forced and the parent's decision is reused without
  a backend call.  Fails closed: an unavailable backend or an unparsable
  answer raises — the parent's decision is never silently reused once the
  backend owns the pick."
  ([system backend] (backend-route-fn system backend nil))
  ([system backend candidates]
   (fn [{:keys [parent-id parent-decision child routing]}]
     (let [candidates (or candidates (model-ladder/cheap-candidate-models routing))]
       (if (< (count candidates) 2)
         parent-decision
         (let [question {"child_exec_model"
                         {"type" "choice"
                          "instructions" (str "Pick the cheapest candidate model that can execute "
                                              "this child node as written.")
                          "criteria" (into {} (map #(vector % (str "eligible candidate " %))
                                                   (vec candidates)))}}
               answers (questions/ask system backend question
                                      {"parent" parent-id
                                       "child" (select-keys child ["id" "brief"])
                                       "candidates" (vec candidates)})
               choice (get-in answers ["child_exec_model" "choice"])]
           (cond-> (assoc parent-decision "exec_model" choice)
             (not= choice (get parent-decision "exec_model"))
             (assoc "cost_estimate" {"status" "unavailable" "usd" nil "reason" "model changed"}))))))))

;; ---------------------------------------------------------------------------
;; proposer

(defn- default-evidence
  "Names (not bodies) of tests found under the node's writes: deftest/testing/
  def test_/it(...) lines, bounded."
  [{:keys [node cfg]}]
  (let [root (:repo-dir cfg)
        files (when root
                (->> (get node "writes")
                     (mapcat #(file-seq (io/file root %)))
                     (filter #(.isFile ^java.io.File %))
                     (filter #(re-find #"\.(clj[cs]?|py|js|ts|rb|go|rs|java)$" (.getName ^java.io.File %)))
                     (take 40)))
        lines (->> files
                   (mapcat (fn [^java.io.File f]
                             (try (->> (str/split-lines (slurp f))
                                       (filter #(re-find #"\((deftest|defspec)\s|\(testing\s+\"|def test_|\b(it|describe|test)\(" %))
                                       (map #(str/trim %)))
                                  (catch Exception _ []))))
                   (take 60) vec)]
    {"files" (mapv #(if root (str (.relativize (.toPath (io/file root)) (.toPath ^java.io.File %))) (str %)) files)
     "tests" lines}))

(defn- node-evidence [cfg node event]
  {"node" (select-keys node ["id" "brief" "writes" "test_command"])
   "obligations" (obligations node)
   "error" (clean cfg 4000 (get event "error"))
   "diagnosis" (deep-clean cfg 1000 (get event "diagnosis"))})

(defn propose-and-review
  "Select once, then run the bounded propose/validate/review loop. A configured
  selection is an exact count shared by all redos. Without a selector, the
  legacy 2..six range remains, bounded by explicit and durable run ceilings."
  [cfg bundle node event extra-feedback]
  (let [propose (or (:propose-fn cfg) default-propose)
        review (or (:review-fn cfg) default-review)
        selector (:selector cfg)
        evidence (node-evidence cfg node event)
        limits (selection-limits cfg bundle)
        selection (cond
                    (< (:maximum limits) 2)
                    {:status :limit :limits limits :reason "fewer than two children fit the run limits"}
                    selector
                    (normalize-selection (selector cfg {:node node :event event :bundle bundle
                                                        :evidence evidence :extra-feedback extra-feedback}) limits)
                    :else {:status :legacy :limits limits})
        selected-count (:selected-count selection)
        allowed? (contains? #{:selected :legacy} (:status selection))]
    (if-not allowed?
      {:failed (or (:reason selection) "selector refused or unavailable")
       :attempts [] :selection selection
       :stop-decision (when (= :stopped (:status selection)) (:decision selection))}
      (let [max-children (or selected-count (min (:max-children cfg) (:maximum limits)))
            proposal-cfg (assoc cfg :max-children max-children)]
        (loop [n 0 feedback (vec extra-feedback) attempts []]
          (if (> n (:max-redos cfg))
            {:failed (str "no acceptable split after " n " proposal(s)")
             :attempts attempts :selection selection}
            (let [request (cond-> {"task" "split" "evidence" evidence "max_children" max-children}
                            selected-count (assoc "selected_count" selected-count)
                            (seq feedback) (assoc "feedback" feedback))
                  proposal (propose proposal-cfg request)
                  checked (validate-children proposal-cfg node (get proposal "children")
                                             :selected-count selected-count)
                  built (when-not (:errors checked)
                          (try {:dag (revisions/split-dag (get bundle "dag") (get node "id") (:children checked)
                                                         {:max-depth (:dag-max-depth cfg)})}
                               (catch Exception e {:errors [(str "split-dag: " (ex-message e))]})))
                  errs (or (:errors checked) (:errors built))
                  verdict (when-not errs
                            (review proposal-cfg {"task" "review" "evidence" evidence
                                                  "children" (deep-clean cfg 2000 (:children checked))}))
                  accepted? (and verdict (= "accept" (get verdict "decision")))
                  reasons (vec (or errs (map #(clean cfg 500 %) (get verdict "reasons"))))
                  attempt (cond-> (merge {"proposal_model" (get proposal "model") "usage" (get proposal "usage")
                                          "review_usage" (get verdict "usage") "reasons" reasons
                                          "decision" (cond errs "invalid" accepted? "accept" :else "reject")}
                                         (selection-fields selection))
                            (:normalized checked) (assoc "normalized" (deep-clean cfg 500 (:normalized checked))))
                  attempts (conj attempts attempt)]
              (if accepted?
                {:ok {:children (:children checked) :dag (:dag built) :proposal proposal
                      :verdict verdict :attempts attempts :selected-count selected-count :selection selection}}
                (recur (inc n) (into (vec extra-feedback) reasons) attempts)))))))))

(declare missing-obligation-from-error)

(defn make-proposer
  "A runner `:proposer` (fn [event bundle manifest]) implementing the loop.
  Returns the proposal {\"dag\" \"routing\" \"parent\"} or nil (node stays failed)."
  [system store cfg]
  (let [cfg (config cfg)]
    (fn [event bundle manifest]
      (let [node-id (get event "node_id")
            split? (or (:splittable? cfg) splittable-failure?)
            ledger-id (str "split-" (count (sl/splits manifest)) "-" node-id)
            refuse! (fn [reason]
                      (sl/record-outcome! system store {"id" ledger-id "parent" node-id "status" "refused"
                                                       "reason" reason "error" (clean cfg 1000 (get event "error"))})
                      nil)
            node (when (string? node-id) (node-of bundle node-id))]
        (cond
          (nil? node) (refuse! "failure is not attributed to a DAG node")
          (not (split? event)) (refuse! "failure kind is not splittable")
          (>= (sl/lineage-depth manifest node-id) (:max-split-depth cfg))
          (refuse! (str "split depth limit " (:max-split-depth cfg) " reached"))
          :else
          (let [root (sl/inherited-root manifest node)
                missing (or (get event "missing_obligation")
                            (missing-obligation-from-error (get event "error")))
                feedback (cond-> [] (string? missing) (conj (str "missing obligation: " missing)))
                ;; Validate against the same depth limit activate! enforces, so a
                ;; too-deep split is an invalid proposal (redo/reject), never a
                ;; revision that aborts the run when it is activated.
                cfg (with-run-limits cfg manifest)
                result (try (propose-and-review cfg bundle node event feedback)
                            (catch Exception e {:failed (clean cfg 500 (ex-message e))}))]
            (if-let [{:keys [children dag proposal verdict attempts selected-count selection]} (:ok result)]
              (let [routing (route-children cfg (get bundle "routing") node-id children)
                    final (final-child children)]
                (sl/record! system store {"id" ledger-id "parent" node-id "source" "recovery"
                                          "children" (mapv #(get % "id") children) "final" final
                                          "model" (:split-model cfg) "review_model" (:review-model cfg)
                                          "usage" (get proposal "usage")
                                          "selected_count" selected-count
                                          "child_count" (:decision selection)
                                          "selection_status" (name (:status selection))
                                          "selection_limits" (get (selection-fields selection) "selection_limits")
                                          "review" {"decision" (get verdict "decision")
                                                    "reasons" (mapv #(clean cfg 500 %) (get verdict "reasons"))
                                                    "usage" (get verdict "usage")}
                                          "attempts" attempts
                                          "routing_source" (if (:route-fn cfg) "backend" "parent")
                                          "max_splits" (:max-splits cfg) "max_depth" (:max-split-depth cfg)
                                          "root" root
                                          "revision_parent" (get bundle "id")})
                {"dag" dag "routing" routing "parent" (get bundle "id")})
              (do (sl/record-outcome! system store
                          (merge {"id" ledger-id "parent" node-id "status" "rejected"
                                  "reason" (str (:failed result)) "attempts" (:attempts result)}
                                 (selection-fields (:selection result))))
                  nil))))))))

;; ---------------------------------------------------------------------------
;; Judgment-model parent completion check

(defn evaluate-answers
  "{:passed? bool :missing obligation-or-nil :reasons [...] :answers {...}}.
  Answers are parsed against the shared question vocabulary; a parse failure
  means the answer did not say what was asked, so it counts as no answer.
  Anything other than an explicit yes / yes / none fails closed."
  [obligation-list response]
  (let [answers (get response "answers")
        declared (questions/parent-completion obligation-list)
        got (into {}
                  (map (fn [[id _question]]
                         (let [raw (get answers id)
                               decision (try (questions/parse-answer id (get declared id) raw)
                                             (catch Exception _ nil))]
                           [id (if decision
                                 (if (map? raw)
                                   {"choice" (get decision "choice")
                                    "probability" (get decision "confidence")}
                                   {"choice" (get decision "choice")})
                                 {"choice" nil})])))
                  declared)
        choice #(get-in got [% "choice"])
        implemented? (= "yes" (choice "implemented"))
        bdd? (= "yes" (choice "bdd_tests"))
        missing (when (seq obligation-list) (choice "missing_obligation"))
        missing? (and (seq obligation-list) (not= "none" missing))]
    {:passed? (and implemented? bdd? (not missing?))
     :missing (when (and missing? (string? missing) (not= "none" missing)) missing)
     :reasons (cond-> []
                (not implemented?) (conj "parent behavior is not fully implemented")
                (not bdd?) (conj "behavior is not covered by behavior-driven tests")
                missing? (conj (str "missing obligation: " (or missing "unanswered"))))
     :answers got}))

(defn- children-evidence [cfg dependencies]
  (deep-clean cfg 1500
              (into {} (map (fn [[id record]]
                              [(str id) (select-keys (if (map? record) record {}) ["node_id" "artifacts" "metrics" "error"])]))
                    (when (map? dependencies) (take 12 dependencies)))))

(defn completion-check!
  "Ask Judgment whether the split `entry`'s original idea is finished and BDD
  tested.  Records questions/answers in the ledger.  Returns the evaluation;
  throws a non-retryable error when the judgment model is unavailable (the run stops)."
  [system store cfg entry node dependencies]
  (let [cfg (config cfg)
        root (get entry "root")
        obl (obligations root)
        evidence ((or (:evidence-fn cfg) default-evidence) {:node root :cfg cfg})
        request {"kind" "parent_completion_check"
                 "parent" (deep-clean cfg 4000 (select-keys root ["id" "brief" "writes" "test_command"]))
                 "obligations" (deep-clean cfg 500 obl)
                 "children" (children-evidence cfg dependencies)
                 "final_child" (deep-clean cfg 2000 (select-keys node ["id" "brief" "writes" "test_command"]))
                 "files" (deep-clean cfg 300 (get evidence "files"))
                 "tests" (deep-clean cfg 300 (get evidence "tests"))
                 "questions" (questions/parent-completion-wire obl)}
        response (try (backends/recommend (:system cfg) (:judgment-backend cfg) request)
                      (catch Exception e
                        (ledger-update! system store (get entry "id")
                                        #(update % "completion_checks" (fnil conj [])
                                                 {"status" "unavailable" "message" (clean cfg 500 (ex-message e))}))
                        (throw (errors/feature-run-error
                                (str "completion check unavailable for " (get root "id") ": "
                                     (clean cfg 500 (ex-message e)))
                                {:retryable false :error-kind :completion-unavailable}))))
        evaluation (evaluate-answers obl response)]
    (ledger-update! system store (get entry "id")
                    (fn [e]
                      (cond-> (update e "completion_checks" (fnil conj [])
                                      {"status" (if (:passed? evaluation) "passed" "failed")
                                       "questions" (mapv #(select-keys % ["id" "question"]) (get request "questions"))
                                       "answers" (:answers evaluation)
                                       "reasons" (:reasons evaluation)})
                        (:passed? evaluation) (assoc "completed" true))))
    evaluation))

(defn wrap-executor
  "Wrap `executor` so the terminal child of each split runs the Judgment parent
  completion check after it succeeds.  Failing the check fails the child, so
  the existing repair/split loop (same budget) handles it."
  [executor system store cfg]
  (with-meta
    (fn [node dependencies dir]
      (let [result (executor node dependencies dir)
            entry (sl/completion-entry (store/load-manifest system store) (get node "id"))]
        (when entry
          (let [evaluation (completion-check! system store cfg entry node dependencies)]
            (when-not (:passed? evaluation)
              (throw (errors/feature-run-error
                      (str "parent completion check failed for " (get-in entry ["root" "id"]) ": "
                           (str/join "; " (:reasons evaluation)))
                      {:retryable false :error-kind :completion-check
                       :missing-obligation (:missing evaluation)})))))
        result))
    (meta executor)))

(defn missing-obligation-from-error
  "The missing obligation named in a completion-check failure message, if any."
  [error]
  (second (re-find #"missing obligation: ([^;]+)" (str error))))

(defn command-judgment-adapter
  "A decision-backend adapter that runs `argv` with the JSON request on stdin
  (via the system :process seam) and parses a JSON object from stdout.  Lets an
  operator front a judgment model or Kev with any wrapper without hardcoding a transport."
  [system argv]
  (fn [request]
    (let [tmp (java.io.File/createTempFile "impl-dag-judgment" ".json")]
      (try
        (spit tmp (json/write-str request))
        (let [r ((:process system) {:argv (vec argv) :env {} :stdin-path (.getPath tmp)
                                    :timeout-ms 120000})]
          (when-not (and (integer? (:exit r)) (zero? (:exit r)))
            (throw (ex-info (str "judgment command exited " (:exit r)) {})))
          (let [v (json/read-str (str (:stdout r)))]
            (when-not (map? v) (throw (ex-info "judgment command did not return a JSON object" {})))
            v))
        (finally (.delete tmp))))))
