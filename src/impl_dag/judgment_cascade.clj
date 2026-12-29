(ns impl-dag.judgment-cascade
  "The settled judgment-model cascade: measured tiers from the 31-state
  coding-judgment stress bench (2026-12-02), ordered cheapest-first.

  Each tier answers typed questions over the existing `/v1/systemone` wire
  (ollama, ollaya, and the Mac's MLX shim all speak it); no protocol is
  invented here.  A tier *accepts* its own verdict only when the answer's
  confidence clears the tier's threshold — the thresholds are set from the
  measured misses, which on the Ollama GGUF lane all landed below 0.55 —
  otherwise the decision escalates to the next tier.  Tiers without a
  threshold (rules, batch, remote) — and the last available tier of an
  effective chain — always accept.

  Endpoints default to loopback; the two host settings point the cascade at
  the real machines (G15 and the Mac) without touching the frozen settings
  table, exactly like `impl-dag.decision-backends` reads its setting through
  `settings/raw-setting`.  The remote tier carries no endpoint: it resolves
  through the injected decision-backend adapters, never a fabricated client.

  The cascade only cascades when more than one tier is available — see
  `effective-cascade`: the last available tier carries no threshold and must
  accept; a lone tier decides alone."
  (:require [impl-dag.settings :as settings]))

;; ---------------------------------------------------------------------------
;; Measured evidence (31-state stress bench, reps=3 unless noted)
;; ---------------------------------------------------------------------------

(def tiers
  "The settled cascade, cheapest first.  `:accuracy` and `:p50-ms` are the
  measured bench numbers; `:strengths` lists the question types the tier
  answered perfectly."
  [{:level "L0"
    :role :rules
    :responsibility "Previously solved decisions: deterministic rules, decision cache, Datomic history"
    :service :rules}

   {:level "L1"
    :role :screen
    :responsibility "Fast screen: simple routing and reversible verdicts"
    :model "tev1:0.8b"
    :service :ollama
    :host-env "JUDGMENT_CASCADE_G15_HOST"
    :port 11434
    :accuracy "23/31"
    :p50-ms 39.5
    :strengths ["split_review" "parent_completion"]
    :threshold 0.90
    :notes "Fastest model measured.  Weak on node_action (3/7) and brief_readiness (3/6); d3:edge (23/31 @ 70 ms, ollaya :11435) is the complementary alternate."}

   {:level "L2"
    :role :mid
    :responsibility "Task categorization, splitting and complexity"
    :model "tev1:4b"
    :service :ollama
    :host-env "JUDGMENT_CASCADE_G15_HOST"
    :port 11434
    :accuracy "28/31"
    :p50-ms 436.1
    :strengths ["split_review" "child_count" "parent_completion"]
    :threshold 0.60
    :notes "Matches jeb:4b accuracy at 1/22 of its latency; all three measured misses were low-confidence (0.44-0.54), so the threshold catches them.  Works with the Mac lid closed."}

   {:level "L3"
    :role :authority
    :responsibility "Decomposition, node_action, and other ambiguous calls"
    :model "kev-4b-mlx-8bit"
    :service :mlx
    :host-env "JUDGMENT_CASCADE_MAC_HOST"
    :port 8009
    :accuracy "30/31"
    :p50-ms 390.0
    :strengths ["node_action" "brief_readiness" "child_count" "parent_completion"]
    :threshold 0.80
    :notes "Best overall accuracy and fastest accurate model.  Its single measured miss sat at 0.74 confidence."}

   {:level "L4"
    :role :batch
    :responsibility "Ambiguous decisions and model ranking, non-interactive"
    :model "pplx-decider:flash"
    :service :ollaya
    :host-env "JUDGMENT_CASCADE_G15_HOST"
    :port 11435
    :accuracy "29/31"
    :p50-ms 7351.3
    :strengths ["brief_readiness" "child_count" "parent_completion"]
    :notes "ONNX fp32: CPU-only everywhere (9.1 GB weights cannot fit 4 GB VRAM; unusable on the Mac).  jeb:4b (28/31 @ 9.8 s, ollaya GPU) is the backup authority here."}

   {:level "L5"
    :role :remote
    :responsibility "Hard architectural decisions"
    :service :remote
    :notes "Escalate externally only when every local tier is uncertain.  Resolves through `impl-dag.decision-backends` injected adapters."}])

;; ---------------------------------------------------------------------------
;; Endpoint resolution
;; ---------------------------------------------------------------------------

(defn- host-for
  "The configured host for `tier`'s machine setting, defaulting to loopback."
  [env tier]
  (settings/raw-setting env (:host-env tier) "127.0.0.1"))

(defn endpoint
  "The tier's `/v1/systemone` URL, or nil for tiers with no HTTP service
  (rules and remote)."
  [env tier]
  (when (:port tier)
    (str "http://" (host-for env tier) ":" (:port tier) "/v1/systemone")))

(defn cascade
  "The ordered tier chain with endpoints resolved against `env`."
  [env]
  (mapv #(assoc % :endpoint (endpoint env %)) tiers))

;; ---------------------------------------------------------------------------
;; Accept / escalate
;; ---------------------------------------------------------------------------

(defn evaluate
  "Decide what a tier does with an answer at `confidence`.

  Returns :accept when the tier has no threshold (terminal tiers: rules,
  batch, remote) or when `confidence` clears the tier's threshold; otherwise
  :escalate.  A nil confidence never clears a threshold — screens and mid
  tiers escalate answers they cannot score."
  [tier confidence]
  (let [threshold (:threshold tier)]
    (if (and (some? threshold)
             (or (nil? confidence) (< confidence threshold)))
      :escalate
      :accept)))

(defn tier-by-role
  "The first tier with `role` in the (env-resolved) cascade, or nil."
  [env role]
  (first (filter #(= role (:role %)) (cascade env))))

(defn http-tiers
  "The cascade restricted to tiers that serve `/v1/systemone`."
  [env]
  (filterv :endpoint (cascade env)))

;; ---------------------------------------------------------------------------
;; Availability: the cascade only cascades when more than one tier is up
;; ---------------------------------------------------------------------------

(defn effective-cascade
  "The cascade restricted to `available-levels` (a set of level strings such
  as #{\"L1\" \"L3\"}), endpoints resolved against `env`, in tier order.

  Availability is the caller's knowledge — which services answered, which
  adapters were injected — matching how `impl-dag.decision-backends` leaves
  availability to injected adapters rather than probing the network.

  Escalation only exists when strictly more than one tier is available, and
  the last tier of the effective chain never escalates: it has nowhere higher
  to go, so its threshold is stripped and `evaluate` treats it as terminal.
  A singleton chain therefore always accepts."
  [env available-levels]
  (let [selected (filterv #(contains? available-levels (:level %)) (cascade env))]
    (if (seq selected)
      (update selected (dec (count selected)) dissoc :threshold)
      selected)))
