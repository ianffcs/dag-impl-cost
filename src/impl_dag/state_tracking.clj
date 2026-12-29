(ns impl-dag.state-tracking
  "Filters for a hidden state behind a sequence of judgments: `kalman` for one
  number, `hmm` for one of a few states, `changepoint` for a level that can jump,
  `particle` for a state of any shape.
  Each takes a map with keyword or string keys and returns a map with
  string keys, the JSON the command prints. Input that is refused gives
  {\"error\" reason}.

  The arithmetic follows the Python script this replaces, step by step."
  (:require [clojure.data.json :as json]
            [clojure.string :as str]
            [clojure.walk :as walk]
            [impl-dag.log-gamma :refer [log-gamma]]
            [impl-dag.python-random :as random]
            [impl-dag.weighted-samples :as samples]
            [observability.io :as io]))

(set! *warn-on-reflection* true)

(defn- refuse [& message]
  (throw (ex-info (apply str message) {::refused true})))

(defn- answering
  "The answer of `filter-fn` for `data`, or the reason it was refused."
  [filter-fn data]
  (try
    (let [data (walk/stringify-keys data)]
      (when-not (map? data) (refuse "input must be a JSON object"))
      (filter-fn data))
    (catch clojure.lang.ExceptionInfo e
      (if (::refused (ex-data e)) {"error" (ex-message e)} (throw e)))))

(defn- require-fields [data fields]
  (doseq [field fields]
    (when-not (contains? data field) (refuse "Missing required field: " field))))

(defn- finite? [x]
  (Double/isFinite (double x)))

(defn- check-number [label x]
  (when-not (number? x) (refuse label " must be a number"))
  (when-not (finite? x) (refuse label " must be finite")))

(defn- log ^double [x]
  (StrictMath/log (double x)))

(defn- sum
  "Python's sum(): exact for integers, compensated (Neumaier) for floats."
  [xs]
  (if (every? integer? xs)
    (reduce +' xs)
    (loop [xs (seq xs) total 0.0 lost 0.0]
      (if xs
        (let [x (double (first xs))
              t (+ total x)]
          (recur (next xs) t (+ lost (if (>= (abs total) (abs x))
                                       (+ (- total t) x)
                                       (+ (- x t) total)))))
        (if (finite? lost) (+ total lost) total)))))

(defn- argmax
  "Index of the largest number, the first one when several are equal."
  [xs]
  (first (reduce-kv (fn [[_ best :as found] i x] (if (> x best) [i x] found))
                    [0 (first xs)] (vec xs))))

;; ── Kalman ───────────────────────────────────────────────────────────────────

(def ^:private kalman-defaults
  {"mean" 0.0 "variance" 1.0 "F" 1.0 "H" 1.0 "Q" 0.01 "R" 0.5})

(defn- check-kalman [{:strs [variance Q R observations] :as data}]
  (doseq [field ["mean" "variance" "F" "H" "Q" "R"]]
    (check-number field (data field)))
  (when-not (pos? variance) (refuse "variance must be positive"))
  (when (neg? Q) (refuse "Q must be non-negative"))
  (when-not (pos? R) (refuse "R must be positive"))
  (when-not (and (sequential? observations) (seq observations))
    (refuse "observations must be a non-empty list"))
  (doseq [[i observation] (map-indexed vector observations)
          :let [label (str "observations[" i "]")]]
    (when-not (map? observation) (refuse label " must be an object"))
    (when-not (contains? observation "value") (refuse label " missing 'value'"))
    (check-number (str label " value") (observation "value"))))

(defn- kalman-step [f h q r state observation]
  (let [f (double f) h (double h) q (double q) r (double r)
        predicted (* f (double (state "mean")))
        spread (+ (* f f (double (state "variance"))) q)
        residual (- (double (observation "value")) (* h predicted))
        innovation (+ (* h h spread) r)
        gain (/ (* h spread) innovation)]
    {"mean" (+ predicted (* gain residual))
     "variance" (* (- 1.0 (* gain h)) spread)
     "residual" residual
     "log_likelihood" (* -0.5 (+ (log (* 2.0 Math/PI)) (log innovation)
                                 (/ (* residual residual) innovation)))}))

(defn kalman
  "Track one number that moves linearly with Gaussian noise. Takes observations
  [{:value x} …] and optionally mean, variance, F, H, Q and R."
  [data]
  (answering
   (fn [data]
     (require-fields data ["observations"])
     (let [{:strs [F H Q R observations] :as data} (merge kalman-defaults data)]
       (check-kalman data)
       (let [results (rest (reductions (partial kalman-step F H Q R) data observations))]
         {"results" (vec results)
          "state" (select-keys (last results) ["mean" "variance"])})))
   data))

;; ── Hidden Markov model ──────────────────────────────────────────────────────

(defn- check-probabilities [label xs]
  (doseq [x xs]
    (when-not (number? x) (refuse label " contains non-numeric value"))
    (when-not (finite? x) (refuse label " contains non-finite value"))
    (when (neg? x) (refuse label " contains negative probability"))))

(defn- check-rows [matrix rows columns]
  (doseq [[i row] (map-indexed vector rows)]
    (when-not (sequential? row) (refuse matrix " row " i " must be a list"))
    (when-not (= columns (count row)) (refuse matrix " row " i " must have " columns " elements"))
    (check-probabilities (str matrix "[" i "]") row)))

(defn- check-sum [label xs]
  (let [total (sum xs)]
    (when (> (abs (- total 1.0)) 1e-9)
      (refuse label " does not sum to 1.0 (sum=" total ")"))))

(defn- check-hmm [{:strs [pi A B observations previous_state] :as data}]
  (doseq [field ["pi" "A" "B"] :let [value (data field)]]
    (when-not (and (sequential? value) (seq value)) (refuse field " must be a non-empty list")))
  (let [states (count pi)
        symbols (if (sequential? (first B)) (count (first B)) 1)]
    (when-not (= states (count A)) (refuse "A must have " states " rows"))
    (check-rows "A" A states)
    (when-not (= states (count B)) (refuse "B must have " states " rows"))
    (when (zero? symbols) (refuse "B must have at least 1 column"))
    (check-rows "B" B symbols)
    (when-not (sequential? observations) (refuse "observations must be a list"))
    (doseq [[t symbol] (map-indexed vector observations)]
      (when-not (integer? symbol) (refuse "observations[" t "] must be an integer"))
      (when-not (< -1 symbol symbols)
        (refuse "observations[" t "] out of range (value=" symbol ", valid=0.." (dec symbols) ")")))
    (if (contains? data "previous_state")
      (do (when-not (sequential? previous_state)
            (refuse "previous_state must be a list of probabilities"))
          (when-not (= states (count previous_state))
            (refuse "previous_state length (" (count previous_state) ") must match pi length (" states ")"))
          (when-not (every? number? previous_state) (refuse "previous_state values must be numbers"))
          (check-sum "previous_state" previous_state)
          (check-probabilities "previous_state" previous_state))
      (check-probabilities "pi" pi))
    (doseq [[matrix rows] [["transition" A] ["emission" B]]
            [i row] (map-indexed vector rows)]
      (check-sum (str matrix " matrix row " i) row))
    (when (empty? observations) (refuse "observations list is empty"))))

(defn- entropy [probabilities]
  (reduce (fn [h p] (if (pos? p) (- h (* p (log p))) h)) 0.0 probabilities))

(defn- advance
  "The belief one transition later."
  [belief into-state]
  (mapv (fn [column] (reduce + 0.0 (map * belief column))) into-state))

(defn- beliefs
  "The state probabilities after each observation, and the scale of each step."
  [start into-state emission]
  (rest
   (reductions
    (fn [{:keys [t belief]} emitted]
      (let [prior (if (neg? t) belief (advance belief into-state))
            joint (mapv * prior emitted)
            scale (sum joint)
            t (inc t)]
        (when-not (pos? scale) (refuse "observations[" t "] is impossible under this model"))
        {:t t :belief (mapv #(/ % scale) joint) :scale scale}))
    {:t -1 :belief start} emission)))

(defn- likeliest-path
  "Viterbi: the most likely sequence of states."
  [start into-state emission]
  (let [first-step {:score (mapv #(+ (log %1) (log %2)) start (first emission))}
        steps (reductions
               (fn [{:keys [score]} emitted]
                 (let [reached (mapv (fn [column] (mapv #(+ %1 (log %2)) score column)) into-state)
                       from (mapv argmax reached)]
                   {:from from
                    :score (mapv #(+ (nth %1 %2) (log %3)) reached from emitted)}))
               first-step (rest emission))]
    (vec (reverse (reductions (fn [state {:keys [from]}] (nth from state))
                              (argmax (:score (last steps)))
                              (reverse (rest steps)))))))

(defn hmm
  "Track one of N hidden states. Takes pi, the transition rows A, the emission
  rows B and observations (symbol numbers), and optionally previous_state. As a
  list, that is the belief at the first observation, instead of pi. As a map
  with final_state, from `load-state`, it is the belief after the observation
  before that, so a transition comes first."
  [data]
  (answering
   (fn [{:strs [previous_state] :as data}]
     (require-fields data ["pi" "A" "B" "observations"])
     (let [saved? (map? previous_state)
           data (cond-> data saved? (assoc "previous_state" (previous_state "final_state")))
           _ (check-hmm data)
           {:strs [pi A B observations]} data
           columns (fn [rows] (apply mapv vector (map #(map double %) rows)))
           into-state (columns A)
           start (cond-> (mapv double (get data "previous_state" pi))
                   saved? (advance into-state))
           emission (map (columns B) observations)
           steps (beliefs start into-state emission)
           filtered (mapv (fn [{:keys [belief]}]
                            {"state_probs" belief
                             "most_likely_state" (argmax belief)
                             "entropy" (entropy belief)})
                          steps)]
       {"filtered_probs" filtered
        "state_sequence" (likeliest-path start into-state emission)
        "log_likelihood" (sum (map (comp log :scale) steps))
        "entropy" (get (peek filtered) "entropy")
        "final_state" (get (peek filtered) "state_probs")}))
   data))

;; ── Bayesian change-point detection ──────────────────────────────────────────

(def ^:private max-run-lengths 200)

(defn- check-changepoint [{:strs [prior_hyperparams hazard_rate observations]}]
  (when-not (map? prior_hyperparams) (refuse "prior_hyperparams must be a dict"))
  (doseq [field ["mu0" "kappa0" "alpha0" "beta0"]]
    (when-not (contains? prior_hyperparams field)
      (refuse "prior_hyperparams missing required key: " field))
    (check-number (str "prior_hyperparams." field) (prior_hyperparams field)))
  (doseq [field ["kappa0" "alpha0" "beta0"]]
    (when-not (pos? (prior_hyperparams field))
      (refuse "prior_hyperparams." field " must be positive")))
  (check-number "hazard_rate" hazard_rate)
  (when-not (and (pos? hazard_rate) (<= hazard_rate 1.0))
    (refuse "hazard_rate must be in (0, 1]"))
  (when-not (and (sequential? observations) (seq observations))
    (refuse "observations must be a non-empty list"))
  (doseq [[i x] (map-indexed vector observations)]
    (check-number (str "observations[" i "]") x)))

(defn- predictive-density
  "Student-t density of x under a normal-inverse-gamma belief."
  [x {:keys [mu kappa alpha beta]}]
  (let [df (* 2.0 alpha)
        scale (Math/sqrt (/ (* beta (+ 1.0 (/ 1.0 kappa))) alpha))
        t (/ (- x mu) scale)]
    (StrictMath/exp
     (- (log-gamma (* 0.5 (+ df 1.0)))
        (log-gamma (* 0.5 df))
        (* 0.5 (log (* Math/PI df)))
        (log scale)
        (* 0.5 (+ df 1.0) (StrictMath/log1p (/ (* t t) df)))))))

(defn- learn [x {:keys [mu kappa alpha beta]}]
  (let [delta (- x mu)
        grown (+ kappa 1.0)]
    {:mu (/ (+ (* kappa mu) x) grown)
     :kappa grown
     :alpha (+ alpha 0.5)
     :beta (+ beta (/ (* kappa delta delta) (* 2.0 grown)))}))

(defn- truncate
  "At most max-run-lengths probabilities; the last one takes the rest."
  [probs]
  (if (> (count probs) max-run-lengths)
    (update (subvec probs 0 max-run-lengths) (dec max-run-lengths)
            + (sum (subvec probs max-run-lengths)))
    probs))

(defn- changepoint-step
  "One observation: `probs` over run lengths and, for each, the `runs` belief."
  [prior hazard {:keys [t probs runs]} x]
  (let [density (map #(predictive-density x %) runs)
        growth (map (fn [p d] (* p (- 1.0 hazard) d)) probs density)
        change (sum (map (fn [p d] (* p hazard d)) probs density))
        evidence (+ (sum growth) change)
        possible? (pos? evidence)
        scale (when possible? (/ 1.0 evidence))
        runs (into [prior] (comp (map #(learn x %)) (take (dec max-run-lengths))) runs)]
    (when-not (every? (comp finite? :beta) runs)
      (refuse "observations[" t "] is too far from the earlier ones"))
    {:t (inc t)
     :runs runs
     :probs (if possible?
              (truncate (into [(* change scale)] (map #(* % scale)) growth))
              (vec (repeat (count runs) (/ 1.0 (count runs)))))
     :evidence evidence}))

(def ^:private belief-fields ["mu" "kappa" "alpha" "beta"])

(defn- finite-numbers? [xs]
  (and (sequential? xs) (every? #(and (number? %) (finite? %)) xs)))

(defn- check-changepoint-state [{:strs [prior_hyperparams run_length_probs] :as state}]
  (let [lists (cons run_length_probs (map #(get state %) belief-fields))]
    (when-not (and (map? prior_hyperparams)
                   (every? finite-numbers? lists)
                   (apply = (map count lists))
                   (<= 1 (count run_length_probs) max-run-lengths))
      (refuse "previous_state is not the saved state of a changepoint run"))))

(defn changepoint
  "Detect when the level of a sequence changes. Takes prior_hyperparams (mu0,
  kappa0, alpha0, beta0), hazard_rate (the chance of a change at each step) and
  observations (numbers). previous_state, from `load-state`, replaces the prior."
  [data]
  (answering
   (fn [{:strs [previous_state] :as data}]
     (let [resumed? (contains? data "previous_state")
           _ (when resumed? (check-changepoint-state previous_state))
           data (merge data (when resumed? (select-keys previous_state ["prior_hyperparams"])))
           _ (require-fields data ["prior_hyperparams" "hazard_rate" "observations"])
           _ (check-changepoint data)
           {:strs [prior_hyperparams hazard_rate observations]} data
           prior (update-keys (update-vals (select-keys prior_hyperparams ["mu0" "kappa0" "alpha0" "beta0"])
                                           double)
                              {"mu0" :mu "kappa0" :kappa "alpha0" :alpha "beta0" :beta})
           steps (rest (reductions (partial changepoint-step prior (double hazard_rate))
                                   (if resumed?
                                     {:t 0
                                      :probs (mapv double (previous_state "run_length_probs"))
                                      :runs (apply mapv (fn [& belief] (zipmap (map keyword belief-fields) (map double belief)))
                                                   (map previous_state belief-fields))}
                                     {:t 0 :probs [1.0] :runs [prior]})
                                   (map double observations)))
           results (mapv (fn [{:keys [probs evidence]}]
                           {"most_probable_run_length" (argmax probs)
                            "change_prob" (first probs)
                            "predictive_log_prob" (log evidence)})
                         steps)
           {:keys [probs runs]} (last steps)]
       (with-meta
         {"results" results
          "final_most_probable_run_length" (get (peek results) "most_probable_run_length")
          "final_change_prob" (get (peek results) "change_prob")
          "final_run_length_probs" probs}
         {::state (into {"prior_hyperparams" prior_hyperparams "run_length_probs" probs}
                        (map (fn [field] [field (mapv (keyword field) runs)]))
                        belief-fields)})))
   data))

;; ── Particle filter ──────────────────────────────────────────────────────────

(defn- warn [message]
  (binding [*out* *err*] (println (str "warning: " message))))

(defn- check-numbers [label xs]
  (doseq [x xs]
    (when-not (number? x) (refuse label " contains non-numeric value"))
    (when-not (finite? x) (refuse label " contains non-finite value"))))

(defn- check-particles [particles]
  (when (or (nil? particles) (and (coll? particles) (empty? particles)))
    (refuse "initial_particles must be a non-empty list"))
  (when-not (sequential? particles) (refuse "initial_particles must be a list"))
  (doseq [[i particle] (map-indexed vector particles) :let [label (str "initial_particles[" i "]")]]
    (when-not (sequential? particle) (refuse label " must be a list"))
    (when (empty? (first particles)) (refuse "particle dimension must be >= 1"))
    (when-not (= (count (first particles)) (count particle)) (refuse label " has inconsistent dimension"))
    (check-numbers label particle)))

(defn- spec-params
  "The params of a transition or likelihood, whose type must be one of `types`."
  [field spec types]
  (when-not (map? spec) (refuse field " must be a dict"))
  (let [type (get spec "type" (first types))
        params (get spec "params" {})]
    (when-not (some #{type} types) (refuse "unknown " field " type: " type))
    (when-not (map? params) (refuse field ".params must be a dict"))
    [type params]))

(defn- number-params [field defaults params]
  (let [params (merge defaults (select-keys params (keys defaults)))]
    (doseq [[k v] params] (check-number (str field ".params." k) v))
    (update-vals params double)))

(defn- check-matrix [label rows]
  (when-not (and (sequential? rows) (seq rows)) (refuse label " must be a non-empty list"))
  (doseq [row rows]
    (when-not (sequential? row) (refuse label " rows must be lists"))
    (check-numbers label row)))

(defn- noise-deviations
  "The noise of each dimension: the diagonal of the variances Q, or the first
  number of a row that is too short for it."
  [Q dimensions]
  (mapv (fn [i]
          (let [row (get (vec Q) i)
                variance (double (or (get (vec row) i) (first row) 0.1))]
            (when (neg? variance) (refuse "transition Q must be non-negative"))
            (Math/sqrt variance)))
        (range dimensions)))

(defn- noisy
  "The function [rng particle] that moves a particle and adds noise of variances Q."
  [move Q dimensions]
  (let [deviations (noise-deviations Q dimensions)]
    (fn [rng particle]
      (mapv #(+ %1 (random/gauss! rng 0.0 %2)) (move particle) deviations))))

(defn- linear-transition [params dimensions]
  (let [{:strs [A Q]} (merge {"A" [[1.0]] "Q" [[0.1]]} params)]
    (check-matrix "linear transition A" A)
    (check-matrix "linear transition Q" Q)
    (when-not (every? #(= dimensions (count %)) A)
      (refuse "transition A row must have " dimensions " elements"))
    (when (some empty? Q) (refuse "transition Q row must have at least 1 element"))
    (when (< (count A) dimensions) (refuse "transition A must have " dimensions " rows"))
    (noisy (fn [particle] (mapv #(reduce + 0.0 (map * % particle)) (take dimensions A)))
           Q dimensions)))

(defn- pendulum-transition [{:strs [dynamics Q] :or {dynamics "pendulum" Q [[0.1]]} :as params} dimensions]
  (let [{:strs [dt g]} (number-params "transition_fn" {"dt" 0.1 "g" 9.81} params)]
    (when-not (= "pendulum" dynamics) (refuse "unknown nonlinear dynamics: " dynamics))
    (check-matrix "nonlinear transition Q" Q)
    (noisy (if (< dimensions 2)
             identity
             (fn [[angle speed & others]]
               (into [(+ angle (* speed dt)) (- speed (* g (StrictMath/sin angle) dt))]
                     others)))
           Q dimensions)))

(defn- transition
  "The function [rng particle] that moves a particle one step."
  [spec dimensions]
  (let [[type params] (spec-params "transition_fn" spec ["linear" "nonlinear"])]
    (if (= "linear" type)
      (linear-transition params dimensions)
      (pendulum-transition params dimensions))))

(defn- normal-density [difference deviation]
  (let [z (/ difference deviation)]
    (/ (StrictMath/exp (* -0.5 z z)) (* (Math/sqrt (* 2.0 Math/PI)) deviation))))

(defn- likelihood
  "The function [particle observation] that gives an observation's density."
  [spec]
  (let [[type params] (spec-params "likelihood_fn" spec ["gaussian" "bimodal"])]
    (if (= "gaussian" type)
      (let [{:strs [std]} (number-params "likelihood_fn" {"std" 1.0} params)]
        (fn [[x] observed]
          (if (pos? std) (normal-density (- observed x) std) 1.0)))
      (let [{:strs [mean1 std1 mean2 std2 weight1]}
            (number-params "likelihood_fn"
                           {"mean1" -3.0 "std1" 1.0 "mean2" 3.0 "std2" 1.0 "weight1" 0.5} params)]
        (fn [[x] _]
          (if (and (pos? std1) (pos? std2))
            (+ (* weight1 (normal-density (- x mean1) std1))
               (* (- 1.0 weight1) (normal-density (- x mean2) std2)))
            1.0))))))

(defn- check-observed [observations]
  (when-not (and (sequential? observations) (seq observations))
    (refuse "observations must be a non-empty list"))
  (doseq [[t x] (map-indexed vector observations) :let [label (str "observations[" t "]")]]
    (cond
      (number? x) (check-number label x)
      (sequential? x) (check-numbers label x)
      :else (refuse label " must be a number or list"))))

(defn- effective-sample-size [weights]
  (let [squares (sum (map #(* % %) weights))]
    (if (zero? squares) 0.0 (/ 1.0 squares))))

(defn- particle-step [rng move density {:keys [particles weights marginal]} observation]
  (let [n (count particles)
        observed (double (if (number? observation) observation (or (first observation) 0.0)))
        particles (mapv #(move rng %) particles)
        _ (when-not (every? finite? (flatten particles)) (refuse "non-finite particles detected"))
        joint (mapv #(* %1 (density %2 observed)) weights particles)
        total (sum joint)
        _ (when-not (pos? total) (refuse "all weights are zero"))
        weights (mapv #(/ % total) joint)
        ess (effective-sample-size weights)
        _ (when (< ess (/ n 10.0)) (warn "ESS < n_particles / 10; severe degeneracy"))
        [particles weights] (if (and (< ess (/ n 2.0)) (> n 1))
                              (samples/resample rng particles weights)
                              [particles weights])]
    {:particles particles :weights weights :ess ess :marginal (+ marginal (log total))}))

(defn- check-particle-state [{:strs [particles weights log_marginal_likelihood rng_state]}]
  (when-not (and (sequential? particles)
                 (every? #(and (finite-numbers? %) (seq %)) particles)
                 (apply = (map count particles))
                 (finite-numbers? weights)
                 (= (count particles) (count weights))
                 (finite-numbers? [log_marginal_likelihood])
                 (random/state? rng_state))
    (refuse "previous_state is not the saved state of a particle run")))

(defn particle
  "Track a state of any shape with weighted samples. Takes initial_particles
  [[x …] …], transition_fn and likelihood_fn ({:type … :params …}), observations
  and optionally seed. The same seed gives the same answer. previous_state, from
  `load-state`, replaces initial_particles and seed."
  [data]
  (answering
   (fn [{:strs [previous_state] :as data}]
     (let [resumed? (contains? data "previous_state")
           _ (when resumed? (check-particle-state previous_state))
           data (merge {"seed" 42} data (when resumed? {"initial_particles" (previous_state "particles")}))
           _ (require-fields data ["initial_particles" "transition_fn" "likelihood_fn" "observations"])
           {:strs [initial_particles transition_fn likelihood_fn observations seed]} data
           _ (when-not (integer? seed) (refuse "seed must be an integer"))
           _ (check-particles initial_particles)
           move (transition transition_fn (count (first initial_particles)))
           density (likelihood likelihood_fn)
           _ (check-observed observations)
           n (count initial_particles)
           _ (when (< n 10) (warn "n_particles < 10; estimates may be unstable"))
           rng (if resumed? (random/restore (previous_state "rng_state")) (random/seeded seed))
           steps (rest (reductions (partial particle-step rng move density)
                                   {:particles (mapv #(mapv double %) initial_particles)
                                    :weights (mapv double (get previous_state "weights" (repeat n (/ 1.0 n))))
                                    :marginal (double (get previous_state "log_marginal_likelihood" 0.0))}
                                   observations))
           results (mapv (fn [{:keys [particles weights ess marginal]}]
                           (let [mean (samples/mean particles weights)]
                             {"state_estimate" mean
                              "covariance" (samples/covariance particles weights mean)
                              "ess" ess
                              "log_marginal_likelihood" marginal}))
                         steps)
           {:strs [state_estimate covariance ess]} (peek results)
           {:keys [particles weights marginal]} (last steps)]
       (with-meta
         {"results" results
          "final_estimate" state_estimate
          "final_covariance" covariance
          "final_ess" ess}
         {::state {"particles" particles
                   "weights" weights
                   "log_marginal_likelihood" marginal
                   "rng_state" (random/state rng)}})))
   data))

;; ── Saved state ──────────────────────────────────────────────────────────────

(defn save-state!
  "Write to the file `path` what `load-state` needs to continue after `result`,
  the answer of a filter."
  [fs path result]
  (when-let [error (get result "error")] (refuse "Cannot save state: " error))
  (io/write-atomic! fs path
                    (str (json/write-str
                          (or (get result "state")
                              {"final_state" (or (::state (meta result)) (get result "final_state"))}))
                         "\n")))

(defn- continuing
  "`data` for the filter `mode`, starting from what was `saved`."
  [mode data saved]
  (let [need (fn [field]
               (if (contains? saved field) (saved field) (refuse "'" field "'")))
        whole (fn [mark missing]
                (let [state (need "final_state")]
                  (if (and (map? state) (contains? state mark))
                    (assoc data "previous_state" state)
                    (refuse "it holds no " missing " to continue from"))))]
    (case mode
      "kalman" (assoc data "mean" (need "mean") "variance" (need "variance"))
      "hmm" (assoc data "previous_state" {"final_state" (need "final_state")})
      "particle" (if-let [particles (saved "particles")]
                   (assoc data "initial_particles" particles)
                   (whole "rng_state" "particles"))
      "changepoint" (if-let [prior (saved "prior_hyperparams")]
                      (assoc data "prior_hyperparams" prior)
                      (whole "run_length_probs" "run lengths")))))

(defn load-state
  "`data` for the filter `mode` (\"kalman\", \"hmm\", \"particle\" or
  \"changepoint\"), continuing from the state saved in the file `path`. How the
  state moves and is observed still comes from `data`.

  A continued run gives the numbers of one uninterrupted run, except that the
  log_likelihood and state_sequence of hmm cover the new observations only."
  [fs path mode data]
  (try
    (let [saved (json/read-str (or (io/read-file fs path) (refuse "no file " path)))]
      (when-not (map? saved) (refuse "not a JSON object"))
      (continuing mode (walk/stringify-keys data) saved))
    (catch Exception e
      (refuse "Cannot load state: " (ex-message e)))))

;; ── Command ──────────────────────────────────────────────────────────────────

(def ^:private help
  "usage: impl-dag state-tracking [hmm|particle|changepoint] [--save-state PATH] [--load-state PATH]

Reads one JSON object on stdin and prints one on stdout. Refused input prints
{\"error\": \"...\"} and exits 1.

  (no mode)    Scalar Kalman filter: mean, variance, F, H, Q, R,
               observations [{\"value\": x}, ...]
  hmm          Hidden Markov model: pi, A, B, observations [symbol, ...]
  particle     Particle filter: initial_particles, transition_fn,
               likelihood_fn, observations, seed
  changepoint  Bayesian change-point detection: prior_hyperparams,
               hazard_rate, observations [x, ...]

  --save-state PATH  write the state after the last observation
  --load-state PATH  continue from a saved state")

(def ^:private filters
  {"kalman" kalman "hmm" hmm "particle" particle "changepoint" changepoint})

(defn- parse-options [args]
  (loop [options {} [option & more] args]
    (cond
      (nil? option) options
      (not (#{"--save-state" "--load-state"} option)) (refuse "Unknown option: " option)
      (empty? more) (refuse option " requires a path argument")
      :else (recur (assoc options option (first more)) (rest more)))))

(defn- read-input []
  (try
    (json/read-str (str/trimr (slurp *in*)) :extra-data-fn json/on-extra-throw)
    (catch Exception e
      (refuse "Invalid JSON: " (ex-message e)))))

(defn- arguments [args]
  (let [mode (or (#{"hmm" "particle" "changepoint"} (first args)) "kalman")]
    {:mode mode :options (parse-options (if (= "kalman" mode) args (rest args)))}))

(defn- in-directory
  "Call `f` with the path `typed`, inside the directory `cwd` when it is relative.
  A refusal still shows it as typed, except in the name of a temporary file."
  [^String cwd ^String typed f]
  (if (or (nil? cwd) (= "" typed) (.isAbsolute (java.io.File. typed)))
    (f typed)
    (let [path (str (java.io.File. cwd typed))]
      (try
        (f path)
        (catch clojure.lang.ExceptionInfo e
          (throw (ex-info (-> (ex-message e)
                              (str/replace (str "no file " path) (str "no file " typed))
                              (str/replace (re-pattern (str (java.util.regex.Pattern/quote path) "(?![.]\\d+[.]tmp)"))
                                           (str/re-quote-replacement (str (java.io.File. typed)))))
                          (ex-data e))))))))

(defn- run-filter [{:keys [fs cwd]} args]
  (let [{:keys [mode options]} (arguments args)
        {:strs [--save-state --load-state]} options
        data (read-input)
        result ((filters mode) (if --load-state
                                 (in-directory cwd --load-state #(load-state fs % mode data))
                                 data))]
    (when (and --save-state (not (get result "error")))
      (in-directory cwd --save-state
                    #(try
                       (save-state! fs % result)
                       (catch java.io.IOException e
                         (refuse "Cannot save state: " e)))))
    result))

(defn reads-input?
  "False when `command` answers `args` without reading stdin."
  [args]
  (and (not (#{"-h" "--help"} (first args)))
       (try (arguments args) true
            (catch clojure.lang.ExceptionInfo _ false))))

(defn command
  "`impl-dag state-tracking`. JSON has no infinities, so they are printed as null.
  Relative paths are resolved in the directory :cwd of `system`, or else in the
  one this JVM was started in."
  [system args]
  (if (#{"-h" "--help"} (first args))
    (do (println help) 0)
    (let [result (answering (fn [{:strs [args]}] (run-filter system args)) {"args" args})]
      (println (json/write-str (walk/postwalk #(when-not (and (double? %) (not (finite? %))) %) result)))
      (if (get result "error") 1 0))))
