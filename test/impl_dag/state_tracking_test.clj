(ns impl-dag.state-tracking-test
  "The filters against what the Python script printed (test/fixtures/state_tracking),
  and the properties its own tests checked."
  (:require [clojure.edn :as edn]
            [clojure.test :refer [deftest is testing]]
            [clojure.walk :as walk]
            [impl-dag.state-tracking :as tracking]))

(defn- recorded [mode]
  (let [{:keys [base] :as pairs} (edn/read-string (slurp (str "test/fixtures/state_tracking/" mode ".edn")))
        input (partial reduce-kv (fn [input field value]
                                   (if (and (nil? value) (contains? base field))
                                     (dissoc input field)
                                     (assoc input field value)))
                       (or base {}))]
    (update-vals (select-keys pairs [:answered :refused])
                 (fn [pairs] (map (fn [[change output]] [(input change) (walk/stringify-keys output)]) pairs)))))

(defn- same?
  "Equal, but numbers may differ by 1e-14 of their size (1e-14 below 1): log and
  exp may differ from the C library in the last digit."
  [a b]
  (cond
    (and (number? a) (number? b)) (or (== a b) (<= (abs (- a b)) (* 1e-14 (max 1.0 (abs b)))))
    (and (map? a) (map? b)) (and (= (set (keys a)) (set (keys b))) (every? #(same? (a %) (b %)) (keys a)))
    (and (sequential? a) (sequential? b)) (and (= (count a) (count b)) (every? true? (map same? a b)))
    :else (= a b)))

(defn- check-recorded [mode filter-fn]
  (let [{:keys [answered refused]} (recorded mode)]
    (is (and (seq answered) (seq refused)))
    (doseq [[input output] answered]
      (is (same? (filter-fn input) output) (pr-str input))
      (is (= (filter-fn input) (filter-fn (walk/stringify-keys input))) "keys may be keywords or strings"))
    (doseq [[input message] refused]
      (is (= {"error" message} (filter-fn input)) (pr-str input)))))

(deftest kalman-answers-like-the-python-script
  (check-recorded "kalman" tracking/kalman))

(deftest kalman-refuses-what-crashed-python
  (doseq [[input message] [[[1] "input must be a JSON object"]
                           [{:observations [5]} "observations[0] must be an object"]
                           [{:observations [{:value 1}] :mean ##NaN} "mean must be finite"]
                           [{:observations [{:value ##NaN}]} "observations[0] value must be finite"]
                           [{:observations [{:value true}]} "observations[0] value must be a number"]]]
    (is (= {"error" message} (tracking/kalman input)))))

(deftest kalman-behaviour
  (let [run (fn [input values]
              (get (tracking/kalman (assoc input :observations (map #(hash-map :value %) values))) "results"))
        mean #(get (last %) "mean")]
    (testing "it settles on a constant value and the variance shrinks"
      (let [steps (run {:Q 0.0} (repeat 50 5.0))]
        (is (< (abs (- 5.0 (mean steps))) 0.1))
        (is (apply > (map #(get % "variance") steps)))
        (is (every? #(pos? (get % "variance")) steps))))
    (testing "it follows a drift"
      (is (< 15.0 (mean (run {:Q 0.5} (range 20))) 19.0)))
    (testing "more process noise trusts an observation more, more observation noise less"
      (is (< (mean (run {:Q 0.01} [10.0])) (mean (run {:Q 10.0} [10.0]))))
      (is (> (mean (run {:R 0.5} [10.0])) (mean (run {:R 100.0} [10.0])))))))

(def ^:private two-states
  {:pi [0.5 0.5] :A [[0.8 0.2] [0.2 0.8]] :B [[0.9 0.1] [0.1 0.9]]})

(deftest hmm-answers-like-the-python-script
  (check-recorded "hmm" tracking/hmm))

(deftest hmm-refuses-what-crashed-python
  (doseq [[change message]
          [[{:pi ["a" 0.5]} "pi contains non-numeric value"]
           [{:pi [1.5 -0.5]} "pi contains negative probability"]
           [{:B [3 [0.5 0.5]]} "B row 0 must be a list"]
           [{:pi [1.0 0.0] :A [[1.0 0.0] [0.0 1.0]] :B [[1.0 0.0] [0.0 1.0]] :observations [0 1]}
            "observations[1] is impossible under this model"]]]
    (is (= {"error" message} (tracking/hmm (merge two-states {:observations [0]} change))))))

(deftest hmm-behaviour
  (let [steps (get (tracking/hmm (assoc two-states :observations [0 0 0 0 0])) "filtered_probs")]
    (testing "beliefs sum to one and get more certain while the evidence agrees"
      (is (every? #(< (abs (- 1.0 (reduce + (get % "state_probs")))) 1e-12) steps))
      (is (apply >= (map #(get % "entropy") steps)))))
  (testing "whole numbers work as probabilities"
    (is (= [1.0 0.0] (get (tracking/hmm {:pi [1 0] :A [[1 0] [0 1]] :B [[1 0] [0 1]] :observations [0]})
                          "final_state")))))

(def ^:private changepoint-input
  {:prior_hyperparams {:mu0 0.0 :kappa0 1.0 :alpha0 1.0 :beta0 1.0} :hazard_rate 0.01})

(defn- noisy-level [i]
  (+ (/ (mod (* 7 i) 11) 10.0) (if (< i 120) 0 5)))

(deftest changepoint-answers-like-the-python-script
  (check-recorded "changepoint" tracking/changepoint)
  (let [{:keys [long-run]} (edn/read-string (slurp "test/fixtures/state_tracking/changepoint.edn"))
        {:strs [results final_run_length_probs]}
        (tracking/changepoint (assoc changepoint-input :observations (map noisy-level (range 215))))]
    (testing "past 200 run lengths the tail is merged into the last one"
      (is (= 200 (count final_run_length_probs)))
      (doseq [[i step] (:steps long-run)]
        (is (same? (map (nth results i) ["most_probable_run_length" "change_prob" "predictive_log_prob"]) step)
            (str "step " i)))
      (doseq [[i p] (:final long-run)]
        (is (same? (nth final_run_length_probs i) p) (str "run length " i))))))

(deftest changepoint-refuses-what-crashed-python
  (is (= {"error" "observations[1] is too far from the earlier ones"}
         (tracking/changepoint (assoc changepoint-input :observations [1.0 1e200])))))

(deftest changepoint-behaviour
  (let [run (fn [input] (tracking/changepoint (merge changepoint-input input)))
        steady (map #(* 0.1 (- (mod (* 7 %) 11) 5)) (range 50))
        column (fn [answer field] (map #(get % field) (get answer "results")))]
    (testing "a step makes the observation surprising and shortens the run"
      (let [answer (run {:prior_hyperparams {:mu0 0.0 :kappa0 100.0 :alpha0 10.0 :beta0 10.0}
                         :hazard_rate 0.05
                         :observations (concat steady (repeat 20 5.0))})
            runs (vec (column answer "most_probable_run_length"))
            surprise (vec (column answer "predictive_log_prob"))]
        (is (< (surprise 50) (- (surprise 49) 1.0)))
        (is (< 40 (runs 49)))
        (is (<= (runs 52) 5))
        (is (< (runs 52) (runs 69)))))
    (testing "steady noise shows no change"
      (let [answer (run {:observations steady})]
        (is (every? #(< % 0.05) (column answer "change_prob")))
        (is (< (abs (- 1.0 (reduce + (get answer "final_run_length_probs")))) 1e-12))))))

(def ^:private particle-input
  {:transition_fn {:type "linear" :params {:Q [[0.1]]}}
   :likelihood_fn {:type "gaussian" :params {:std 1.0}}})

(defn- spread [n low high]
  (mapv #(vector (+ low (* (- high low) (/ % (dec n))))) (range n)))

(defn- quietly [f & args]
  (binding [*err* (java.io.StringWriter.)] (apply f args)))

(deftest particle-answers-like-the-python-script
  (quietly check-recorded "particle" tracking/particle))

(deftest particle-refuses-what-crashed-python
  (doseq [[change message]
          [[{:transition_fn {:params {:Q [[-1.0]]}}} "transition Q must be non-negative"]
           [{:transition_fn {:params {:A [["x"]]}}} "linear transition A contains non-numeric value"]
           [{:initial_particles [[1.0 2.0]] :transition_fn {:params {:A [[1.0 0.0]]}}}
            "transition A must have 2 rows"]
           [{:likelihood_fn {:params {:std "x"}}} "likelihood_fn.params.std must be a number"]
           [{:transition_fn {:type "nonlinear" :params {:dt "x"}}} "transition_fn.params.dt must be a number"]]]
    (is (= {"error" message}
           (quietly tracking/particle
                    (merge particle-input {:initial_particles [[0.0]] :observations [0.0]} change))))))

(deftest particle-behaviour
  (let [run (fn [input] (quietly tracking/particle (merge particle-input input)))]
    (testing "the seed decides the answer"
      (let [answer #(run {:initial_particles (spread 50 -1.0 1.0) :observations [0.5 0.7] :seed %})]
        (is (= (answer 7) (answer 7)))
        (is (not= (answer 7) (answer 8)))))
    (testing "it moves from a wrong start to the observations"
      (is (< (abs (first (get (run {:initial_particles (spread 200 4.0 6.0)
                                    :transition_fn {:params {:Q [[0.5]]}}
                                    :likelihood_fn {:params {:std 0.5}}
                                    :observations (repeat 20 0.0)})
                              "final_estimate")))
             1.5)))
    (testing "a swinging pendulum keeps a useful sample"
      (is (< 1 (get (run {:initial_particles (mapv (fn [[x]] [x (- x)]) (spread 200 -0.5 0.5))
                          :transition_fn {:type "nonlinear" :params {:Q [[0.01] [0.01]]}}
                          :observations [0.1 0.05]})
                    "final_ess"))))))

(deftest particle-warnings
  (let [warnings (fn [input]
                   (let [err (java.io.StringWriter.)]
                     (binding [*err* err]
                       (tracking/particle (merge particle-input {:observations [0.0]} input)))
                     (str err)))]
    (is (re-find #"n_particles < 10" (warnings {:initial_particles [[0.0]]})))
    (is (re-find #"severe degeneracy"
                 (warnings {:initial_particles (into [[0.0]] (repeat 19 [100.0]))
                            :transition_fn {:params {:Q [[0.0]]}}
                            :likelihood_fn {:params {:std 0.1}}})))
    (is (= "" (warnings {:initial_particles (spread 20 -1.0 1.0)})))))

(deftest effective-sample-size
  (let [size #'tracking/effective-sample-size]
    (is (same? (size (repeat 5 0.2)) 5.0))
    (is (< (size [0.99 0.005 0.005]) 2))
    (is (zero? (size [0.0 0.0])))))
