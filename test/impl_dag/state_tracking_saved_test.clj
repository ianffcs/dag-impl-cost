(ns impl-dag.state-tracking-saved-test
  "Stopping a filter, saving its state to a file and continuing later."
  (:require [clojure.data.json :as json]
            [clojure.java.io :as io]
            [clojure.test :refer [deftest is testing]]
            [impl-dag.scripted-agent :as scripted]
            [impl-dag.state-tracking :as tracking]
            [observability.filesystem :as filesystem]))

(def ^:private fs (filesystem/real-filesystem))

(defn- state-file
  "A path in a new directory, holding `text` when given."
  ([] (str (io/file (scripted/temp-dir) "state.json")))
  ([text] (doto (state-file) (spit text))))

(defn- quietly [f & args]
  (binding [*err* (java.io.StringWriter.)] (apply f args)))

(defn- continued
  "The answer for the observations after the first `n`, from a run that was
  saved after those n. `change` is made to the later input."
  [mode run input n change]
  (let [path (state-file)
        part (fn [f] (update input :observations #(vec (f n %))))]
    (tracking/save-state! fs path (quietly run (part take)))
    (quietly run (tracking/load-state fs path mode (merge (part drop) change)))))

(defn- like-uninterrupted? [mode run input n change]
  (let [whole (quietly run input)]
    (is (nil? (get whole "error")))
    (= (update whole "results" #(drop n %))
       (continued mode run input n change))))

(def ^:private kalman-input
  {:mean 1.0 :variance 2.0 :Q 0.1 :observations (mapv #(array-map :value %) [1.5 0.2 0.9 3.1])})

(def ^:private particle-input
  ;; Five particles of one number: an odd count leaves a held gauss value.
  {:initial_particles [[-2.0] [-1.0] [0.0] [1.0] [2.0]]
   :transition_fn {:type "linear" :params {:Q [[0.1]]}}
   :likelihood_fn {:type "gaussian" :params {:std 1.0}}
   :observations [0.5 1.0 3.0 2.5 2.0]
   :seed 42})

(def ^:private changepoint-input
  {:prior_hyperparams {:mu0 0.5 :kappa0 1.0 :alpha0 1.0 :beta0 1.0}
   :hazard_rate 0.01
   :observations (mapv #(+ (/ (mod (* 7 %) 11) 10.0) (if (< % 120) 0 5)) (range 210))})

(def ^:private hmm-input
  {:pi [0.5 0.5] :A [[0.9 0.1] [0.2 0.8]] :B [[0.7 0.3] [0.1 0.9]] :observations [0 0]})

(deftest continuing-equals-an-uninterrupted-run
  (is (like-uninterrupted? "kalman" tracking/kalman kalman-input 2 {}))
  (doseq [n [1 2 3]]
    (is (like-uninterrupted? "particle" tracking/particle particle-input n {}) (str n " observations")))
  (doseq [n [1 119 205]]
    (is (like-uninterrupted? "changepoint" tracking/changepoint changepoint-input n {}) (str n " observations"))))

(def ^:private hmm-sequence
  {:pi [0.6 0.3 0.1]
   :A [[0.8 0.15 0.05] [0.1 0.7 0.2] [0.05 0.15 0.8]]
   :B [[0.9 0.1] [0.5 0.5] [0.1 0.9]]
   :observations [0 1 0 1 1 0]})

(deftest a-continued-hmm-run-equals-an-uninterrupted-one
  (let [{:strs [filtered_probs final_state log_likelihood]} (tracking/hmm hmm-sequence)]
    (doseq [n (range 1 6) :let [later (continued "hmm" tracking/hmm hmm-sequence n {})]]
      (testing (str "saved after " n " observations")
        (is (= (drop n filtered_probs) (get later "filtered_probs")))
        (is (= final_state (get later "final_state")))
        (testing "the two log likelihoods add up"
          (let [earlier (tracking/hmm (update hmm-sequence :observations #(take n %)))]
            (is (< (abs (- log_likelihood (get earlier "log_likelihood") (get later "log_likelihood")))
                   1e-14))))))
    (testing "saved after every observation"
      (let [path (state-file)
            step (fn [data] (doto (tracking/hmm data) (->> (tracking/save-state! fs path))))
            [start & more] (map #(assoc hmm-sequence :observations [%]) (:observations hmm-sequence))]
        (step start)
        (is (= (rest filtered_probs)
               (mapcat #(get (step (tracking/load-state fs path "hmm" %)) "filtered_probs") more)))))))

(deftest a-continued-hmm-run-without-observations-is-refused
  (let [path (state-file "{\"final_state\": [0.875, 0.125]}")]
    (is (= {"error" "observations list is empty"}
           (tracking/hmm (tracking/load-state fs path "hmm" (assoc hmm-input :observations [])))))
    (is (= "{\"final_state\": [0.875, 0.125]}" (slurp path)))))

(deftest what-previous-state-means-to-hmm
  (testing "a list replaces pi: the belief at the first observation"
    (is (= (tracking/hmm (assoc hmm-input :pi [0.875 0.125]))
           (tracking/hmm (assoc hmm-input :previous_state [0.875 0.125])))))
  (testing "a saved state is the belief after the last observation"
    (is (= (tracking/hmm (assoc hmm-input :pi [0.8125 0.1875]))
           (tracking/hmm (assoc hmm-input :previous_state {:final_state [0.875 0.125]}))))
    (is (= {"error" "previous_state length (1) must match pi length (2)"}
           (tracking/hmm (assoc hmm-input :previous_state {:final_state [1.0]}))))))

(deftest the-saved-start-replaces-the-given-one
  (is (like-uninterrupted? "particle" tracking/particle particle-input 2
                           {:seed 7 :initial_particles [[100.0]]}))
  (is (like-uninterrupted? "changepoint" tracking/changepoint changepoint-input 3
                           {:prior_hyperparams {:mu0 9.0 :kappa0 9.0 :alpha0 9.0 :beta0 9.0}}))
  (testing "which may be left out"
    (let [path (state-file)]
      (tracking/save-state! fs path (quietly tracking/particle particle-input))
      (is (nil? (get (quietly tracking/particle
                              (tracking/load-state fs path "particle" (dissoc particle-input :initial_particles)))
                     "error"))))))

(deftest files-of-the-python-script
  (testing "kalman"
    (is (= {"mean" 1.2118265234099286 "variance" 0.20394478864402793}
           (get (tracking/kalman
                 (tracking/load-state fs (state-file "{\"mean\": 0.6688741721854304, \"variance\": 0.3344370860927153}\n")
                                      "kalman" {:observations [{:value 2.0 :Q 0.01 :R 0.5}]}))
                "state"))))
  (testing "hmm: the saved belief takes one transition before the first new observation"
    (is (= [0.9680851063829786 0.03191489361702129]
           (get (tracking/hmm (tracking/load-state fs (state-file "{\"final_state\": [0.875, 0.12500000000000003]}\n")
                                                   "hmm" (assoc hmm-input :observations [0])))
                "final_state")
           (get (tracking/hmm hmm-input) "final_state"))))
  (testing "states written by hand"
    (is (= [[5.0]] (get (tracking/load-state fs (state-file "{\"particles\": [[5.0]]}") "particle" {}) "initial_particles")))
    (is (= {"mu0" 5} (get (tracking/load-state fs (state-file "{\"prior_hyperparams\": {\"mu0\": 5}}") "changepoint" {})
                          "prior_hyperparams")))))

(deftest unusable-states
  (doseq [[mode text message]
          [["kalman" "{\"final_state\": [1.0]}" "'mean'"]
           ["hmm" "{\"mean\": 1.0}" "'final_state'"]
           ["particle" "{\"mean\": 1.0}" "'final_state'"]
           ["particle" "{\"final_state\": {\"particles\": []}}" "it holds no particles to continue from"]
           ["changepoint" "{\"final_state\": {\"prior_hyperparams\": {\"mu0\": 0}}}" "it holds no run lengths to continue from"]
           ["kalman" "[1]" "not a JSON object"]
           ["kalman" "{" "JSON error"]]]
    (is (thrown-with-msg? clojure.lang.ExceptionInfo (re-pattern (str "^Cannot load state: " message))
                          (tracking/load-state fs (state-file text) mode {}))
        (str mode " " text)))
  (is (thrown-with-msg? clojure.lang.ExceptionInfo #"^Cannot load state: no file "
                        (tracking/load-state fs (state-file) "kalman" {})))
  (testing "a damaged state is refused by the filter"
    (let [damaged (fn [run input field value]
                    (let [path (state-file)]
                      (tracking/save-state! fs path (quietly run input))
                      (quietly run (assoc input :previous_state
                                          (assoc (get (json/read-str (slurp path)) "final_state") field value)))))]
      (doseq [[field value] {"weights" [1.0] "rng_state" [3 [1] nil] "particles" [[1.0] ["x"]]}]
        (is (= {"error" "previous_state is not the saved state of a particle run"}
               (damaged tracking/particle particle-input field value)) field))
      (doseq [[field value] {"mu" [1.0] "run_length_probs" [] "prior_hyperparams" nil}]
        (is (= {"error" "previous_state is not the saved state of a changepoint run"}
               (damaged tracking/changepoint changepoint-input field value)) field))))
  (testing "a refused answer has nothing to save"
    (is (thrown-with-msg? clojure.lang.ExceptionInfo #"^Cannot save state: observations"
                          (tracking/save-state! fs (state-file) (tracking/kalman {:observations []}))))))
