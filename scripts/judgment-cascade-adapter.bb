#!/usr/bin/env bb

(ns judgment.cascade-adapter
  (:require [babashka.classpath :as classpath]
            [babashka.http-client :as http]
            [cheshire.core :as json]
            [clojure.java.io :as io]))

; Find src from this file, so the adapter starts from any directory.
(classpath/add-classpath
 (str (io/file (.getParentFile (.getParentFile (.getCanonicalFile (io/file *file*)))) "src")))
(require '[impl-dag.judgment-cascade :as cascade])

(defn read-request []
  "Read a JSON request from stdin."
  (let [input (slurp *in*)]
    (try
      (json/parse-string input true)
      (catch Exception e
        (binding [*out* *err*]
          (println "Error parsing JSON input:" (ex-message e)))
        (System/exit 1)))))

(defn send-request
  "Send a POST request to the given URL with JSON data and timeout."
  [url data timeout-ms]
  (try
    (let [response (http/post url
                              {:headers {"Content-Type" "application/json"}
                               :body (json/generate-string data)
                               :timeout timeout-ms})]
      (json/parse-string (:body response) true))
    (catch Exception e
      (binding [*out* *err*]
        (println "Error sending request to" url ":" (ex-message e)))
      nil)))

(def adapter-levels
  "The tiers this adapter calls; batch and remote tiers are not walked here."
  #{"L1" "L2" "L3"})

(defn get-tier-cascade
  "Return the adapter's tiers from impl-dag.judgment-cascade, with hosts from the environment."
  []
  (->> (cascade/cascade (into {} (System/getenv)))
       (filter (comp adapter-levels :level))
       (mapv (fn [{:keys [level endpoint threshold model]}]
               {:level level :url endpoint :threshold threshold :model model}))))

(defn walk-question
  "Walk a single question through the cascade, returning the first acceptable answer."
  [state question-content cascade]
  (loop [tiers cascade]
    (if-let [tier (first tiers)]
      (let [request-data {:state state :questions {question-content [question-content]}}]
        (if-let [response (send-request (:url tier) request-data 120000)]
          (if-let [answers (get response :answers)]
            (if-let [answer (first answers)]
              (let [confidence (get-in answer [:meta :confidence])]
                (if (or (nil? (:threshold tier)) ; Terminal tier (no threshold)
                        (and confidence (>= confidence (:threshold tier))))
                  ; Accept this answer
                  (assoc answer
                         :judgment_tier (:level tier)
                         :judgment_model (:model tier))
                  ; Confidence too low, escalate to next tier
                  (recur (rest tiers))))
              ; No answer in response, escalate to next tier
              (recur (rest tiers)))
            ; No answers in response, escalate to next tier
            (recur (rest tiers)))
          ; Request failed, escalate to next tier
          (recur (rest tiers))))
      ; No more tiers, return nil
      nil)))

(defn walk-cascade
  "Walk all questions through the cascade, returning answers."
  [state questions cascade]
  (reduce (fn [answers [question-key question-content]]
            (if-let [answer (walk-question state question-content cascade)]
              (assoc answers question-key answer)
              answers))
          {} questions))

(defn -main [& args]
  (let [request (read-request)
        state (:state request)
        questions (:questions request)
        cascade (get-tier-cascade)
        answers (walk-cascade state questions cascade)]
    (println (json/generate-string {:answers answers}))))

; Execute main when script is run directly
(when (= *file* (System/getProperty "babashka.file"))
  (-main))