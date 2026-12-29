(ns impl-dag.adaptive-fixtures
  "OBS-15 test helpers: temp run directories, an injected system (real
  filesystem, fake clock and uuids), routing/bundle builders."
  (:require [clojure.java.io :as jio]
            [impl-dag.revisions :as revisions]
            [impl-dag.run-store :as run-store]
            [observability.fakes :as fakes]
            [observability.filesystem :as filesystem])
  (:import [java.nio.file Files]
           [java.nio.file.attribute FileAttribute]
           [java.time Instant]))

(defn make-system
  "Injected system: real fs, fake clock and sequential fake uuids.
  Includes :gate-fns with fixture assess/rephrase fns so unit tests that
  use the breaking gate never hit the network."
  ([] (make-system (filesystem/real-filesystem)))
  ([fs]
   {:fs fs
    :clock (:clock (fakes/fake-clock (Instant/parse "2026-01-02T03:04:05Z")))
    :uuids (fakes/fake-uuids)
    :gate-fns {:assess-fn (fn [_ _ _]
                            {"value" 0.9 "basis" "fixture assessment"
                             "usage" {"input_tokens" 1 "output_tokens" 1}
                             "model" "fixture"})
               :rephrase-fn (fn [_ node feedback _]
                               {"brief" (str (get node "brief") "\n\nRephrased: " feedback)
                                "usage" {"input_tokens" 1 "output_tokens" 1}
                                "model" "fixture"})}}))

(defn delete-tree! [path]
  (let [f (jio/file path)]
    (when (.exists f)
      (when (and (.isDirectory f) (not (Files/isSymbolicLink (.toPath f))))
        (doseq [c (.listFiles f)] (delete-tree! c)))
      (.delete f))))

(defn temp-dir []
  (str (Files/createTempDirectory "obs15-" (make-array FileAttribute 0))))

(defn with-temp-dir
  "Call (f dir) with a fresh temp directory removed afterwards."
  [f]
  (let [dir (temp-dir)]
    (try (f dir) (finally (delete-tree! dir)))))

(defn write-file! [path content]
  (jio/make-parents (jio/file path))
  (spit path content))

(defn routing-for
  "Routing document with one exec decision per node id."
  [& ids]
  {"dispatch_mode" "parallel"
   "verification_model" "verifier"
   "decisions" (into {}
                     (map-indexed
                      (fn [i id]
                        [id {"needs_plan" false
                             "exec_model" (str "exec-" i)
                             "time_estimates" {"cost" 15 "fast" 5}
                             "cost_estimate" {"status" "estimated" "usd" 0.1 "basis" "test"}}]))
                     ids)})

(defn reviewed
  "A digest-bound accepted bundle for dag/routing."
  ([dag routing] (reviewed dag routing nil))
  ([dag routing parent]
   (revisions/build-bundle dag routing
                           {"decision" "accept" "digest" (revisions/digest dag routing)}
                           parent)))

(defn node [id deps]
  {"id" id "deps" (vec deps) "writes" [] "brief" (str "brief " id)})

(defn dag-of [& nodes] {"nodes" (vec nodes)})

(defn symlink! [link target]
  (Files/createSymbolicLink (.toPath (jio/file link)) (.toPath (jio/file target))
                            (make-array FileAttribute 0)))

(defn done-attempt!
  "Begin, write result.md in the attempt dir, finish done; returns the record."
  ([system store node-id revision inputs]
   (done-attempt! system store node-id revision inputs "out"))
  ([system store node-id revision inputs payload]
   (let [attempt (run-store/begin-attempt! system store node-id revision inputs "model-a")]
     (write-file! (str (run-store/attempt-dir store (get attempt "id")) "/result.md") payload)
     (run-store/finish-attempt! system store (get attempt "id") "done" {:artifacts {"result" "result.md"}})
     attempt)))

(defn thrown-message
  "Message of the ex-info thrown by (f), or nil."
  [f]
  (try (f) nil (catch clojure.lang.ExceptionInfo e (ex-message e))))
