(ns build
  (:require [clojure.tools.build.api :as b]
            [impl-dag.cli :as cli]
            [scripts.deps-lock :as deps-lock]))

(def ^:private class-dir "target/impl-dag-classes")
(def ^:private jar "target/impl-dag.jar")

(defn uber [_]
  (deps-lock/check!)
  (let [basis (b/create-basis {:project "deps.edn"})
        handlers (into #{} (map (comp symbol namespace)) (vals cli/commands))]
    (b/delete {:path class-dir})
    (b/copy-dir {:src-dirs ["resources"] :target-dir class-dir})
    (b/compile-clj {:basis basis
                   :class-dir class-dir
                   :ns-compile (into ['impl-dag.cli 'observability.boundary 'impl-dag.review 'impl-dag.projection
                                     'impl-dag.omh-binding 'impl-dag.swe
                                     'impl-dag.decision-backends 'impl-dag.balanced-routing
                                     ;; loaded only via requiring-resolve, so AOT must name them
                                     ;; (guarded by impl-dag.build-namespaces-test)
                                     'impl-dag.auto-split 'impl-dag.router-verifier
                                     'impl-dag.graph-server 'impl-dag.pass-worker]
                                     (sort handlers))})
    (b/uber {:class-dir class-dir :uber-file jar :basis basis :main 'impl-dag.cli})
    (println jar)))

(defn observability [_]
  (deps-lock/check!)
  (let [basis (b/create-basis {:project "deps.edn" :aliases [:observability]})
        classes "target/observability-classes"
        path "target/observability.jar"]
    (b/delete {:path classes})
    (b/copy-dir {:src-dirs ["resources"] :target-dir classes})
    (b/compile-clj {:basis basis :class-dir classes
                    :ns-compile ['observability.core 'observability.local-consumer]})
    (b/uber {:class-dir classes :uber-file path :basis basis :main 'observability.core})
    (println path)))
