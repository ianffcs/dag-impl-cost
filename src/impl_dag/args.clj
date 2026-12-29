(ns impl-dag.args
  "OBS-12: strict per-command option parsing with argparse semantics.

  Python's argparse rejects unknown arguments, missing required options, and
  values outside `choices` with exit 2.  `parse` reproduces those rejections
  as FeatureRunErrors (which the CLI turns into `ERROR: ...` + exit 2).  The
  message text follows argparse wording but is not byte-identical to its
  usage banner.

  Spec: {\"--profile\" {:required true :choices [\"cost\" \"fast\"]}
         \"--json\" {:flag true}
         \"--ledger\" {}}
  Returns {\"--profile\" \"cost\", \"--json\" true, ...}; absent options are
  absent (flags default to false)."
  (:require [clojure.string :as str]
            [impl-dag.errors :as errors]))

(defn value-after
  "The raw argument following the first `flag` in `args`, or nil."
  [args flag]
  (second (drop-while #(not= % flag) args)))

(defn- fail [command message]
  (errors/throw-error (str "impl-dag " command ": error: " message)))

(defn parse
  [command spec args]
  (let [result
        (loop [args (seq args) acc {}]
          (if-not args
            acc
            (let [arg (first args)
                  [flag inline] (if (and (str/starts-with? arg "--") (str/includes? arg "="))
                                  (let [i (str/index-of arg "=")] [(subs arg 0 i) (subs arg (inc i))])
                                  [arg nil])
                  opt (get spec flag)]
              (cond
                (nil? opt)
                (fail command (str "unrecognized arguments: " (str/join " " args)))

                (:flag opt)
                (if inline
                  (fail command (str "argument " flag ": ignored explicit argument '" inline "'"))
                  (recur (next args) (assoc acc flag true)))

                :else
                (let [value (or inline (second args))
                      rest-args (if inline (next args) (nnext args))]
                  (when (or (nil? value) (and (nil? inline) (str/starts-with? value "--")))
                    (fail command (str "argument " flag ": expected one argument")))
                  (when-let [choices (:choices opt)]
                    (when-not (some #{value} choices)
                      (fail command (str "argument " flag ": invalid choice: '" value "' (choose from "
                                         (str/join ", " (map #(str "'" % "'") choices)) ")"))))
                  (recur rest-args (if (:repeat opt)
                                    (update acc flag (fnil conj []) value)
                                    (assoc acc flag value))))))))
        missing (->> spec
                     (filter (fn [[flag opt]] (and (:required opt) (not (contains? result flag)))))
                     ;; argparse lists missing options in declaration order.
                     (map key))]
    (when (seq missing)
      (fail command (str "the following arguments are required: " (str/join ", " missing))))
    (merge (into {} (for [[flag opt] spec :when (:flag opt)] [flag false])) result)))

(defn canonical
  "Validate `args` against `spec` and return them re-flattened as
  [\"--flag\" value ... \"--switch\"] so handlers can read them positionally;
  `--flag=value` becomes two elements, and false switches are dropped."
  [command spec args]
  (vec (mapcat (fn [[flag value]]
                 (cond (true? value) [flag]
                       (false? value) []
                       :else [flag value]))
               (parse command spec args))))
