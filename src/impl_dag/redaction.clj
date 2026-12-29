(ns impl-dag.redaction
  "Credential shapes to remove from text before it is stored or sent."
  (:require [clojure.string :as str]))

(def ^:private rules
  "Pattern and the leading groups to keep in front of the marker."
  [[#"(?s)-----BEGIN [A-Z0-9 ]*PRIVATE KEY-----.*?(?:-----END [A-Z0-9 ]*PRIVATE KEY-----|\z)" 0]
   [#"\beyJ[A-Za-z0-9_-]{10,}\.[A-Za-z0-9_-]{10,}\.[A-Za-z0-9_-]{10,}" 0]
   [#"\bgh[pousr]_[A-Za-z0-9_]{36,}" 0]
   [#"\bAKIA[0-9A-Z]{16}\b" 0]
   [#"(?i)(authorization\"?\s*[:=]\s*\"?basic\s+)[A-Za-z0-9+/=]+" 1]
   [#"(?i)\b(bearer\s+)[A-Za-z0-9._~+/=-]+" 1]
   [#"\bsk-[A-Za-z0-9_-]{8,}" 0]
   [#"(?i)((?:api[_-]?key|token|secret|password)\"?\s*[:=]\s*\"?)[^\s\",;}]+" 1]])

(defn redact-shapes
  "`text` with every credential shape replaced by `marker`."
  [marker text]
  (reduce (fn [t [pattern kept]]
            (str/replace t pattern
                         (if (zero? kept) (constantly marker) (fn [[_ prefix]] (str prefix marker)))))
          (str text) rules))