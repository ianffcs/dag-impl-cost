(ns impl-dag.dated-rates
  "Select the price row in force for a model on a call date."
  (:import (java.time LocalDate)
           (java.time.format DateTimeParseException)))

(defn- parse-date [s]
  (when (string? s)
    (try (LocalDate/parse s)
         (catch DateTimeParseException _ nil))))

(defn rates-at
  "Row for `model` with the latest \"effective\" date on or before `iso-date`,
  returned unchanged. Nil when `iso-date` is invalid, no row is eligible, or
  two eligible rows share the latest date (ambiguous price)."
  [rows model iso-date]
  (when-let [day (parse-date iso-date)]
    (let [eligible (for [row rows
                         :when (= model (get row "model"))
                         :let [effective (parse-date (get row "effective"))]
                         :when (and effective (not (.isAfter ^LocalDate effective day)))]
                     [effective row])]
      (when (seq eligible)
        (let [latest (reduce (fn [a b] (if (.isAfter ^LocalDate b a) b a)) (map first eligible))
              winners (filter #(= latest (first %)) eligible)]
          (when (= 1 (count winners))
            (second (first winners))))))))
