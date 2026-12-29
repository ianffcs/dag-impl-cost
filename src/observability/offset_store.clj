(ns observability.offset-store
  "OBS-04: File-backed offset store implementing OutboxOffsetStore protocol.

  Stores offsets as per-source JSON files under a root directory.
  Atomic writes via temp file + rename."
  (:require [clojure.data.json :as json]
            [clojure.string :as string]
            [observability.io :as io])
  (:import [java.io File FileWriter]
           [java.nio.file Files StandardCopyOption]))

;; ---------------------------------------------------------------------------
;; Helpers
;; ---------------------------------------------------------------------------

(defn- encode-source-path
  "Encode a source file path string into a safe filename component.
  Replaces path separators and special chars with underscores."
  [source]
  (-> source
      (string/replace #"/" "_")
      (string/replace #"\\" "_")
      (string/replace #":" "_")))

(defn- offset-file-path
  "Return the offset file path for a source within the root directory."
  [root source]
  (let [encoded (encode-source-path source)]
    (str root "/offsets/" encoded ".json")))

;; ---------------------------------------------------------------------------
;; File offset store
;; ---------------------------------------------------------------------------

(defn file-offset-store
  "Create a file-backed OutboxOffsetStore.

  `root` is the root directory path string. Offset files are stored in
  `<root>/offsets/<encoded-source-path>.json`.

  write-offset! writes atomically via temp file + rename:
  1. Write to <target>.tmp
  2. fsync the temp file
  3. Rename temp to target (atomic on same filesystem)

  read-offset reads the JSON file and returns the offset integer, or nil
  if no offset has been written for the source."
  [root]
  (let [offsets-dir (str root "/offsets")]
    (.mkdirs (File. offsets-dir))
    (reify
      io/OutboxOffsetStore
      (read-offset [_ source]
        (let [path (offset-file-path root source)
              f (File. path)]
          (when (.exists f)
            (try
              (let [data (json/read-str (slurp f) :key-fn keyword)]
                (:offset data))
              (catch Exception _
                nil)))))
      (write-offset! [_ source offset]
        (let [target-path (offset-file-path root source)
              tmp-path (str target-path ".tmp")
              target-file (File. target-path)
              tmp-file (File. tmp-path)]
          ;; Ensure parent directory exists
          (.mkdirs (.getParentFile target-file))
          ;; Write to temp file
          (with-open [w (FileWriter. tmp-file)]
            (.write w (json/write-str {:offset offset :source source}))
            (.flush w))
          ;; fsync via FileDescriptor
          (try
            (let [fd (.getFD (java.io.RandomAccessFile. tmp-file "r"))]
              (.sync fd)
              (.close (java.io.RandomAccessFile. tmp-file "r")))
            (catch Exception _
              ;; best-effort fsync; rename will still be atomic
              ))
          ;; Atomic rename
          (Files/move (.toPath tmp-file)
                      (.toPath target-file)
                      (into-array java.nio.file.CopyOption
                                  [StandardCopyOption/REPLACE_EXISTING
                                   StandardCopyOption/ATOMIC_MOVE]))
          nil)))))
