(ns observability.outbox-reader
  "OBS-04: Outbox file discovery and complete-line reading.

  - discover-outbox-files: glob **/.observability/outbox.jsonl under configured roots
  - read-complete-lines: read only complete newline-terminated lines after an offset

  OBS-08: read-complete-lines-with-offsets additionally returns each line's
  byte offsets so the publisher can checkpoint an acknowledged contiguous
  prefix per line rather than only at end-of-file."
  (:import [java.io File RandomAccessFile]
           [java.nio.charset StandardCharsets]))

;; ---------------------------------------------------------------------------
;; Outbox file discovery
;; ---------------------------------------------------------------------------

(defn discover-outbox-files
  "Discover outbox.jsonl files under configured root directories.

  `roots` is a collection of directory path strings.
  Returns a list of absolute file path strings matching
  **/.observability/outbox.jsonl under each root."
  [roots]
  (let [results (java.util.ArrayList.)]
    (doseq [root roots]
      (let [root-file (File. root)]
        (when (.exists root-file)
          (letfn [(walk [^File dir]
                    (when (.isDirectory dir)
                      (let [children (.listFiles dir)]
                        (when children
                          (doseq [^File child children]
                            (cond
                              (.isDirectory child)
                              (walk child)

                              (and (.isFile child)
                                   (= "outbox.jsonl" (.getName child))
                                   (= ".observability" (.getName (.getParentFile child))))
                              (.add results (.getAbsolutePath child))))))))]
            (walk root-file)))))
    (vec results)))

;; ---------------------------------------------------------------------------
;; Complete-line reading
;; ---------------------------------------------------------------------------

(defn read-complete-lines
  "Read only complete newline-terminated lines from a file after the given byte offset.

  `file-path` — absolute path to the outbox JSONL file.
  `offset` — byte offset to start reading from.

  Returns [lines, next-offset] where:
  - lines is a vector of complete line strings (without trailing \\n)
  - next-offset is the byte position after the last complete line read

  A partial trailing line (no \\n) is NOT included in lines, and
  next-offset points to the start of that partial line so it can be
  retried on the next read."
  [file-path offset]
  (let [f (File. file-path)]
    (if-not (.exists f)
      [[] offset]
      (let [file-len (.length f)]
        (if (>= offset file-len)
          [[] offset]
          (let [raf (RandomAccessFile. f "r")]
            (try
              (.seek raf offset)
              (let [lines (java.util.ArrayList.)
                    sb (StringBuilder.)]
                (loop [pos offset
                       last-complete-pos offset]
                  (let [b (.read raf)]
                    (if (neg? b)
                      ;; EOF — check for partial trailing line
                      (let [partial (.toString sb)]
                        (if (pos? (.length partial))
                          ;; Partial line: don't count it, offset stays at last complete position
                          [(vec lines) last-complete-pos]
                          ;; No partial line
                          [(vec lines) pos]))
                      (let [ch (char b)]
                        (if (= ch \newline)
                          (do
                            (.add lines (.toString sb))
                            (.setLength sb 0)
                            (recur (+ pos 1) (+ pos 1)))
                          (do
                            (.append sb ch)
                            (recur (+ pos 1) last-complete-pos))))))))
              (finally
                (.close raf)))))))))

(defn read-complete-lines-with-offsets
  "Read complete newline-terminated lines after `offset`, returning each
  line together with its byte offsets.

  Returns [entries next-offset] where:
  - entries is a vector of {:line <string> :start <long> :end <long>} in file
    order.  :start is the byte offset of the line's first byte; :end is the
    byte offset immediately AFTER the line's terminating \\n (i.e. the offset
    to checkpoint once that line is acknowledged).
  - next-offset is the byte position after the last complete line read
    (equal to the :end of the final entry, or `offset` when there are none).

  A partial trailing line (no \\n) is NOT included, and next-offset points to
  the start of that partial line so it can be retried once complete.

  Lines are decoded as UTF-8 from the raw bytes, so byte offsets are exact for
  multibyte content (checkpoint by byte position, not character count)."
  [file-path offset]
  (let [f (File. file-path)]
    (if-not (.exists f)
      [[] offset]
      (let [file-len (.length f)]
        (if (>= offset file-len)
          [[] offset]
          (let [raf (RandomAccessFile. f "r")]
            (try
              (.seek raf offset)
              (let [entries (java.util.ArrayList.)
                    buf (java.io.ByteArrayOutputStream.)]
                (loop [pos offset
                       line-start offset
                       last-complete-pos offset]
                  (let [b (.read raf)]
                    (if (neg? b)
                      ;; EOF — check for partial trailing line
                      (if (pos? (.size buf))
                        ;; Partial line: don't count it, offset stays at last complete position
                        [(vec entries) last-complete-pos]
                        ;; No partial line
                        [(vec entries) pos])
                      (if (= b 10) ;; \n
                        (let [line (String. (.toByteArray buf) StandardCharsets/UTF_8)]
                          (.add entries {:line line :start line-start :end (inc pos)})
                          (.reset buf)
                          (recur (inc pos) (inc pos) (inc pos)))
                        (do
                          (.write buf b)
                          (recur (inc pos) line-start last-complete-pos)))))))
              (finally
                (.close raf)))))))))
