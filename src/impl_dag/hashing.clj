(ns impl-dag.hashing
  "Digest of text, shared by namespaces that store or compare it."
  (:import [java.nio.charset StandardCharsets]
           [java.security MessageDigest]
           [java.util HexFormat]))

(defn sha256-hex
  "Lowercase SHA-256 hex of the UTF-8 bytes of `text`."
  [^String text]
  (.formatHex (HexFormat/of)
              (.digest (MessageDigest/getInstance "SHA-256")
                       (.getBytes text StandardCharsets/UTF_8))))
