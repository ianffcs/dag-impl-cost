(ns impl-dag.python-random
  "Python's random.Random for an integer seed (MT19937), so that a seed gives
  the particle filter the numbers it gave when that filter was a Python script.
  A generator is mutable and is for one thread.")

(def ^:private ^:const size 624)
(def ^:private ^:const mask 0xffffffff)

(defn- previous
  "The mixed word before index `i`, which every seeding step uses."
  ^long [^longs words ^long i]
  (let [word (aget words (dec i))]
    (bit-xor word (bit-shift-right word 30))))

(defn- initial-words ^longs [^long seed]
  (let [words (long-array size)]
    (aset words 0 seed)
    (doseq [^long i (range 1 size)]
      (aset words i (bit-and mask (+ i (* 1812433253 (previous words i))))))
    words))

(defn- seed-key
  "The absolute value of `seed` as 32-bit words, lowest first."
  [seed]
  (loop [n (.abs (biginteger seed)) key []]
    (let [key (conj key (bit-and mask (.longValue n)))
          n (.shiftRight n 32)]
      (if (zero? (.signum n)) key (recur n key)))))

(defn seeded
  "A generator equal to random.Random(seed). `seed` is an integer of any size."
  [seed]
  (let [key (seed-key seed)
        words (initial-words 19650218)
        ;; Index 0 is only a copy of the last word while the key is mixed in.
        after (fn ^long [^long i]
                (if (= i (dec size))
                  (do (aset words 0 (aget words i)) 1)
                  (inc i)))
        mix! (fn [^long i ^long factor ^long addend]
               (aset words i (bit-and mask (+ addend (bit-xor (aget words i)
                                                              (unchecked-multiply factor (previous words i))))))
               (after i))
        i (reduce (fn [i k]
                    (let [j (rem k (count key))]
                      (mix! i 1664525 (+ (long (key j)) (long j)))))
                  1 (range (max size (count key))))]
    (reduce (fn [i _] (mix! i 1566083941 (- (long i)))) i (range (dec size)))
    (aset words 0 0x80000000)
    {:words words :position (volatile! size) :held (volatile! nil)}))

(defn- renew! [^longs words]
  (dotimes [i size]
    (let [y (bit-or (bit-and (aget words i) 0x80000000)
                    (bit-and (aget words (rem (inc i) size)) 0x7fffffff))]
      (aset words i (bit-xor (aget words (rem (+ i 397) size))
                             (bit-shift-right y 1)
                             (if (odd? y) 0x9908b0df 0))))))

(defn- next-word! ^long [{:keys [^longs words position]}]
  (when (= size @position)
    (renew! words)
    (vreset! position 0))
  (let [y (aget words @position)
        y (bit-xor y (bit-shift-right y 11))
        y (bit-xor y (bit-and (bit-shift-left y 7) 0x9d2c5680))
        y (bit-xor y (bit-and (bit-shift-left y 15) 0xefc60000))]
    (vswap! position inc)
    (bit-xor y (bit-shift-right y 18))))

(defn random!
  "random(): a double in [0, 1)."
  ^double [rng]
  (let [high (bit-shift-right (next-word! rng) 5)
        low (bit-shift-right (next-word! rng) 6)]
    (/ (+ (* high 67108864.0) low) 9007199254740992.0)))

(defn gauss!
  "gauss(mean, deviation). Values are made in pairs; the second one is held for
  the next call."
  ^double [{:keys [held] :as rng} ^double mean ^double deviation]
  (let [z (double (if-let [z @held]
                    (do (vreset! held nil) z)
                    (let [angle (* (random! rng) 2.0 Math/PI)
                          radius (StrictMath/sqrt (* -2.0 (StrictMath/log (- 1.0 (random! rng)))))]
                      (vreset! held (* (StrictMath/sin angle) radius))
                      (* (StrictMath/cos angle) radius))))]
    (+ mean (* z deviation))))

(defn state
  "The state in the shape of Python's getstate(), as plain data for JSON."
  [{:keys [^longs words position held]}]
  [3 (conj (vec words) @position) @held])

(defn state? [x]
  (and (sequential? x)
       (= 3 (count x) (first x))
       (let [[_ words held] x]
         (and (sequential? words)
              (= (inc size) (count words))
              (every? #(and (int? %) (<= 0 % mask)) words)
              (<= (last words) size)
              (or (nil? held) (number? held))))))

(defn restore
  "The generator that `state` described."
  [[_ words held]]
  {:words (long-array (butlast words)) :position (volatile! (last words)) :held (volatile! held)})
