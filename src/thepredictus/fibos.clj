(ns thepredictus.fibos
  (:gen-class)
  (:require
   [org.httpkit.client :as http]
   [clojure.data.json :as json]))

(comment
  (defn scl [ts from to]
    (let [max (apply max ts)
          min (apply min ts)]
      (map (fn [x]
             (+ (* from (- 1 (/ (- x min) (- max min))))
                (* to (/ (- x min) (- max min))))) ts)))

  (defn scl [ts from to]
    (let [max (apply max ts)
          min (apply min ts)]
      (if (apply = ts)
        ts
        (map (fn [x]
               (float (+ (* from (- 1 (/ (- x min) (- max min))))
                         (* to (/ (- x min) (- max min)))))) ts)))))

(defn rand-range [from to]
  (+ (rand (- to from)) from))

(defn scl
  "Handles multiple timeseries. The max and min from all the timeseries are obtained."
  [ts from to]
  (if (or (= (type (first ts)) clojure.lang.PersistentVector)
          (= (type (first ts)) clojure.lang.PersistentList)
          (= (type (first ts)) clojure.lang.LazySeq))
    (let [mx (apply max (flatten ts))
          mn (apply min (flatten ts))]
      (if (apply = (flatten ts))
        ts
        (into []
              (map (fn [one-ts]
                     (into []
                           (map (fn [x]
                                  (float (+ (* from (- 1 (/ (- x mn) (- mx mn))))
                                            (* to (/ (- x mn) (- mx mn)))))) one-ts)))
                   ts)))
      )
    (let [mx (apply max ts)
          mn (apply min ts)]
      (if (apply = ts)
        ts
        (into []
              (map (fn [x]
                     (float (+ (* from (- 1 (/ (- x mn) (- mx mn))))
                               (* to (/ (- x mn) (- mx mn)))))) ts))))))

(defn get-prices [rates]
  ;; y_{1:T} = (y_{1}, ..., y_{T})
  (map #(Integer/parseInt (clojure.string/replace (nth % 5) #"\." "")) rates))

(defn get-prices [instrument howmany granularity &
                  {:keys [candle-format what-price]
                   :or {candle-format :midpoint
                        what-price :closeMid}}]
  (let [r (http/get (str "https://api-fxtrade.oanda.com/v1/candles?instrument=" (name instrument) "&count=" howmany "&granularity=" (name granularity) "&dailyAlignment=0&candleFormat=" (name candle-format) "&alignmentTimezone=America%2FNew_York"))]
    (map (fn [candle]
           (int (* (get candle (name what-price)) 1000000))) (get (json/read-str (get @r :body)) "candles"))))

;;(get-prices :EUR_USD 10 :M1)
;;(get-prices *eurusd)

(defn diffs-oanda [candles]
  (let [bull-diffs (remove nil? (map (fn [candle]
                                       (when (> (- (get candle "closeBid")
                                                   (get candle "openBid")) 0)
                                         [(Math/round (* (get candle "highBid") 1000000))
                                          (Math/round
                                          (* (- (get candle "highBid")
                                                (get candle "lowBid"))
                                             1000000))])) candles))
        bear-diffs (remove nil? (map (fn [candle]
                                       (when (< (- (get candle "closeAsk")
                                                   (get candle "openAsk")) 0)
                                         [(Math/round (* (get candle "lowAsk") 1000000))
                                          (Math/round
                                          (* (- (get candle "lowAsk")
                                                (get candle "highAsk"))
                                             1000000))])) candles))]
    {:bulls (into [] bull-diffs)
     :bears (into [] bear-diffs)}))

;;(diffs-oanda candles)

(defn diffs [rates]
  ;; D(y_{1:T}) = (y_{2} - y_{1}, ..., y_{T} - y_{T-1})
  (map #(vector %2 (- %2 %1)) rates (rest rates)))

;; para llegar a ese precio de cierre se hizo ese movimiento
;; (diffs (get-prices *eurusd))

(defn diffs-for-prediction [diffs]
  (let [rates (subvec (into [] diffs) 0 (dec (count diffs)))
        movements (subvec (into [] diffs) 1)]
    (into [] (map #(vector (first %1) (second %2)) rates movements))))

;; (diffs-for-prediction (diffs (get-prices *eurusd)))

(defn group-diffs
  ;; G(D) = \{(d_{1}, ..., d_{N_{1}}) = g_{1}, (d_{N_{1}+1}, ..., d_{N_{2}}) = g_{2}, \newline \newline ..., (d_{N_{M-1}+1}, ..., d_{N_{M}}) = g_{M} \vert \thinspace d \in D; \prod_{i=1}^{N} g_{i} > 0 \mspace{6mu} \forall g \in G \}
  ([diffs]
   (group-diffs diffs nil))
  ([diffs grouped]
   (if (empty? diffs)
     (reverse grouped)
     (recur (drop-while #(>= (* (second %) (second (first diffs))) 0) diffs)
            (into grouped (vector (take-while #(>= (* (second %) (second (first diffs))) 0) diffs)))
            ))))

;; (group-diffs (diffs (get-prices *eurusd)))

(def *timezones-offset 0)

(comment
  (defn fibo-time-zones
    "Calculates Fibonacci time zones"
    [grouped-diffs]
    (let [rates (filter (fn [elt]
                          (> elt 1000))
                        (flatten grouped-diffs))
          range-min (/ (apply min rates) 100000)
          range-max (/ (apply max rates) 100000)
          freqs (group-by (fn [elt]
                            (first elt))
                          (loop [time-zones []
                                 remaining grouped-diffs
                                 position 0]
                            (if (empty? remaining)
                              time-zones
                              (if (<= (count (first remaining)) 4)
                                (recur time-zones
                                       (rest remaining)
                                       (inc position))
                                (let [num (dec (count (first remaining)))
                                      diff (Math/abs (reduce + (map second (first remaining))))]
                                  (recur (into time-zones [;;position ;; estos ya los sabemos
                                                           ;;(+ num position) ;; estos ya los sabemos
                                                           [(+ (* num 2) position) diff]
                                                           [(+ (* num 3) position) diff]
                                                           [(+ (* num 5) position) diff]
                                                           [(+ (* num 8) position) diff]
                                                           [(+ (* num 13) position) diff]
                                                           [(+ (* num 21) position) diff]
                                                           [(+ (* num 34) position) diff]
                                                           ])
                                         (rest remaining)
                                         (+ position (count (first remaining)))))))))
          mx (apply max (keys freqs))
          ]
      (subvec (into []
                    (scl (map second (loop [time-zones []
                                            n 0]
                                       (if (<= n mx)
                                         (recur ;; (conj time-zones [n
                                          ;;                   ;; (reduce (fn [elt1 elt2]
                                          ;;                   ;;           (if (vector? elt1)
                                          ;;                   ;;             (+ (second elt1) (second elt2))
                                          ;;                   ;;             (+ elt1 (second elt2))))
                                          ;;                   ;;         [0 0] (get freqs n [[0 0] [0 0]]))

                                          ;;                   (apply max
                                          ;;                          (map (fn [elt]
                                          ;;                                 (second elt))
                                          ;;                               (get freqs n [[0 0] [0 0]])))
                                          ;;                   ])

                                          (into time-zones
                                                (map (fn [elt]
                                                       [n (second elt)])
                                                     (get freqs n [[0 0]])))
                                          (inc n))
                                         time-zones
                                         )))
                         range-min
                         range-max))
              0 (+ (count eurusd) *timezones-offset))


      (let [not-scaled (loop [time-zones []
                              n 0]
                         (if (<= n mx)
                           (recur (into time-zones
                                        (map (fn [elt]
                                               [n (second elt)])
                                             (get freqs n [[0 0]])))
                                  (inc n))
                           time-zones
                           ))
            scaled-values (scl (map second not-scaled)
                               range-min
                               range-max)
            joined (map (fn [elt1 elt2]
                          [(first elt1) elt2]) not-scaled scaled-values)]
        (subvec (into [] joined)
                0 (+ (count eurusd) *timezones-offset)))
      
      )))

;; (fibo-time-zones (group-diffs (diffs (get-prices eurusd))))



(defn calc-trend-fibos [trend]
  (let [diff
        (reduce + (map second trend))
        last-rate (first (last trend))]
    (vector
     (- last-rate (Math/round (* diff (rand-range 0.1 0.3))))
     (- last-rate (Math/round (* diff (rand-range 0.7 0.9))))
     (- last-rate (Math/round (* diff (rand-range 1.1 1.4))))
     (- last-rate (Math/round (* diff (rand-range 1.7 1.9))))
     (- last-rate (Math/round (* diff (rand-range 2.7 2.9))))
     (- last-rate (Math/round (* diff (rand-range 4.3 4.5))))
     )))

(defn calc-trend-fibos [trend]
  (let [diff
        (reduce + (map second trend))
        last-rate (first (last trend))]
    (vector
     (- last-rate (Math/round (* diff (rand-range 0 4))))
     ;; (- last-rate (Math/round (* diff (rand-range 0 4))))
     ;; (- last-rate (Math/round (* diff (rand-range 0 4))))
     ;; (- last-rate (Math/round (* diff (rand-range 0 4))))
     ;; (- last-rate (Math/round (* diff (rand-range 0 4))))
     ;; (- last-rate (Math/round (* diff (rand-range 0 4))))
     )))

(defn calc-trend-fibos [trend]
  (let [diff (reduce + (map second trend))
        last-rate (first (last trend))]
    (vector
     ;;(- last-rate (Math/round (* diff 0.146)))
     ;;(- last-rate (Math/round (* diff 0.236)))
     (- last-rate (Math/round (* diff 0.382))) ;;
     (- last-rate (Math/round (* diff 0.618))) ;;
     (- last-rate (Math/round (* diff 1.000))) ;;
     (- last-rate (Math/round (* diff 1.618))) ;;
     ;;(- last-rate (Math/round (* diff 2.618)))
     ;; (- last-rate (Math/round (* diff 4.237)))
     ;;(- last-rate (Math/round (* diff 6.857)))
     ;;(- last-rate (Math/round (* diff 11.095)))
     ;; (- last-rate (Math/round (* diff 17.954)))
     )))

(defn calc-all-fibos [grouped-diffs]
  ;;\Phi (G) = \{(d_{N_{1}} - 0.236 \lvert\lvert\sum_{i=1}^{N}g_{1,i}\rvert\rvert, d_{N_{1}} - 0.382 \lvert\lvert\sum_{i=1}^{N}g_{1,i}\rvert\rvert, d_{N_{1}} - 0.5 \lvert\lvert\sum_{i=1}^{N}g_{1,i}\rvert\rvert, d_{N_{1}} - 0.618 \lvert\lvert\sum_{i=1}^{N}g_{1,i}\rvert\rvert, d_{N_{1}} - 0.764 \lvert\lvert\sum_{i=1}^{N}g_{1,i}\rvert\rvert, d_{N_{1}} - \lvert\lvert\sum_{i=1}^{N}g_{1,i}\rvert\rvert, d_{N_{1}} - 1.618 \lvert\lvert\sum_{i=1}^{N}g_{1,i}\rvert\rvert), \newline \newline ..., \newline \newline (d_{N_{M}} - 0.236 \lvert\lvert\sum_{i=1}^{N}g_{M,i}\rvert\rvert, d_{N_{M}} - 0.382 \lvert\lvert\sum_{i=1}^{N}g_{M,i}\rvert\rvert, d_{N_{M}} - 0.5 \lvert\lvert\sum_{i=1}^{N}g_{M,i}\rvert\rvert, d_{N_{M}} - 0.618 \lvert\lvert\sum_{i=1}^{N}g_{M,i}\rvert\rvert, d_{N_{M}} - 0.764 \lvert\lvert\sum_{i=1}^{N}g_{M,i}\rvert\rvert, d_{N_{M}} - \lvert\lvert\sum_{i=1}^{N}g_{M,i}\rvert\rvert, d_{N_{M}} - 1.618 \lvert\lvert\sum_{i=1}^{N}g_{M,i}\rvert\rvert) \newline \newline \newline \vert \thinspace d \in D; g \in G \}
  (pmap calc-trend-fibos grouped-diffs))

;; (calc-all-fibos (group-diffs (diffs (get-prices *eurusd))))

(defn frequencies-fibos [all-fibos]
  ;; A^\rightarrow (\Phi) = \{<(\phi (g_{1,1}), w_{1}), ..., (\phi (g_{1,M}), w_{1})>, ..., <(\phi (g_{N,1})), w_{N}), ..., (\phi (g_{N,M}), w_{N})> \newline \newline \vert \thinspace \phi \in \Phi; g \in G; w \in W \}
  (let [cnt (count all-fibos)
        by (/ 1 cnt)]
    (loop [w 1
           result {}
           remaining all-fibos]
      (if (first remaining)
        (recur ;;(+ w 1)
         1
               (loop [res result
                      rem (first remaining)]
                 (if (first rem)
                   (recur (assoc res
                                 (first rem)
                                 (+
                                  (let [t (get res (first rem))]
                                    (if t
                                      t
                                      0))
                                  (* w by)
                                  ;;1
                                  ))
                          (rest rem))
                   res))
               (rest remaining))
        result))))

;; (frequencies-fibos (calc-all-fibos (group-diffs (diffs (get-prices *eurusd)))))

(defn format-fibos [fibos]
  ;; V = vec(A^\rightarrow); \newline \newline R(v) = \{(\phi_{min(v)}, \sum_{i=1}^{N} \begin{cases} W(v_{i}), & \text{if } \Phi(v_{i}) = \phi_{min(v)} \\ 0, & \text{otherwise} \end{cases}), \newline \newline (\phi_{min(v)+1}, \sum_{i=1}^{N} \begin{cases} W(v_{i}), & \text{if } \Phi(v_{i}) = \phi_{min(v)+1} \\ 0, & \text{otherwise} \end{cases}), \newline \newline ..., \newline \newline\ (\phi_{max(v)}, \sum_{i=1}^{N} \begin{cases} W(v_{i}), & \text{if } \Phi(v_{i}) = \phi_{max(v)} \\ 0, & \text{otherwise} \end{cases}) \newline \newline \vert \thinspace \phi \in \Phi ; W(v) \in W \}
  (let [flat-fibos (flatten fibos)
        maximum (apply max flat-fibos)
        minimum (apply min flat-fibos)
        fibs (into {} (sort-by first (frequencies-fibos fibos)))]
    (loop [i minimum
           result []]
      (if (<= i maximum)
        (let [elt (get fibs i)]
          (recur (+ 1 i)
                 (conj result (if elt
                                (vector i elt)
                                (vector i 0)))))
        (reverse result)
        ))))

;; (format-fibos (calc-all-fibos (group-diffs (diffs (get-prices *eurusd)))))

(defn segmentate-fibos [formated-fibos pivot dispersion]
  ;; \newline \overline{Z}(p, R, \sigma) = \{W(p), W(p+1), ..., W(p+\sigma) \thinspace \vert \thinspace W \in R \} \newline \newline \underline{Z}(p, R, \sigma) = \{W(p), W(p-1), ..., W(p-\sigma) \thinspace \vert \thinspace W \in R \}
  (take-while #(>= (first %) (- pivot dispersion))
              (drop-while #(> (first %) (+ pivot dispersion)) formated-fibos)))

(comment
  ;; de acuerdo a cierto pivote, te da N precios arriba y N precios abajo
  ;; no se necesita para plotly, ya que ploteamos TODO
  ;; se usaba para calcular hacia dónde iría el precio
  (segmentate-fibos (format-fibos (calc-all-fibos (group-diffs (diffs (get-prices :EUR_USD 10 :M1)))))
                    1122294
                    1000000))

(defn scale-fibos [fibos]
  (let [scaled-rates (map ;;#(Math/pow 10 (- % 2))
                      identity
                      (map second fibos)
                      ;;(scl (map second fibos) 0 3)
                      )]
    (into [] (map (fn [fibo rate]
                     [(first fibo) rate])
                   fibos scaled-rates))))
