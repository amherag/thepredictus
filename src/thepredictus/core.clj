(ns thepredictus.core
  (:gen-class)
  (:require
   [clj-time.core :as time]
   [clj-time.coerce :as tc]
   [clojure-csv.core :as csv]
   [clojure.core.matrix]
   [org.httpkit.client :as http]
   [clojure.data.json :as json]
   [liberator.core :refer [resource defresource]]
   [ring.middleware.params :refer [wrap-params]]
   [compojure.core :refer [defroutes ANY]]
   )
  (:use [uncomplicate.neanderthal core native]
        [thepredictus fibos]
        ring.adapter.jetty)

  (:import generic.Input
           generic.Output
           generic.Tuple
           tools.JMathPlotter
           java.util.TreeMap
           
           type1.sets.T1MF_Interface
           type1.sets.T1MF_Triangular
           type1.sets.T1MF_Gaussian
           type1.system.T1_Antecedent
           type1.system.T1_Consequent
           type1.system.T1_Rule
           type1.system.T1_Rulebase
           
           intervalType2.sets.IntervalT2MF_Interface
           intervalType2.sets.IntervalT2MF_Triangular
           intervalType2.sets.IntervalT2MF_Gaussian
           intervalType2.system.IT2_Antecedent
           intervalType2.system.IT2_Consequent
           intervalType2.system.IT2_Rule
           intervalType2.system.IT2_Rulebase
           
           generalType2zSlices.sets.GenT2zMF_Interface
           generalType2zSlices.sets.GenT2zMF_Triangular
           generalType2zSlices.system.GenT2z_Antecedent
           generalType2zSlices.system.GenT2z_Consequent
           generalType2zSlices.system.GenT2z_Rule
           generalType2zSlices.system.GenT2z_Rulebase
           generalType2zSlices.system.GenT2zEngine_Defuzzification
           generalType2zSlices.system.GenT2zEngine_Intersection
           generalType2zSlices.system.GenT2zEngine_Union)
  )

(defn round2
  "Round a double to the given precision (number of significant digits)"
  [precision d]
  (let [factor (Math/pow 10 precision)]
    (/ (Math/round (* d factor)) factor)))

(defn average [lst]
  (if (= (count lst) 0)
    0
    (float (/ (reduce + lst) (count lst)))))

(defn sma-trading [input]
  (let [profit (new Input "Profit" (new Tuple -1 1))
        probability (new Input "Probability" (new Tuple 0 1))
        volatility (new Input "Volatility" (new Tuple 0 1))
        lotsize (new Output "Lot Size" (new Tuple 0 1))
        
        rulebase (new T1_Rulebase 10)

        high-loss-mf (new T1MF_Gaussian "High Loss MF" -1.0 0.33)
        low-loss-mf (new T1MF_Gaussian "Low Loss MF" -0.5 0.15)
        low-profit-mf (new T1MF_Gaussian "Low Profit MF" 0.5 0.15)
        high-profit-mf (new T1MF_Gaussian "High Profit MF" 1.0 0.33)

        low-probability-mf (new T1MF_Gaussian "Low Probability MF" 0 0.15)
        med-probability-mf (new T1MF_Gaussian "Medium Probability MF" 0.5 0.15)
        high-probability-mf (new T1MF_Gaussian "High Probability MF" 1.0 0.15)

        low-volatility-mf (new T1MF_Gaussian "Low Volatility MF" 0 0.15)
        med-volatility-mf (new T1MF_Gaussian "Medium Volatility MF" 0.5 0.15)
        high-volatility-mf (new T1MF_Gaussian "High Volatility MF" 1.0 0.15)

        low-lotsize-mf (new T1MF_Gaussian "Low Lot Size MF" 0 0.15)
        med-lotsize-mf (new T1MF_Gaussian "Medium Lot Size MF" 0.5 0.15)
        high-lotsize-mf (new T1MF_Gaussian "High Lot Size MF" 1.0 0.15)
        ;;;
        high-loss (new T1_Antecedent "High Loss" high-loss-mf profit)
        low-loss (new T1_Antecedent "Low Loss" low-loss-mf profit)
        low-profit (new T1_Antecedent "Low Profit" low-profit-mf profit)
        high-profit (new T1_Antecedent "High Profit" high-profit-mf profit)

        low-probability (new T1_Antecedent "Low Probability" low-probability-mf probability)
        med-probability (new T1_Antecedent "Medium Probability" med-probability-mf probability)
        high-probability (new T1_Antecedent "High Probability" high-probability-mf probability)

        low-volatility (new T1_Antecedent "Low Volatility" low-volatility-mf volatility)
        med-volatility (new T1_Antecedent "Medium Volatility" med-volatility-mf volatility)
        high-volatility (new T1_Antecedent "High Probability" high-probability-mf volatility)
        ;;;;
        low-lotsize (new T1_Consequent "Low Lot Size" low-lotsize-mf lotsize)
        med-lotsize (new T1_Consequent "Medium Lot Size" med-lotsize-mf lotsize)
        high-lotsize (new T1_Consequent "High Lot Size" high-lotsize-mf lotsize)

        rule1 (new T1_Rule (into-array [high-loss]) low-lotsize)
        rule2 (new T1_Rule (into-array [low-loss]) med-lotsize)
        rule3 (new T1_Rule (into-array [low-profit]) med-lotsize)
        rule4 (new T1_Rule (into-array [high-profit]) high-lotsize)

        rule5 (new T1_Rule (into-array [low-probability]) low-lotsize)
        rule6 (new T1_Rule (into-array [med-probability]) med-lotsize)
        rule7 (new T1_Rule (into-array [high-probability]) high-lotsize)

        rule8 (new T1_Rule (into-array [low-volatility]) low-lotsize)
        rule9 (new T1_Rule (into-array [med-volatility]) med-lotsize)
        rule10 (new T1_Rule (into-array [high-volatility]) high-lotsize)
        ]
    (.addRule rulebase rule1)
    (.addRule rulebase rule2)
    (.addRule rulebase rule3)
    (.addRule rulebase rule4)
    (.addRule rulebase rule5)
    (.addRule rulebase rule6)
    (.addRule rulebase rule7)
    (.addRule rulebase rule8)
    (.addRule rulebase rule9)
    (.addRule rulebase rule10)
    
    (.setInput profit (:profit input))
    (.setInput probability (:probability input))
    (.setInput volatility (:volatility input))
    
    (.get (.evaluate rulebase 1) lotsize)
    ))

(defn sma [k ts]
  (loop [ts ts
         result {}
         index k]
    (if (< (count ts) k)
      result
      (recur (rest ts)
             (conj result {index (average (take k ts))})
             (inc index)))))

(defn close-prices [candles]
  (map #(get % "closeAsk") candles))

;; 10/200 ;; 0.14
;; 100/200 ;; 0.19
;; 200/400 ;; 0.16

(comment
  ;; sma
  (def results (let [n 50000
                     candles (close-prices (take n raw-candles))
                     short (sma 10 candles)
                     long (sma 200 candles)
                     orders (map (fn [order]
                                   [(nth candles (dec (first order)))
                                    (second order)
                                    ;; probability
                                    (nth order 2)
                                    ])
                                 (remove nil?
                                         (map (fn [index]
                                                (let [s-1 (get short (dec index))
                                                      l-1 (get long (dec index))
                                                      s (get short index)
                                                      l (get long index)]
                                                  (if (and s-1 l-1 s l)
                                                    (if (and (> s s-1)
                                                             (> s l)
                                                             (<= s-1 l-1))
                                                      [index :buy (float (/ (Math/abs (- s s-1))
                                                                            (+ 1 (Math/abs (- l l-1)))))]
                                                      (if (and (< s s-1)
                                                               (< s l)
                                                               (>= s-1 l-1))
                                                        [index :sell (float (/ (Math/abs (- s s-1))
                                                                               (+ 1 (Math/abs (- l l-1)))))]
                                                        )))))
                                              (range 1 (inc n)))))]
                 (loop [orders orders
                        profits []]
                   (if (not (second orders))
                     profits
                     (let [start (first orders)
                           end (second orders)
                           profit (- (first end)
                                     (first start))]
                       (recur (rest orders)
                              (conj profits 
                                    [(if (= (first start) :buy)
                                       profit
                                       (* profit -1))
                                     (nth start 2)])))
                     )))))

(defn volatility [ts n-average n-comparison]
  (loop [ts ts
         volatilities {n-average 0}
         seq-vol [0]
         index n-average]
    (if (not= n-average (count (take n-average ts)))
      volatilities
      (let [vol (average (map #(Math/abs %)
                              (map - (rest (take n-average ts))
                                   (take n-average ts))))
            ]
        (recur (rest ts)
               (conj volatilities {index (last (scl (conj (take-last n-comparison seq-vol)
                                                          vol)
                                                    0 1))})
               (conj seq-vol vol)
               (inc index))))
    ))

(comment
  (def volatilities (volatility (take 50000 (close-prices raw-candles))
                                10 10)))

;; percentage of change
;; probability (we need to normalize it)
;; (index) (price at which we execute order) (type) (probability) (profit-0-1) (probability-0-1)

(comment
  (def profits-probabilities
    (let [n 50000
          candles (close-prices (take n raw-candles))
          short (sma 10 candles)
          long (sma 100 candles)
          n-comparison 10
          orders (map conj (map (fn [order]
                                  [(dec (first order))
                                   (nth candles (dec (first order)))
                                   (second order)
                                   ;; probability
                                   (nth order 2)])
                                (remove nil?
                                        (map (fn [index]
                                               (let [s-1 (get short (dec index))
                                                     l-1 (get long (dec index))
                                                     s (get short index)
                                                     l (get long index)]
                                                 (if (and s-1 l-1 s l)
                                                   (if (and (> s s-1)
                                                            (> s l)
                                                            (<= s-1 l-1))
                                                     [index :buy (float (/ (Math/abs (- s s-1))
                                                                           (+ 1 (Math/abs (- l l-1)))))]
                                                     (if (and (< s s-1)
                                                              (< s l)
                                                              (>= s-1 l-1))
                                                       [index :sell (float (/ (Math/abs (- s s-1))
                                                                              (+ 1 (Math/abs (- l l-1)))))]
                                                       )))))
                                             (range 1 (inc n)))))
                      )
          ;; esto lo hacemos al final
          orders-with-profits (map conj orders (map #(- (second %1)
                                                        (second %2))
                                                    (rest orders)
                                                    orders
                                                    ))
          profits (reductions + (map #(if (= (nth %2 2) :buy)
                                        (- (second %1)
                                           (second %2))
                                        (- (second %2)
                                           (second %1)))
                                     (rest orders)
                                     orders
                                     ))]
      (loop [ords (rest (rest orders))
             profits profits
             percentages [0]
             probabilities []
             new []
             ]
        (if (not= n-comparison (count (take n-comparison ords)))
          new
          (let [percentage (/ (- (second profits)
                                 (first profits))
                              (Math/abs (first profits)))]
            (recur (rest ords)
                   (rest profits)
                   (conj percentages percentage)
                   (conj probabilities (nth (first ords) 3))
                   (conj new (conj (conj (first ords)
                                         (let [strength (last (scl 
                                                               (take-last n-comparison (map #(Math/abs %)
                                                                                            (conj percentages percentage))
                                                                          )
                                                               0 1))]
                                           (if (< percentage 0)
                                             (* -1 strength)
                                             strength)))
                                   (last (scl 
                                          (take-last n-comparison (conj probabilities
                                                                        (nth (first ords) 3)))
                                          0 1)))
                         )
                   )))))))

;; (index) (price at which we execute order) (type) (probability) (pchange--0-1) (probability-0-1) (volatility-0-1) (profit)
(comment
  (def final-results
    (let [concatenated-results (map (fn [pp]
                                      (conj pp (get volatilities (first pp))))
                                    profits-probabilities)
          profits (map #(if (= (nth %2 2) :buy)
                          (conj %1 (- (second %1)
                                      (second %2)))
                          (conj %2 (- (second %2)
                                      (second %1))))
                       (rest concatenated-results)
                       concatenated-results
                       )]
      profits
      )
    )
  )

(comment
  (def with-weights
    (map (fn [result]
           (conj result (* (nth result 7)
                           (sma-trading {:profit (nth result 4)
                                         :probability (nth result 5)
                                         :volatility (nth result 6)}))))
         final-results)))

;; for excel
;;(reductions + (map #(nth % 7) with-weights))
;;(reductions + (map #(nth % 8) with-weights))


(comment
  (dorun (map (fn [result]
                (println (clojure.string/join "\t" result)))
              final-results)))

(comment
  (sma-trading {:profit 1.0
                :probability 1.0
                :volatility 1.0
                }))



;; probability
(comment
  (dorun (map (fn [[profit probability]]
                (println (str profit "\t" probability)))
              results))

  (def profits (reductions + results
                           ))

  ;; percentage change
  (let [k 10]
    (sort < (loop [p-profits (first profits)
                   profits (rest profits)
                   results []]
              
              (if (not= (count (take k profits)) k)
                results
                (recur (first profits)
                       (rest profits)
                       (conj results (round2 5 (/ (- (nth profits (dec k)) p-profits)
                                                  p-profits))))))))


  )

;; rest

(defn rand-int-range [from to]
  (+ (rand-int (- to from)) from))

(defn fnd-fst
  "Encuentra el primer elemento que cumpla con el predicado."
  [f coll]
  (first (filter f coll)))

(def *token "072e28e1eea168b92a0dab9f56ebfcbd-3672db2c6da2723ad558aaa68f27fadf")

(comment
  (def x (dv 1 2 3))
  (def y (dv 10 20 30))
  (dot x y)

  (def x (clojure.core.matrix/matrix (into [] (map (fn [_]
                                                     (into [] (range 1000))) (range 1000)))))
  (def y (clojure.core.matrix/matrix (into [] (map (fn [_]
                                                     (into [] (range 1000))) (range 1000)))))

  (do (time (clojure.core.matrix/mmul x y))
      5)
  
  (def a (dge 1000 1000 (range 1000000)))
  (def b (dge 1000 1000 (range 1000000)))
  (do
    (time (mm a b))
    5)
  )

(comment
  (+ [3 3] [3 3])
  (* [3 3] [3 3])

  (time (clojure.core.matrix/dot (clojure.core.matrix/new-matrix 10 10)
                                 (clojure.core.matrix/new-matrix 10 10)))
  )

(comment
  (time (do (* a b)
            5))
  (let [a (new-matrix 1000 1000)
        b (new-matrix 1000 1000)]
    (time (do (* a b))))
  )

(comment
  (def a (matrix (into [] (map (fn [_]
                                 (into [] (range 5000))) (range 5000)))))
  (def b (matrix (into [] (map (fn [_]
                                 (into [] (range 0 50000 10))) (range 5000)))))

  (dotimes [n 100]
    (do (* a b)
        5)))

(defn scl-auto-trade
  "Handles multiple timeseries. The max and min from all the timeseries are obtained.
  Auto-trade version. Returns scaled time-series, min and max in a map."
  [ts from to]
  (if (or (= (type (first ts)) clojure.lang.PersistentVector)
          (= (type (first ts)) clojure.lang.PersistentList)
          (= (type (first ts)) clojure.lang.LazySeq))
    (let [mx (apply max (flatten ts))
          mn (apply min (flatten ts))]
      {:scaled
       (if (apply = (flatten ts))
        ts
        (into []
              (map (fn [one-ts]
                     (into []
                           (map (fn [x]
                                  (float (+ (* from (- 1 (/ (- x mn) (- mx mn))))
                                            (* to (/ (- x mn) (- mx mn)))))) one-ts)))
                   ts)))
       :max mx
       :min mn}
      )
    (let [mx (apply max ts)
          mn (apply min ts)]
      {:scaled
       (if (apply = ts)
         ts
         (into []
               (map (fn [x]
                      (float (+ (* from (- 1 (/ (- x mn) (- mx mn))))
                                (* to (/ (- x mn) (- mx mn)))))) ts)))
       :max mx
       :min mn})
    ))

;; (map float (range 0 1 (/ 1 (+ (count eurusd)
;;                               *timezones-offset))))

;; cosas para el sitio web

(defn parse-granularity [timeframe]
  (case timeframe
    "1" :M1
    "5" :M5
    "15" :M15
    "30" :M30
    "60" :H1
    "240" :H4
    "1440" :D
    "10080" :W))

(defn heatmap-plotlyjs [howmany scaled-fibos]
  (str "{
\"x0\": " (if (even? howmany)
            (/ howmany 2)
            (Math/ceil (/ howmany 2))) ",
\"dx\": " (if (even? howmany)
            (inc howmany)
            (+ 2 howmany)) ",
"
       "\"y\": [" (clojure.string/join "," (map (fn [tuple]
                                                  (str (float (/ (first tuple) 1000000)))
                                                  ) scaled-fibos)) "],"
       "\"z\": [" (clojure.string/join "," (map (fn [tuple]
                                                  (str [(second tuple)])) scaled-fibos)) "],
       \"opacity\": 1,
       \"colorscale\": [[\"0.0\", \"rgba(255,255,255,0)\"],
                        [\"0.1\", \"rgba(200,200,200,1)\"],
                        [\"1.0\", \"rgba(0,0,0,1)\"]],
       \"type\": \"heatmap\"}"))

;; (heatmap-plotlyjs (scale-fibos (format-fibos (calc-all-fibos (group-diffs (diffs (get-prices :EUR_USD 10 :M1)))))))

(defn candlestick-plotlyjs [howmany lower upper granularity]
  (let [lower (Integer/parseInt lower)
        upper (Integer/parseInt upper)
        candles (let [r (http/get (str "https://api-fxtrade.oanda.com/v1/candles?instrument=" (name :EUR_USD) "&count=" howmany "&granularity=" (name (parse-granularity granularity)) "&dailyAlignment=0&candleFormat=midpoint&alignmentTimezone=America%2FNew_York"))]
                  (get (json/read-str (get @r :body)) "candles"))
        open (subvec (into []
                           (map (fn [candle]
                                  (get candle "openMid")) candles))
                     lower upper)
        high (subvec (into []
                           (map (fn [candle]
                                  (get candle "highMid")) candles))
                     lower upper)
        low (subvec (into []
                          (map (fn [candle]
                                 (get candle "lowMid")) candles))
                    lower upper)
        close (subvec (into []
                            (map (fn [candle]
                                   (get candle "closeMid")) candles))
                      lower upper)
        ]
    (str "{\"open\": [" (clojure.string/join "," open) "],
           \"high\": [" (clojure.string/join "," high) "],
           \"low\": [" (clojure.string/join "," low) "],
           \"close\": [" (clojure.string/join "," close) "]
         }")))

(defn predict-plotlyjs [rates pivot howmany]
  (let [float-rates (map (fn [rate] (float (/ rate 1000000))) (flatten rates))]
    (str "{\"x\": ["
         (clojure.string/join ","
                              (flatten (map (fn [elt] (repeat 2 elt))
                                            (range (inc howmany) (inc (+ (count rates) howmany)))))) "],"
         "\"y\": [" (clojure.string/join "," float-rates)
         "],
         \"pivot\": "pivot",
         \"mode\": \"markers+text\",
         \"text\": [" (clojure.string/join "," (map (fn [rate]
                                                      (str "\"" (- rate pivot) "\"")) (flatten rates))) "],
         \"textposition\": \"right center\",
         \"line\": {\"color\": \"blue\", \"width\": 3},
         \"type\": \"scatter\"}")))

(comment
  (predict-plotlyjs [[111328 111516]
                     [111517 111514]
                     [111517 111515]
                     [111517 111515]
                     [111517 111515]
                     [111522 111512]]
                    111512)
  )

;; oanda
(defn hmap [howmany lower upper granularity]
  (let [howmany (Integer/parseInt howmany)
        lower (Integer/parseInt lower)
        upper (Integer/parseInt upper)
        close-prices (subvec (into [] (get-prices :EUR_USD howmany (parse-granularity granularity)))
                             lower upper)]
    (heatmap-plotlyjs
     (- upper lower)
     (scale-fibos
      (format-fibos
       (calc-all-fibos (group-diffs (diffs close-prices))))))))

;;(hmap "30" 0 3 "1")
;;(hmap 10 0 100 1)

(defn nearest-resistances [fibos pivot]
  ;; la usa la función (predict)
  (let [max (first (first (drop-while (fn [elt]
                                        (< (second elt) 3.0))
                                      (reverse (take-while (fn [elt]
                                                             (not= (first elt) pivot))
                                                           fibos)))))
        min (first (first (drop-while (fn [elt]
                                        (< (second elt) 3.0))
                                      (rest (drop-while (fn [elt]
                                                          (not= (first elt) pivot))
                                                        fibos)))))]
    [(if max (if (< max pivot) pivot max) pivot)
     (if min (if (> min pivot) pivot min) pivot)]
    ))

(defn nearest-resistances
  "Obtiene el primer fibo que cumpla con cierto
  umbral en cierta dirección."
  [fibos pivot & {:keys [max-threshold min-threshold]
                  :or {max-threshold 2.0 min-threshold 2.0}}]
  (let [maxt (fnd-fst (fn [rate]
                        (> (second rate)
                            max-threshold))
                      (reverse (take-while (fn [elt]
                                             (not= (first elt) pivot))
                                           fibos)))
        mint (fnd-fst (fn [rate]
                        (> (second rate)
                            min-threshold))
                      (drop-while (fn [elt]
                                    (not= (first elt) pivot))
                                  fibos))]
    (if (and maxt mint)
      (if (> (- (first maxt) pivot)
             (- pivot (first mint)))
        [maxt mint] ;;min
        [maxt mint]) ;;max
      [nil nil])
    ))

(defn nearest-resistances [fibos pivot]
  ;; la usa la función (predict)
  ;; obtiene el máximo en cierta dirección
  (let [mx-subset (take-while (fn [elt]
                                (not= (first elt) pivot))
                              fibos)
        mn-subset (drop-while (fn [elt]
                                (not= (first elt) pivot))
                              fibos)
        mx (first (sort-by second > mx-subset))
        mn (first (sort-by second > mn-subset))]
    (if (and mx mn)
      [mx mn mx-subset mn-subset]
      [nil nil nil nil])
    ))

(defn nearest-resistances [fibos pivot pips]
  ;; takes N pips from above and below the pivot
  (let [mx-subset (reverse
                   (take pips
                         (reverse
                          (take-while (fn [elt]
                                        (not= (first elt) pivot))
                                      fibos))))
        mn-subset (take (+ 1 pips)
                        (drop-while (fn [elt]
                                (not= (first elt) pivot))
                              fibos))
        mx (first mx-subset)
        mn (last mn-subset)]
    (if (and mx mn)
      [mx mn mx-subset mn-subset]
      [nil nil nil nil])
    ))

(comment
  (nearest-resistances
   (scale-fibos
    (format-fibos
     (calc-all-fibos (group-diffs (diffs (get-prices :EUR_USD 10 :M1))))))
   1102732
   :threshold 0.1))

(defn limits [howmany lower upper]
  (let [howmany (Integer/parseInt howmany)
        lower (Integer/parseInt lower)
        upper (Integer/parseInt upper)
        eurusd1-close (get-prices :EUR_USD howmany :M1)
        eurusd1 (scale-fibos
                 (format-fibos
                  (calc-all-fibos (group-diffs (diffs eurusd1-close)))))
        eurusd3-close (get-prices :EUR_USD howmany :M3)
        eurusd3 (scale-fibos
                 (format-fibos
                  (calc-all-fibos (group-diffs (diffs eurusd3-close)))))
        eurusd5-close (get-prices :EUR_USD howmany :M5)
        eurusd5 (scale-fibos
                 (format-fibos
                  (calc-all-fibos (group-diffs (diffs eurusd5-close)))))
        eurusd15-close (get-prices :EUR_USD howmany :M15)
        eurusd15 (scale-fibos
                  (format-fibos
                   (calc-all-fibos (group-diffs (diffs eurusd15-close)))))
        eurusd30-close (get-prices :EUR_USD howmany :M30)
        eurusd30 (scale-fibos
                  (format-fibos
                   (calc-all-fibos (group-diffs (diffs eurusd30-close)))))
        eurusd60-close (get-prices :EUR_USD howmany :H1)
        eurusd60 (scale-fibos
                  (format-fibos
                   (calc-all-fibos (group-diffs (diffs eurusd60-close)))))
        eurusd240-close (get-prices :EUR_USD howmany :H4)
        eurusd240 (scale-fibos
                   (format-fibos
                    (calc-all-fibos (group-diffs (diffs eurusd240-close)))))
        eurusd1440-close (get-prices :EUR_USD howmany :D)
        eurusd1440 (scale-fibos
                    (format-fibos
                     (calc-all-fibos (group-diffs (diffs eurusd1440-close)))))
        pivot (first (reverse eurusd1-close))]
    ;; (predict-plotlyjs [(nearest-resistances eurusd1 pivot)
    ;;                    (nearest-resistances eurusd5 pivot)
    ;;                    (nearest-resistances eurusd15 pivot)
    ;;                    (nearest-resistances eurusd30 pivot)
    ;;                    (nearest-resistances eurusd60 pivot)
    ;;                    (nearest-resistances eurusd240 pivot)
    ;;                    (nearest-resistances eurusd1440 pivot)]
    ;;                   pivot
    ;;                   (if (even? (- upper lower))
    ;;                     (- upper lower)
    ;;                     (inc (- upper lower))))
    (let [[mx1 mn1] (nearest-resistances eurusd1 pivot)
          [mx3 mn3] (nearest-resistances eurusd3 pivot)
          [mx5 mn5] (nearest-resistances eurusd5 pivot)
          [mx15 mn15] (nearest-resistances eurusd15 pivot)
          [mx30 mn30] (nearest-resistances eurusd30 pivot)
          [mx60 mn60] (nearest-resistances eurusd60 pivot)
          [mx240 mn240] (nearest-resistances eurusd240 pivot)
          [mx1440 mn1440] (nearest-resistances eurusd1440 pivot)]
      (println "TF\t MX\t MN\t RS\t SP")
      (println "M1\t" (if mx1 (- (first mx1) pivot) 0)
               "\t" (if mn1 (- pivot (first mn1)) 0)
               "\t" (if mx1 (second mx1) 0)
               "\t" (if mn1 (second mn1) 0))
      (println "M3\t" (if mx3 (- (first mx3) pivot) 0)
               "\t" (if mn3 (- pivot (first mn3)) 0)
               "\t" (if mx3 (second mx3) 0)
               "\t" (if mn3 (second mn3) 0))
      (println "M5\t" (if mx5 (- (first mx5) pivot) 0) "\t" (if mn5 (- pivot (first mn5)) 0))
      (println "M15\t" (if mx15 (- (first mx15) pivot) 0) "\t" (if mn15 (- pivot (first mn15)) 0))
      (println "M30\t" (if mx30 (- (first mx30) pivot) 0) "\t" (if mn30 (- pivot (first mn30)) 0))
      (println "H1\t" (if mx60 (- (first mx60) pivot) 0) "\t" (if mn60 (- pivot (first mn60)) 0))
      (println "M4\t" (if mx240 (- (first mx240) pivot) 0) "\t" (if mn240 (- pivot (first mn240)) 0))
      (println "W1\t" (if mx1440 (- (first mx1440) pivot) 0) "\t" (if mn1440 (- pivot (first mn1440)) 0)))))

;;(limits "150" "0" "150")

(defn predict [howmany lower upper granularity]
  (let [howmany (Integer/parseInt howmany)
        lower (Integer/parseInt lower)
        upper (Integer/parseInt upper)
        eurusd1-close (subvec (into [] (get-prices :EUR_USD howmany (parse-granularity granularity)))
                              lower upper)
        eurusd1 (scale-fibos
                 (format-fibos
                  (calc-all-fibos (group-diffs (diffs eurusd1-close)))))
        pivot (first (reverse eurusd1-close))]
    (predict-plotlyjs (let [[mx mn] (nearest-resistances eurusd1 pivot)]
                        (if (and mx mn)
                          [mx mn]
                          (if mx
                            [mx 0]
                            [0 mn])))
                      pivot
                      (if (even? (- upper lower))
                        (- upper lower)
                        (inc (- upper lower))))))

;; automatic trading

(def *debug? true)
(defmacro dbg[x] `(let [x# ~x] (if *debug? (println '~x "=" x#)) x#))

(defn no-trades? []
  (let [r (http/request {:url "https://api-fxpractice.oanda.com/v3/accounts/101-004-4382436-001/trades"
                         :method :get
                         :oauth-token *token
                         :headers {"content-type" "application/json"}
                         })]
    (empty? (get (json/read-str (get @r :body)) "trades"))))

(def *buy-account "101-004-4382436-001")
(def *sell-account "101-004-4382436-002")

(defn buy [bid-close take-profit stop-loss spread]
  (let [tp (float (/ (+ bid-close (Math/round (float (/ take-profit 10)))) 100000))
        sl (float (/ (- bid-close (Math/round (float (/ (+ stop-loss spread) 10)))) 100000))
        r (http/request {:url (str "https://api-fxpractice.oanda.com/v3/accounts/" *buy-account "/orders")
                         :method :post
                         :oauth-token *token
                         :headers {"content-type" "application/json"}
                         :body (json/write-str {:order {:units :10000
                                                        :instrument :EUR_USD
                                                        :timeInForce :FOK
                                                        :type :MARKET
                                                        :positionFill :DEFAULT
                                                        :takeProfitOnFill {:price (str tp)}
                                                        :stopLossOnFill {:price (str sl)}
                                                        }})}
                        )]
    @r))

(defn sell [ask-close take-profit stop-loss spread]
  (let [tp (float (/ (- ask-close (Math/round (float (/ take-profit 10)))) 100000))
        sl (float (/ (+ ask-close (Math/round (float (/ (+ stop-loss spread) 10)))) 100000))
        r (http/request {:url (str "https://api-fxpractice.oanda.com/v3/accounts/" *sell-account "/orders")
                         :method :post
                         :oauth-token *token
                         :headers {"content-type" "application/json"}
                         :body (json/write-str {:order {:units :-10000
                                                        :instrument :EUR_USD
                                                        :timeInForce :FOK
                                                        :type :MARKET
                                                        :positionFill :DEFAULT
                                                        :takeProfitOnFill {:price (str tp)}
                                                        :stopLossOnFill {:price (str sl)}}})})]
    @r))

(defn scale-candles
  [candles & {:keys [from to]
              :or {from 1.11 to 1.12}}]
  (let [from from
        to to
        {[scl-lowAsk
          scl-closeBid
          scl-highAsk
          scl-closeAsk
          scl-openBid
          scl-highBid
          scl-openAsk
          scl-lowBid] :scaled
         mx :max
         mn :min} (scl-auto-trade
                   [(map (fn [candle]
                           (get candle "lowAsk"))
                         candles)
                    (map (fn [candle]
                           (get candle "closeBid"))
                         candles)
                    (map (fn [candle]
                           (get candle "highAsk"))
                         candles)
                    (map (fn [candle]
                           (get candle "closeAsk"))
                         candles)
                    (map (fn [candle]
                           (get candle "openBid"))
                         candles)
                    (map (fn [candle]
                           (get candle "highBid"))
                         candles)
                    (map (fn [candle]
                           (get candle "openAsk"))
                         candles)
                    (map (fn [candle]
                           (get candle "lowBid"))
                         candles)]
                   from to)]
    {:scaled
     (into []
           (map (fn [candle lowAsk closeBid highAsk
                     closeAsk openBid highBid openAsk lowBid]
                  (assoc candle
                         "lowAsk" lowAsk
                         "closeBid" closeBid
                         "highAsk" highAsk
                         "closeAsk" closeAsk
                         "openBid" openBid
                         "highBid" highBid
                         "openAsk" openAsk
                         "lowBid" lowBid))
                candles
                (map #(float (/ (Math/round (* % 1000000)) 1000000)) scl-lowAsk)
                (map #(float (/ (Math/round (* % 1000000)) 1000000)) scl-closeBid)
                (map #(float (/ (Math/round (* % 1000000)) 1000000)) scl-highAsk)
                (map #(float (/ (Math/round (* % 1000000)) 1000000)) scl-closeAsk)
                (map #(float (/ (Math/round (* % 1000000)) 1000000)) scl-openBid)
                (map #(float (/ (Math/round (* % 1000000)) 1000000)) scl-highBid)
                (map #(float (/ (Math/round (* % 1000000)) 1000000)) scl-openAsk)
                (map #(float (/ (Math/round (* % 1000000)) 1000000)) scl-lowBid)))
     :max mx
     :min mn}
    ))

;;[maxt mint bear-upper bull-lower bear-resistance bull-support]
(defn buy-ruleset-result [maxt mint b-u b-l b-r b-s
                          bull-resistance bear-support bull-upper bear-lower bull-volatility bear-volatility bull-sum bear-sum]
  (clojure.core/and
 (clojure.core/and
  (clojure.core/not (clojure.core/and (> bull-upper 405.5) (> bull-sum 106.216) (> bull-volatility 18.436) (> b-u 101.5)))
  (clojure.core/not
   (clojure.core/and
    (> b-l 6.5)
    (> bull-volatility 26.772)
    (<= bull-upper 405.5)
    (> bull-sum 106.216)
    (> bull-volatility 18.436)
    (> b-u 101.5)))
  (clojure.core/not
   (clojure.core/and
    (> b-u 138.5)
    (<= b-u 379.5)
    (> bull-sum 75.208)
    (<= bull-sum 106.216)
    (> bull-volatility 18.436)
    (> b-u 101.5)))
  (clojure.core/not
   (clojure.core/and
    (<= bull-upper 147)
    (<= b-u 138.5)
    (<= b-u 379.5)
    (> bull-sum 75.208)
    (<= bull-sum 106.216)
    (> bull-volatility 18.436)
    (> b-u 101.5)))
  (clojure.core/not
   (clojure.core/and
    (> bull-volatility 24.391)
    (> b-u 148.5)
    (<= bull-sum 75.208)
    (<= bull-sum 106.216)
    (> bull-volatility 18.436)
    (> b-u 101.5)))
  (clojure.core/not
   (clojure.core/and (<= b-u 148.5) (<= bull-sum 75.208) (<= bull-sum 106.216) (> bull-volatility 18.436) (> b-u 101.5)))
  (clojure.core/not (clojure.core/and (<= bull-volatility 18.436) (> b-u 101.5)))
  (clojure.core/not
   (clojure.core/and
    (<= b-l 246)
    (<= b-u 43.5)
    (> b-l 76.5)
    (> bear-support 2.379)
    (> bull-sum 72.847)
    (> b-l 24.5)
    (<= b-u 101.5)))
  (clojure.core/not
   (clojure.core/and
    (<= bull-volatility 24.103)
    (> bear-lower 27.5)
    (> bear-support 2.641)
    (> bull-volatility 19.086)
    (> bear-sum 90.948)
    (<= b-l 76.5)
    (> bear-support 2.379)
    (> bull-sum 72.847)
    (> b-l 24.5)
    (<= b-u 101.5)))
  (clojure.core/not
   (clojure.core/and
    (> b-r 1.852)
    (> bear-volatility 19.007)
    (<= bear-sum 86.112)
    (> bear-sum 76.245)
    (<= bear-sum 90.948)
    (<= b-l 76.5)
    (> bear-support 2.379)
    (> bull-sum 72.847)
    (> b-l 24.5)
    (<= b-u 101.5)))
  (clojure.core/not
   (clojure.core/and
    (<= bear-volatility 19.007)
    (<= bear-sum 86.112)
    (> bear-sum 76.245)
    (<= bear-sum 90.948)
    (<= b-l 76.5)
    (> bear-support 2.379)
    (> bull-sum 72.847)
    (> b-l 24.5)
    (<= b-u 101.5)))
  (clojure.core/not
   (clojure.core/and
    (<= bear-volatility 20.459)
    (> bear-sum 67.9)
    (<= bear-sum 76.245)
    (<= bear-sum 90.948)
    (<= b-l 76.5)
    (> bear-support 2.379)
    (> bull-sum 72.847)
    (> b-l 24.5)
    (<= b-u 101.5)))
  (clojure.core/not
   (clojure.core/and
    (> bear-lower 70.5)
    (<= bear-sum 67.9)
    (<= bear-sum 76.245)
    (<= bear-sum 90.948)
    (<= b-l 76.5)
    (> bear-support 2.379)
    (> bull-sum 72.847)
    (> b-l 24.5)
    (<= b-u 101.5)))
  (clojure.core/not
   (clojure.core/and
    (<= b-s 2.755)
    (<= bear-lower 70.5)
    (<= bear-sum 67.9)
    (<= bear-sum 76.245)
    (<= bear-sum 90.948)
    (<= b-l 76.5)
    (> bear-support 2.379)
    (> bull-sum 72.847)
    (> b-l 24.5)
    (<= b-u 101.5)))
  (clojure.core/not
   (clojure.core/and (> bear-sum 71.745) (<= bear-support 2.379) (> bull-sum 72.847) (> b-l 24.5) (<= b-u 101.5)))
  (clojure.core/not
   (clojure.core/and
    (<= b-s 2.794)
    (<= bear-sum 71.745)
    (<= bear-support 2.379)
    (> bull-sum 72.847)
    (> b-l 24.5)
    (<= b-u 101.5)))
  (clojure.core/not
   (clojure.core/and (> bull-upper 13.5) (> bear-volatility 22.965) (<= bull-sum 72.847) (> b-l 24.5) (<= b-u 101.5)))
  (clojure.core/not
   (clojure.core/and
    (> bull-sum 70.71)
    (> b-u 20.5)
    (<= bear-volatility 22.965)
    (<= bull-sum 72.847)
    (> b-l 24.5)
    (<= b-u 101.5)))
  (clojure.core/not
   (clojure.core/and
    (<= b-r 1.809)
    (<= bull-sum 70.71)
    (> b-u 20.5)
    (<= bear-volatility 22.965)
    (<= bull-sum 72.847)
    (> b-l 24.5)
    (<= b-u 101.5)))
  (clojure.core/not
   (clojure.core/and (<= b-u 20.5) (<= bear-volatility 22.965) (<= bull-sum 72.847) (> b-l 24.5) (<= b-u 101.5)))
  (clojure.core/not
   (clojure.core/and
    (<= bear-sum 114.493)
    (<= b-r 2.939)
    (> bear-sum 95.703)
    (> bull-resistance 1.042)
    (> bear-sum 51.458)
    (> bear-support 2.667)
    (<= b-l 24.5)
    (<= b-u 101.5)))
  (clojure.core/not
   (clojure.core/and
    (> bull-upper 49.5)
    (> bull-volatility 21.326)
    (<= bear-sum 95.703)
    (> bull-resistance 1.042)
    (> bear-sum 51.458)
    (> bear-support 2.667)
    (<= b-l 24.5)
    (<= b-u 101.5)))
  (clojure.core/not
   (clojure.core/and
    (> bull-volatility 24.965)
    (<= bear-volatility 27.412)
    (<= bull-upper 49.5)
    (> bull-volatility 21.326)
    (<= bear-sum 95.703)
    (> bull-resistance 1.042)
    (> bear-sum 51.458)
    (> bear-support 2.667)
    (<= b-l 24.5)
    (<= b-u 101.5)))
  (clojure.core/not
   (clojure.core/and
    (<= bear-sum 73.866)
    (<= bull-volatility 23.803)
    (<= bull-volatility 24.965)
    (<= bear-volatility 27.412)
    (<= bull-upper 49.5)
    (> bull-volatility 21.326)
    (<= bear-sum 95.703)
    (> bull-resistance 1.042)
    (> bear-sum 51.458)
    (> bear-support 2.667)
    (<= b-l 24.5)
    (<= b-u 101.5)))
  (clojure.core/not
   (clojure.core/and
    (> bull-sum 56.464)
    (<= bull-sum 64.371)
    (<= bear-volatility 19.725)
    (<= bear-sum 81.586)
    (<= bear-volatility 20.622)
    (> bear-lower 2.5)
    (<= bull-volatility 21.326)
    (<= bear-sum 95.703)
    (> bull-resistance 1.042)
    (> bear-sum 51.458)
    (> bear-support 2.667)
    (<= b-l 24.5)
    (<= b-u 101.5)))
  (clojure.core/not
   (clojure.core/and
    (> bull-sum 72.201)
    (<= bear-lower 2.5)
    (<= bull-volatility 21.326)
    (<= bear-sum 95.703)
    (> bull-resistance 1.042)
    (> bear-sum 51.458)
    (> bear-support 2.667)
    (<= b-l 24.5)
    (<= b-u 101.5)))
  (clojure.core/not
   (clojure.core/and
    (<= bear-sum 58.471)
    (<= bull-sum 72.201)
    (<= bear-lower 2.5)
    (<= bull-volatility 21.326)
    (<= bear-sum 95.703)
    (> bull-resistance 1.042)
    (> bear-sum 51.458)
    (> bear-support 2.667)
    (<= b-l 24.5)
    (<= b-u 101.5)))
  (clojure.core/not
   (clojure.core/and
    (> bull-resistance 0.874)
    (<= bull-resistance 1.042)
    (> bear-sum 51.458)
    (> bear-support 2.667)
    (<= b-l 24.5)
    (<= b-u 101.5)))
  (clojure.core/not
   (clojure.core/and (<= bull-volatility 19.558) (<= bear-sum 51.458) (> bear-support 2.667) (<= b-l 24.5) (<= b-u 101.5)))
  (clojure.core/not
   (clojure.core/and
    (> bear-volatility 26.733)
    (> b-s 1.044)
    (<= bull-upper 115.5)
    (> b-u 13.5)
    (> bear-lower 10.5)
    (<= bear-support 2.667)
    (<= b-l 24.5)
    (<= b-u 101.5)))
  (clojure.core/not
   (clojure.core/and
    (> bull-upper 55.5)
    (<= bear-volatility 26.733)
    (> b-s 1.044)
    (<= bull-upper 115.5)
    (> b-u 13.5)
    (> bear-lower 10.5)
    (<= bear-support 2.667)
    (<= b-l 24.5)
    (<= b-u 101.5)))
  (clojure.core/not
   (clojure.core/and
    (> b-l 11.5)
    (<= bull-upper 55.5)
    (<= bear-volatility 26.733)
    (> b-s 1.044)
    (<= bull-upper 115.5)
    (> b-u 13.5)
    (> bear-lower 10.5)
    (<= bear-support 2.667)
    (<= b-l 24.5)
    (<= b-u 101.5)))
  (clojure.core/not
   (clojure.core/and
    (> bear-sum 65.296)
    (<= b-l 11.5)
    (<= bull-upper 55.5)
    (<= bear-volatility 26.733)
    (> b-s 1.044)
    (<= bull-upper 115.5)
    (> b-u 13.5)
    (> bear-lower 10.5)
    (<= bear-support 2.667)
    (<= b-l 24.5)
    (<= b-u 101.5)))
  (clojure.core/not
   (clojure.core/and
    (> bear-sum 62.16)
    (> bear-support 1.71)
    (<= bear-support 2.411)
    (> bear-support 1.295)
    (<= b-u 13.5)
    (> bear-lower 10.5)
    (<= bear-support 2.667)
    (<= b-l 24.5)
    (<= b-u 101.5)))
  (clojure.core/not
   (clojure.core/and
    (<= bear-support 1.583)
    (<= bear-support 1.71)
    (<= bear-support 2.411)
    (> bear-support 1.295)
    (<= b-u 13.5)
    (> bear-lower 10.5)
    (<= bear-support 2.667)
    (<= b-l 24.5)
    (<= b-u 101.5)))
  (clojure.core/not
   (clojure.core/and
    (> b-s 2.528)
    (> bull-upper 27.5)
    (<= bear-lower 10.5)
    (<= bear-support 2.667)
    (<= b-l 24.5)
    (<= b-u 101.5)))
  (clojure.core/not
   (clojure.core/and
    (<= bull-upper 66.5)
    (> b-u 9.5)
    (> bear-sum 74.525)
    (> bull-sum 68.586)
    (<= b-s 2.528)
    (> bull-upper 27.5)
    (<= bear-lower 10.5)
    (<= bear-support 2.667)
    (<= b-l 24.5)
    (<= b-u 101.5)))
  (clojure.core/not
   (clojure.core/and
    (<= b-u 9.5)
    (> bear-sum 74.525)
    (> bull-sum 68.586)
    (<= b-s 2.528)
    (> bull-upper 27.5)
    (<= bear-lower 10.5)
    (<= bear-support 2.667)
    (<= b-l 24.5)
    (<= b-u 101.5)))
  (clojure.core/not
   (clojure.core/and
    (> bear-lower 1.5)
    (<= bull-sum 68.586)
    (<= b-s 2.528)
    (> bull-upper 27.5)
    (<= bear-lower 10.5)
    (<= bear-support 2.667)
    (<= b-l 24.5)
    (<= b-u 101.5)))
  (clojure.core/not
   (clojure.core/and
    (<= bull-sum 78.173)
    (> bull-volatility 20.512)
    (<= bull-upper 27.5)
    (<= bear-lower 10.5)
    (<= bear-support 2.667)
    (<= b-l 24.5)
    (<= b-u 101.5)))
  (clojure.core/not
   (clojure.core/and
    (> bear-sum 79.007)
    (<= bull-volatility 20.512)
    (<= bull-upper 27.5)
    (<= bear-lower 10.5)
    (<= bear-support 2.667)
    (<= b-l 24.5)
    (<= b-u 101.5)))
  (clojure.core/not
   (clojure.core/and
    (<= b-u 15.5)
    (> b-l 5.5)
    (<= bear-sum 79.007)
    (<= bull-volatility 20.512)
    (<= bull-upper 27.5)
    (<= bear-lower 10.5)
    (<= bear-support 2.667)
    (<= b-l 24.5)
    (<= b-u 101.5))))
 (clojure.core/or
  (clojure.core/and
   (<= b-l 6.5)
   (> bull-volatility 26.772)
   (<= bull-upper 405.5)
   (> bull-sum 106.216)
   (> bull-volatility 18.436)
   (> b-u 101.5))
  (clojure.core/and
   (<= bull-volatility 26.772)
   (<= bull-upper 405.5)
   (> bull-sum 106.216)
   (> bull-volatility 18.436)
   (> b-u 101.5))
  (clojure.core/and (> b-u 379.5) (> bull-sum 75.208) (<= bull-sum 106.216) (> bull-volatility 18.436) (> b-u 101.5))
  (clojure.core/and
   (> bull-upper 147)
   (<= b-u 138.5)
   (<= b-u 379.5)
   (> bull-sum 75.208)
   (<= bull-sum 106.216)
   (> bull-volatility 18.436)
   (> b-u 101.5))
  (clojure.core/and
   (<= bull-volatility 24.391)
   (> b-u 148.5)
   (<= bull-sum 75.208)
   (<= bull-sum 106.216)
   (> bull-volatility 18.436)
   (> b-u 101.5))
  (clojure.core/and (> b-u 43.5) (> b-l 76.5) (> bear-support 2.379) (> bull-sum 72.847) (> b-l 24.5) (<= b-u 101.5))
  (clojure.core/and
   (> b-l 246)
   (<= b-u 43.5)
   (> b-l 76.5)
   (> bear-support 2.379)
   (> bull-sum 72.847)
   (> b-l 24.5)
   (<= b-u 101.5))
  (clojure.core/and
   (> bull-volatility 24.103)
   (> bear-lower 27.5)
   (> bear-support 2.641)
   (> bull-volatility 19.086)
   (> bear-sum 90.948)
   (<= b-l 76.5)
   (> bear-support 2.379)
   (> bull-sum 72.847)
   (> b-l 24.5)
   (<= b-u 101.5))
  (clojure.core/and
   (<= bear-lower 27.5)
   (> bear-support 2.641)
   (> bull-volatility 19.086)
   (> bear-sum 90.948)
   (<= b-l 76.5)
   (> bear-support 2.379)
   (> bull-sum 72.847)
   (> b-l 24.5)
   (<= b-u 101.5))
  (clojure.core/and
   (<= bear-support 2.641)
   (> bull-volatility 19.086)
   (> bear-sum 90.948)
   (<= b-l 76.5)
   (> bear-support 2.379)
   (> bull-sum 72.847)
   (> b-l 24.5)
   (<= b-u 101.5))
  (clojure.core/and
   (<= bull-volatility 19.086)
   (> bear-sum 90.948)
   (<= b-l 76.5)
   (> bear-support 2.379)
   (> bull-sum 72.847)
   (> b-l 24.5)
   (<= b-u 101.5))
  (clojure.core/and
   (> bear-sum 86.112)
   (> bear-sum 76.245)
   (<= bear-sum 90.948)
   (<= b-l 76.5)
   (> bear-support 2.379)
   (> bull-sum 72.847)
   (> b-l 24.5)
   (<= b-u 101.5))
  (clojure.core/and
   (<= b-r 1.852)
   (> bear-volatility 19.007)
   (<= bear-sum 86.112)
   (> bear-sum 76.245)
   (<= bear-sum 90.948)
   (<= b-l 76.5)
   (> bear-support 2.379)
   (> bull-sum 72.847)
   (> b-l 24.5)
   (<= b-u 101.5))
  (clojure.core/and
   (> bear-volatility 20.459)
   (> bear-sum 67.9)
   (<= bear-sum 76.245)
   (<= bear-sum 90.948)
   (<= b-l 76.5)
   (> bear-support 2.379)
   (> bull-sum 72.847)
   (> b-l 24.5)
   (<= b-u 101.5))
  (clojure.core/and
   (> b-s 2.755)
   (<= bear-lower 70.5)
   (<= bear-sum 67.9)
   (<= bear-sum 76.245)
   (<= bear-sum 90.948)
   (<= b-l 76.5)
   (> bear-support 2.379)
   (> bull-sum 72.847)
   (> b-l 24.5)
   (<= b-u 101.5))
  (clojure.core/and (> b-s 2.794) (<= bear-sum 71.745) (<= bear-support 2.379) (> bull-sum 72.847) (> b-l 24.5) (<= b-u 101.5))
  (clojure.core/and (<= bull-upper 13.5) (> bear-volatility 22.965) (<= bull-sum 72.847) (> b-l 24.5) (<= b-u 101.5))
  (clojure.core/and
   (> b-r 1.809)
   (<= bull-sum 70.71)
   (> b-u 20.5)
   (<= bear-volatility 22.965)
   (<= bull-sum 72.847)
   (> b-l 24.5)
   (<= b-u 101.5))
  (clojure.core/and
   (> b-r 2.939)
   (> bear-sum 95.703)
   (> bull-resistance 1.042)
   (> bear-sum 51.458)
   (> bear-support 2.667)
   (<= b-l 24.5)
   (<= b-u 101.5))
  (clojure.core/and
   (> bear-sum 114.493)
   (<= b-r 2.939)
   (> bear-sum 95.703)
   (> bull-resistance 1.042)
   (> bear-sum 51.458)
   (> bear-support 2.667)
   (<= b-l 24.5)
   (<= b-u 101.5))
  (clojure.core/and
   (> bear-volatility 27.412)
   (<= bull-upper 49.5)
   (> bull-volatility 21.326)
   (<= bear-sum 95.703)
   (> bull-resistance 1.042)
   (> bear-sum 51.458)
   (> bear-support 2.667)
   (<= b-l 24.5)
   (<= b-u 101.5))
  (clojure.core/and
   (> bull-volatility 23.803)
   (<= bull-volatility 24.965)
   (<= bear-volatility 27.412)
   (<= bull-upper 49.5)
   (> bull-volatility 21.326)
   (<= bear-sum 95.703)
   (> bull-resistance 1.042)
   (> bear-sum 51.458)
   (> bear-support 2.667)
   (<= b-l 24.5)
   (<= b-u 101.5))
  (clojure.core/and
   (> bear-sum 73.866)
   (<= bull-volatility 23.803)
   (<= bull-volatility 24.965)
   (<= bear-volatility 27.412)
   (<= bull-upper 49.5)
   (> bull-volatility 21.326)
   (<= bear-sum 95.703)
   (> bull-resistance 1.042)
   (> bear-sum 51.458)
   (> bear-support 2.667)
   (<= b-l 24.5)
   (<= b-u 101.5))
  (clojure.core/and
   (> bear-volatility 20.622)
   (> bear-lower 2.5)
   (<= bull-volatility 21.326)
   (<= bear-sum 95.703)
   (> bull-resistance 1.042)
   (> bear-sum 51.458)
   (> bear-support 2.667)
   (<= b-l 24.5)
   (<= b-u 101.5))
  (clojure.core/and
   (> bear-sum 81.586)
   (<= bear-volatility 20.622)
   (> bear-lower 2.5)
   (<= bull-volatility 21.326)
   (<= bear-sum 95.703)
   (> bull-resistance 1.042)
   (> bear-sum 51.458)
   (> bear-support 2.667)
   (<= b-l 24.5)
   (<= b-u 101.5))
  (clojure.core/and
   (> bear-volatility 19.725)
   (<= bear-sum 81.586)
   (<= bear-volatility 20.622)
   (> bear-lower 2.5)
   (<= bull-volatility 21.326)
   (<= bear-sum 95.703)
   (> bull-resistance 1.042)
   (> bear-sum 51.458)
   (> bear-support 2.667)
   (<= b-l 24.5)
   (<= b-u 101.5))
  (clojure.core/and
   (> bull-sum 64.371)
   (<= bear-volatility 19.725)
   (<= bear-sum 81.586)
   (<= bear-volatility 20.622)
   (> bear-lower 2.5)
   (<= bull-volatility 21.326)
   (<= bear-sum 95.703)
   (> bull-resistance 1.042)
   (> bear-sum 51.458)
   (> bear-support 2.667)
   (<= b-l 24.5)
   (<= b-u 101.5))
  (clojure.core/and
   (<= bull-sum 56.464)
   (<= bull-sum 64.371)
   (<= bear-volatility 19.725)
   (<= bear-sum 81.586)
   (<= bear-volatility 20.622)
   (> bear-lower 2.5)
   (<= bull-volatility 21.326)
   (<= bear-sum 95.703)
   (> bull-resistance 1.042)
   (> bear-sum 51.458)
   (> bear-support 2.667)
   (<= b-l 24.5)
   (<= b-u 101.5))
  (clojure.core/and
   (> bear-sum 58.471)
   (<= bull-sum 72.201)
   (<= bear-lower 2.5)
   (<= bull-volatility 21.326)
   (<= bear-sum 95.703)
   (> bull-resistance 1.042)
   (> bear-sum 51.458)
   (> bear-support 2.667)
   (<= b-l 24.5)
   (<= b-u 101.5))
  (clojure.core/and
   (<= bull-resistance 0.874)
   (<= bull-resistance 1.042)
   (> bear-sum 51.458)
   (> bear-support 2.667)
   (<= b-l 24.5)
   (<= b-u 101.5))
  (clojure.core/and (> bull-volatility 19.558) (<= bear-sum 51.458) (> bear-support 2.667) (<= b-l 24.5) (<= b-u 101.5))
  (clojure.core/and (> bull-upper 115.5) (> b-u 13.5) (> bear-lower 10.5) (<= bear-support 2.667) (<= b-l 24.5) (<= b-u 101.5))
  (clojure.core/and
   (<= bear-sum 65.296)
   (<= b-l 11.5)
   (<= bull-upper 55.5)
   (<= bear-volatility 26.733)
   (> b-s 1.044)
   (<= bull-upper 115.5)
   (> b-u 13.5)
   (> bear-lower 10.5)
   (<= bear-support 2.667)
   (<= b-l 24.5)
   (<= b-u 101.5))
  (clojure.core/and
   (<= b-s 1.044)
   (<= bull-upper 115.5)
   (> b-u 13.5)
   (> bear-lower 10.5)
   (<= bear-support 2.667)
   (<= b-l 24.5)
   (<= b-u 101.5))
  (clojure.core/and
   (> bear-support 2.411)
   (> bear-support 1.295)
   (<= b-u 13.5)
   (> bear-lower 10.5)
   (<= bear-support 2.667)
   (<= b-l 24.5)
   (<= b-u 101.5))
  (clojure.core/and
   (<= bear-sum 62.16)
   (> bear-support 1.71)
   (<= bear-support 2.411)
   (> bear-support 1.295)
   (<= b-u 13.5)
   (> bear-lower 10.5)
   (<= bear-support 2.667)
   (<= b-l 24.5)
   (<= b-u 101.5))
  (clojure.core/and
   (> bear-support 1.583)
   (<= bear-support 1.71)
   (<= bear-support 2.411)
   (> bear-support 1.295)
   (<= b-u 13.5)
   (> bear-lower 10.5)
   (<= bear-support 2.667)
   (<= b-l 24.5)
   (<= b-u 101.5))
  (clojure.core/and
   (<= bear-support 1.295)
   (<= b-u 13.5)
   (> bear-lower 10.5)
   (<= bear-support 2.667)
   (<= b-l 24.5)
   (<= b-u 101.5))
  (clojure.core/and
   (> bull-upper 66.5)
   (> b-u 9.5)
   (> bear-sum 74.525)
   (> bull-sum 68.586)
   (<= b-s 2.528)
   (> bull-upper 27.5)
   (<= bear-lower 10.5)
   (<= bear-support 2.667)
   (<= b-l 24.5)
   (<= b-u 101.5))
  (clojure.core/and
   (<= bear-sum 74.525)
   (> bull-sum 68.586)
   (<= b-s 2.528)
   (> bull-upper 27.5)
   (<= bear-lower 10.5)
   (<= bear-support 2.667)
   (<= b-l 24.5)
   (<= b-u 101.5))
  (clojure.core/and
   (<= bear-lower 1.5)
   (<= bull-sum 68.586)
   (<= b-s 2.528)
   (> bull-upper 27.5)
   (<= bear-lower 10.5)
   (<= bear-support 2.667)
   (<= b-l 24.5)
   (<= b-u 101.5))
  (clojure.core/and
   (> bull-sum 78.173)
   (> bull-volatility 20.512)
   (<= bull-upper 27.5)
   (<= bear-lower 10.5)
   (<= bear-support 2.667)
   (<= b-l 24.5)
   (<= b-u 101.5))
  (clojure.core/and
   (> b-u 15.5)
   (> b-l 5.5)
   (<= bear-sum 79.007)
   (<= bull-volatility 20.512)
   (<= bull-upper 27.5)
   (<= bear-lower 10.5)
   (<= bear-support 2.667)
   (<= b-l 24.5)
   (<= b-u 101.5))
  (clojure.core/and
   (<= b-l 5.5)
   (<= bear-sum 79.007)
   (<= bull-volatility 20.512)
   (<= bull-upper 27.5)
   (<= bear-lower 10.5)
   (<= bear-support 2.667)
   (<= b-l 24.5)
   (<= b-u 101.5)))))

(defn sell-ruleset-result [maxt mint b-u b-l b-r b-s]
  (clojure.core/and
 (clojure.core/and
  (clojure.core/not (clojure.core/and (> b-u 1016) (> b-u 70.5)))
  (clojure.core/not
   (clojure.core/and (> b-u 434.5) (<= b-r 2.253) (> b-l 92.5) (<= b-l 658.5) (<= b-u 1016) (> b-u 70.5)))
  (clojure.core/not
   (clojure.core/and
    (> b-u 196.5)
    (<= b-u 434.5)
    (<= b-r 2.253)
    (> b-l 92.5)
    (<= b-l 658.5)
    (<= b-u 1016)
    (> b-u 70.5)))
  (clojure.core/not
   (clojure.core/and
    (<= b-r 2.507)
    (> b-s 2.662)
    (> b-s 2.537)
    (> b-u 84.5)
    (> b-s 2.093)
    (<= b-l 92.5)
    (<= b-l 658.5)
    (<= b-u 1016)
    (> b-u 70.5)))
  (clojure.core/not
   (clojure.core/and
    (<= b-r 2.847)
    (<= b-s 2.537)
    (> b-u 84.5)
    (> b-s 2.093)
    (<= b-l 92.5)
    (<= b-l 658.5)
    (<= b-u 1016)
    (> b-u 70.5)))
  (clojure.core/not
   (clojure.core/and (<= b-u 84.5) (> b-s 2.093) (<= b-l 92.5) (<= b-l 658.5) (<= b-u 1016) (> b-u 70.5)))
  (clojure.core/not
   (clojure.core/and (<= b-s 2.093) (<= b-l 92.5) (<= b-l 658.5) (<= b-u 1016) (> b-u 70.5)))
  (clojure.core/not (clojure.core/and (<= b-u 70.5))))
 (clojure.core/or
  (clojure.core/and (> b-l 658.5) (<= b-u 1016) (> b-u 70.5))
  (clojure.core/and (> b-r 2.253) (> b-l 92.5) (<= b-l 658.5) (<= b-u 1016) (> b-u 70.5))
  (clojure.core/and
   (<= b-u 196.5)
   (<= b-u 434.5)
   (<= b-r 2.253)
   (> b-l 92.5)
   (<= b-l 658.5)
   (<= b-u 1016)
   (> b-u 70.5))
  (clojure.core/and
   (> b-r 2.507)
   (> b-s 2.662)
   (> b-s 2.537)
   (> b-u 84.5)
   (> b-s 2.093)
   (<= b-l 92.5)
   (<= b-l 658.5)
   (<= b-u 1016)
   (> b-u 70.5))
  (clojure.core/and
   (<= b-s 2.662)
   (> b-s 2.537)
   (> b-u 84.5)
   (> b-s 2.093)
   (<= b-l 92.5)
   (<= b-l 658.5)
   (<= b-u 1016)
   (> b-u 70.5))
  (clojure.core/and
   (> b-r 2.847)
   (<= b-s 2.537)
   (> b-u 84.5)
   (> b-s 2.093)
   (<= b-l 92.5)
   (<= b-l 658.5)
   (<= b-u 1016)
   (> b-u 70.5)))))

(defn auto-trade [instrument granularity maxt mint]
  (try
    (let [unscaled-candles (let [r (http/get (str "https://api-fxtrade.oanda.com/v1/candles?instrument=" (name instrument) "&count=700&granularity=" (name granularity) "&dailyAlignment=0&candleFormat=bidask&alignmentTimezone=America%2FNew_York")
                                             {:headers {"X-Accept-Datetime-Format" "UNIX"}})]
                             (get (json/read-str (get @r :body)) "candles"))
          {candles :scaled
           mx :max
           mn :min} (scale-candles unscaled-candles)
          limit 700
          last-unscaled-candle (last unscaled-candles)
          last-candle (last candles)
          bid-close (int (Math/round (* (get last-candle "closeBid") 100000)))
          ask-close (int (Math/round (* (get last-candle "closeAsk") 100000)))
          unscaled-bid-close (int (Math/round (* (get last-unscaled-candle "closeBid") 100000)))
          unscaled-ask-close (int (Math/round (* (get last-unscaled-candle "closeAsk") 100000)))
          spread (* (Math/abs (- bid-close ask-close)) 10)
          unscaled-spread (* (Math/abs (- unscaled-bid-close unscaled-ask-close)) 10)
          difs (diffs-oanda candles)
          bull-fibos (scale-fibos
                      (format-fibos
                       (calc-all-fibos (map vector
                                            (difs :bulls)))))
          bear-fibos (scale-fibos
                      (format-fibos
                       (calc-all-fibos (map vector
                                            (difs :bears)))))
          unscaled-pivot (int (/ (+ (* (get last-unscaled-candle "closeBid") 1000000)
                                    (* (get last-unscaled-candle "closeAsk") 1000000))
                                 2))
          pivot (int (/ (+ (* (get last-candle "closeBid") 1000000)
                           (* (get last-candle "closeAsk") 1000000))
                        2))
          time (Long/parseLong (get last-candle "time"))
          [bull-mx bull-mn] (nearest-resistances bull-fibos pivot
                                                 :max-threshold maxt
                                                 :min-threshold mint
                                                 )
          [bear-mx bear-mn] (nearest-resistances bear-fibos pivot
                                                 :max-threshold maxt
                                                 :min-threshold mint
                                                 )
          bear-resistance (second bear-mx)
          bear-support (second bear-mn)
          bull-resistance (second bull-mx)
          bull-support (second bull-mn)
          bear-upper (if bear-mx (- (first bear-mx) pivot) nil)
          bear-lower (if bear-mn (- pivot (first bear-mn)) nil)
          bull-upper (if bull-mx (- (first bull-mx) pivot) nil)
          bull-lower (if bull-mn (- pivot (first bull-mn)) nil)]
      ;;(println ".")
      (if (and bull-lower bear-upper
               (not (and
                     (buy-ruleset-result maxt mint bear-upper bear-upper bear-resistance bull-support)
                     (sell-ruleset-result maxt mint bull-lower bull-lower bear-resistance bull-support)))
               )
        (do
          (if (and
               ;; comprar
               (buy-ruleset-result maxt mint bear-upper bear-upper bear-resistance bull-support)
               )
            (let [descaled-bear-upper (- (int (* (second ((scl-auto-trade
                                                           [1110000 (+ bear-upper pivot) 1120000]
                                                           mn mx) :scaled))
                                                 1000000))
                                         unscaled-pivot)
                  descaled-bull-lower (- unscaled-pivot
                                         (int (* (second ((scl-auto-trade
                                                           [1110000 (- pivot bull-lower) 1120000]
                                                           mn mx) :scaled))
                                                 1000000))
                                         )]
              (println (str "BUY ORDER | " "Upper: " descaled-bear-upper ", Lower: " descaled-bull-lower
                            ", Resistance: " bear-resistance ", Support: " bull-support))
              (buy unscaled-bid-close descaled-bear-upper descaled-bull-lower unscaled-spread)))

          (if (and
               ;; vender
               (sell-ruleset-result maxt mint bull-lower bull-lower bear-resistance bull-support)
               )
            (do
              (let [descaled-bear-upper (- (int (* (second ((scl-auto-trade
                                                             [1110000 (+ bear-upper pivot) 1120000]
                                                             mn mx) :scaled))
                                                   1000000))
                                           unscaled-pivot)
                    descaled-bull-lower (- unscaled-pivot
                                           (int (* (second ((scl-auto-trade
                                                             [1110000 (- pivot bull-lower) 1120000]
                                                             mn mx) :scaled))
                                                   1000000))
                                           )]
                (println (str "SELL ORDER | " "Upper: " descaled-bear-upper ", Lower: " descaled-bull-lower
                              ", Resistance: " bear-resistance ", Support: " bull-support))
                (sell unscaled-ask-close descaled-bull-lower descaled-bear-upper unscaled-spread)))
            ))))
    (catch Exception e (println "Caught Exception: " (.getMessage e)))))

(defn get-ig-pairs
  "Receives a map which contains what currencies and what timeframes are desired.
  Returns the prices for those currencies and timeframes in a map."
  [pairs]
  (let [instruments (keys pairs)]
    (into {}
          (map (fn [instrument]
                 {instrument
                  (into {} (map (fn [granularity]
                                  (Thread/sleep 100)
                                  (let [r (http/get (str "https://api-fxtrade.oanda.com/v1/candles?instrument=" (name instrument) "&count=500&granularity=" (name granularity) "&dailyAlignment=0&candleFormat=bidask&alignmentTimezone=America%2FNew_York")
                                                    {:headers {"X-Accept-Datetime-Format" "UNIX"}})]
                                    {granularity (get (json/read-str (get @r :body)) "candles")}))
                                (pairs instrument)))}
                 )
               instruments))))

;;(ig-pairs {:EUR_USD [:M1 :M5] :GBP_USD [:M10 :M15]})

(defn scale-ig-pairs
  "Scales the prices of the ig-pairs. Works with function (get-ig-pairs)"
  [pairs]
  (let [instruments (keys pairs)]
    (into {}
          (map (fn [instrument]
                 {instrument
                  (into {} (let [granularities (keys (pairs instrument))]
                             (map (fn [granularity]
                                    {granularity (scale-candles
                                                  (get-in pairs [instrument granularity]))}) granularities)
                             ))}) instruments))))

;;(scale-ig-pairs (ig-pairs {:EUR_USD [:M1 :M5] :GBP_USD [:M10 :M15]}))

(defn win?
  "Only trades when no other trade was made [DISABLED]"
  [order candles lst-trade-time]
  (let [type (first order)
        tp (if (= type :buy)
             (float (/ (+ (second order) (Math/round (float (/ (nth order 2) 10)))) 100000))
             (float (/ (- (second order) (Math/round (float (/ (nth order 2) 10)))) 100000)))
        sl (if (= type :buy)
             (float (/ (- (second order) (Math/round (float (/ (+ (nth order 3) (nth order 4)) 10)))) 100000))
             (float (/ (+ (second order) (Math/round (float (/ (+ (nth order 3) (nth order 4)) 10)))) 100000)))
        spread (nth order 4)
        ]
    (if (= type :buy)
      (let [fst (fnd-fst (fn [candle]
                           (or 
                            (<= (get candle "lowBid") sl)
                            (> (get candle "highBid") tp))) candles)]
        
        (when (and (get fst "time")
                   ;; (> (last order)
                   ;;    lst-trade-time)
                   )
          (if (<= (get fst "lowBid") sl)
            (do
              [(* -1 (+ (nth order 3) spread)) (Long/parseLong (get fst "time"))])
            (do
              [(- (nth order 2) spread) (Long/parseLong (get fst "time"))])
            )))
      (let [fst (fnd-fst (fn [candle]
                           (or 
                            (<= (get candle "lowAsk") tp)
                            (> (get candle "highAsk") sl))) candles)]
        (if (and (get fst "time")
                 ;; (> (last order)
                 ;;    lst-trade-time)
                 )
          (if (>= (get fst "highAsk") sl)
            (do
              [(* -1 (+ (nth order 3) spread)) (Long/parseLong (get fst "time"))])
            (do
              [(- (nth order 2) spread) (Long/parseLong (get fst "time"))])
            ))))))

;;Tue Oct 25  15:24:21
;; Todos los experimentos a partir de aquí son en órdenes de venta exclusivamente y con maxt 2.0 y mint 2.0.
;; M15 EURUSD Optimized
;; H1 Testing
;; Tue Oct 25  15:51:42
;; H1 Optimized
;; M30 Testing - Win
;; M5 Testing - Lose
;; M15
;; Tue Oct 25  16:04:23
;; Testing 4000 train, 1000 test
;; H1 Optimized - Success
;; Trained with H1 EUR_USD, Tested GBP_USD
;; Tue Oct 25  16:26:56
;; Se debe entrenar sin restricciones en si hay órdenes abiertas
;; Tue Oct 25  17:00:57
;; Sospechas de que no funciona siempre un modelo, solo las primeras N velas después. Se usó M1
;; Probar si es porque fue M1. Se probará con H1
;; Recordatorio: El cambio más grande que se ha hecho es que se pruebe sin restricciones en si hay órdenes abiertas.
;; Falló también con H1.
;; Prueba con 3500 entrenamiento, 1500 prueba. - Success, pérdida de solo 0.8
;; Tue Oct 25  17:15:55
;; Entrenamiento con 3500, prueba con 1500 pero con restricción en órdenes abiertas. Mejoró con ganancia 1.32
;; Tue Oct 25  17:18:04
;; Entrenamiento 3500 GBP_USD H1, Prueba 1500 EUR_USD M30 - Falló, pérdida de 29.21
;; Entrenamiento 3500 EUR_USD H1, Prueba 1500 EUR_USD M30 - Falló. Sospecha de pocos datos de prueba.
;; Experimento anterior, pero probando con 5000 EUR_USD M30. Más o menos. Pérdidas enormes.
;; Tue Oct 25  17:44:56
;; Buscar formas de ver si una serie de tiempo es similar a otra.
;; Tue Oct 25  18:11:58
;; Se desactivó restricción órdenes abiertas (ROA)
;; Entrenamiento 3500 EUR_USD M30, Prueba 1500 EUR_USD M30 - Salen pocos resultados
;; Se activó ROA de nuevo
;; Tue Oct 25  19:51:16
;; Probando generar más reglas en RapidMiner para que sea más holgado el algoritmo (aunque la intuición dice lo contrario)
;; Tue Oct 25  23:30:29
;; Generar más reglas funciona para crear más órdenes de compra o venta.
;; Se debe probar si el tener más reglas va a beneficiar el profit o no.
;; En Train 4000, Prueba 1000 EUR_USD, con pocas reglas obtuvimos -11.21. Con más reglas obtuvimos más intercambios pero peores resultados (mucho peores).
;; Probando un limit más bajo (de 200 a 20) - Fail EURUSD M30
;; Probando un limit más grande (500) - EURUSD M30 - Funcionó EURUSD M30, más o menos reglas
;; Modelo anterior se probó con M5, las 5000 velas - Fail. Sospecha de que un modelo exitoso en una serie de tiempo no funciona para otra serie de tiempo. Talvez con series de tiempo similares funcione.
;; Probando con EURUSD S5, Train:4000, Test:1000. Continúa con limit 500. - Fail. Sospecha de que en timeframes pequeños es inestable.
;; Probando con EURUSD H1, Train:4000, Test:1000. Continúa con limit 500. - Bien.
;; Intenté obtener precios de USD_EUR (al revés). No funciona.
;; Probando con GBPUSD H1, Train:4000, Test:1000. Continúa con limit 500. - Falló. Debe salir mejor en el entrenamiento o no funciona en las pruebas. Sospecha de que es prioritario que salga bien en las últimas velas.
;; Wed Oct 26  00:40:38
;; Intentando experimento anterior pero con más reglas. Bien. Sospecha de que se tienen que usar más reglas hasta que salga bien entrenamiento (y talvez que salgan bien las últimas) para que salga bien las pruebas.
;;Wed Oct 26  00:50:16
;; Hasta el momento han salido bien EURUSD y GBPUSD H1 4000:1000
;; En USDCHF el tener pocas reglas en entrenamiento hizo que en pruebas no obtuvieramos ninguna orden.
;; Se incrementó el número de reglas en USDCHF y las últimas velas son WIN. - Fail. Pero no se predijeron todos en entrenamiento (no creo que esta sea la razón, ya que las últimas velas fueron predichas). Algo sospechoso fue que sin ninguna regla estaba ganando (aunque en menor medida también lo hizo GBPUSD)
;; Falló USDCHF
;; USD_JPY con pocas reglas no intercambió en prueba. Con más reglas intercambió pero falló. Fail.
;; Wed Oct 26  01:38:53
;; Sospecha de razones culturales. Por ejemplo, talvez los japoneses no perciben tanto la proporción áurea.
;; Otra sospecha poco probable es que USD debe estarse vendiendo (por ejemplo, EUR_USD, GBP_USD).
;; Otra sospecha poco probable es que si se está vendiendo el USD, se pueden hacer órdenes de venta. Si se está comprando el USD (por ejemplo, USD_CHF), se pueden hacer órdenes de compra. Aunque esto falla ya que se obtuvieron órdenes de compra exitosas en EURUSD y creo que GBPUSD.
;; Probando con AUDUSD H1 4000:1000. Muy bien (46.15 de ganancia).
;; Sospecha de que más bien son los spreads altos.
;; Probando con USDCAD H1 4000:1000. Fail. Se intentó con pocas y muchas reglas. Falló en ambos. Se aumenta sospecha de que se deben intercambiar solo aquellos en los que se venda el dólar.
;; Probando con USDMXN H1 4000:1000. Muy bien. Esto debilita la teoría de vender en ___USD.
;; Probando con NZDUSD H1 4000:1000. Con pocas y con más o menos de reglas no hizo casi intercambios. Cuando puse el máximo de reglas ganó.
;; Sospecha de que simplemente van a haber ciertos pairs que no son buenos. Otra posibilidad es que ciertos pairs funcionan mejor con otros maxt y mint.
;; Wed Oct 26  03:09:02
;; Ganamos: EURUSD, GBPUSD, AUDUSD, USDMXN, NZDUSD
;; Fallaron: USDCHF, USDJPY, USDCAD
;; Wed Oct 26  11:48:58
;; Pruebas con M15. maxt=2.0, mint=2.0. limit=500.
;; Probando con EURUSD M15 4000:1000. Muy bien. Se ganaron todas con +16.45
;; Probando con GBPUSD M15 4000:1000. Mal. (?) Con pocas o más o menos reglas no intercambió. Con muchas reglas salió mal.
;; Probando con AUDUSD M15 4000:1000. Muy bien. Terminó con 37.63.
;; Probando con USDMXN M15 4000:1000. No intercambió ni una vez, aún con muchas reglas.
;; Sospecha de que se necesitan timeframes altos.
;; Probando con NZDUSD M15 4000:1000. Ganó, pero sólo una orden, con pocas y muchas reglas.
;; Probando con USDCHF M15 4000:1000. Mal.
;; X-Validation
;; EURUSD M15. Muy bien. Accuracy > 70% y Kappa > 0.4
;; Thu Oct 27  14:06:56
;; EURUSD M15, pero SELL
;;
;;
;; changelog

;;(count candles)

(comment
  (def volatility
    (average
     (map (fn [candle]
            (Math/abs
             (- (* (get candle "highBid") 1000000)
                (* (get candle "lowBid") 1000000))))
          candles))))

(defn rapidminer-rules-prune [rules]
  (clojure.string/join "\n"
                       (filter (fn [rule]
                                 (and (not (clojure.string/includes? rule "LOSE"))
                                      (or (clojure.string/includes? rule "(0 ")
                                          (clojure.string/includes? rule " 0)"))))
                               (clojure.string/split rules #"\n"))))

(defn rapidminer-rules [rules]
  `(and ~@(map (fn [rule]
                 (if (neg? (first (read-string (clojure.string/replace (last rule) #"∞" "1"))))
                   `(not (and ~@(map (fn [clause]
                                       (let [clause (clojure.string/split clause #" ")]
                                         `(~(read-string (clojure.string/replace
                                                          (nth clause 1)
                                                          #"≤" "<="))
                                           ~(read-string (nth clause 0))
                                           ~(read-string (nth clause 2))))
                                       )
                                     (rest (reverse rule)))))
                   `(and ~@(map (fn [clause]
                                  (let [clause (clojure.string/split clause #" ")]
                                    `(~(read-string (clojure.string/replace
                                                     (nth clause 1)
                                                     #"≤" "<="))
                                      ~(read-string (nth clause 0))
                                      ~(read-string (nth clause 2))))
                                  )
                                (rest (reverse rule))))))
               (sort-by (fn [rule]
                          (first (read-string (clojure.string/replace (last rule) #"∞" "1"))))
                        <
                        (map (fn [s]
                               (clojure.string/split s #"( and )|( then range\d+ )"))
                             (map clojure.string/trim (clojure.string/split
                                                       (clojure.string/replace
                                                        (clojure.string/replace rules
                                                                                #"\(.+\)" "")
                                                        #"if " "")
                                                       #"\n")))))))

(defn rapidminer-rules
  "This version works for polynomial conclusions."
  [rules]
  (let [rules ;;(rapidminer-rules-prune rules)
        rules
        ]
      `(and ~@(map
           (fn [ruleset]
             (if (= (first (first ruleset)) (first '(clojure.core/and)))
               `(or ~@ruleset)
               `(and ~@ruleset))
             )
           (partition-by
           first
           (map (fn [rule]
                  (if (= (last rule) "LOSE")
                    `(not (and ~@(map (fn [clause]
                                        (let [clause (clojure.string/split clause #" ")]
                                          `(~(read-string (clojure.string/replace
                                                           (nth clause 1)
                                                           #"≤" "<="))
                                            ~(read-string (nth clause 0))
                                            ~(read-string (nth clause 2))))
                                        )
                                      (rest (reverse rule)))))
                    `(and ~@(map (fn [clause]
                                   (let [clause (clojure.string/split clause #" ")]
                                     `(~(read-string (clojure.string/replace
                                                      (nth clause 1)
                                                      #"≤" "<="))
                                       ~(read-string (nth clause 0))
                                       ~(read-string (nth clause 2))))
                                   )
                                 (rest (reverse rule))))))
                (sort-by last compare
                         (map (fn [s]
                                (clojure.string/split s #"( and )|( then )"))
                              (map clojure.string/trim (clojure.string/split
                                                        (clojure.string/replace
                                                         (clojure.string/replace rules
                                                                                 #"\(.+\)" "")
                                                         #"if " "")
                                                        #"\n"))))))))))

(comment
  (let [instrument "EUR_USD"
        granularity "S15"
        start (tc/to-long (time/date-time 2007 9 6 22))
        end (tc/to-long (time/date-time 2007 9 8 22))]
    (def candles (let [r (http/get (str "https://api-fxtrade.oanda.com/v1/candles?instrument=" instrument "&granularity=" granularity "&start=" start "&end=" end "&dailyAlignment=0&candleFormat=bidask&alignmentTimezone=America%2FNew_York")
                                   {:headers {"X-Accept-Datetime-Format" "UNIX"}}
                                   )]
                   (get (json/read-str (get @r :body)) "candles"))))
  )

(comment
  (let [instrument "EUR_USD"
        granularity "M1"]
    (def candles (let [r (http/get (str "https://api-fxtrade.oanda.com/v1/candles?instrument=" instrument "&count=5000&granularity=" granularity "&dailyAlignment=0&candleFormat=bidask&alignmentTimezone=America%2FNew_York")
                                   {:headers {"X-Accept-Datetime-Format" "UNIX"}})]
                   (get (json/read-str (get @r :body)) "candles")))))

(defn get-candles
  "How many days of candles. Retrieved by making multiple calls. Results are concatenated."
  [n-times instrument]
  (loop [n-times n-times
         result []]
    (if (pos? n-times)
      (recur (dec n-times)
             (into result
                   (let [;;instrument "EUR_USD"
                         instrument (name instrument)
                         granularity "M15"
                         start (tc/to-long (time/minus (time/now)
                                                       (time/days (* n-times 52))
                                                       ))
                         
                         end (tc/to-long (time/minus (time/now)
                                                     (time/days (- (* n-times 52) 52))
                                                     ))]
                     (Thread/sleep 100)
                     (let [r (http/get (str "https://api-fxtrade.oanda.com/v1/candles?instrument=" instrument "&granularity=" granularity "&start=" start "&end=" end "&dailyAlignment=0&candleFormat=bidask&alignmentTimezone=America%2FNew_York")
                                       {:headers {"X-Accept-Datetime-Format" "UNIX"}}
                                       )]
                       (get (json/read-str (get @r :body)) "candles")))))
      result)
    ))

(int (/ 5000 (/ 1440        15)))

;;(def raw-candles (get-candles 20))
;;(def raw-candles (get-candles 60))
;;(def raw-candles (get-candles 1 :GBP_USD))

;;(count raw-candles)

(comment
  (def scaled-candles (scale-candles raw-candles :from 1.03395 :to 1.51445))
  (def scaled-candles (scale-candles raw-candles :from 1.16446 :to 1.35357))
  (count (scaled-candles :scaled))
  (scaled-candles :scaled)
  (second scaled-candles)
  (last scaled-candles)
  )

;;(count candles)

(comment
  (dorun (map
          (fn [candle]
            (println (int (Math/round (* (get candle "lowAsk") 100000)))))
          (subvec candles 0 7000))))



(defn mem [elt vctr & {:keys [n]
                       :or {n (rand-int-range 4 4)}}]
  ;; mejores resultados con n=4
  (if (< (count vctr) n)
    (into [elt] vctr)
    (conj (reverse (rest (reverse vctr))) elt)))

(defn mem [elt vctr & {:keys [n]
                       :or {n (rand-int-range 15 15)}}]
  ;; mejores resultados con n=4
  (if (< (count vctr) n)
    (into [elt] vctr)
    (conj (take n vctr) elt)))

(defn trade-mem-weight [vctr]
  (let [buys (filter (fn [elt]
                       (= (first elt) :BUY)) vctr)
        sells (filter (fn [elt]
                        (= (first elt) :SELL)) vctr)
        buy-wins (filter (fn [elt]
                           (= (second elt) :WIN))
                         buys)
        sell-wins (filter (fn [elt]
                            (= (second elt) :WIN))
                          sells)]
    {:BUY (if (> (count buys) 0)
            (+ 1 (/ (count buy-wins) (count buys)))
            1)
     :SELL (if (> (count sells) 0)
             (+ 1 (/ (count sell-wins) (count sells)))
             1)}))

;;(trade-mem-weight [[:BUY :WIN] [:BUY :LOSE] [:BUY :LOSE] [:BUY :LOSE] [:SELL :WIN]])

;; (reductions + (map (fn [trade]
;;                      (int (if (> (nth trade 2) (nth trade 3))
;;                             (* (/ (nth trade 3)
;;                                   (nth trade 2))
;;                                (first (last trade)))
;;                             (* (/ (nth trade 2)
;;                                   (nth trade 3))
;;                                (first (last trade))))))
;;                    results))

(defn cumulative-profit [current-trade last-trades]
  (Math/round (float (/ (+
                         (first (last current-trade))
                         (if (empty? last-trades)
                           0
                           (reduce + (map (fn [trade]
                                            (first (last trade)))
                                          last-trades))))
                        100))))

(defn weighted-average [lst]
  (if (empty? lst)
    0
    (average (map * (reverse (map inc (range (count lst)))) lst))))

(defn average-discard [lst]
  (let [lst (sort lst)
        percent (Math/round (* 0.10 (count lst)))]
    (average (drop percent (drop-last percent lst)))))

(comment
  (def candles (subvec (scaled-candles :scaled) 0))
  )

(defn general-direction [lst]
  (let [lst (reverse lst)]
    (weighted-average (reverse (map (fn [elt1 elt2]
                                      (- elt1 elt2)) lst (rest lst))))))

(defn general-direction [lst & {:keys [n]
                                :or {n (count lst)}}]
  (let [lst (reverse (take n lst))]
    (weighted-average (reverse (map (fn [elt1 elt2]
                                      (Math/abs (- elt1 elt2))) lst (rest lst))))))

(defn general-direction [lst & {:keys [n]
                                :or {n (count lst)}}]
  (let [lst (reverse (take n lst))]
    (weighted-average (reverse (map (fn [elt1 elt2]
                                      (- elt1 elt2)) lst (rest lst))))))

;;192.168.1.41
;;187.190.246.96
;;36773

(defmacro plet [bindings & forms]
  (let [pairs (partition 2 bindings)
        names (map first pairs)
        vals (map second pairs)]
    `(let [[~@names] (pvalues ~@vals)] ~@forms)))

;;TODO
;; sacar general-direction de partitions e intercambiar cuando coincidan en direccion

;; bulls and bears
(comment
  ;;aqui
  (def results-gbpusd
    (do
      ;;(def candles (subvec (scaled-candles :scaled) (rand-int (count (scaled-candles :scaled)))))
      (let [random? false
            repeatedly-n 5]
        (loop [candles (if random?
                         (subvec (scaled-candles :scaled) (rand-int-range 0 (- (count (scaled-candles :scaled)) 5000)))
                         (subvec (scaled-candles :scaled) 0 10000))
               trades []
               index 0             
               last-lost nil
               lst-trade-time 0
               last-results []
               last-differences []
               ;; last-bull-mx [(rand-int-range -100 100)]
               ;; last-bear-mx [(rand-int-range -100 100)]
               ;; last-bull-mn [(rand-int-range -100 100)]
               ;; last-bear-mn [(rand-int-range -100 100)]
               ;; last-bull-upper [(rand-int-range -100 100)]
               ;; last-bull-lower [(rand-int-range -100 100)]
               ;; last-bear-upper [(rand-int-range -100 100)]
               ;; last-bear-lower [(rand-int-range -100 100)]
               last-mx [(rand-int-range -100 100)]
               last-mn [(rand-int-range -100 100)]
               ]
          ;; optimo es 1000
          (let [limit (rand-int-range 2000 2000)
                percentage 1
                sub-candles (subvec candles 0 limit)
                last-candle (last sub-candles)
                n-pips (* 10 (rand-int-range 150 301))
                ;; n-pips (Math/round (* 1000000 (Math/abs (- (get last-candle "highBid")
                ;;                                            (get last-candle "lowBid")))))
                
                ;; n-pips (* 1 (if (= index 0)
                ;;               1000
                ;;               ;; aquí era average en lugar de reduce +
                ;;               (let [res (Math/round (* 1000000 (average (map #(Math/abs %) (take-last 2 last-differences)))))
                ;;                     ;; res (Math/round (* 1000000 (Math/abs (- (first (take-last 3 last-differences)) (last (take-last 10 last-differences))))))
                ;;                     ]
                ;;                 ;;(println (* 2 res))
                ;;                 (Math/round (* 2.618 res))
                ;;                 )))
                
                ;;n-pips (dbg (Math/round (float (* 10000 (Math/abs (general-direction last-mx))))))
                
                trend (- (get last-candle "closeBid")
                         (get (first sub-candles) "closeBid"))
                time (Long/parseLong (get last-candle "time"))]
            (if (or false
                    (> time
                       lst-trade-time))
              (let [maxt 0
                    mint 0
                    lastlast-candle (second (reverse sub-candles))
                    bid-close (int (Math/round (* (get last-candle "closeBid") 100000)))
                    ask-close (int (Math/round (* (get last-candle "closeAsk") 100000)))
                    ;;spread (* (Math/abs (- bid-close ask-close)) 10)
                    spread 0
                    difs (diffs-oanda sub-candles)]
                (plet
                 [bull-fibos (scale-fibos
                              (format-fibos
                               (calc-all-fibos (map vector
                                                    (difs :bulls)))))
                  bear-fibos (scale-fibos
                              (format-fibos
                               (calc-all-fibos (map vector
                                                    (difs :bears)))))
                  all-fibos (scale-fibos
                             (format-fibos
                              (calc-all-fibos (map vector
                                                   (into (difs :bulls) (difs :bears))))))
                  pivot (int (/ (+ (* (get last-candle "closeBid") 1000000)
                                   (* (get last-candle "closeAsk") 1000000))
                                2))]
                 (let
                     ;; [bull-mx bull-mn bull-mx-subset bull-mn-subset] (nearest-resistances
                     ;;                                                  bull-fibos pivot
                     ;;                                                  ;;(rand-int-range n-pips n-pips)
                     ;;                                                  ;;:max-threshold maxt
                     ;;                                                  ;;:min-threshold mint
                     ;;                                                  )
                     ;; [bear-mx bear-mn bear-mx-subset bear-mn-subset] (nearest-resistances
                     ;;                                                  bear-fibos pivot
                     ;;                                                  ;;(rand-int-range n-pips n-pips)
                     ;;                                                  ;;:max-threshold maxt
                     ;;                                                  ;;:min-threshold mint
                     ;;                                                  )
                     [[mx mn mx-subset mn-subset] (nearest-resistances
                                                   all-fibos pivot
                                                   (rand-int-range n-pips n-pips)
                                                   ;;:max-threshold maxt
                                                   ;;:min-threshold mint
                                                   )
                      
                      ;; bear-resistance (second bear-mx)
                      ;; bear-support (second bear-mn)
                      ;; bull-resistance (second bull-mx)
                      ;; bull-support (second bull-mn)
                      ;; bear-upper-price (first bear-mx)
                      ;; bear-upper (if bear-mx (- (first bear-mx) pivot) nil)
                      ;; bull-lower-price (first bull-mn)
                      ;; bull-lower (if bull-mn (- pivot (first bull-mn)) nil)
                      ;; bear-lower (if bear-mn (- pivot (first bear-mn)) nil) ;; bear-lower
                      ;; bull-upper (if bull-mx (- (first bull-mx) pivot) nil) ;; bull-upper

                      lower (if mn (- pivot (first mn)) nil)
                      upper (if mx (- (first mx) pivot) nil)
                      
                      ;; bear-volatility (Math/abs (average (map second (difs :bears))))
                      ;; bull-volatility (Math/abs (average (map second (difs :bulls))))
                      ;;bear-sum (reduce + (map second bear-fibos))
                      ;;bull-mx-sum (count (filter #(> % 0) (map second bull-mx-subset)))
                      ;;bull-mx-sum (count bull-mx-subset)
                      ;;bull-mn-count (count (filter #(> % 0) (map second bull-mn-subset)))
                      ;; bull-mn-sum (average (reverse (map second bull-mn-subset)))
                      ;; bull-mx-sum (average (map second bull-mx-subset))
                      ;;bull-mn-sum (count bull-mn-subset)
                      ;;bear-mx-count (count (filter #(> % 0) (map second bear-mx-subset)))
                      ;; bear-mx-sum (average (map second bear-mx-subset))
                      ;; bear-mn-sum (average (reverse (map second bear-mn-subset)))

                      mx-sum (average-discard (reverse (map second mx-subset)))
                      mn-sum (average-discard (map second mn-subset))
                      
                      ;;bear-mx-sum (count bear-mx-subset)
                      ;;bear-mn-sum (count (filter #(> % 0) (map second bear-mn-subset)))
                      ;;bear-mn-sum (count bear-mn-subset)
                      ;;bull-sum (reduce + (map second bull-fibos))
                      ;;bull-sum (/ bull-sum (count (filter #(> % 0) (map second bull-fibos))))
                      ]
                   ;;(dbg [bull-upper bear-upper upper])
                   ;;(dbg (* 10000 (average (map #(Math/abs %) (take-last 50 last-differences)))))
                   ;;(dbg (* 1000000 (average (map #(Math/abs %) (take-last 50 last-differences)))))
                   (if (< (dec (count candles)) limit)
                     trades
                     (if (and ;; bull-lower bear-upper
                          upper lower
                          (= lower n-pips)
                          (= upper n-pips)

                          ;; (<= upper 4000)
                          ;; (<= lower 4000)
                          (>= upper 1000)
                          (>= lower 1000)
                          
                          )
                       (do
                         (if (and
                              ;; comprar
                              true

                              ;; (> upper spread)
                              ;; (> upper lower)
                              ;;(> mx-sum mn-sum)

                              ;;(> upper lower)
                              ;;(pos? (general-direction last-mx))
                              ;;(pos? (general-direction last-mx :n (Math/round (float (/ (count last-mx) 3)))))
                              (every? true?
                                      (take repeatedly-n
                                            (repeatedly
                                             #(pos? (general-direction last-mx :n (rand-int (count last-mx)))))))

                              (every? true?
                                      (take repeatedly-n
                                            (repeatedly
                                             #(neg? (general-direction last-mn :n (rand-int (count last-mn)))))))
                              
                              ;;(neg? (general-direction last-mn))
                              ;;(neg? (general-direction last-mn :n (Math/round (float (/ (count last-mx) 3)))))
                              
                              ;;(pos? (general-direction last-mn))
                              
                              ;; (< (Math/abs (general-direction last-mx :n (Math/round (float (/ (count last-mx) 3)))))
                              ;;    (Math/abs (general-direction last-mn :n (Math/round (float (/ (count last-mn) 3))))))
                              (every? true?
                                      (take repeatedly-n
                                            (repeatedly
                                             #(< (Math/abs (general-direction last-mx :n (rand-int (count last-mx))))
                                                 (Math/abs (general-direction last-mn :n (rand-int (count last-mn))))))))
                              
                              ;; (< (Math/abs (general-direction last-mx))
                              ;;    (Math/abs (general-direction last-mn)))
                              
                              ;; (< bull-mn-sum bull-mx-sum)
                              ;; (> bear-mn-sum bear-mx-sum)

                              ;;(apply = (map (partial < bear-mn-sum) last-bull-mx))
                              ;;(apply = (map (partial > bull-mn-sum) last-bear-mx))

                              ;; bear-mx-sum ;; apoya que el precio no suba
                              ;; bull-mx-sum ;; apoya que el precio baje
                              ;; bear-mn-sum ;; apoya que el precio suba
                              ;; bull-mn-sum ;; apoya que el precio no baje


                              ;;(buy-ruleset-result maxt mint bear-upper bull-lower bear-resistance bull-support bull-resistance bear-support bull-upper bear-lower bull-volatility bear-volatility bull-sum bear-sum)
                              
                              )
                           (let [trade
                                 [:buy bid-close upper lower
                                  spread time
                                  (win? [:buy bid-close
                                         upper
                                         lower
                                         spread time]
                                        (subvec candles limit)
                                        lst-trade-time)
                                  ]
                                 
                                 ]
                             (if (last trade)
                               (do (println (str "BUY"
                                                 "\t" upper
                                                 "\t" lower
                                                 "\t" (if (pos? (first (last trade)))
                                                        "WIN"
                                                        "LOSE")
                                                 "\t" (Math/round (float (* 100 (average (conj last-results (if (pos? (first (last trade))) 1 0)))))) "%"
                                                 
                                                 "\t" (+ index limit)
                                                 "\t" (cumulative-profit trade trades)
                                                 "\t" (if (pos? (first (last trade)))
                                                        (str (+ index limit) "\t" (+ pivot upper) "\t" (+ index limit) "\t" (- pivot lower)))
                                                 ))
                                   (recur (if (and random? (< (rand) 0.01))
                                            (do
                                              (subvec (scaled-candles :scaled) (rand-int-range 0 (- (count (scaled-candles :scaled)) 5000)))
                                              )
                                            (subvec candles 1))
                                          (conj trades trade)
                                          (inc index)
                                          (if (pos? (first (last trade)))
                                            last-lost
                                            :buy)
                                          (second (last trade))
                                          ;; (if (pos? (first (last trade)))
                                          ;;   (mem [:BUY :WIN] last-results)
                                          ;;   (mem [:BUY :LOSE] last-results))
                                          (if (pos? (first (last trade)))
                                            (conj last-results 1)
                                            (conj last-results 0))
                                          (conj last-differences (- (get last-candle "highBid")
                                                                    (get last-candle "lowBid")))
                                          ;;(conj last-differences (get last-candle "closeBid"))
                                          
                                          ;; (mem bull-mx-sum last-bull-mx)
                                          ;; (mem bear-mx-sum last-bear-mx)
                                          ;; (mem bull-mn-sum last-bull-mn)
                                          ;; (mem bear-mn-sum last-bear-mn)

                                          ;; (mem bull-upper last-bull-upper)
                                          ;; (mem bull-lower last-bull-lower)
                                          ;; (mem bear-upper last-bear-upper)
                                          ;; (mem bear-lower last-bear-lower)

                                          (mem mx-sum last-mx)
                                          (mem mn-sum last-mn)
                                          
                                          ))
                               (recur (if (and random? (< (rand) 0.01))
                                        (do
                                          (subvec (scaled-candles :scaled) (rand-int-range 0 (- (count (scaled-candles :scaled)) 5000))))
                                        (subvec candles 1))
                                      trades
                                      (inc index)
                                      last-lost
                                      lst-trade-time
                                      last-results
                                      (conj last-differences (- (get last-candle "highBid")
                                                                (get last-candle "lowBid")))
                                      ;;(conj last-differences (get last-candle "closeBid"))
                                      
                                      ;; (mem bull-mx-sum last-bull-mx)
                                      ;; (mem bear-mx-sum last-bear-mx)
                                      ;; (mem bull-mn-sum last-bull-mn)
                                      ;; (mem bear-mn-sum last-bear-mn)

                                      ;; (mem bull-upper last-bull-upper)
                                      ;; (mem bull-lower last-bull-lower)
                                      ;; (mem bear-upper last-bear-upper)
                                      ;; (mem bear-lower last-bear-lower)

                                      (mem mx-sum last-mx)
                                      (mem mn-sum last-mn)
                                      )))
                           (if (and
                                ;; vender
                                true


                                (every? true?
                                        (take repeatedly-n
                                              (repeatedly
                                               #(pos? (general-direction last-mx :n (rand-int (count last-mn)))))))

                                (every? true?
                                        (take repeatedly-n
                                              (repeatedly
                                               #(neg? (general-direction last-mn :n (rand-int (count last-mx)))))))
                                

                                (every? true?
                                        (take repeatedly-n
                                              (repeatedly
                                               #(> (Math/abs (general-direction last-mx :n (rand-int (count last-mx))))
                                                   (Math/abs (general-direction last-mn :n (rand-int (count last-mn))))))))
                                
                                ;;(> lower upper)
                                
                                ;;(pos? (general-direction last-mx))
                                ;;(pos? (general-direction last-mn))
                                ;;(pos? (general-direction last-mn :n (Math/round (float (/ (count last-mx) 3)))))
                                ;;(pos? (general-direction last-mn :n (rand-int (count last-mn))))

                                ;;(neg? (general-direction last-mx))
                                ;;(neg? (general-direction last-mx :n (Math/round (float (/ (count last-mx) 3)))))
                                ;;(neg? (general-direction last-mx :n (rand-int (count last-mx))))
                                

                                ;; (> (Math/abs (general-direction last-mx :n (Math/round (float (/ (count last-mx) 3)))))
                                ;;    (Math/abs (general-direction last-mn :n (Math/round (float (/ (count last-mn) 3))))))
                                ;; (> (Math/abs (general-direction last-mx :n (rand-int (count last-mx))))
                                ;;    (Math/abs (general-direction last-mn :n (rand-int (count last-mn)))))
                                
                                ;; (> (Math/abs (general-direction last-mx))
                                ;;    (Math/abs (general-direction last-mn)))
                                
                                ;;(< (+ bear-mn-sum bull-mn-sum) last-bull)
                                ;;(> (+ bear-mx-sum bull-mx-sum) last-bear)
                                
                                ;; bear-mx-sum ;; apoya que el precio no suba
                                ;; bull-mx-sum ;; apoya que el precio baje
                                ;; bear-mn-sum ;; apoya que el precio suba
                                ;; bull-mn-sum ;; apoya que el precio no baje

                                ;;(< bear-mn-sum bull-mn-sum)
                                ;;(> bear-mx-sum bull-mx-sum)
                                
                                ;;(< bear-mx-sum bull-mn-sum)
                                ;;(< (/ bear-mx-sum bull-mn-sum) 0.5)

                                ;;(> (/ bear-resistance bull-support) 1)
                                
                                ;;(> bull-mn-sum bear-mx-sum)
                                
                                
                                
                                ;;(> (/ bull-lower bear-upper) 2)
                                ;;(> bear-upper 200)
                                ;;(> bull-lower 200)

                                ;; (< bull-support bull-resistance)
                                ;; (< bull-support bear-resistance)
                                ;; (< bear-support bull-resistance)
                                ;; (< bear-support bear-resistance)

                                ;;(not= last-lost :sell)
                                
                                ;;(< (/ bear-upper bull-lower) 0.5)

                                ;; (if (and (> bull-resistance bear-resistance)
                                ;;          (> bear-support bull-support))
                                ;;   (< bull-lower bear-upper)
                                ;;   (if (and (> bull-resistance bear-resistance)
                                ;;            (> bull-support bear-support))
                                ;;     (< bear-lower bear-upper)
                                ;;     (if (and (> bear-resistance bull-resistance)
                                ;;              (> bear-support bull-support))
                                ;;       (< bull-lower bull-upper)
                                ;;       (if (and (> bear-resistance bull-resistance)
                                ;;                (> bull-support bear-support))
                                ;;         (< bear-lower bull-upper)))))
                                
                                )
                             (let [trade
                                   [:sell ask-close
                                    lower
                                    upper
                                    spread time
                                    (win? [:sell ask-close
                                           lower
                                           upper
                                           ;;fixed-lot fixed-lot
                                           spread time]
                                          (subvec candles limit)
                                          lst-trade-time)
                                    ]
                                   ]
                               (if (last trade)
                                 (do
                                   (println (str "SELL"
                                                 "\t" lower
                                                 "\t" upper
                                                 "\t" (if (pos? (first (last trade)))
                                                        "WIN"
                                                        "LOSE")
                                                 "\t" (Math/round (float (* 100 (average (conj last-results (if (pos? (first (last trade))) 1 0)))))) "%"
                                                 "\t" (+ index limit)
                                                 "\t" (cumulative-profit trade trades)
                                                 "\t" (if (pos? (first (last trade)))
                                                        (str "\t" "\t" "\t" "\t" (+ index limit) "\t" (- pivot lower) "\t" (+ index limit) "\t" (+ pivot upper)))
                                                 ))
                                   (recur (if (and random? (< (rand) 0.01))
                                            (do
                                              (subvec (scaled-candles :scaled) (rand-int-range 0 (- (count (scaled-candles :scaled)) 5000)))
                                              )
                                            (subvec candles 1))
                                          (conj trades trade)
                                          (inc index)
                                          (if (pos? (first (last trade)))
                                            last-lost
                                            :sell)
                                          (second (last trade))
                                          ;; (if (pos? (first (last trade)))
                                          ;;   (mem [:SELL :WIN] last-results)
                                          ;;   (mem [:SELL :LOSE] last-results))
                                          (if (pos? (first (last trade)))
                                            (conj last-results 1)
                                            (conj last-results 0))
                                          (conj last-differences (- (get last-candle "highBid")
                                                                    (get last-candle "lowBid")))
                                          ;;(conj last-differences (get last-candle "closeBid"))
                                          
                                          ;; (mem bull-mx-sum last-bull-mx)
                                          ;; (mem bear-mx-sum last-bear-mx)
                                          ;; (mem bull-mn-sum last-bull-mn)
                                          ;; (mem bear-mn-sum last-bear-mn)

                                          ;; (mem bull-upper last-bull-upper)
                                          ;; (mem bull-lower last-bull-lower)
                                          ;; (mem bear-upper last-bear-upper)
                                          ;; (mem bear-lower last-bear-lower)

                                          (mem mx-sum last-mx)
                                          (mem mn-sum last-mn)
                                          ))
                                 (recur (if (and random? (< (rand) 0.01))
                                          (do
                                            (subvec (scaled-candles :scaled) (rand-int-range 0 (- (count (scaled-candles :scaled)) 5000)))
                                            )
                                          (subvec candles 1))
                                        trades
                                        (inc index)
                                        last-lost
                                        lst-trade-time
                                        last-results
                                        (conj last-differences (- (get last-candle "highBid")
                                                                  (get last-candle "lowBid")))
                                        ;;(conj last-differences (get last-candle "closeBid"))
                                        
                                        ;; (mem bull-mx-sum last-bull-mx)
                                        ;; (mem bear-mx-sum last-bear-mx)
                                        ;; (mem bull-mn-sum last-bull-mn)
                                        ;; (mem bear-mn-sum last-bear-mn)

                                        ;; (mem bull-upper last-bull-upper)
                                        ;; (mem bull-lower last-bull-lower)
                                        ;; (mem bear-upper last-bear-upper)
                                        ;; (mem bear-lower last-bear-lower)

                                        (mem mx-sum last-mx)
                                        (mem mn-sum last-mn)
                                        )))
                             (recur (if (and random? (< (rand) 0.01))
                                      (do
                                        (subvec (scaled-candles :scaled) (rand-int-range 0 (- (count (scaled-candles :scaled)) 5000)))
                                        )
                                      (subvec candles 1))
                                    trades
                                    (inc index)
                                    last-lost
                                    lst-trade-time
                                    last-results
                                    (conj last-differences (- (get last-candle "highBid")
                                                              (get last-candle "lowBid")))
                                    ;;(conj last-differences (get last-candle "closeBid"))
                                    
                                    ;; (mem bull-mx-sum last-bull-mx)
                                    ;; (mem bear-mx-sum last-bear-mx)
                                    ;; (mem bull-mn-sum last-bull-mn)
                                    ;; (mem bear-mn-sum last-bear-mn)

                                    ;; (mem bull-upper last-bull-upper)
                                    ;; (mem bull-lower last-bull-lower)
                                    ;; (mem bear-upper last-bear-upper)
                                    ;; (mem bear-lower last-bear-lower)

                                    (mem mx-sum last-mx)
                                    (mem mn-sum last-mn)
                                    ))))
                       (recur (if (and random? (< (rand) 0.01))
                                (do
                                  (subvec (scaled-candles :scaled) (rand-int-range 0 (- (count (scaled-candles :scaled)) 5000)))
                                  )
                                (subvec candles 1))
                              trades
                              (inc index)
                              last-lost
                              lst-trade-time
                              last-results
                              (conj last-differences (- (get last-candle "highBid")
                                                        (get last-candle "lowBid")))
                              ;;(conj last-differences (get last-candle "closeBid"))
                              
                              ;; (mem bull-mx-sum last-bull-mx)
                              ;; (mem bear-mx-sum last-bear-mx)
                              ;; (mem bull-mn-sum last-bull-mn)
                              ;; (mem bear-mn-sum last-bear-mn)

                              ;; (if bull-upper
                              ;;   (mem bull-upper last-bull-upper)
                              ;;   last-bull-upper)
                              ;; (if bull-lower
                              ;;   (mem bull-lower last-bull-lower)
                              ;;   last-bull-lower)
                              ;; (if bear-upper
                              ;;   (mem bear-upper last-bear-upper)
                              ;;   last-bear-upper)
                              ;; (if bear-lower
                              ;;   (mem bear-lower last-bear-lower)
                              ;;   last-bear-lower)

                              (mem mx-sum last-mx)
                              (mem mn-sum last-mn)
                              ))
                     ))))
              (recur (if (and random? (< (rand) 0.01))
                       (do
                         (subvec (scaled-candles :scaled) (rand-int-range 0 (- (count (scaled-candles :scaled)) 5000)))
                         )
                       (subvec candles 1))
                     trades
                     (inc index)
                     last-lost
                     lst-trade-time
                     last-results
                     (conj last-differences (- (get last-candle "highBid")
                                               (get last-candle "lowBid")))
                     ;;(conj last-differences (get last-candle "closeBid"))
                     
                     ;; last-bull-mx
                     ;; last-bear-mx
                     ;; last-bull-mn
                     ;; last-bear-mn

                     ;; last-bull-upper
                     ;; last-bull-lower
                     ;; last-bear-upper
                     ;; last-bear-lower

                     last-mx
                     last-mn
                     )))))))
  )

(def eur-usd nil)
(def gbp-usd nil)
(def usd-cad nil)

;;(def eur-usd (get-candles 10 :EUR_USD))
;;(def gbp-usd (get-candles 50 :GBP_USD))
;;(def usd-cad (get-candles 50 :USD_CAD))

;;(count eur-usd)
;;(count gbp-usd)
;;(count usd-cad)

(defn ts-partition [n coll]
  (loop [coll coll
         res []]
    (if (< (count coll) n)
      res
      (recur (rest coll)
             (conj res (take n coll))))))

(defn run-order
  "Returns pips of profit."
  [order candles]
  (let [type (first order)
        tp (if (= type :buy)
             (float (/ (+ (second order) (Math/round (float (/ (nth order 2) 10)))) 100000))
             (float (/ (- (second order) (Math/round (float (/ (nth order 2) 10)))) 100000)))
        sl (if (= type :buy)
             (float (/ (- (second order) (Math/round (float (/ (+ (nth order 3) (nth order 4)) 10)))) 100000))
             (float (/ (+ (second order) (Math/round (float (/ (+ (nth order 3) (nth order 4)) 10)))) 100000)))
        spread (nth order 4)
        time (last order)
        
        found (if (= type :buy)
                (fnd-fst (fn [candle]                           
                           (and (> (Long/parseLong (get candle "time"))
                                   time)
                                (or 
                                 (<= (get candle "lowBid") sl)
                                 (> (get candle "highBid") tp))))
                         candles)
                (fnd-fst (fn [candle]
                           (and (> (Long/parseLong (get candle "time"))
                                   time)
                                (or 
                                 (<= (get candle "lowAsk") tp)
                                 (> (get candle "highAsk") sl))))
                         candles))]
    
    (if (not found)
      0
      (if (= type :buy)
        (if (<= (get found "lowBid") sl)
          (* -1 (+ (nth order 3) spread))
          (- (nth order 2) spread))
        (if (> (get found "highAsk") sl)
          (* -1 (+ (nth order 3) spread))
          (- (nth order 2) spread))))))

;;(map #(Math/round (* (get % "closeAsk") 1000000)) eur-usd)

;;pewpew
;;15000
;;300 401


(def eur-usd (get-candles 1 :EUR_USD))
(nth eur-usd 2)

(diffs-oanda eur-usd)

(map (fn [diffs]
       (scale-fibos
        (format-fibos
         (calc-all-fibos (map vector
                              (into (diffs :bulls) (diffs :bears)))))))
     diffs)

(comment
  (let [limit 15000
        eur-usd-partitioned (ts-partition limit eur-usd)
        ;;gbp-usd-partitioned (ts-partition limit gbp-usd)
        ;;usd-cad-partitioned (ts-partition limit usd-cad)
        random-indexes (identity (random-sample 1.0
                                                (range (- (max (count eur-usd-partitioned)
                                                               ;;(count gbp-usd-partitioned)
                                                               ;;(count usd-cad-partitioned)
                                                               )
                                                          limit))
                                                ))
        ]

    (dorun (pmap (fn [index original-candles & candles]
                   (let [last-candles (map last candles)
                         current-times (map #(Long/parseLong (get % "time")) last-candles)
                         n-pips (* 10 (rand-int-range 300 401))
                         ;; n-pips (Math/round (average (map (fn [candle1 candle2]
                         ;;                                    (* (Math/abs
                         ;;                                        (- (get candle1 "highAsk")
                         ;;                                           (get candle2 "lowAsk")))
                         ;;                                       1000000))
                         ;;                                  (first candles)
                         ;;                                  (rest (first candles)))))
                         bid-closes (map #(int (Math/round (* (get % "closeBid") 100000))) last-candles)
                         ask-closes (map #(int (Math/round (* (get % "closeAsk") 100000))) last-candles)
                         spread 0
                         diffs (map diffs-oanda candles)
                         fibos (map (fn [diffs]
                                      (scale-fibos
                                       (format-fibos
                                        (calc-all-fibos (map vector
                                                             (into (diffs :bulls) (diffs :bears)))))))
                                    diffs)
                         pivots (map #(int (/ (+ (* (get % "closeBid") 1000000)
                                                 (* (get % "closeAsk") 1000000))
                                              2))
                                     last-candles)
                         ;; esto es MUY lento. si quieres optimizar, aqui se puede
                         pre-results (map #(nearest-resistances
                                            %1 %2
                                            n-pips)
                                          fibos
                                          pivots)
                         mxs (map first pre-results)
                         mns (map second pre-results)
                         mx-subsets (map #(nth % 2) pre-results)
                         mn-subsets (map #(nth % 3) pre-results)
                         lowers (map #(if %1 (- %2 (first %1)) nil) mns pivots)
                         uppers (map #(if %1 (- (first %1) %2) nil) mxs pivots)
                         mx-sums (map #(general-direction (reverse (map second %))) mx-subsets)
                         mn-sums (map #(general-direction (map second %)) mn-subsets)]

                     (dorun (map
                             (fn [candles original-candles lower upper mx-sum mn-sum bid-close ask-close current-time pivot]
                               (if (and (= lower n-pips)
                                        (= upper n-pips)
                                        mn-sum mx-sum
                                        (not= mn-sum 0)
                                        (not= mx-sum 0)
                                        )
                                 (do
                                   
                                   (if (and ;;(< mx-sum mn-sum)
                                        ;;(< mn-sum 1e-4)

                                        (> mx-sum 0)
                                        (< mn-sum 0)
                                        (> (Math/abs mx-sum)
                                           (Math/abs mn-sum))
                                        
                                        )
                                     
                                     ;;comprar
                                     (let [profit (run-order [:buy bid-close upper lower spread current-time] original-candles)]

                                       (println (str "BUY"
                                                     "\t" upper
                                                     "\t" lower
                                                     "\t" (if (pos? profit)
                                                            "WIN"
                                                            "LOSE")
                                                     "\t" profit
                                                     "\t" (+ index limit)
                                                     "\t" (if (pos? profit)
                                                            (str (+ index limit) "\t" (+ pivot upper) "\t" (+ index limit) "\t" (- pivot lower)))
                                                     )))

                                     (if (and ;;(> mx-sum mn-sum)
                                          ;;(< mx-sum 1e-4)

                                          (< mx-sum 0)
                                          (> mn-sum 0)
                                          (< (Math/abs mx-sum)
                                             (Math/abs mn-sum))
                                          
                                          )
                                       ;;vender
                                       (let [profit (run-order [:sell ask-close lower upper spread current-time] original-candles)]
                                         (println (str "SELL"
                                                       "\t" lower
                                                       "\t" upper
                                                       "\t" (if (pos? profit)
                                                              "WIN"
                                                              "LOSE")
                                                       "\t" profit
                                                       "\t" (+ index limit)
                                                       "\t" (if (pos? profit)
                                                              (str "\t" "\t" "\t" "\t" (+ index limit) "\t" (- pivot lower) "\t" (+ index limit) "\t" (+ pivot upper)))
                                                       )))
                                       
                                       )
                                     ))
                                 ))
                             candles original-candles
                             lowers uppers
                             mx-sums mn-sums
                             bid-closes ask-closes
                             current-times pivots))
                     
                     ))
                 (range (max (count eur-usd)
                             ;;(count gbp-usd)
                             ;;(count usd-cad)
                             ))
                 (repeatedly (fn [] [eur-usd
                                     ;;gbp-usd
                                     ;;usd-cad
                                     ]))
                 (map #(nth eur-usd-partitioned %) random-indexes)
                 ;;(map #(nth gbp-usd-partitioned %) random-indexes)
                 ;;(map #(nth usd-cad-partitioned %) random-indexes)
                 ))))

;;(count (pmap first data))
(comment
  (time (map (fn [r]
               (first (first (first (first (nth data r))))))
             (range 940 1000))))

;;(count data)

;; getting subsets only
(comment
  (def data (let [limit 15000
                  eur-usd-partitioned (ts-partition limit eur-usd)
                  ;;gbp-usd-partitioned (ts-partition limit gbp-usd)
                  ;;usd-cad-partitioned (ts-partition limit usd-cad)
                  random-indexes (identity (random-sample 1.0
                                                          (range (- (max (count eur-usd-partitioned)
                                                                         ;;(count gbp-usd-partitioned)
                                                                         ;;(count usd-cad-partitioned)
                                                                         )
                                                                    limit))
                                                          ))
                  ]

              (pmap (fn [index original-candles & candles]
                      (let [last-candles (map last candles)
                            current-times (map #(Long/parseLong (get % "time")) last-candles)
                            n-pips 5000
                            bid-closes (map #(int (Math/round (* (get % "closeBid") 100000))) last-candles)
                            ask-closes (map #(int (Math/round (* (get % "closeAsk") 100000))) last-candles)
                            spread 0
                            diffs (map diffs-oanda candles)
                            fibos (map (fn [diffs]
                                         (scale-fibos
                                          (format-fibos
                                           (calc-all-fibos (map vector
                                                                (into (diffs :bulls) (diffs :bears)))))))
                                       diffs)
                            pivots (map #(int (/ (+ (* (get % "closeBid") 1000000)
                                                    (* (get % "closeAsk") 1000000))
                                                 2))
                                        last-candles)
                            ;; esto es MUY lento. si quieres optimizar, aqui se puede
                            pre-results (map #(nearest-resistances
                                               %1 %2
                                               n-pips)
                                             fibos
                                             pivots)
                            mxs (map first pre-results)
                            mns (map second pre-results)
                            mx-subsets (map #(nth % 2) pre-results)
                            mn-subsets (map #(nth % 3) pre-results)
                            lowers (map #(if %1 (- %2 (first %1)) nil) mns pivots)
                            uppers (map #(if %1 (- (first %1) %2) nil) mxs pivots)
                            mx-sums (map #(general-direction (reverse (map second %))) mx-subsets)
                            mn-sums (map #(general-direction (map second %)) mn-subsets)]

                        (map
                         (fn [candles original-candles lower upper mx-sum mn-sum bid-close ask-close current-time pivot]
                           (if (and (= lower n-pips)
                                    (= upper n-pips)
                                    mn-sum mx-sum
                                    (not= mn-sum 0)
                                    (not= mx-sum 0)
                                    )
                             [mx-subsets
                              mn-subsets]
                             ))
                         candles original-candles
                         lowers uppers
                         mx-sums mn-sums
                         bid-closes ask-closes
                         current-times pivots)
                        
                        ))
                    (range (max (count eur-usd)
                                ;;(count gbp-usd)
                                ;;(count usd-cad)
                                ))
                    (repeatedly (fn [] [eur-usd
                                        ;;gbp-usd
                                        ;;usd-cad
                                        ]))
                    (map #(nth eur-usd-partitioned %) random-indexes)
                    ;;(map #(nth gbp-usd-partitioned %) random-indexes)
                    ;;(map #(nth usd-cad-partitioned %) random-indexes)
                    ))))

;;(first data)

;; executing orders only. data was gathered in previous step
(comment
  (map (fn [datum index]
         (let [mx-subset (first (first (first datum)))
               mn-subset (first (second (first datum)))
               mx-sum (general-direction (reverse (map second mx-subset)))
               mn-sum (general-direction (map second mn-subset))
               ]
           (if (and ;;(< mx-sum mn-sum)
                ;;(< mn-sum 1e-4)

                (> mx-sum 0)
                (< mn-sum 0)
                (> (Math/abs mx-sum)
                   (Math/abs mn-sum))
                
                )
             
             ;;comprar
             (let [profit (run-order [:buy bid-close upper lower spread current-time] original-candles)]

               (println (str "BUY"
                             "\t" upper
                             "\t" lower
                             "\t" (if (pos? profit)
                                    "WIN"
                                    "LOSE")
                             "\t" profit
                             "\t" (+ index limit)
                             "\t" (if (pos? profit)
                                    (str (+ index limit) "\t" (+ pivot upper) "\t" (+ index limit) "\t" (- pivot lower)))
                             )))

             (if (and ;;(> mx-sum mn-sum)
                  ;;(< mx-sum 1e-4)

                  (< mx-sum 0)
                  (> mn-sum 0)
                  (< (Math/abs mx-sum)
                     (Math/abs mn-sum))
                  
                  )
               ;;vender
               (let [profit (run-order [:sell ask-close lower upper spread current-time] original-candles)]
                 (println (str "SELL"
                               "\t" lower
                               "\t" upper
                               "\t" (if (pos? profit)
                                      "WIN"
                                      "LOSE")
                               "\t" profit
                               "\t" (+ index limit)
                               "\t" (if (pos? profit)
                                      (str "\t" "\t" "\t" "\t" (+ index limit) "\t" (- pivot lower) "\t" (+ index limit) "\t" (+ pivot upper)))
                               )))
               
               )
             )
           ))
       data
       (range 0 1)))


(comment
  (loop [start 0.382
         end []
         times 10]
    (if (neg? times)
      end
      (recur (float (* start 0.618))
             (conj end (float (* start 0.618)))
             (dec times)))))

;;(future-cancel at)

(comment
  (def at (future
            (println "BEGIN")
            (while true
              (if (or true (try (no-trades?)
                                (catch Exception e (do (println true) true))))
                (do (try (auto-trade :EUR_USD :M1 2.0 2.0)
                         (catch Exception e (println "EUR_USD M1 Caught Exception: " (.getMessage e))))
                    (Thread/sleep 60000)
                    ))
              )))
  )

(defn webpage-plot [timeframe]
  (let [timeframe (if timeframe
                    timeframe
                    "60")]
    (str
     "<!DOCTYPE HTML PUBLIC \"-//IETF//DTD HTML//EN\">
<html> <head>
    <title>" timeframe (if (= timeframe "1") " Minute" " Minutes") "</title>
    <script src=\"https://cdn.plot.ly/plotly-latest.min.js\"></script>
    <script src=\"https://cdn.rawgit.com/etpinard/plotlyjs-finance/master/plotlyjs-finance.js\"></script>
    <script src=\"https://d3js.org/d3-format.v1.min.js\"></script>
    <style>
      input[type='number'] {
        width:150px;

      }

#timeframe-controls {
    font-size: 12pt;
    text-align: center;
}
#timeframe-controls button,input {
    font-size: 12pt;
}

      #timeframe-buttons {
text-align: center;
padding: 5px;
line-height: 70px;
}

#timeframe-buttons button {
font-size: 16pt;
}

    </style>
</head>

<body>
    
    <div id=\"tester\" style=\"width:100%;height:80%;\"></div>

    <div id=\"timeframe-controls\">
      <label for=\"padding\">Padding: </label><input id=\"padding\" size='20' type=\"number\" step=\"1\" value=50 />
      <button onclick=setPadding()>Set Padding</button>

      <label for=\"min\">Count: </label><input id=\"count\" size='30' type=\"number\" step=\"1\" value=150 />
      <label for=\"min\">Min: </label><input id=\"min\" size='30' type=\"number\" step=\"1\" value=0 />
      <label for=\"min\">Max: </label><input id=\"max\" size='30' type=\"number\" step=\"1\" value=30 />
    </div>

    <div id=\"timeframe-buttons\">
      <button id=btn-plot1 onclick='location.href = \"/plot/1\";'>1 Minute</button>
      <button id=btn-plot5 onclick='location.href = \"/plot/5\";'>5 Minutes</button>
      <button id=btn-plot15 onclick='location.href = \"/plot/15\";'>15 Minutes</button>
      <button id=btn-plot30 onclick='location.href = \"/plot/30\";'>30 Minutes</button>
      <button id=btn-plot60 onclick='location.href = \"/plot/60\";'>60 Minutes</button>
      <button id=btn-plot240 onclick='location.href = \"/plot/240\";'>240 Minutes</button>
      <button id=btn-plot1440 onclick='location.href = \"/plot/1440\";'>1440 Minutes</button>
      <button id=btn-plot10080 onclick='location.href = \"/plot/10080\";'>10080 Minutes</button>
    </div>
    
   <script>

     if("timeframe" == 1)
       document.getElementById('btn-plot1').style.color = 'blue';
     if("timeframe" == 5)
       document.getElementById('btn-plot5').style.color = 'blue';
     if("timeframe" == 15)
       document.getElementById('btn-plot15').style.color = 'blue';
     if("timeframe" == 30)
       document.getElementById('btn-plot30').style.color = 'blue';
     if("timeframe" == 60)
       document.getElementById('btn-plot60').style.color = 'blue';
     if("timeframe" == 240)
       document.getElementById('btn-plot240').style.color = 'blue';
     if("timeframe" == 1440)
       document.getElementById('btn-plot1440').style.color = 'blue';
     if("timeframe" == 10080)
       document.getElementById('btn-plot10080').style.color = 'blue';

    function httpGet(theUrl) {
      var xmlHttp = new XMLHttpRequest();
      xmlHttp.open( 'GET', theUrl, false ); // false for synchronous request
      xmlHttp.send( null );
      return xmlHttp.responseText;
    }

     function httpGetAsync(theUrl, callback) {
         var xmlHttp = new XMLHttpRequest();
         xmlHttp.onreadystatechange = function() { 
             if (xmlHttp.readyState == 4 && xmlHttp.status == 200)
                 callback(xmlHttp.responseText);
         }
         xmlHttp.open(\"GET\", theUrl, true); // true for asynchronous 
         xmlHttp.send(null);
     }

     function setPlot() {
         var howmany = document.getElementById('count').value;
         var lower = document.getElementById('min').value;
         var upper = document.getElementById('max').value;
         var granularity = " timeframe ";

         var heatmapData = JSON.parse(httpGet('http://localhost:8080/heatmap/'+howmany+'/'+lower+'/'+upper+'/'+granularity));
         var candlestickData = JSON.parse(httpGet('http://localhost:8080/candlestick/'+howmany+'/'+lower+'/'+upper+'/'+granularity));
         var predictData = JSON.parse(httpGet('http://localhost:8080/predict/'+howmany+'/'+lower+'/'+upper+'/'+granularity));

         var fig = PlotlyFinance.createCandlestick(candlestickData);

         var padding = document.getElementById('padding').value;

         if(padding == undefined)
           padding = 0.00000
         else
           padding = padding / 100000

         var max_of_data = Math.max.apply(Math, candlestickData.close);
         var min_of_data = Math.min.apply(Math, candlestickData.close);

         fig.layout['yaxis']['showgrid'] = true;
         fig.layout['yaxis']['range'] = [min_of_data - padding, max_of_data + padding];
         fig.layout['yaxis']['fixedrange'] = false;
         fig.layout['yaxis']['gridwidth'] = 1;
         fig.layout['yaxis']['gridcolor'] = 'rgb(255,110,0)';
         fig.layout['yaxis']['tickformat'] = '.5f';

         fig.layout['dragmode'] = 'zoom';
         fig['data'][1]['hoverinfo'] = 'none';
         fig['data'][2]['hoverinfo'] = 'none';
         fig['data'][4]['hoverinfo'] = 'none';
         fig['data'][5]['hoverinfo'] = 'none';

         fig['data'][1]['marker']['color'] = '#00F';
         fig['data'][2]['line']['color'] = '#00F';
         fig['data'][4]['marker']['color'] = '#F00';
         fig['data'][5]['line']['color'] = '#F00';

         fig.data.push(heatmapData, predictData);
         //fig.data.push(predictData);
         Plotly.plot('tester', fig.data, fig.layout);
     }

     function setPadding() {
       var padding = document.getElementById('padding').value;

       Plotly.purge('tester');
       setPlot();
     }
     
     var count = document.querySelector('#count');
     var min = document.querySelector('#min');
     var max = document.querySelector('#max');

     min.value = 0;
     max.value = count.value;

     count.addEventListener('input', function() {
         Plotly.purge('tester');
         setPlot();
     });

     min.addEventListener('input', function() {
         Plotly.purge('tester');
         setPlot();
     });

     max.addEventListener('input', function() {
         Plotly.purge('tester');
         setPlot();
     });

     function minIncrementValue(step) {
       var value = parseInt(document.getElementById('min').value, 10);
       value = isNaN(value) ? 0 : value;
       value += step;
       document.getElementById('min').value = value;
       Plotly.purge('tester');
       setPlot();
     }

     function minDecrementValue(step) {
       var value = parseInt(document.getElementById('min').value, 10);
       value = isNaN(value) ? 0 : value;
       value -= step;
       document.getElementById('min').value = value;
       Plotly.purge('tester');
       setPlot();
     }

     function maxIncrementValue(step) {
       var value = parseInt(document.getElementById('max').value, 10);
       value = isNaN(value) ? 0 : value;
       value += step;
       document.getElementById('max').value = value;
       Plotly.purge('tester');
       setPlot();
     }

     function maxDecrementValue(step) {
       var value = parseInt(document.getElementById('max').value, 10);
       value = isNaN(value) ? 0 : value;
       value -= step;
       document.getElementById('max').value = value;
       Plotly.purge('tester');
       setPlot();
     }

     setPlot();
     
   </script>
    
</body> </html>"

     )))

;; usando oanda
(defn candlestick [howmany lower upper granularity]
  (candlestick-plotlyjs howmany lower upper granularity))

(defroutes app
  (ANY "/plot/:timeframe" [timeframe] (resource :available-media-types ["text/html"]
                                                :handle-ok ((fn [timeframe]
                                                              (webpage-plot timeframe)) timeframe)))

  (ANY "/statement" [] (resource :available-media-types ["text/html"]
                                                :handle-ok (slurp "src/thepredictus/Statement.htm")))
  
  (ANY "/heatmap/:howmany/:lower/:upper/:granularity"
       [howmany lower upper granularity]
       (resource :available-media-types ["application/json"]
                 :handle-ok ((fn [howmany lower upper granularity]
                               (hmap howmany lower upper granularity)) howmany lower upper granularity)))
  (ANY "/predict/:howmany/:lower/:upper/:granularity"
       [howmany lower upper granularity]
       (resource :available-media-types ["application/json"]
                               :handle-ok ((fn [howmany lower upper granularity]
                                            (predict howmany lower upper granularity)) howmany lower upper granularity)))
  (ANY "/candlestick/:howmany/:lower/:upper/:granularity"
       [howmany lower upper granularity]
       (resource :available-media-types ["application/json"]
                                   :handle-ok ((fn [howmany lower upper granularity]
                                                (candlestick howmany lower upper granularity)) howmany lower upper granularity))))

(def handler 
  (-> app 
      wrap-params))

(defonce server (run-jetty #'handler {:port 8080 :join? false}))
(.start server)
;;(.stop server)

;; predictus con gajure

(defn training-fibos [start rates dispersion]
  (let [vrates (into [] rates)
        outputs (map second (subvec (diffs-for-prediction (diffs (get-prices rates))) start))]
    [(into []
           (map (fn [i]
                  (let [subrates (subvec vrates 0 (+ start i 2))
                        head-rate (Integer/parseInt (clojure.string/replace (nth (first (reverse subrates)) 5) #"\." ""))]
                    (into [] (scl
                              (map second (scale-fibos (segmentate-fibos
                                                        (format-fibos
                                                         (calc-all-fibos (group-diffs (diffs (get-prices subrates)))))
                                                        (Integer/parseInt (clojure.string/replace head-rate #"\." ""))
                                                        dispersion)))
                              0 1)
                          )))
                (range (- (count vrates) start 2))))
     (into [] (map vector (scl outputs 0 1)))
     ;;(into [] (map vector (filter pos? outputs)))
     ;;(into [] (map vector outputs))
     ;;(into [] (map vector (scl (map #(Math/abs %) outputs) 0 1)))
     ;;(into [] (map #(vector (if (<= % 0) 0 1)) outputs))
     [(apply max outputs) (apply min outputs)]]))

;; (training-fibos 4825 *eurusd)
;; (diffs-for-prediction (diffs (get-prices *eurusd)))

(use 'clj-ml.io)
(use 'clj-ml.classifiers 'clj-ml.data 'clj-ml.utils)

;;50, 7850, 1000 - 72.7273 %
;;25, 7850, 500 - 75.7576 %
;;25, 7800, 500 - 54.2169 %
;;50, 7850, 500 - 60.6061 %
;;10, 7850, 500 - 63.6364 %
;;20, 7800, 200 - 72.7273 %

;;1-min charts
;; 50, 44200, 200 - 0.792

;;(count *eurusd)
;;(subvec (into [] *eurusd) 0 42000)

(comment
  (let [dataset (zone-fibos 50 8 (training-fibos 500
                                                  (subvec (into [] *eurusd) 6000 8000)
                                                  200))
        csv (let [input (first dataset)
                  output (second dataset)]
              (csv/write-csv
               (into
                (into (into [["@relation whatever"] [""]]
                            (map #(vector (str "@attribute attr" % " numeric")) (range (count (first input)))))
                      [["@attribute class {0" "1" "2" "3" "4" "5" "6" "7" "8" "9}"]]
                      ;;[["@attribute class {0" "1" "2}"]]
                      ;;[["@attribute class numeric"]]
                      )
                (into
                 [[""] ["@data"]]
                 (map (fn [in out] (map str (into in out))) input output)))
               ))]
    (spit "src/thepredictus/CLASSIFICATION.arff"
          csv
          :append false)
    (nth dataset 2)))

(comment
  (def ds (-> (load-instances :arff "file:///Users/Amherag/Dropbox/hacking/clojure/thepredictus/src/thepredictus/CLASSIFICATION.arff")
              (dataset-set-class :class)))

  (do
    ;; (def classifier (-> (make-classifier :neural-network :multilayer-perceptron
    ;;                                      :epochs 5000
    ;;                                      :momentum 0.2
    ;;                                      :learning-rate 0.3)
    ;;                     (classifier-train ds)))

    (def classifier (-> (make-classifier :bayes :naive)
                        (classifier-train ds)))

    (def evaluation (classifier-evaluate classifier :cross-validation ds 10))
    (println (:summary evaluation)))

  (clojure.pprint/pprint (dissoc evaluation :summary :confusion-matrix))
  (println (:confusion-matrix evaluation)))

(defn zone-fibos [partition-size
                  vector-size
                  fibos]
  (let [input (first fibos)
        output (second fibos)
        dimensions (nth fibos 2)]    
    [(into [] (filter (fn [i] (if (== (count i) vector-size)
                                true
                                false))
                      (map (fn [in]
                             ;;(subvec
                             (into [] (map average (partition partition-size in)))
                             ;;0 (dec vector-size))
                             )
                           input)))
     ;;output
     (map vector (map (fn [out]
                        (cond
                          (and (>= out 0.00) (< out 0.10)) 0
                          (and (>= out 0.10) (< out 0.20)) 1
                          (and (>= out 0.20) (< out 0.30)) 2
                          (and (>= out 0.30) (< out 0.40)) 3
                          (and (>= out 0.40) (< out 0.50)) 4
                          (and (>= out 0.50) (< out 0.60)) 5
                          (and (>= out 0.60) (< out 0.70)) 6
                          (and (>= out 0.70) (< out 0.80)) 7
                          (and (>= out 0.80) (< out 0.90)) 8
                          (and (>= out 0.90) (< out 1.00)) 9))
                      (map first output)))
     dimensions]
    ))

(defn zone-fibos [partition-size
                  vector-size
                  fibos]
  (let [input (first fibos)
        output (second fibos)
        dimensions (nth fibos 2)]    
    [(into [] (map (fn [in]
                     (subvec
                      (into [] (map average (partition partition-size in)))
                      (dec vector-size))
                     )
                   input))
     output     
     dimensions]
    ))



(comment
  (require '[neuralnetworks.core :as nn])
  (require '[clojure.core.matrix :as m])
  (use '[neuralnetworks.optimizer.stopping-conditions])

  (count *eurusd)

  (pmap (fn [i]
          (let [dataset (training-fibos 44320 *eurusd 100)
                indexes (shuffle (range (count (first dataset))))
                training [(into [] (map #(nth (first dataset) %) (subvec indexes 0 (Math/round (float (* (/ (count (first dataset)) 10) 8))))))
                          (into [] (map #(nth (second dataset) %) (subvec indexes 0 (Math/round (float (* (/ (count (first dataset)) 10) 8))))))]
                testing [(into [] (map #(nth (first dataset) %) (subvec indexes (Math/round (float (* (/ (count (first dataset)) 10) 8))))))
                         (into [] (map #(nth (second dataset) %) (subvec indexes (Math/round (float (* (/ (count (first dataset)) 10) 8))))))]
                mx (first (nth dataset 2))
                mn (second (nth dataset 2))
                input    (m/array (first training))
                thetas   (nn/randomize-thetas 201 [10] 1)
                output   (m/array (second training))
                options  {}
                instance (nn/new-instance input thetas output :classification options)]

            ;;good (prn "====TRAINING====")
            ;; regression
            ;;(prn "Real: " (scl (flatten (second training)) mn mx))
            ;;good (prn "Real:      " (flatten (second training)))
            ;;(prn "Before training: " (nn/predict instance input))
            (nn/train! instance [(max-iterations 10)])
            ;;good (prn "Predicted: " (map #(Math/round (float %)) (flatten (nn/predict instance input))))
            ;;good (prn "====TESTING====")
            (prn (count (second testing)))
            (let [real (flatten (second testing))
                  predicted (map #(Math/round (float %)) (flatten (nn/predict instance (m/array (first testing)))))]
              ;;(prn "Real:      " i real)
              ;;(prn "Predicted: " i predicted)
              (count (filter #(== % 1) (map #(if (== %1 %2) 1 0)
                                            real
                                            predicted)))
              )
            instance
            ))
        (range 1))
  (nn/predict )
  
  (average '(12 14 10 10 12 14 15 13))

  (float (/ 31.125 30))

  (float (/ 31.125 65))

  (float (/ 19 26))

  (average '(13 18 12 14 17 10 13 11))

  ;; 100 pips, 5-5-5-5-5 neuronas, 40 iteraciones
  (average '(12 11 15 15 13 14 7 15))

  ;; 100 pips, 5-5-5-5-5 neuronas, 20 iteraciones
  (average '(15 12 16 14 11 8 15 14))

  ;; 100 pips, 20-20 neuronas, 20 iteraciones
  (average '(14 16 13 15 11 16 11 15))

  ;; 100 pips, 10-10 neuronas, 20 iteraciones
  (average '(12 13 16 15 7 16 16 9))

  ;; 500 pips, 100 neuronas, 20 iteraciones
  (average '(13 18 17 12 16 9 15 13))

  ;; 300 pips, 60 neuronas, 20 iteraciones
  (average '(15 17 14 14 19 15 14 14))

  ;; 300 pips, 40 neuronas, 20 iteraciones
  (average '(13 14 16 12 14 14 11 14))

  ;; 300 pips, 40 neuronas, 40 iteraciones
  (average '(17 16 16 11 11 15 17 17))

  ;; 300 pips, 20 neuronas, 20 iteraciones
  (average '(17 16 15 19 16 15 10 16))
  (average '(15 16 17 19 17 16 16 16))

  ;; 50 pips, 20 neuronas, 40 iteraciones
  (average '(14 13 15 14 11 13 12 9))

  ;; 50 pips, 20 neuronas, 20 iteraciones
  (average '(18 15 19 16 14 14 10 13))
  (average '(15 16 12 12 12 12 14 10))

  ;; 200 pips, 80 neuronas, 40 iteraciones
  (average '(10 14 15 15 15 13 13 17))

  ;; 200 pips, 80 neuronas, 20 iteraciones
  (average '(12 13 16 12 10 14 13 15))

  ;; 200 pips, 60 neuronas, 20 iteraciones
  (average '(17 15 18 16 13 14 17 16))

  ;; 200 pips, 40 neuronas, 20 iteraciones
  (average '(15 14 13 16 15 15 14 17))

  ;; 200 pips, 40 neuronas, 40 iteraciones
  (average '(15 14 14 14 13 13 14 14))

  ;; 200 pips, 20 neuronas, 40 iteraciones
  (average '(12 13 17 14 12 12 9 13))

  ;; 200 pips, 20 neuronas, 20 iteraciones
  (average '(12 11 13 14 14 16 16 17))
  (average '(18 14 12 18 15 10 13 13))

  ;; 100 pips, 30 neuronas, 20 iteraciones
  (average '(12 14 17 17 16 16 19 12))

  ;; 100 pips, 10 neuronas, 20 iteraciones
  (average '(17 12 15 16 14 17 15 11))

  ;; 100 pips, 20 neuronas, 20 iteraciones
  (average '(17 20 14 17 11 11 17 19))

  ;; 100 pips, 100 neuronas, 20 iteraciones
  (average '(19 12 13 12 15 13 13 13))

  ;; 100 pips, 50 neuronas, 20 iteraciones
  (average '(17 19 16 13 11 18 20 15))
  (average '(14 14 19 15 11 16 13 14))

  ;; 100 pips, 50 neuronas, 40 iteraciones
  (average '(16 13 14 10 16 18 16 17))

  ;; 100 pips, 50 neuronas, 60 iteraciones
  (average '(16 12 19 15 16 14 12 12)))


(defn write-csv [fibos rates howmany-rates]
  (let [new-rates (into (into [] (reverse (subvec
                                           (into [] (map (fn [x rate]
                                                           [(str (/ (float x) (count fibos) 2))
                                                            (str (nth rate 5))])
                                                         (reverse (range 0 (count fibos) (/ (count fibos) howmany-rates)))
                                                         (reverse rates))) 0 howmany-rates)))
                        (into [] (map (fn [_] ["" ""]) (range (- (count fibos) howmany-rates)))))]
    (spit "src/thepredictus/PREDICTION.csv"
          (csv/write-csv (map #(vector (str (float (/ %1 (count fibos))))
                                       (str (float (/ (first %2) 100000)))
                                       (str (* (second %2) 1.0))
                                       (str (first %3))
                                       (str (second %3)))
                              (range (count fibos)) fibos new-rates)) :append false)))

(comment
  (write-csv (scale-fibos
              (segmentate-fibos
               (format-fibos
                (calc-all-fibos (group-diffs (diffs (get-prices *eurusd)))))
               (Integer/parseInt (clojure.string/replace (nth (first (reverse *eurusd)) 5) #"\." ""))
               500))
             *eurusd 10)
  )
