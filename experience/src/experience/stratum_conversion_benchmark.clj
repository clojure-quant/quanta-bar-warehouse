(ns experience.stratum-conversion-benchmark
  "Benchmark for converting full bar-series stratum results to tech.ml.dataset.

   Run with:

     clojure -X:experience

   or override the defaults:

     clojure -X:experience :asset-count 10 :rows-per-asset 500 :repeat 2

   Two conversion paths are compared on identical data:

   - :rows     the current bar-warehouse path: q -> vector of row maps ->
               quanta.bar.db.stratum.impl.ds/query-rows->bars-ds
   - :columns  stratum's :result :columns projection -> tech Columns ->
               tech.v3.dataset/new-dataset

   The :columns path needs two queries because stratum 0.3.85 drops result
   columns after the seventh. It also materializes index-backed columns first,
   otherwise execute-projection throws 'unsupported source array type'.

   Source rows are built asset-by-asset with ascending dates, so the storage
   order is already [:asset :date]. The benchmark compares the unsorted
   (source-order) columnar result with a variant that sorts the tech dataset
   after construction.

   Paths:

   - :rows          current warehouse path, ORDER BY in stratum
   - :columns       columnar result, source order
   - :columns+sort  columnar result, then tc/order-by on the tech dataset
   - :sort-only     tc/order-by on an already-built columnar tech dataset
   - :query-only    the stratum row query without conversion"
  (:require
   [clojure.pprint :refer [print-table]]
   [clojure.string :as str]
   [tablecloth.api :as tc]
   [tech.v3.dataset :as tds]
   [tech.v3.dataset.impl.column :as col-impl]
   [tech.v3.datatype.bitmap :as bitmap]
   [tech.v3.datatype.datetime :as dtype-dt]
   [stratum.api :as st]
   [stratum.dataset :as dataset]
   [stratum.index :as idx]
   [stratum.query :as query]
   [stratum.sql :as sql]
   [quanta.bar.db.stratum.impl.ds :as bds]))

(def defaults
  {:asset-count 50
   :rows-per-asset 1000
   :repeat 3})

(def real-columns
  [:date :asset :open :high :low :close :volume :ticks])

(defn- asset-name [i]
  (str "ASSET-" i))

(defn- make-table
  "Build an index-backed stratum table with asset/date ordering matching the
   way bars are appended by the warehouse."
  [{:keys [asset-count rows-per-asset]}]
  (let [dates (long-array (for [i (range rows-per-asset)]
                            (* 86400000000 (inc i))))
        assets (into-array String
                           (mapcat (fn [a] (repeat rows-per-asset (asset-name a)))
                                   (range asset-count)))
        n (* asset-count rows-per-asset)
        all-dates (long-array (mapcat (fn [_] dates) (range asset-count)))]
    (st/ensure-indexed
     (st/make-dataset
      {:date all-dates
       :asset assets
       :open (double-array (range n))
       :high (double-array (range n))
       :low (double-array (range n))
       :close (double-array (range n))
       :volume (double-array (range n))
       ;; vary ticks so the column is not optimized into a constant chunk
       :ticks (long-array (map #(long (mod % 7)) (range n)))}
      {:name "us_d"}))))

(defn- in-clause [{:keys [asset-count]}]
  (str "asset in ("
       (str/join "," (map #(str "'" (asset-name %) "'") (range asset-count)))
       ")"))

(defn- row-sql [opts]
  (str "select " (str/join ", " (map name real-columns))
       " from us_d where " (in-clause opts)
       " order by asset, date"))

(defn- materialized-column-map
  "execute-projection's columnar branch reads the original column map, so
   index-backed columns must be materialized to arrays before querying."
  [ds]
  (into {}
        (map (fn [[k v]]
               (let [arr (if (:index v)
                           (idx/idx-materialize-to-array (:index v))
                           (:data v))]
                 [k (cond-> {:type (:type v) :data arr}
                      (:dict v) (assoc :dict (:dict v) :dict-type :string))])))
        (dataset/columns ds)))

(defn- micros-reader
  "tech.ml.dataset's :packed-instant is microseconds since epoch, the same
   unit stratum stores :date in. This keeps the date column zero-copy."
  [^longs micros]
  (let [n (alength micros)]
    (reify tech.v3.datatype.LongReader
      (elemwiseDatatype [_] :packed-instant)
      (lsize [_] n)
      (readLong [_ i] (aget micros (int i)))
      (readObject [_ i] (dtype-dt/microseconds-since-epoch->instant
                         (aget micros (int i)))))))

(defn- decode-dict [^longs codes dict]
  (let [n (alength codes)
        out (make-array String n)]
    (dotimes [i n]
      (let [code (aget codes i)]
        (aset out i (when (>= code 0)
                      (aget ^"[Ljava.lang.String;" dict (int code))))))
    out))

(defn- column [k data]
  (col-impl/new-column k data {:name k} (bitmap/->bitmap)))

(defn- columnar-result [mat-cols where select]
  (let [q (-> (sql/parse-sql
               (str "select " (str/join ", " (map name select))
                    " from us_d where " where)
               {"us_d" mat-cols})
              :query
              (dissoc :order :limit)
              (assoc :result :columns))]
    (query/q q)))

(defn- columnar-path
  "Return a tech.ml.dataset built from stratum columnar results."
  [table opts]
  (let [mat-cols (materialized-column-map table)
        where (in-clause opts)
        ;; 0.3.85 drops columns after the seventh, so request the first seven
        ;; bar columns and fetch :ticks in a second columnar query.
        cols-a (columnar-result mat-cols where
                               [:date :asset :open :high :low :close :volume])
        cols-b (columnar-result mat-cols where [:ticks])
        dict (:dict (get mat-cols :asset))
        columns [(column :date (micros-reader ^longs (:date cols-a)))
                 (column :asset (decode-dict ^longs (:asset cols-a) dict))
                 (column :open (:open cols-a))
                 (column :high (:high cols-a))
                 (column :low (:low cols-a))
                 (column :close (:close cols-a))
                 (column :volume (:volume cols-a))
                 (column :ticks (:ticks cols-b))]]
    (tds/new-dataset {:dataset-name "us_d"} columns)))

(defn- rows-path [table opts]
  (-> (st/q (row-sql opts) {"us_d" table})
      (bds/query-rows->bars-ds "us_d")))

(defn- time-ms [f]
  (let [t0 (System/nanoTime)]
    (f)
    (/ (- (System/nanoTime) t0) 1e6)))

(defn- median [xs]
  (let [xs (vec (sort xs))
        n (count xs)]
    (when (pos? n)
      (if (odd? n)
        (nth xs (quot n 2))
        (/ (+ (nth xs (dec (quot n 2)))
              (nth xs (quot n 2)))
           2.0)))))

(defn- bench [label f repeat]
  (f) ;; warm-up
  (let [times (mapv (fn [_] (time-ms f)) (range repeat))]
    {:path label
     :runs (mapv #(Math/round (double %)) times)
     :median-ms (Math/round (double (median times)))}))

(defn- column-cap-check
  "Show the 0.3.85 columnar-result cap: 7 data columns returned regardless
   of how many are selected."
  [table opts]
  (let [mat-cols (materialized-column-map table)
        where (in-clause opts)
        count-cols (fn [select]
                     (count (remove #{:n-rows}
                                    (keys (columnar-result mat-cols where select)))))]
    {:selected-7 (count-cols [:date :asset :open :high :low :close :volume])
     :selected-8 (count-cols [:date :asset :open :high :low :close :volume :ticks])}))

(defn run
  "clojure -X:experience entry point."
  [opts]
  (let [opts (merge defaults opts)
        {:keys [asset-count rows-per-asset repeat]} opts
        table (make-table opts)
        rows-path-result (rows-path table opts)
        columnar-ds (columnar-path table opts)
        columnar-sorted (tc/order-by columnar-ds [:asset :date])
        equality (= rows-path-result columnar-ds)
        sorted-equality (= rows-path-result columnar-sorted)
        cap (column-cap-check table opts)
        query-only (bench :query-only
                          #(st/q (row-sql opts) {"us_d" table})
                          repeat)
        rows (bench :rows
                    #(rows-path table opts)
                    repeat)
        columns (bench :columns
                       #(columnar-path table opts)
                       repeat)
        columns-sort (bench :columns+sort
                           #(tc/order-by (columnar-path table opts)
                                         [:asset :date])
                           repeat)
        sort-only (bench :sort-only
                        #(tc/order-by columnar-ds [:asset :date])
                        repeat)
        summary [query-only rows columns columns-sort sort-only]]
    (println "\nstratum -> tech.ml.dataset conversion benchmark")
    (println "assets:" asset-count
             "rows/asset:" rows-per-asset
             "total rows:" (* asset-count rows-per-asset)
             "repeat:" repeat)
    (println "row path equals source-order columnar path?" equality)
    (println "row path equals sorted columnar path?" sorted-equality)
    (println "columnar result cap:" (pr-str cap))
    (println "\nper-run milliseconds (warm run discarded)")
    (print-table [:path :runs :median-ms]
                 (mapv (fn [{:keys [path runs median-ms]}]
                         {:path path :runs (pr-str runs) :median-ms median-ms})
                       summary))
    {:options opts
     :equal? equality
     :equal-after-sort? sorted-equality
     :column-cap cap
     :summary summary}))