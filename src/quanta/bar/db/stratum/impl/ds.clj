(ns quanta.bar.db.stratum.impl.ds
  "Conversions between bar datasets and stratum datasets.

   Bars travel through the engine as tech.ml.datasets with :date values
   (instants), while stratum stores dates as int64 epoch microseconds. The
   helpers here are the only place that needs to know about that difference."
  (:require
   [clojure.string :as str]
   [clojure.set :refer [subset?]]
   [tick.core :as t]
   [tablecloth.api :as tc]
   [stratum.api :as st]))

(def ^:private date-unit
  "date is stored as epoch microseconds, matching stratum's canonical
   TIMESTAMP precision and its SQL date literals."
  1000)

(defn instant->micros [dt]
  (when dt
    (* date-unit (.toEpochMilli ^java.time.Instant (t/instant dt)))))

(defn micros->instant [micros]
  (when micros
    (t/instant (long (quot (long micros) date-unit)))))

(defn- has-col? [ds col]
  (some #{col} (tc/column-names ds)))

(defn- has-dohlcv? [ds]
  (subset? #{:date :open :high :low :close :volume}
           (set (tc/column-names ds))))

(declare empty-bars-ds)

(defn bars->row-maps
  "Turn one bar dataset into row maps whose :date is epoch microseconds.

   `asset` is used when the incoming dataset does not carry an :asset column
   (the usual case - the engine appends one asset at a time)."
  [ds asset]
  (assert (has-dohlcv? ds)
          "ds needs to have columns [:date :open :high :low :close :volume]")
  (let [n (tc/row-count ds)
        dates (:date ds)
        opens (:open ds)
        highs (:high ds)
        lows (:low ds)
        closes (:close ds)
        volumes (:volume ds)
        ticks (when (has-col? ds :ticks) (:ticks ds))
        assets (when (has-col? ds :asset) (:asset ds))]
    (when (and assets (vector? asset))
      (throw (ex-info "cannot append a vector of assets without an :asset column"
                      {:asset asset})))
    (mapv (fn [i]
            {:date (instant->micros (nth dates i))
             :asset (if assets (nth assets i) asset)
             :open (double (nth opens i))
             :high (double (nth highs i))
             :low (double (nth lows i))
             :close (double (nth closes i))
             :volume (double (nth volumes i))
             :ticks (long (or (and ticks (nth ticks i)) 0))})
          (range n))))

(defn rows->column-map
  "Build a stratum column map from row maps carrying :date in microseconds."
  [rows]
  {:date (long-array (map :date rows))
   :asset (into-array String (map :asset rows))
   :open (double-array (map :open rows))
   :high (double-array (map :high rows))
   :low (double-array (map :low rows))
   :close (double-array (map :close rows))
   :volume (double-array (map :volume rows))
   :ticks (long-array (map :ticks rows))})

(defn rows->stratum-ds
  "Create an (array-backed) stratum dataset from row maps."
  [rows table-name]
  (st/make-dataset (rows->column-map rows) {:name table-name}))

(defn query-rows->bars-ds
  "Convert stratum query result rows to the tablecloth bar dataset the
   bar protocol promises."
  [rows table-name]
  (if (seq rows)
    (-> (mapv (fn [row]
                {:date (micros->instant (:date row))
                 :asset (:asset row)
                 :open (double (:open row))
                 :high (double (:high row))
                 :low (double (:low row))
                 :close (double (:close row))
                 :volume (double (:volume row))
                 :ticks (long (or (:ticks row) 0))})
              rows)
        (tc/dataset)
        (tc/select-columns [:date :open :high :low :close :volume :ticks :asset])
        (tc/set-dataset-name table-name))
    (empty-bars-ds table-name)))

(defn empty-bars-ds
  "Placeholder dataset for an empty query, matching the duckdb backend's
   empty-ds shape so callers can treat both backends alike."
  [table-name]
  (-> (tc/dataset [{:asset "000"
                    :date (t/instant)
                    :open 0.0 :high 0.0 :low 0.0 :close 0.0
                    :volume 0.0
                    :ticks 0}])
      (tc/set-dataset-name table-name)))

(defn query-rows->summary-ds
  "Convert `group by asset` rows (min/max/count) to the warehouse summary
   dataset shape used by the duckdb backend."
  [rows calendar]
  (when (seq rows)
    (-> (mapv (fn [row]
                {:asset (:asset row)
                 :start (micros->instant (:min row))
                 :end (micros->instant (:max row))
                 :count (long (or (:count row) (:_count row)))})
              rows)
        (tc/dataset)
        (tc/select-columns [:asset :start :end :count])
        (tc/order-by :asset)
        (tc/set-dataset-name (str "warehouse " calendar)))))

;;; SQL helpers shared by get-bars / delete / summary

(defn sql-quote [s]
  (str "'" (str/replace (str s) "'" "''") "'"))

(defn sql-assets [asset multiple?]
  (if multiple?
    (str " asset in ("
         (str/join "," (map sql-quote asset))
         ")")
    (str " asset = " (sql-quote asset))))