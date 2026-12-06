(ns quanta.bar.db.stratum.impl.get-bars
  (:require
   [stratum.api :as st]
   [quanta.bar.db.stratum.impl.calendar :refer [bar-category->table-name]]
   [quanta.bar.db.stratum.impl.ds :as bds]
   [quanta.bar.db.stratum.impl.store :as store]))

(defn asset-multiple? [asset]
  (vector? asset))

(defn- sql-date-range [{:keys [start end]}]
  (cond
    (and start end) (str " and date >= " start " and date <= " end)
    start (str " and date >= " start)
    end (str " and date <= " end)
    :else ""))

(defn sql-bars [table-name {:keys [asset] :as _opts} {:keys [end n] :as window}]
  (let [multiple? (asset-multiple? asset)
        _ (when (and multiple? end n)
            (throw (ex-info "get-bars with :n only supports a single asset"
                            {:asset asset :window window})))]
    (str "select * from " table-name
         " where " (bds/sql-assets asset multiple?)
         (sql-date-range window)
         (cond
           (and end n)
           (str " order by date desc limit " (long n))
           multiple?
           " order by asset, date"
           :else
           " order by date"))))

(defn get-bars
  "Returns a tablecloth bar dataset for asset(s) + calendar + window."
  [db {:keys [asset calendar] :as opts} {:keys [start end n] :as window}]
  (let [calendar (or calendar (:calendar opts))
        table-name (bar-category->table-name calendar)
        window (cond-> window
                 start (assoc :start (bds/instant->micros start))
                 end (assoc :end (bds/instant->micros end)))
        empty-assets? (and (vector? asset) (empty? asset))
        rows (when-not empty-assets?
               (when-let [table-ds (store/cached-table db table-name)]
                 (st/q (sql-bars table-name opts window) {table-name table-ds})))]
    (cond
      empty-assets?
      (bds/empty-bars-ds table-name)

      (nil? rows)
      (bds/empty-bars-ds table-name)

      (and end n (empty? rows))
      (throw (ex-info "empty-bars" {:asset asset
                                    :calendar calendar
                                    :n n
                                    :dt end}))

      :else
      (bds/query-rows->bars-ds (if (and end n) (reverse rows) rows)
                               table-name))))