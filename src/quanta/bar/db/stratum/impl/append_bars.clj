(ns quanta.bar.db.stratum.impl.append-bars
  (:require
   [stratum.dataset :as dataset]
   [stratum.api :as st]
   [quanta.bar.db.stratum.impl.calendar :refer [bar-category->table-name]]
   [quanta.bar.db.stratum.impl.ds :as bds]
   [quanta.bar.db.stratum.impl.store :as store]))

(defn- append-rows! [transient-ds rows]
  (doseq [row rows]
    (dataset/append! transient-ds row))
  transient-ds)

(defn append-bars
  "Append bars to the table for the requested calendar.

  Appends are copy-on-write: an existing stratum dataset is forked, rows are
  appended to its transient view, and the result is persisted as the table
  branch. A new table is seeded from the incoming rows."
  [db {:keys [calendar asset]} bars-ds]
  (let [table-name (bar-category->table-name calendar)
        rows (bds/bars->row-maps bars-ds asset)]
    (when (seq rows)
      (store/with-lock db
        #(if-let [existing (store/cached-table db table-name)]
           (let [persistent-ds (-> (st/fork existing)
                                   (transient)
                                   (append-rows! rows)
                                   (persistent!))]
             (store/sync-table! db table-name persistent-ds))
           (store/sync-table! db table-name
                              (bds/rows->stratum-ds rows table-name)))))))