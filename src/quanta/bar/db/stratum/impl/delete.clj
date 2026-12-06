(ns quanta.bar.db.stratum.impl.delete
  (:require
   [stratum.dataset :as dataset]
   [stratum.api :as st]
   [quanta.bar.db.stratum.impl.calendar :refer [bar-category->table-name]]
   [quanta.bar.db.stratum.impl.store :as store]))

(defn delete-bars
  "Physically remove every row for asset from the calendar's table."
  [db calendar asset]
  (let [table-name (bar-category->table-name calendar)]
    (store/with-lock db
      #(when-let [existing (store/cached-table db table-name)]
         (let [transient-ds (transient (st/fork existing))]
           (dataset/retract! transient-ds {:where [:= :asset asset]})
           (store/sync-table! db table-name (persistent! transient-ds)))))))