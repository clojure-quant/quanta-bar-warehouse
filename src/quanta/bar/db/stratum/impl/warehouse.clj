(ns quanta.bar.db.stratum.impl.warehouse
  (:require
   [stratum.api :as st]
   [quanta.bar.db.stratum.impl.calendar :refer [bar-category->table-name]]
   [quanta.bar.db.stratum.impl.ds :as bds]
   [quanta.bar.db.stratum.impl.store :as store]))

(defn sql-query-warehouse [table-name]
  (str "select asset, min(date), max(date), count(*) "
       "from " table-name
       " group by asset"))

(defn warehouse-summary [db calendar]
  (let [table-name (bar-category->table-name calendar)]
    (when-let [table-ds (store/cached-table db table-name)]
      (-> (st/q (sql-query-warehouse table-name) {table-name table-ds})
          (bds/query-rows->summary-ds calendar)))))