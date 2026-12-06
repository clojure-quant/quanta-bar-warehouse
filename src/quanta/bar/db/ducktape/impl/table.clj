(ns quanta.bar.db.ducktape.impl.table
  (:require
   [taoensso.timbre :as timbre :refer [debug info warn error]]
   [ducktape.core :as duckdb]
   [quanta.calendar.db.calendars :refer [get-calendar-list]]
   [quanta.calendar.db.interval :refer [all-intervals]]
   [quanta.bar.db.ducktape.impl.calendar :refer [bar-category->table-name]]
   [quanta.bar.db.ducktape.impl.ds :refer [empty-ds]]))

(defn make-table-defs [cals intervals]
  (let [make-one-cal (fn [c i]
                       [c i])]
    (->>
     (for [c cals
           i intervals]
       (make-one-cal c i))
     (into []))))

(defn- get-intervals []
  all-intervals)

(defn all-table-defs []
  (let [cals (get-calendar-list)
        intervals (get-intervals)]
    (make-table-defs cals intervals)))

(defn create-table [conn calendar]
  (let [ds (empty-ds calendar)
        table-name (bar-category->table-name calendar)]
    (debug "creating table: " table-name)
    (duckdb/create-table! conn ds)))

(defn init-tables! [conn]
  (info "init ducktape-db tables")
  (doall (map (partial create-table conn)
              (all-table-defs))))