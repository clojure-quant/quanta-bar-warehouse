(ns quanta.bar.db.ducktape
  "DuckDB bardb backed by ducktape (Panama FFM) instead of tmducken (JNA).

   Implements the same bardb/barsource protocols and the same table layout
   as quanta.bar.db.duck, so the two backends can be compared directly.

   Requirements:
   - JDK 22+ (ducktape uses java.lang.foreign)
   - DuckDB 1.5+
   - JVM option --enable-native-access=ALL-UNNAMED"
  (:require
   [taoensso.timbre :as timbre :refer [debug info error]]
   [clojure.java.io :as java-io]
   [babashka.fs :as fs]
   [ducktape.core :as duckdb]
   [quanta.calendar.window :refer [window->close-range]]
   [quanta.bar.protocol :refer [bardb barsource]]
   [quanta.bar.db.ducktape.impl.pool :refer [start-pool-actor with-conn]]
   [quanta.bar.db.ducktape.impl.get-bars :refer [get-bars]]
   [quanta.bar.db.ducktape.impl.append-bars :refer [append-bars]]
   [quanta.bar.db.ducktape.impl.delete :refer [delete-bars]]
   [quanta.bar.db.ducktape.impl.warehouse :refer [warehouse-summary]]
   [quanta.bar.db.ducktape.impl.table :refer [init-tables!]]))

;; https://github.com/dynamic-alpha/ducktape

(defn- exists-db? [db-filename]
  (.exists (java-io/file db-filename)))

(defn find-duckdb-so []
  (or (System/getenv "DUCKDB_HOME")
      (System/getenv "DUCKDB_LIB_DIR")
      "./binaries"))

(defn- ducktape-start-impl [db-filename]
  (let [duckdb-home (find-duckdb-so)]
    (info "starting ducktape with duck-db-lib dir: " duckdb-home)
    (when-not (fs/exists? duckdb-home)
      (throw (ex-info "duckdb-dll-path not found. Set DUCKDB_HOME/DUCKDB_LIB_DIR or ./binaries "
                      {:duckdb-home duckdb-home})))
    (duckdb/initialize! {:duckdb-home duckdb-home})
    (let [new? (not (exists-db? db-filename))
          db (duckdb/open-db db-filename)
          conn (duckdb/connect db)]
      {:db db
       :conn conn
       :pool (start-pool-actor {:db db :size 8})
       :new? new?})))

(defn- ducktape-stop-impl [{:keys [db conn pool] :as session}]
  (try
    (info "ducktape stop. session: " (keys session))
    (when pool
      ((:stop pool)))
    (when conn
      (duckdb/disconnect conn))
    (when db
      (duckdb/close-db db))
    (catch Exception ex
      (error "ducktape stop exception: " (ex-message ex)))))

(defrecord bardb-ducktape [db conn new? pool]
  barsource
  (get-bars [_ opts window]
    (let [; allow to pass in a calendar/window which does not have :start :end
          window (if (:window window) (window->close-range window) window)]
      (with-conn pool (get-bars c opts window))))
  bardb
  (append-bars [_ opts bar-ds]
    (with-conn pool (append-bars c opts bar-ds)))
  (delete-bars [_ opts]
    (with-conn pool (delete-bars c (:calendar opts) (:asset opts))))
  (summary [_ {:keys [calendar]}]
    (with-conn pool (warehouse-summary c calendar))))

(defn start-bardb-ducktape [opts]
  (let [{:keys [db conn new? pool]} (ducktape-start-impl opts)]
    (when new?
      (init-tables! conn))
    (bardb-ducktape. db conn new? pool)))

(defn stop-bardb-ducktape [state]
  (ducktape-stop-impl state))