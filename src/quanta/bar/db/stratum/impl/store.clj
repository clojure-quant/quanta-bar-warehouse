(ns quanta.bar.db.stratum.impl.store
  "Konserve-backed stratum store and the per-bardb table cache.

   Stratum datasets are immutable values; the cache only saves a load per
   query. It is safe to read without a lock, mutations go through the
   bardb's lock and re-publish the synced dataset."
  (:require
   [taoensso.timbre :as timbre :refer [info]]
   [konserve.filestore :as kfs]
   [stratum.api :as st]
   [stratum.storage :as storage]))

(defn connect-store [base-path]
  (info "starting stratum store: " base-path)
  (kfs/connect-fs-store base-path :opts {:sync? true}))

(defn table-exists? [store table-name]
  (some? (storage/load-dataset-head store table-name)))

(defn load-table [store table-name]
  (when (table-exists? store table-name)
    (st/load store table-name)))

(defn cached-table
  "Return the cached dataset for table-name, loading it from the store on
   first use. Returns nil when the table does not exist yet."
  [{:keys [store cache]} table-name]
  (or (get @cache table-name)
      (when-let [ds (load-table store table-name)]
        (swap! cache assoc table-name ds)
        ds)))

(defn with-lock
  "Run f while holding the bardb's write lock. A ReentrantLock is used
   (rather than `locking` on a map field) so the lock is unambiguously a
   shared object rather than an object created inside the critical section."
  [{:keys [lock]} f]
  (let [^java.util.concurrent.locks.Lock lock lock]
    (.lock lock)
    (try
      (f)
      (finally
        (.unlock lock)))))

(defn cache-table! [{:keys [cache]} table-name ds]
  (swap! cache assoc table-name ds)
  ds)

(defn sync-table!
  "Persist ds as table-name's branch and refresh the cache."
  [{:keys [store] :as db} table-name ds]
  (let [synced (-> ds
                   st/ensure-indexed
                   (st/sync! store table-name))]
    (cache-table! db table-name synced)))