(ns quanta.bar.db.stratum
  "Stratum-backed bardb - the same bar protocol the duckdb backend implements.

   Storage layout matches duckdb: one stratum table (branch) per
   [market interval] calendar, with columns
   [:date :open :high :low :close :volume :ticks :asset].

   Unlike duckdb there is no connection pool. A stratum dataset is an
   immutable Clojure value, so any number of readers can query the cached
   table concurrently. Writers serialise on `lock` and publish a new branch
   head after each append/delete."
  (:require
   [taoensso.timbre :as timbre :refer [info]]
   [missionary.core :as m]
   [quanta.bar.protocol :refer [bardb barsource]]
   [quanta.bar.db.stratum.impl.store :as store]
   [quanta.bar.db.stratum.impl.get-bars :as get-bars]
   [quanta.bar.db.stratum.impl.append-bars :as append-bars]
   [quanta.bar.db.stratum.impl.delete :as delete]
   [quanta.bar.db.stratum.impl.warehouse :as warehouse]))

(defrecord bardb-stratum [store cache lock base-path]
  barsource
  (get-bars [this opts window]
    (m/via m/blk (get-bars/get-bars this opts window)))
  bardb
  (append-bars [this opts bar-ds]
    (m/via m/blk (append-bars/append-bars this opts bar-ds)))
  (delete-bars [this opts]
    (m/via m/blk (delete/delete-bars this (:calendar opts) (:asset opts))))
  (summary [this {:keys [calendar]}]
    (m/via m/blk (warehouse/warehouse-summary this calendar))))

(defn start-bardb-stratum
  "Open (or create) a stratum bardb at base-path.

   Requirements: JDK 22+ and
   --add-modules=jdk.incubator.vector
   --enable-native-access=ALL-UNNAMED"
  [base-path]
  (info "stratum start base-path: " base-path)
  (let [store (store/connect-store base-path)]
    (bardb-stratum. store (atom {}) (java.util.concurrent.locks.ReentrantLock.) base-path)))

(defn stop-bardb-stratum
  "Stratum has no pooled connections to disconnect. Synced generations are
   already durable; dropping the cache is enough."
  [_state]
  nil)