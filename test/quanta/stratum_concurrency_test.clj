(ns quanta.stratum-concurrency-test
  "Stratum bardb tests.

   - multiple assets in ONE query (:asset vector)
   - multiple assets as multiple queries in flight at the same time
   - persistence across a stop/start of the bardb

   Stratum class files target JDK 22+, so on older JVMs the tests skip
   instead of breaking the whole suite."
  (:require
   [clojure.test :refer [deftest is testing use-fixtures]]
   [missionary.core :as m]
   [tablecloth.api :as tc]
   [tick.core :as t]
   [babashka.fs :as fs]
   [quanta.bar.protocol :as b]
   [quanta.bar.db.random :as r]
   [quanta.bar.multi-asset :refer [get-bars-assets]]))

(def series-count 50)
(def timeout-ms 60000)

(def window
  {:start (t/instant "2025-01-01T00:00:00Z")
   :end (t/instant "2025-03-01T00:00:00Z")})

(defn asset-name [i] (str "ASSET-" i))

(def all-assets (mapv asset-name (range series-count)))

(defn series-ds [i]
  (r/generate-series {:seed 42
                      :asset (asset-name i)
                      :calendar [:us :d]
                      :start (:start window)
                      :end (:end window)}))

(def stratum-supported?
  (>= (long (.feature (Runtime/version))) 22))

(def stratum-loaded?
  (and stratum-supported?
       (try
         (require 'quanta.bar.db.stratum)
         true
         (catch Throwable _ false))))

(def start-stratum
  (when stratum-loaded? (requiring-resolve 'quanta.bar.db.stratum/start-bardb-stratum)))

(def stop-stratum
  (when stratum-loaded? (requiring-resolve 'quanta.bar.db.stratum/stop-bardb-stratum)))

(def state (atom nil))

(defn with-stratum-db [f]
  (if-not stratum-loaded?
    (f)
    (let [dir (str (fs/create-temp-dir))
          path (str dir "/stratum")
          db (start-stratum path)]
      (try
        ;; setup: 50 deterministic random series, sequential appends
        (doseq [i (range series-count)]
          (m/? (b/append-bars db {:asset (asset-name i) :calendar [:us :d]}
                              (series-ds i))))
        (reset! state {:db db :path path :dir dir})
        (f)
        (finally
          (when-let [{:keys [db]} @state]
            (when db (stop-stratum db)))
          (fs/delete-tree dir))))))

(use-fixtures :once with-stratum-db)

(defn- expected-rows []
  (reduce + (map #(tc/row-count (series-ds %)) (range series-count))))

(deftest multiple-assets-in-one-query
  (if-not stratum-loaded?
    (is true "stratum tests skipped (JDK < 22)")
    (testing "one query with a vector of assets returns every asset"
      (let [db (:db @state)
            ds (m/? (b/get-bars db {:asset all-assets :calendar [:us :d]} window))]
        (is (= (expected-rows) (tc/row-count ds)))
        (is (= (set all-assets) (set (:asset ds))))))))

(deftest multiple-assets-in-concurrent-queries
  (if-not stratum-loaded?
    (is true "stratum tests skipped (JDK < 22)")
    (testing "one in-flight query per asset, all at the same time"
      (let [db (:db @state)
            tasks (mapv (fn [asset]
                          (b/get-bars db {:asset asset :calendar [:us :d]} window))
                        all-assets)
            results (deref (future (m/? (apply m/join vector tasks)))
                           timeout-ms ::timeout)]
        (is (not= ::timeout results) "concurrent loads must not deadlock")
        (when (not= ::timeout results)
          (is (= series-count (count results)))
          (doseq [[i ds] (map-indexed vector results)]
            (is (= (tc/row-count (series-ds i)) (tc/row-count ds))
                (str "row count for " (asset-name i)))
            (is (= #{(asset-name i)} (set (:asset ds)))
                (str "asset for " (asset-name i)))))))))

(deftest multiple-assets-through-multi-asset-helper
  (if-not stratum-loaded?
    (is true "stratum tests skipped (JDK < 22)")
    (testing "quanta.bar.multi-asset/get-bars-assets works with stratum"
      (let [db (:db @state)
            result (deref (future
                            (m/? (get-bars-assets db {:asset all-assets
                                                      :calendar [:us :d]}
                                                  window)))
                          timeout-ms ::timeout)]
        (is (not= ::timeout result))
        (when (not= ::timeout result)
          (is (= (set all-assets) (set (keys result))))
          (is (= (expected-rows) (reduce + (map tc/row-count (vals result))))))))))

(deftest persists-across-reopen
  (if-not stratum-loaded?
    (is true "stratum tests skipped (JDK < 22)")
    (testing "a new bardb handle on the same path sees all assets"
      (let [{:keys [db path]} @state]
        (stop-stratum db)
        (let [db2 (start-stratum path)]
          (try
            (let [ds (m/? (b/get-bars db2 {:asset all-assets :calendar [:us :d]} window))]
              (is (= (expected-rows) (tc/row-count ds)))
              (is (= (set all-assets) (set (:asset ds)))))
            (finally
              (stop-stratum db2)
              (swap! state assoc :db nil))))))))