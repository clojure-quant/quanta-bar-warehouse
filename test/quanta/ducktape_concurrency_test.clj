(ns quanta.ducktape-concurrency-test
  "Proves that more concurrent queries than pool connections work through
   the ducktape backend: 50 series loaded at once through a pool of 8
   ducktape connections."
  (:require
   [clojure.test :refer [deftest is testing]]
   [missionary.core :as m]
   [tablecloth.api :as tc]
   [tick.core :as t]
   [babashka.fs :as fs]
   [quanta.bar.protocol :as b]
   [quanta.bar.db.random :as r]
   [quanta.bar.db.ducktape :as ducktape]))

(def series-count 50)

;; the pool size is hard-coded to 8 in quanta.bar.db.ducktape/ducktape-start-impl
(def pool-size 8)

(defn asset-name [i] (str "ASSET-" i))

(def window
  {:start (t/instant "2025-01-01T00:00:00Z")
   :end (t/instant "2025-03-01T00:00:00Z")})

(defn series-ds [i]
  (r/generate-series {:seed 42
                      :asset (asset-name i)
                      :calendar [:us :d]
                      :start (:start window)
                      :end (:end window)}))

(deftest loads-50-series-concurrently
  (testing "50 simultaneous reads through a pool of 8 ducktape connections"
    (let [db-file (str (fs/create-temp-dir) "/ducktape-concurrency.ddb")
          db (ducktape/start-bardb-ducktape db-file)]
      (try
        ;; setup: write 50 deterministic random series (sequential)
        (doseq [i (range series-count)]
          (m/? (b/append-bars db {:asset (asset-name i) :calendar [:us :d]}
                              (series-ds i))))
        ;; the actual test: 50 reads in flight at the same time
        (let [tasks (for [i (range series-count)]
                      (b/get-bars db {:asset (asset-name i) :calendar [:us :d]} window))
              results (deref (future (m/? (apply m/join vector tasks)))
                             60000 ::timeout)]
          (is (> (count tasks) pool-size)
              "more concurrent reads than pool connections")
          (is (not= ::timeout results) "50 concurrent loads must not deadlock")
          (when (not= ::timeout results)
            (is (= series-count (count results)))
            (doseq [[i ds] (map-indexed vector results)]
              (is (= (tc/row-count (series-ds i)) (tc/row-count ds))
                  (str "row count for series " i))
              (is (= #{(asset-name i)} (set (:asset ds)))
                  (str "asset for series " i)))))
        (finally
          (ducktape/stop-bardb-ducktape db)
          (fs/delete-if-exists db-file))))))