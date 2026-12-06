(ns quanta.ducktape-test
  "Round-trip test for the ducktape-backed bardb."
  (:require
   [clojure.test :refer [deftest is testing]]
   [tick.core :as t]
   [tablecloth.api :as tc]
   [missionary.core :as m]
   [babashka.fs :as fs]
   [quanta.calendar.window :refer [date-range->window]]
   [quanta.bar.protocol :as b]
   [quanta.bar.db.ducktape :as ducktape]))

(def ds-write
  (tc/dataset [{:date (-> "1999-12-31T00:00:00Z" t/instant) :asset "QQQ"
                :open 1.0 :high 1.0 :low 1.0 :close 1.0 :volume 1.0 :ticks 0}
               {:date (-> "2000-12-31T00:00:00Z" t/instant) :asset "QQQ"
                :open 1.0 :high 1.0 :low 1.0 :close 1.0 :volume 1.0 :ticks 0}]))

(def summary-should
  (tc/dataset [{:asset "QQQ"
                :start (-> "1999-12-31T00:00:00Z" t/instant)
                :end (-> "2000-12-31T00:00:00Z" t/instant)
                :count 2}]))

(deftest ducktape-roundtrip
  (testing "append, read window and summary through the ducktape backend"
    (let [db-file (str (fs/create-temp-dir) "/ducktape-test.ddb")
          db (ducktape/start-bardb-ducktape db-file)]
      (try
        (m/? (b/append-bars db {:asset "QQQ"
                                :calendar [:us :d]} ds-write))

        (let [window (date-range->window
                      [:us :d]
                      {:start (-> "1999-02-01T20:00:00Z" t/instant)
                       :end (-> "2001-03-01T20:00:00Z" t/instant)})
              ds-read (m/? (b/get-bars db
                                       {:asset "QQQ"
                                        :calendar [:us :d]}
                                       window))]
          (is (= ds-write ds-read) "reloaded dataset must be equal"))

        (let [summary-read (m/? (b/summary db {:calendar [:us :d]}))]
          (is (= summary-should summary-read) "warehouse summary should match the series"))

        (finally
          (ducktape/stop-bardb-ducktape db)
          (fs/delete-if-exists db-file))))))