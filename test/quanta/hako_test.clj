(ns quanta.hako-test
  "Parity test for the file-based bardb backends.

   Runs the same append/get/summary/delete assertions against nippy and
   hako (raw and gzip) so the new hako API is checked against the existing
   nippy behaviour."
  (:require
   [clojure.test :refer [deftest is testing]]
   [missionary.core :as m]
   [tablecloth.api :as tc]
   [tick.core :as t]
   [babashka.fs :as fs]
   [quanta.bar.protocol :as b]
   [quanta.bar.db.nippy :as nippy]
   [quanta.bar.db.hako :as hako]))

(def bars
  (tc/dataset [{:date (t/instant "1999-12-31T00:00:00Z")
                :open 1.0 :high 1.0 :low 1.0 :close 1.0
                :volume 1.0 :ticks 0}
               {:date (t/instant "2000-12-31T00:00:00Z")
                :open 2.0 :high 2.0 :low 2.0 :close 2.0
                :volume 2.0 :ticks 0}]))

(def opts {:asset "QQQ" :calendar [:us :d]})

(defn- assert-bars [expected actual]
  (is (= (set (tc/column-names expected)) (set (tc/column-names actual)))
      "column names")
  (doseq [column [:date :open :high :low :close :volume :ticks :asset]]
    (is (= (column expected) (column actual))
        (str "column " column)))
  (is (= :packed-instant (-> actual :date meta :datatype))
      "date column must round-trip as packed-instant"))

(defn- run-backend-test [label start-db]
  (testing label
    (let [dir (str (fs/create-temp-dir) "/")
          db (start-db dir)]
      (try
        (is (nil? (m/? (b/append-bars db opts bars))))

        (let [read-ds (m/? (b/get-bars db opts {}))]
          (assert-bars (tc/add-column bars :asset "QQQ") read-ds))

        (let [summary (m/? (b/summary db {:calendar [:us :d]}))
              row (first (tc/rows summary :as-maps))]
          (is (= "QQQ" (:asset row)))
          (is (= 2 (:count row)))
          (is (= (t/instant "1999-12-31T00:00:00Z") (:start row)))
          (is (= (t/instant "2000-12-31T00:00:00Z") (:end row)))
          (is (= 1.0 (:low row)))
          (is (= 2.0 (:high row))))

        (is (nil? (m/? (b/append-bars db (assoc opts :write-mode :append) bars))))
        (let [read-ds (m/? (b/get-bars db opts {}))]
          (is (= 4 (tc/row-count read-ds)) "append doubles the row count")
          (assert-bars (tc/add-column (tc/concat bars bars) :asset "QQQ") read-ds))

        (is (true? (m/? (b/delete-bars db opts))))
        (is (empty? (fs/list-dir dir)) "delete removes the asset file")

        (finally
          (fs/delete-tree dir))))))

(deftest nippy-hako-parity
  (run-backend-test "nippy"
                    (fn [dir] (nippy/start-bardb-nippy dir)))
  (run-backend-test "hako raw"
                    (fn [dir] (hako/start-bardb-hako dir {:compress? false})))
  (run-backend-test "hako gzip"
                    (fn [dir] (hako/start-bardb-hako dir {:compress? true}))))