(ns dev.bardb.perf-compare
  "Performance comparison between the duckdb and stratum bardb backends.

   Run with:

     clojure -X:performance

   or override the defaults:

     clojure -X:performance :asset-n 100 :repeat 5

   Both backends receive the exact same generated bars. Two read shapes are
   measured:
     :one-query    all assets in one get-bars call (:asset vector)
     :multi-query  one get-bars call per asset, all in flight at once
                   through quanta.bar.multi-asset/get-bars-assets"
  (:require
   [clojure.pprint :refer [print-table]]
   [babashka.fs :as fs]
   [tablecloth.api :as tc]
   [tick.core :as t]
   [missionary.core :as m]
   [quanta.bar.protocol :as b]
   [quanta.bar.multi-asset :refer [get-bars-assets]]
   [quanta.bar.db.random :refer [generate-series]]
   [quanta.bar.db.duck :as duck]
   [quanta.bar.db.stratum :as stratum]))

(def defaults
  {:asset-n 50
   :start "2005-01-01T00:00:00Z"
   :end "2025-03-01T00:00:00Z"
   :repeat 3
   :timeout-ms 600000
   :seed 42})

(defn- asset-name [i]
  (str "ASSET-" i))

(defn- ms [t0]
  (/ (- (System/nanoTime) t0) 1e6))

(defn- await
  [task timeout-ms]
  (deref (future (m/? task)) timeout-ms ::timeout))

(defn- timed [f]
  (let [t0 (System/nanoTime)
        value (f)]
    {:ms (ms t0) :value value}))

(defn- generate-all-bars [{:keys [asset-n seed] :as opts}]
  (let [start (t/instant (:start opts))
        end (t/instant (:end opts))
        window {:start start :end end}]
    {:window window
     :bars (mapv (fn [i]
                   (let [asset (asset-name i)]
                     {:asset asset
                      :ds (generate-series {:seed seed
                                            :asset asset
                                            :calendar [:us :d]
                                            :start start
                                            :end end})}))
                 (range asset-n))}))

(defn- rows-of [value]
  (cond
    (nil? value) 0
    (= ::timeout value) 0
    ;; tech.ml.datasets are IPersistentMaps too, so this check must come first.
    (tc/dataset? value) (tc/row-count value)
    (map? value) (reduce + (map tc/row-count (vals value)))
    :else (tc/row-count value)))

(defn- one-query [db assets window timeout-ms]
  (await (b/get-bars db {:asset assets :calendar [:us :d]} window)
         timeout-ms))

(defn- multi-query [db assets window timeout-ms]
  (await (get-bars-assets db {:asset assets :calendar [:us :d]} window)
         timeout-ms))

(defn- bench-read
  [backend db assets opts]
  (let [{:keys [window timeout-ms repeat]} opts
        run! (fn [f]
               (let [r (timed #(f db assets window timeout-ms))]
                 {:backend backend
                  :ms (:ms r)
                  :timed-out? (= ::timeout (:value r))
                  :rows (rows-of (:value r))
                  :assets (count assets)}))]
    ;; warm-up: let the query engine/JIT reach steady state
    (one-query db assets window timeout-ms)
    (for [[test f] [[:one-query one-query]
                    [:multi-query multi-query]]
          run (range repeat)]
      (assoc (run! f) :test test :run (inc run)))))

(defn- median [xs]
  (let [xs (vec (sort xs))
        n (count xs)]
    (when (pos? n)
      (if (odd? n)
        (nth xs (quot n 2))
        (/ (+ (nth xs (dec (quot n 2)))
              (nth xs (quot n 2)))
           2.0)))))

(defn- summarize [rows]
  (->> rows
       (group-by :test)
       (mapv (fn [[test rs]]
               (let [duck-ms (median (keep #(when (= :duck (:backend %)) (:ms %)) rs))
                     stratum-ms (median (keep #(when (= :stratum (:backend %)) (:ms %)) rs))]
                 {:test test
                  :duck-ms duck-ms
                  :stratum-ms stratum-ms
                  :stratum/duck (when (and duck-ms stratum-ms (pos? duck-ms))
                                  (/ stratum-ms duck-ms))
                  :rows (:rows (first rs))})))
       (sort-by :test)))

(defn- round-ms [x]
  (when x (Math/round (double x))))

(defn- round-ratio [x]
  (when x (/ (Math/round (* 1000.0 (double x))) 1000.0)))

(defn- benchmark-runs-print [rows]
  (print-table [:backend :test :run :ms :rows :assets :timed-out?]
               (mapv #(update % :ms round-ms) rows)))

(defn- benchmark-summary-print [rows]
  (print-table [:test :duck-ms :stratum-ms :stratum/duck :rows]
               (mapv (fn [r]
                       (cond-> r
                         (:duck-ms r) (update :duck-ms round-ms)
                         (:stratum-ms r) (update :stratum-ms round-ms)
                         (:stratum/duck r) (update :stratum/duck round-ratio)))
                     rows)))

(defn compare-backends
  "clojure -X:performance entry point."
  [opts]
  (let [opts (merge defaults opts)
        {:keys [asset-n repeat]} opts
        {:keys [window bars]} (generate-all-bars opts)
        assets (mapv :asset bars)
        temp-dir (str (fs/create-temp-dir))
        duck-path (str temp-dir "/perf.ddb")
        stratum-path (str temp-dir "/stratum")
        duck-db (duck/start-bardb-duck duck-path)
        stratum-db (stratum/start-bardb-stratum stratum-path)]
    (try
      (println "generated" asset-n "assets,"
               (reduce + (map #(tc/row-count (:ds %)) bars)) "bars")
      (doseq [{:keys [asset ds]} bars]
        (m/? (b/append-bars duck-db {:asset asset :calendar [:us :d]} ds))
        (m/? (b/append-bars stratum-db {:asset asset :calendar [:us :d]} ds)))
      (println "wrote both backends; benchmarking reads...")
      (let [rows (into []
                       (concat (bench-read :duck duck-db assets opts)
                               (bench-read :stratum stratum-db assets opts)))]
        (println "\nindividual runs (ms)")
        (benchmark-runs-print rows)
        (println "\nmedian comparison")
        (benchmark-summary-print (summarize rows))
        {:assets asset-n
         :repeat repeat
         :window window
         :runs rows
         :summary (summarize rows)})
      (finally
        (duck/stop-bardb-duck duck-db)
        (stratum/stop-bardb-stratum stratum-db)
        (fs/delete-tree temp-dir)))))