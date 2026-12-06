(ns dev.bardb.perf-compare-ducktape
  "Performance comparison between the two DuckDB bindings:

     :tmducken  quanta.bar.db.duck       (tmducken / JNA)
     :ducktape  quanta.bar.db.ducktape   (ducktape / Panama FFM)

   Both backends receive the exact same generated bars and use the same
   DuckDB shared library. Per run a fresh DB file is created for each
   backend, so write timings include a fresh table/appender setup but not
   backend start-up or table creation.

   Run with:

     clojure -X:performance-ducktape

   or override the defaults:

     clojure -X:performance-ducktape :asset-n 100 :repeat 5

   Measured:
     :write         append all assets through append-bars
     :single-query  get-bars for one asset
     :one-query     get-bars for all assets in one call (:asset vector)
     :multi-query   one get-bars call per asset, all in flight"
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
   [quanta.bar.db.ducktape :as ducktape]))

(def defaults
  {:asset-n 50
   :start "2005-01-01T00:00:00Z"
   :end "2025-03-01T00:00:00Z"
   :repeat 3
   :timeout-ms 600000
   :seed 42})

(def backends
  {:tmducken {:start duck/start-bardb-duck
              :stop duck/stop-bardb-duck}
   :ducktape {:start ducktape/start-bardb-ducktape
              :stop ducktape/stop-bardb-ducktape}})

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

(defn- safe-stop! [backend db]
  (when db
    (try
      ((:stop (backends backend)) db)
      (catch Exception _
        nil))))

(defn- with-backend
  "Starts a backend on a fresh DB file, calls f with the handle, then stops it."
  [backend f]
  (let [temp-dir (str (fs/create-temp-dir))
        db-file (str temp-dir "/perf.ddb")
        db ((:start (backends backend)) db-file)]
    (try
      (f db)
      (finally
        (safe-stop! backend db)
        (fs/delete-tree temp-dir)))))

(defn- append-all!
  [db bars timeout-ms]
  (timed
   (fn []
     (reduce (fn [timed-out? {:keys [asset ds]}]
               (let [r (await (b/append-bars db
                                             {:asset asset :calendar [:us :d]}
                                             ds)
                              timeout-ms)]
                 (or timed-out? (= ::timeout r))))
             false
             bars))))

(defn- single-query [db asset window timeout-ms]
  (await (b/get-bars db {:asset asset :calendar [:us :d]} window)
         timeout-ms))

(defn- one-query [db assets window timeout-ms]
  (await (b/get-bars db {:asset assets :calendar [:us :d]} window)
         timeout-ms))

(defn- multi-query [db assets window timeout-ms]
  (await (get-bars-assets db {:asset assets :calendar [:us :d]} window)
         timeout-ms))

(defn- warm-up! [backend bars window timeout-ms]
  (let [{:keys [asset ds]} (first bars)]
    (with-backend
      backend
      (fn [db]
        (await (b/append-bars db {:asset asset :calendar [:us :d]} ds) timeout-ms)
        (one-query db [asset] window timeout-ms)))))

(defn- bench-write [backend bars opts]
  (let [{:keys [timeout-ms repeat]} opts
        total-rows (reduce + (map #(tc/row-count (:ds %)) bars))]
    (with-backend
      backend
      (fn [db]
        (vec
         (for [run (range repeat)]
           (let [r (append-all! db bars timeout-ms)]
             {:backend backend
              :phase :write
              :test :write
              :run (inc run)
              :ms (:ms r)
              :timed-out? (boolean (:value r))
              :rows total-rows})))))))

(defn- bench-read [backend db assets opts]
  (let [{:keys [window timeout-ms repeat]} opts
        single-asset (first assets)
        run! (fn [test f]
               (let [r (timed #(f))]
                 {:backend backend
                  :phase :read
                  :test test
                  :ms (:ms r)
                  :timed-out? (= ::timeout (:value r))
                  :rows (rows-of (:value r))}))]
    ;; warm-up: let the query engine/JIT reach steady state
    (single-query db single-asset window timeout-ms)
    (vec
     (for [[test f] [[:single-query #(single-query db single-asset window timeout-ms)]
                     [:one-query #(one-query db assets window timeout-ms)]
                     [:multi-query #(multi-query db assets window timeout-ms)]]
           run (range repeat)]
       (assoc (run! test f) :run (inc run))))))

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
       (group-by (juxt :phase :test))
       (mapv (fn [[[phase test] rs]]
               (let [tm-ms (median (keep #(when (= :tmducken (:backend %)) (:ms %)) rs))
                     dt-ms (median (keep #(when (= :ducktape (:backend %)) (:ms %)) rs))]
                 {:phase phase
                  :test test
                  :tmducken-ms tm-ms
                  :ducktape-ms dt-ms
                  :tmducken/ducktape (when (and tm-ms dt-ms (pos? dt-ms))
                                       (/ tm-ms dt-ms))
                  :rows (:rows (first rs))})))
       (sort-by (juxt :phase :test))))

(defn- round-ms [x]
  (when x (Math/round (double x))))

(defn- round-ratio [x]
  (when x (/ (Math/round (* 1000.0 (double x))) 1000.0)))

(defn- runs-print [rows]
  (print-table [:backend :phase :test :run :ms :rows :timed-out?]
               (mapv #(update % :ms round-ms) rows)))

(defn- summary-print [rows]
  (print-table [:phase :test :tmducken-ms :ducktape-ms :tmducken/ducktape :rows]
               (mapv (fn [r]
                       (cond-> r
                         (:tmducken-ms r) (update :tmducken-ms round-ms)
                         (:ducktape-ms r) (update :ducktape-ms round-ms)
                         (:tmducken/ducktape r) (update :tmducken/ducktape round-ratio)))
                     rows)))

(defn compare-backends
  "clojure -X:performance-ducktape entry point."
  [opts]
  (let [opts (merge defaults opts)
        {:keys [repeat asset-n]} opts
        {:keys [window bars]} (generate-all-bars opts)
        assets (mapv :asset bars)
        timeout-ms (:timeout-ms opts)]
    (println "generated" asset-n "assets,"
             (reduce + (map #(tc/row-count (:ds %)) bars)) "bars")

    ;; Warm up both bindings once before the measured runs.
    (doseq [backend [:tmducken :ducktape]]
      (println "warming up" backend "...")
      (warm-up! backend bars window timeout-ms))

    ;; Write: fresh DB per run, so both bindings pay the same setup cost.
    (let [write-rows (into []
                           (mapcat (fn [backend]
                                     (bench-write backend bars opts)))
                           [:tmducken :ducktape])

          ;; Read: use the DB written by the last write run for each backend,
          ;; and measure reads on a fresh DB per backend as well.
          read-rows (into []
                          (mapcat
                           (fn [backend]
                             (with-backend
                               backend
                               (fn [db]
                                 (doseq [{:keys [asset ds]} bars]
                                   (await (b/append-bars db
                                                         {:asset asset :calendar [:us :d]}
                                                         ds)
                                          timeout-ms))
                                 (bench-read backend db assets opts)))))
                          [:tmducken :ducktape])
          rows (into [] (concat write-rows read-rows))]
      (println "\nindividual runs (ms)")
      (runs-print rows)
      (println "\nmedian comparison (ratio = tmducken / ducktape; > 1 means ducktape is faster)")
      (summary-print (summarize rows))
      {:assets asset-n
       :repeat repeat
       :window window
       :runs rows
       :summary (summarize rows)})))