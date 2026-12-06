(ns dev.bardb.perf-compare-nippy-hako
  "Performance comparison between the file-based bardb backends:

     :nippy      gzip + nippy freeze/thaw
     :hako       raw hako encode/decode
     :hako-gzip  gzip + hako encode/decode

   All three backends serialize the same versioned columnar payload
   (quanta.bar.db.payload), so the backend comparison measures the file
   I/O + codec combination, while the in-memory section isolates the two
   codecs on the same payload.

   Run with:

     clojure -X:performance-nippy-hako

   or override the defaults:

     clojure -X:performance-nippy-hako :asset-n 100 :repeat 5"
  (:require
   [clojure.pprint :refer [print-table]]
   [babashka.fs :as fs]
   [tablecloth.api :as tc]
   [tick.core :as t]
   [missionary.core :as m]
   [taoensso.nippy :as nippy]
   [s-exp.hako :as hako]
   [quanta.bar.protocol :as b]
   [quanta.bar.multi-asset :refer [get-bars-assets]]
   [quanta.bar.db.payload :as payload]
   [quanta.bar.db.random :refer [generate-series]]
   [quanta.bar.db.nippy :as nippy-db]
   [quanta.bar.db.hako :as hako-db]))

(def defaults
  {:asset-n 50
   :start "2005-01-01T00:00:00Z"
   :end "2025-03-01T00:00:00Z"
   :repeat 3
   :codec-repeat 20
   :timeout-ms 600000
   :seed 42})

(def backends
  {:nippy {:start (fn [dir] (nippy-db/start-bardb-nippy dir))}
   :hako {:start (fn [dir] (hako-db/start-bardb-hako dir {:compress? false}))}
   :hako-gzip {:start (fn [dir] (hako-db/start-bardb-hako dir {:compress? true}))}})

(defn- asset-name [i]
  (str "ASSET-" i))

(defn- ms [t0]
  (/ (- (System/nanoTime) t0) 1e6))

(defn- await-task
  [task timeout-ms]
  (deref (future (m/? task)) timeout-ms ::timeout))

(defn- timed [f]
  (let [t0 (System/nanoTime)
        value (f)]
    {:ms (ms t0) :value value}))

(defn- bar-ds
  [{:keys [seed start end]} asset]
  (let [ds (generate-series {:seed seed
                             :asset asset
                             :calendar [:us :d]
                             :start (t/instant start)
                             :end (t/instant end)})]
    (-> ds
        (tc/select-columns [:date :open :high :low :close :volume])
        (tc/add-column :ticks (long-array (tc/row-count ds))))))

(defn- generate-all-bars [{:keys [asset-n] :as opts}]
  (let [window {:start (t/instant (:start opts))
                :end (t/instant (:end opts))}]
    {:window window
     :bars (mapv (fn [i]
                   (let [asset (asset-name i)]
                     {:asset asset
                      :ds (bar-ds opts asset)}))
                 (range asset-n))}))

(defn- rows-of [value]
  (cond
    (nil? value) 0
    (= ::timeout value) 0
    (tc/dataset? value) (tc/row-count value)
    (map? value) (reduce + (map tc/row-count (vals value)))
    :else (tc/row-count value)))

(defn- dir-bytes [dir]
  (->> (fs/list-dir dir)
       (map fs/size)
       (reduce + 0)))

(defn- with-backend [backend dir f]
  (let [db ((get-in backends [backend :start]) dir)]
    (try
      (f db)
      (finally
        (hako/close-thread-locals!)))))

(defn- append-all!
  [db bars opts timeout-ms]
  (timed
   (fn []
     (reduce (fn [timed-out? {:keys [asset ds]}]
               (let [result (await-task (b/append-bars db
                                                       (merge {:asset asset
                                                               :calendar [:us :d]}
                                                              opts)
                                                       ds)
                                        timeout-ms)]
                 (or timed-out? (= ::timeout result))))
             false
             bars))))

(defn- single-query [db asset window timeout-ms]
  (await-task (b/get-bars db {:asset asset :calendar [:us :d]} window)
              timeout-ms))

(defn- multi-query [db assets window timeout-ms]
  (await-task (get-bars-assets db {:asset assets :calendar [:us :d]} window)
              timeout-ms))

(defn- summary-query [db timeout-ms]
  (await-task (b/summary db {:calendar [:us :d]}) timeout-ms))

(defn- warm-up! [backend bars window timeout-ms]
  (let [dir (str (fs/create-temp-dir) "/")
        {:keys [asset ds]} (first bars)]
    (try
      (with-backend
        backend dir
        (fn [db]
          (await-task (b/append-bars db {:asset asset :calendar [:us :d]} ds) timeout-ms)
          (single-query db asset window timeout-ms)
          (summary-query db timeout-ms)))
      (finally
        (fs/delete-tree dir)))))

(defn- bench-backend
  [backend bars opts]
  (let [{:keys [repeat window timeout-ms]} opts
        total-rows (reduce + (map #(tc/row-count (:ds %)) bars))
        assets (mapv :asset bars)
        single-asset (first assets)]
    (vec
     (mapcat
      (fn [run]
        (let [dir (str (fs/create-temp-dir) "/")]
          (try
            (with-backend
              backend dir
              (fn [db]
                (let [write (append-all! db bars {} timeout-ms)
                      write-bytes (dir-bytes dir)
                      write-row {:backend backend
                                 :phase :write
                                 :test :write
                                 :run (inc run)
                                 :ms (:ms write)
                                 :rows total-rows
                                 :bytes write-bytes
                                 :timed-out? (boolean (:value write))}
                      single (timed #(single-query db single-asset window timeout-ms))
                      multi (timed #(multi-query db assets window timeout-ms))
                      summary (timed #(summary-query db timeout-ms))
                      read-rows [{:backend backend
                                  :phase :read
                                  :test :single-query
                                  :run (inc run)
                                  :ms (:ms single)
                                  :rows (rows-of (:value single))
                                  :bytes write-bytes
                                  :timed-out? (= ::timeout (:value single))}
                                 {:backend backend
                                  :phase :read
                                  :test :multi-query
                                  :run (inc run)
                                  :ms (:ms multi)
                                  :rows (rows-of (:value multi))
                                  :bytes write-bytes
                                  :timed-out? (= ::timeout (:value multi))}
                                 {:backend backend
                                  :phase :read
                                  :test :summary
                                  :run (inc run)
                                  :ms (:ms summary)
                                  :rows (rows-of (:value summary))
                                  :bytes write-bytes
                                  :timed-out? (= ::timeout (:value summary))}]
                      append (append-all! db bars {:write-mode :append} timeout-ms)
                      append-bytes (dir-bytes dir)]
                  (into [write-row]
                        (concat read-rows
                                [{:backend backend
                                  :phase :append
                                  :test :append
                                  :run (inc run)
                                  :ms (:ms append)
                                  :rows (* 2 total-rows)
                                  :bytes append-bytes
                                  :timed-out? (boolean (:value append))}])))))
            (finally
              (fs/delete-tree dir)))))
      (range repeat)))))

(defn- median [xs]
  (let [xs (vec (sort xs))
        n (count xs)]
    (when (pos? n)
      (if (odd? n)
        (nth xs (quot n 2))
        (/ (+ (nth xs (dec (quot n 2)))
              (nth xs (quot n 2)))
           2.0)))))

(defn- round-ms [x]
  (when x (Math/round (double x))))

(defn- round-ratio [x]
  (when x (/ (Math/round (* 1000.0 (double x))) 1000.0)))

(defn- round-ms-2 [x]
  (when x (/ (Math/round (* 100.0 (double x))) 100.0)))

(defn- median-for [rows backend]
  (median (keep #(when (= backend (:backend %)) (:ms %)) rows)))

(defn- summarize-backend [rows]
  (->> rows
       (group-by (juxt :phase :test))
       (mapv (fn [[[phase test] rs]]
               (let [nippy-ms (median-for rs :nippy)
                     hako-ms (median-for rs :hako)
                     hako-gzip-ms (median-for rs :hako-gzip)]
                 {:phase phase
                  :test test
                  :nippy-ms nippy-ms
                  :hako-ms hako-ms
                  :hako-gzip-ms hako-gzip-ms
                  :hako/nippy (when (and nippy-ms hako-ms (pos? nippy-ms))
                                (/ nippy-ms hako-ms))
                  :hako-gzip/nippy (when (and nippy-ms hako-gzip-ms (pos? nippy-ms))
                                     (/ nippy-ms hako-gzip-ms))
                  :rows (:rows (first rs))
                  :nippy-bytes (:bytes (first (filter #(= :nippy (:backend %)) rs)))
                  :hako-bytes (:bytes (first (filter #(= :hako (:backend %)) rs)))
                  :hako-gzip-bytes (:bytes (first (filter #(= :hako-gzip (:backend %)) rs)))})))
       (sort-by (juxt :phase :test))))

(defn- print-backend-runs [rows]
  (print-table [:backend :phase :test :run :ms :rows :bytes :timed-out?]
               (mapv #(update % :ms round-ms) rows)))

(defn- print-backend-summary [rows]
  (print-table [:phase :test
                :nippy-ms :hako-ms :hako-gzip-ms
                :hako/nippy :hako-gzip/nippy
                :rows :nippy-bytes :hako-bytes :hako-gzip-bytes]
               (mapv (fn [r]
                       (cond-> r
                         (:nippy-ms r) (update :nippy-ms round-ms)
                         (:hako-ms r) (update :hako-ms round-ms)
                         (:hako-gzip-ms r) (update :hako-gzip-ms round-ms)
                         (:hako/nippy r) (update :hako/nippy round-ratio)
                         (:hako-gzip/nippy r) (update :hako-gzip/nippy round-ratio)))
                     rows)))

(def ^:private serializers
  {:nippy {:encode #(nippy/freeze %)
           :decode nippy/thaw}
   :nippy-fast {:encode #(nippy/fast-freeze %)
                :decode nippy/fast-thaw}
   :hako {:encode #(hako/encode-pooled %)
          :decode #(hako/decode-pooled % {:cache-idents true})}
   :hako-oneshot {:encode hako/encode
                  :decode #(hako/decode % {:cache-idents true})}})

(defn- bench-codec [payload-value opts]
  (let [{:keys [codec-repeat]} opts
        n (long codec-repeat)]
    (vec
     (for [[serializer {:keys [encode decode]}] serializers
           :let [_ (dotimes [_ 5] (encode payload-value))
                 encoded (encode payload-value)
                 _ (dotimes [_ 5] (decode encoded))
                 enc-run (timed (fn [] (dotimes [_ n] (encode payload-value))))
                 dec-run (timed (fn [] (dotimes [_ n] (decode encoded))))]]
       {:serializer serializer
        :encode-ms (/ (:ms enc-run) (double n))
        :decode-ms (/ (:ms dec-run) (double n))
        :bytes (alength ^bytes encoded)}))))

(defn- bench-adapter [ds opts]
  (let [{:keys [codec-repeat]} opts
        n (long codec-repeat)
        payload-value (payload/ds->payload ds)
        enc-run (timed (fn [] (dotimes [_ n] (payload/ds->payload ds))))
        dec-run (timed (fn [] (dotimes [_ n] (payload/payload->ds payload-value))))]
    {:ds->payload-ms (/ (:ms enc-run) (double n))
     :payload->ds-ms (/ (:ms dec-run) (double n))
     :rows (tc/row-count ds)}))

(defn- print-codec [rows]
  (print-table [:serializer :encode-ms :decode-ms :bytes]
               (mapv (fn [r]
                       (-> r
                           (update :encode-ms round-ms-2)
                           (update :decode-ms round-ms-2)))
                     rows)))

(defn- print-codec-ratio [rows]
  (let [by-serializer (into {} (map (juxt :serializer identity)) rows)
        nippy (:nippy by-serializer)
        hako (:hako by-serializer)]
    (print-table [:nippy-encode-ms :hako-encode-ms
                  :nippy-decode-ms :hako-decode-ms
                  :encode-nippy/hako :decode-nippy/hako :size-nippy/hako]
                 [{:nippy-encode-ms (round-ms-2 (:encode-ms nippy))
                   :hako-encode-ms (round-ms-2 (:encode-ms hako))
                   :nippy-decode-ms (round-ms-2 (:decode-ms nippy))
                   :hako-decode-ms (round-ms-2 (:decode-ms hako))
                   :encode-nippy/hako (round-ratio
                                       (when (and (:encode-ms nippy)
                                                  (:encode-ms hako)
                                                  (pos? (:encode-ms hako)))
                                         (/ (:encode-ms nippy) (:encode-ms hako))))
                   :decode-nippy/hako (round-ratio
                                       (when (and (:decode-ms nippy)
                                                  (:decode-ms hako)
                                                  (pos? (:decode-ms hako)))
                                         (/ (:decode-ms nippy) (:decode-ms hako))))
                   :size-nippy/hako (round-ratio
                                     (when (and (:bytes nippy)
                                                (:bytes hako)
                                                (pos? (:bytes hako)))
                                       (/ (:bytes nippy) (:bytes hako))))}])))

(defn compare-backends
  "clojure -X:performance-nippy-hako entry point."
  [opts]
  (let [opts (merge defaults opts)
        {:keys [window bars]} (generate-all-bars opts)
        timeout-ms (:timeout-ms opts)]
    (println "generated" (:asset-n opts) "assets,"
             (reduce + (map #(tc/row-count (:ds %)) bars)) "bars")

    (doseq [backend [:nippy :hako :hako-gzip]]
      (println "warming up" backend "...")
      (warm-up! backend bars window timeout-ms))

    (let [rows (into [] (mapcat #(bench-backend % bars opts))
                     [:nippy :hako :hako-gzip])
          summary (summarize-backend rows)]
      (println "\nbackend individual runs (ms)")
      (print-backend-runs rows)
      (println "\nbackend median comparison (ratio = nippy / backend; > 1 means backend is faster)")
      (print-backend-summary summary)

      (let [ds (-> bars first :ds)
            codec-rows (bench-codec (payload/ds->payload ds) opts)
            adapter (bench-adapter ds opts)]
        (println "\ncodec comparison on the same columnar payload (" (tc/row-count ds) "rows )")
        (print-codec codec-rows)
        (println "\ncodec speedup (ratio = nippy / hako; > 1 means hako is faster)")
        (print-codec-ratio codec-rows)
        (println "\npayload adapter")
        (print-table [:rows :ds->payload-ms :payload->ds-ms]
                     [(-> adapter
                          (update :ds->payload-ms round-ms-2)
                          (update :payload->ds-ms round-ms-2))])

        {:assets (:asset-n opts)
         :repeat (:repeat opts)
         :window window
         :backend-runs rows
         :backend-summary summary
         :codec codec-rows
         :adapter adapter}))))