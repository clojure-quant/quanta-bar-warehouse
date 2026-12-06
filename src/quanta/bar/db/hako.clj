(ns quanta.bar.db.hako
  "File-per-asset bardb using hako for serialization.

   Mirrors quanta.bar.db.nippy, with one important difference: hako is
   schemaless and does not serialize tech.ml.dataset objects directly, so
   the dataset is converted to a columnar payload (see
   quanta.bar.db.hako.ds) before encoding.

   Storage is uncompressed by default (.hako). Pass {:compress? true} to
   start-bardb-hako to gzip the hako bytes (.hako.gz).

   hako requires JDK 25 and --enable-native-access=ALL-UNNAMED."
  (:require
   [clojure.string :as str]
   [missionary.core :as m]
   [taoensso.timbre :as timbre :refer [debug info]]
   [tablecloth.api :as tc]
   [tick.core :as t]
   [tech.v3.io :as tio]
   [babashka.fs :as fs :refer [create-dirs]]
   [s-exp.hako :as hako]
   [quanta.bar.db.payload :as payload]
   [quanta.bar.db.hako.overview :refer [get-existing-assets create-summary]]
   [quanta.bar.protocol :refer [bardb barsource]]))

(defn save-ds
  ([filename ds]
   (save-ds filename ds {}))
  ([filename ds {:keys [compress?] :or {compress? false}}]
   (let [bs (hako/encode-pooled (payload/ds->payload ds))]
     (debug "saving series " filename " count: " (tc/row-count ds)
            " bytes: " (alength bs))
     (if compress?
       (with-open [out (tio/gzip-output-stream! filename)]
         (.write out ^bytes bs))
       (fs/write-bytes filename bs))
     nil)))

(defn load-ds
  ([filename]
   (load-ds filename {}))
  ([filename {:keys [compress?] :or {compress? false}}]
   (let [bs (if compress?
              (with-open [in (tio/gzip-input-stream filename)]
                (.readAllBytes in))
              (fs/read-all-bytes filename))
         ds (payload/payload->ds
             (hako/decode-pooled bs {:cache-idents true}))]
     (debug "loaded series " filename " count: " (tc/row-count ds))
     ds)))

(defn append-ds
  ([filename ds]
   (append-ds filename ds {}))
  ([filename ds opts]
   (let [existing-ds (if (fs/exists? filename)
                       (load-ds filename opts)
                       (tc/dataset []))]
     (debug "appending series " filename " count:" (tc/row-count ds)
            ", existing:" (tc/row-count existing-ds))
     (save-ds filename (tc/concat existing-ds ds) opts))))

(defn filename-asset [this {:keys [asset calendar]}]
  (let [[exchange interval] calendar
        asset (str/replace asset #"/" "_")
        ext (if (:compress? this) ".hako.gz" ".hako")]
    (str (fs/path (:base-path this)
                  (str asset "-" (name exchange) "-" (name interval) ext)))))

(defn filter-range [ds-bars {:keys [start end]}]
  (tc/select-rows
   ds-bars
   (fn [row]
     (let [date (:date row)]
       (and
        (or (not start) (t/>= date start))
        (or (not end) (t/<= date end)))))))

(defn get-bars-hako [this opts window]
  (debug "get-bars " opts window)
  (-> (load-ds (filename-asset this opts) {:compress? (:compress? this)})
      (tc/add-column :asset (:asset opts))
      (filter-range window)))

(defn append-bars-hako [this opts ds-bars]
  (case (:write-mode opts)
    :append
    (append-ds (filename-asset this opts) ds-bars {:compress? (:compress? this)})

    (save-ds (filename-asset this opts) ds-bars {:compress? (:compress? this)})))

(defn summary-hako [this calendar]
  (let [window {}
        assets (get-existing-assets (:base-path this) (:compress? this) calendar)
        ds-seq (map (fn [asset]
                      (get-bars-hako this {:asset asset :calendar calendar} window))
                    assets)
        summary-ds (apply tc/concat ds-seq)]
    (create-summary summary-ds)))

(defrecord bardb-hako [base-path compress?]
  barsource
  (get-bars [this opts window]
    (m/via m/blk (get-bars-hako this opts window)))
  bardb
  (append-bars [this opts bar-ds]
    (m/via m/blk (append-bars-hako this opts bar-ds)))
  (delete-bars [this opts]
    (m/sp
     (let [f (filename-asset this opts)]
       (fs/delete-if-exists f))))
  (summary [this opts]
    (m/sp
     (summary-hako this (:calendar opts)))))

(defn start-bardb-hako
  ([base-path]
   (start-bardb-hako base-path {}))
  ([base-path {:keys [compress?] :or {compress? false}}]
   (info "hako start base-path: " base-path " compress? " compress?)
   (create-dirs base-path)
   (bardb-hako. base-path compress?)))