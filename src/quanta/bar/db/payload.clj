(ns quanta.bar.db.payload
  "Versioned columnar payload shared by the file bardb backends.

   Both nippy and hako serialize this payload. It exists because hako
   cannot serialize tech.ml.dataset objects directly, and nippy 3.x can
   no longer freeze the ham-fisted backed columns used by dataset 8.x.

   Format:

     {:bardb/payload 1
      :dataset-name \"us_d\"
      :columns [[:asset :string String[]]
                [:date  :packed-instant long[]]
                [:open  :float64 double[]]
                ...]}

   Dates are packed epoch-microsecond long arrays. On decode they are
   converted back to Instants and tech.ml.dataset packs them again."
  (:require
   [tablecloth.api :as tc]
   [tech.v3.datatype :as dt]))

(def format-version 1)

(defn- column-dtype [col]
  (-> col meta :datatype))

(defn- column->array [col]
  (let [dtype (column-dtype col)]
    (if (= dtype :packed-instant)
      (dt/->array :packed-instant (dt/->buffer col))
      (dt/->array col))))

(defn ds->payload [ds]
  {:bardb/payload format-version
   :dataset-name (tc/dataset-name ds)
   :columns (mapv (fn [col]
                    [(-> col meta :name)
                     (column-dtype col)
                     (column->array col)])
                  (tc/columns ds))})

(defn micros->instant
  ^java.time.Instant [^long micros]
  (java.time.Instant/ofEpochSecond (quot micros 1000000)
                                   (* (mod micros 1000000) 1000)))

(defn- unpacked-array [dtype arr]
  (if (= dtype :packed-instant)
    (mapv micros->instant arr)
    arr))

(defn payload->ds [{:keys [dataset-name columns] :as payload}]
  (when-not (= (:bardb/payload payload) format-version)
    (throw (ex-info "unsupported bardb payload format"
                    {:format (:bardb/payload payload)})))
  (let [col-order (mapv first columns)
        col-map (into {}
                      (map (fn [[column-name dtype arr]]
                             [column-name (unpacked-array dtype arr)]))
                      columns)]
    (-> (tc/dataset col-map)
        (tc/select-columns col-order)
        (tc/set-dataset-name dataset-name))))