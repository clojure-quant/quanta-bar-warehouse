(ns quanta.bar.db.hako.overview
  (:require
   [babashka.fs :as fs]
   [tablecloth.api :as tc]))

(defn- filename-re [compress?]
  (re-pattern
   (str "^(.+)-([^-]+)-([^-]+)\\."
        (if compress? "hako\\.gz" "hako")
        "$")))

(defn extract-meta [compress? filename]
  (let [re (filename-re compress?)
        [_ asset market interval] (re-matches re filename)]
    {:asset asset
     :market (keyword market)
     :interval (keyword interval)}))

(defn get-existing-assets [path compress? [market interval]]
  (->> (fs/list-dir path (str "*." (if compress? "hako.gz" "hako")))
       (map fs/file-name)
       (map #(extract-meta compress? %))
       (filter #(and (= (:market %) market) (= (:interval %) interval)))
       (map :asset)))

(defn create-summary [concatenated-ds]
  (when concatenated-ds
    (-> concatenated-ds
        (tc/group-by [:asset])
        (tc/aggregate {:count tc/row-count
                       :start (fn [ds]
                                (->> ds
                                     :date
                                     first))
                       :end (fn [ds]
                              (->> ds
                                   :date
                                   last))
                       :low (fn [ds]
                              (->> ds
                                   :close
                                   (apply min)))
                       :high (fn [ds]
                               (->> ds
                                    :close
                                    (apply max)))})
        (tc/select-columns [:asset :start :end :count :low :high]))))