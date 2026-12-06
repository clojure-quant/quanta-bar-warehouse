(ns experience.stratum-tablecloth-probe
  "Probe whether `stratum.tablecloth` alone makes a StratumDataset a full
   tech.ml.dataset replacement for the bar warehouse.

   Run with:

     clojure -X:experience-tablecloth

   Requires `stratum.tablecloth` (the protocol extensions) before using
   tablecloth. Prints one row per operation with the result or the exception."
  (:require
   [clojure.pprint :refer [print-table]]
   [tablecloth.api :as tc]
   [tech.v3.dataset :as tds]
   [stratum.api :as st]
   [stratum.dataset :as dataset]
   ;; required for the tech.ml.dataset protocol extensions
   [stratum.tablecloth]))

(defn- attempt [op f]
  (try
    {:op op :ok? true :value (f)}
    (catch Throwable e
      {:op op :ok? false :value (str (.getName (class e)) ": " (ex-message e))})))

(defn- asset-codes [ds]
  (vec (:data (dataset/column ds :asset))))

(defn run
  "clojure -X:experience-tablecloth entry point."
  [_opts]
  (let [sd (st/make-dataset
            {:date (long-array [0 1000000 2000000])
             :asset (into-array String ["B" "A" "B"])
             :close (double-array [1.0 2.0 3.0])}
            {:name "us_d"})
        probes [(attempt "tc/dataset?" #(tc/dataset? sd))
                (attempt "tc/row-count" #(tc/row-count sd))
                (attempt "tc/column-names" #(vec (tc/column-names sd)))
                (attempt "tc/column :date" #(vec (:data (dataset/column sd :date))))
                (attempt "tc/column :asset" #(asset-codes sd))
                (attempt "keyword (:date sd)" #(:date sd))
                (attempt "tc/first -> (:date ...)" #(:date (tc/first sd)))
                (attempt "tc/rows first row" #(first (tc/rows sd)))
                (attempt "tc/select-columns" #(tc/select-columns sd [:date :close]))
                (attempt "tc/select-rows" #(tc/row-count (tc/select-rows sd [0 2])))
                (attempt "tc/order-by :asset (codes)"
                         #(asset-codes (tc/order-by sd :asset)))
                (attempt "tc/concat" #(tc/concat sd sd))
                (attempt "tc/info" #(tc/info sd))]
        table (mapv (fn [{:keys [op ok? value]}]
                      {:op op :ok? ok? :value (pr-str value)})
                    probes)]
    (println "\nstratum.tablecloth interop probe")
    (println "asset dict:" (vec (:dict (dataset/column sd :asset))))
    (println "source asset codes:" (asset-codes sd))
    (print-table [:op :ok? :value] table)
    {:dataset? (tc/dataset? sd)
     :probes probes}))