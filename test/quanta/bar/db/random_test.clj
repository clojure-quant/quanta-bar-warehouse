(ns quanta.bar.db.random-test
  (:require
   [clojure.test :refer [deftest is testing]]
   [missionary.core :as m]
   [tablecloth.api :as tc]
   [tick.core :as t]
   [quanta.bar.protocol :as b]
   [quanta.bar.db.random :as r]))

(def opts {:seed 424242
           :asset "QQQ"
           :calendar [:us :d]})

(def w2024 {:start (t/instant "2024-01-01T00:00:00Z")
            :end (t/instant "2024-12-31T23:59:59Z")})
(def w2025 {:start (t/instant "2025-01-01T00:00:00Z")
            :end (t/instant "2025-12-31T23:59:59Z")})
(def wAll {:start (t/instant "2024-01-01T00:00:00Z")
           :end (t/instant "2025-12-31T23:59:59Z")})

(defn gen [window]
  (r/generate-series (merge opts window)))

(deftest random-series-is-stable-across-intervals
  (testing "Generating 2024 and 2025 separately matches generating 2024-2025 in one go"
    (let [s2024 (gen w2024)
          s2025 (gen w2025)
          sall (gen wAll)]

      ;; interval-invariance
      (is (= (tc/row-count sall)
             (+ (tc/row-count s2024) (tc/row-count s2025))))
      (is (= sall (tc/concat s2024 s2025))
          "[2024] + [2025] must equal [2024..2025] generated and sliced")

      ;; boundary continuity: daily return between -1% and +1%
      (let [p-last-2024 (-> s2024 :close last)
            p-first-2025 (-> s2025 :close first)
            ratio (/ p-first-2025 p-last-2024)]
        (is (<= 0.99 ratio 1.01)
            "The price change across 2024-12-31 -> 2025-01-01 must be within ±1%"))

      ;; reproducibility
      (is (= s2024 (gen w2024))))))

(deftest random-bar-source-is-reproducible-per-asset-calendar
  (testing "Bars are deterministic per (asset,calendar) and stable across intervals"
    (let [src (r/start-random-bar-source {:seed 101})
          opts-qqq {:asset "QQQ" :calendar [:us :d]}
          opts-spy {:asset "SPY" :calendar [:us :d]}

          ds-2024 (m/? (b/get-bars src opts-qqq w2024))
          ds-2025 (m/? (b/get-bars src opts-qqq w2025))
          ds-all (m/? (b/get-bars src opts-qqq wAll))

          ds-2024-again (m/? (b/get-bars src opts-qqq w2024))
          ds-spy-2024 (m/? (b/get-bars src opts-spy w2024))]

      (is (= (tc/row-count ds-all)
             (+ (tc/row-count ds-2024) (tc/row-count ds-2025))))

      ;; main requirement: interval-invariance
      (is (= ds-all (tc/concat ds-2024 ds-2025)))

      ;; reproducibility for same asset/calendar
      (is (= ds-2024 ds-2024-again))

      ;; different asset => different stream (via per-(asset,calendar) seed)
      (is (not= (-> ds-2024 :close first)
                (-> ds-spy-2024 :close first))
          "Different assets should (almost surely) yield different price streams"))))
