(ns quanta.bar.db.ducktape.impl.pool
  (:require
   [missionary.core :as m]
   [ducktape.core :as duckdb]
   [quanta.bar.db.ducktape.impl.admin :refer [set-threads]]))

(defn start-pool-actor
  "Returns {:self mbx :acquire (fn [] task) :release (fn [c] nil) :stop (fn [] nil)}"
  [{:keys [db size]
    :or   {size 8}}]
  (let [on-create (fn [c]
                    (set-threads c size)
                    nil)
        self (m/mbx)
        ;; create connections once
        conns (vec (repeatedly size #(doto (duckdb/connect db) on-create)))
        ;; actor loop (runs forever unless you add a :stop protocol)
        _cancel!
        ((m/sp
          (loop [avail conns
                 waiters clojure.lang.PersistentQueue/EMPTY]
            (let [{:keys [op reply conn]} (m/? self)]
              (case op
                :acquire
                (if (seq avail)
                  (do
                    (reply (peek avail))              ; dfv assign (1-arity)
                    (recur (pop avail) waiters))
                  (recur avail (conj waiters reply))) ; queue the dfv

                :release
                (if (seq waiters)
                  (let [w (peek waiters)]
                    (w conn)                          ; hand conn to oldest waiter
                    (recur avail (pop waiters)))
                  (recur (conj avail conn) waiters))

                 ;; optional: stop (disconnect everything still in pool)
                :stop
                (do
                  (doseq [c avail] (duckdb/disconnect c))
                  (when reply (reply :stopped))
                  nil)

                 ;; unknown op -> ignore
                (recur avail waiters)))))
         (fn [_] nil)
         (fn [e] (throw e)))]

    {:self self

     ;; acquire returns a TASK (so callers can (m/? (acquire)) inside m/sp)
     :acquire
     (fn []
       (m/sp
        (let [r (m/dfv)]
          (self {:op :acquire :reply r}) ; post message
          (m/? r)      ; wait for assigned conn
          )))

     ;; release is fire-and-forget
     :release
     (fn [c]
       (self {:op :release :conn c})
       nil)

     ;; synchronous stop: wait until the actor has disconnected the pool
     :stop
     (fn []
       (let [p (promise)]
         (self {:op :stop :reply (fn [_] (deliver p :stopped))})
         (deref p 5000 ::timeout)))}))

(defmacro with-conn [pool body]
  `(m/sp
    (let [~'c (m/? ((:acquire ~pool)))]
      (try
        (m/? (m/via m/blk ~body))
        (finally
          ((:release ~pool) ~'c))))))