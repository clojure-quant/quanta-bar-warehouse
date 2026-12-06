(ns quanta.bar.db.ducktape.impl.calendar
  "Calendar -> table-name mapping.

   Deliberately identical to quanta.bar.db.duck.impl.calendar so that a
   calendar denotes the same logical table whichever duckdb binding is used.")

(defn interval-safe [i]
  ; ducktape (like duckdb) tables dont differentiate
  ; between small cap and big cap.
  (case i
    :Y :yy
    :M :mm
    :W :ww
    :D :dd
    i))

(defn bar-category->table-name [[market interval]]
  (str (name market) "_" (name (interval-safe interval))))

(comment

  (bar-category->table-name [:us :m])

 ; 
  )