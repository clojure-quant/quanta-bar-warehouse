# quanta-bar-warehouse [![GitHub Actions status |clojure-quant/quanta-bar-warehouse](https://github.com/clojure-quant/quanta-bar-warehouse/workflows/CI/badge.svg)](https://github.com/clojure-quant/quanta-bar-warehouse/actions?workflow=CI)[![Clojars Project](https://img.shields.io/clojars/v/io.github.clojure-quant/quanta-bar-warehouse.svg)](https://clojars.org/io.github.clojure-quant/quanta-bar-warehouse)

bar-warehouse 
  - allows to store bars locally in a persistent way
  - this makes sense because bars can be big, so having them locally 
    speeds things up
  - storages are nippy, duckdb and stratum


bar-engine 
  - uses the bar-warehouse and bar-importers
  - allows to use various different strategies to get bars 
    (a middleware)  

preloader
- imports data once to the warehouse using bar-engine


## for developers

### for development

 start a nrepl-connection to the dev project.
 in dev folder you will find plenty of namespaces to play with


*code linter*  `clj -M:lint`

*code formatter `clj -M:cljfmt-fix`

*unit tests* `clj -M:test`


## bardb types
- duckdb
- stratum
- nippy

### stratum

`quanta.bar.db.stratum` implements the same `bardb` protocol as duckdb:
`append-bars`, `get-bars`, `delete-bars` and `summary`. It stores one
stratum table per `[market interval]` calendar, exactly like the duckdb
backend, and supports a vector of assets in one `get-bars` call.

Stratum needs **JDK 22+** plus the vector incubator module:

```bash
clojure -M:stratum  # adds --add-modules=jdk.incubator.vector
```

If `clojure` launches an older JVM, point `JAVA_CMD` at a JDK 22+
`bin/java`.

```clojure
(require '[missionary.core :as m]
         '[tick.core :as t]
         '[quanta.bar.protocol :as b]
         '[quanta.bar.db.stratum :as stratum])

(def db (stratum/start-bardb-stratum "bardb/stratum"))

(m/? (b/get-bars db
                 {:asset ["BTCUSDT" "ETHUSDT"]
                  :calendar [:crypto :d]}
                 {:start (t/instant "2024-08-01T00:00:00Z")
                  :end   (t/instant "2024-09-08T00:00:00Z")}))
```

### performance comparison (duckdb vs stratum)

Both backends get the same generated bars, then two read shapes are timed:
all assets in **one query**, and one query per asset **in flight at the same
time**.

```bash
clojure -X:performance
clojure -X:performance :asset-n 100 :repeat 5
```

The report prints per-run milliseconds and a median `stratum/duck` ratio
(lower is better for stratum).



## transform types
- append-only
- compress
- dynamic
- shuffle



## todo
- overviewdb uses datahike, but this is not included here.
