# quanta-bar-warehouse [![GitHub Actions status |clojure-quant/quanta-bar-warehouse](https://github.com/clojure-quant/quanta-bar-warehouse/workflows/CI/badge.svg)](https://github.com/clojure-quant/quanta-bar-warehouse/actions?workflow=CI)[![Clojars Project](https://img.shields.io/clojars/v/io.github.clojure-quant/quanta-bar-warehouse.svg)](https://clojars.org/io.github.clojure-quant/quanta-bar-warehouse)

bar-warehouse 
  - allows to store bars locally in a persistent way
  - this makes sense because bars can be big, so having them locally 
    speeds things up
  - storages are nippy, hako, duckdb (tmducken or ducktape) and stratum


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

The ducktape backend needs **JDK 22+**. The hako backend needs **JDK 25+**.
The supplied `shell.nix` provides JDK 25 and DuckDB 1.5.2 (with
`DUCKDB_HOME` and `DUCKDB_LIB_DIR` set).


## bardb types
- duckdb (tmducken)
- duckdb (ducktape)
- stratum
- nippy
- hako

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

### ducktape

`quanta.bar.db.ducktape` is the same bardb backend as `quanta.bar.db.duck`,
but backed by [ducktape](https://github.com/dynamic-alpha/ducktape) instead
of tmducken. It uses the same table layout and the same bar protocol, so the
two DuckDB bindings can be swapped or benchmarked directly.

ducktape needs **JDK 22+**, **DuckDB 1.5+**, and the Panama native-access
flag:

```bash
clojure -M:ducktape  # adds --enable-native-access=ALL-UNNAMED
```

```clojure
(require '[missionary.core :as m]
         '[tick.core :as t]
         '[quanta.bar.protocol :as b]
         '[quanta.bar.db.ducktape :as ducktape])

(def db (ducktape/start-bardb-ducktape "bardb/ducktape"))

(m/? (b/get-bars db
                 {:asset ["BTCUSDT" "ETHUSDT"]
                  :calendar [:crypto :d]}
                 {:start (t/instant "2024-08-01T00:00:00Z")
                  :end   (t/instant "2024-09-08T00:00:00Z")}))
```

`DUCKDB_HOME` (ducktape) and `DUCKDB_LIB_DIR` (tmducken) should both point
at the directory containing `libduckdb.so`. Use `./duckdb-install.sh` or
`nix-shell` for DuckDB 1.5.2.

### hako

`quanta.bar.db.hako` mirrors the nippy file backend (`append-bars`,
`get-bars`, `delete-bars`, `summary`) but uses
[hako](https://github.com/mpenet/hako) for serialization. Both file
backends share the versioned columnar payload in
`quanta.bar.db.payload`.

hako needs **JDK 25+** and the Panama native-access flag:

```bash
clojure -M:hako  # adds --enable-native-access=ALL-UNNAMED
```

```clojure
(require '[missionary.core :as m]
         '[tick.core :as t]
         '[quanta.bar.protocol :as b]
         '[quanta.bar.db.hako :as hako])

;; raw .hako files
(def db (hako/start-bardb-hako "bardb/hako"))

;; or gzip .hako.gz files
(def db-gz (hako/start-bardb-hako "bardb/hako-gz" {:compress? true}))

(m/? (b/get-bars db
                 {:asset ["BTCUSDT" "ETHUSDT"]
                  :calendar [:crypto :d]}
                 {:start (t/instant "2024-08-01T00:00:00Z")
                  :end   (t/instant "2024-09-08T00:00:00Z")}))
```

Storage defaults to uncompressed `.hako`. Pass `{:compress? true}` to
`start-bardb-hako` for gzipped `.hako.gz` files.

> **Storage format note.** nippy and hako now store the versioned columnar
> payload (`quanta.bar.db.payload`). `.nippy.gz` files written before this
> format change (dataset 7 era) must be re-imported.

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

### performance comparison (tmducken vs ducktape)

Both DuckDB bindings write the same generated bars. Each run uses a fresh
DB file and measures append plus three read shapes: single-asset, all assets
in one query, and one query per asset all in flight. The ratio is
`tmducken / ducktape` — above 1.0 means ducktape is faster.

```bash
clojure -X:performance-ducktape
clojure -X:performance-ducktape :asset-n 100 :repeat 5
```

### performance comparison (nippy vs hako)

Both file backends serialize the same generated bars through the shared
columnar payload. The benchmark measures write, append, single-asset read,
multi-asset read, summary, file sizes, and then compares the two codecs
in memory on the same payload.

```bash
clojure -X:performance-nippy-hako
clojure -X:performance-nippy-hako :asset-n 100 :repeat 5
```

The report shows medians for `nippy`, raw `hako`, and `hako` with gzip.
The ratio is `nippy / backend` — above 1.0 means the backend is faster.

## transform types
- append-only
- compress
- dynamic
- shuffle



## todo
- overviewdb uses datahike, but this is not included here.
