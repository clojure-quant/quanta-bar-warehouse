# Stratum → tech.ml.dataset conversion

Investigation of `https://github.com/replikativ/stratum` for improving the
stratum bardb's result conversion in `quanta-bar-warehouse`.

- Repository searched at commit `3c5c7f9`.
- Runtime tested with stratum `0.3.85` on JDK 25.
- Benchmark code: [`src/experience/stratum_conversion_benchmark.clj`](src/experience/stratum_conversion_benchmark.clj).

## Summary

Stratum's preferred integration story is **zero-copy protocol interop**, not
converting through row maps. But for the bar warehouse's schema
(`:asset` string + `:date` instant) and full-series reads, the zero-copy path
is incomplete and slower than the current row-map conversion.

Keep the existing `st/q` rows → `tc/dataset` path for full bar-series reads.
The columnar API is a better fit for aggregations/group-bys with few result
rows.

## What the stratum repo offers

### 1. Tablecloth / tech.ml.dataset protocol extensions

`stratum.tablecloth` extends `StratumDataset` with the tech.ml.dataset
protocols:

- `src/stratum/tablecloth.clj:79` — `tech-column->stratum` (tech → stratum)
- `src/stratum/tablecloth.clj:167` — `index->reader` (lazy index reader)
- `src/stratum/tablecloth.clj:221` — `make-column`
- `src/stratum/tablecloth.clj:253` — `extend-protocol ds-proto/PDataset`

The documented zero-copy recipe is:

```clojure
(require '[stratum.tablecloth]
         '[tech.v3.dataset :as ds])

(ds/new-dataset
 {:dataset-name (stratum.dataset/ds-name sd)}
 (mapv #(ds/column sd %)
       (stratum.dataset/column-names sd)))
```

- `notebooks/stratum_book/tablecloth_interop.clj:22` — “StratumDataset → tech.ml.dataset”
- `notebooks/stratum_book/tablecloth_interop.clj:258` — “Underlying arrays are preserved (zero copy)”
- `NOTEBOOKS.md:42` — “Pass `tc/dataset` directly, zero copy”

### 2. Columnar query output

`stratum.query` supports `:result :columns`, returning
`{:col1 array :col2 array ... :n-rows N}`:

- `src/stratum/query.clj:346-356` — `:result :columns` documentation
- `src/stratum/query/execution.clj:873` — `execute-projection`
- `src/stratum/query/execution.clj:890` — columnar output avoids N map allocations

This avoids row-map allocation inside the query engine.

## Problems found in stratum 0.3.85

### 1. Columnar SELECT caps at 7 data columns

For 8+ selected columns the columnar result silently loses columns. Verified
by selecting 2..10 numeric columns:

```
columns 2..7 -> all present
columns 8+  -> only 7 returned
```

The bar schema has exactly eight columns
(`date asset open high low close volume ticks`), so one query is not enough.
The benchmark fetches seven columns and then `:ticks` in a second query.

### 2. Columnar SELECT only works on array-backed inputs

With index-backed persisted columns the query throws:

```
execute-projection: unsupported source array type
```

`execute-projection` reads from the original `columns` map rather than the
materialized `mat-cols`. The columnar path therefore has to materialize every
index column with `stratum.index/idx-materialize-to-array` before querying.

### 3. `ORDER BY` falls back to row output

`src/stratum/query/executor.clj:1344` — `execute-sort` uses the row-oriented
`post/apply-order`, so adding an order clause defeats `:result :columns`.
The benchmark therefore sorts/relies on storage order outside the query.

### 4. Dict-encoded string columns lose their dictionary

`ds/column` on a dict-encoded `:asset` column returns the integer codes
(`[0 1]`), not the strings (`["A" "B"]`). `make-column` does not pass `:dict`
through. A custom decoder is required.

### 5. Date columns are raw int64 microseconds

Stratum stores dates as epoch microseconds. To expose them as tech
`:packed-instant` (also microseconds since epoch), build a `LongReader` with
`elemwiseDatatype :packed-instant`:

```clojure
(reify tech.v3.datatype.LongReader
  (elemwiseDatatype [_] :packed-instant)
  (lsize [_] n)
  (readLong [_ i] (aget micros (int i)))
  (readObject [_ i] (dtype-dt/microseconds-since-epoch->instant (aget micros (int i)))))
```

### 6. `StratumDataset` is not a drop-in `tech.ml.dataset` for our code

`StratumDataset` implements the `ds/*` protocols, but keyword lookup does not
return columns:

```clojure
(:asset sd) ;=> nil
```

Our bar engine uses keyword column access (`(:date ds)`, `(:close ds)`), so
returning `StratumDataset` directly would break downstream code. It would
also lose dict string values and the packed-instant date type.

## Is including `stratum.tablecloth` alone enough?

No. Requiring `stratum.tablecloth` loads the protocol extensions, but
`StratumDataset` implements only a subset of the tech.ml.dataset protocols.
Probe with:

```bash
clojure -X:experience-tablecloth
```

Result on stratum `0.3.85` with `stratum.tablecloth` loaded:

| Operation | Result |
|---|---|
| `tc/dataset?` | works |
| `tc/row-count` | works |
| `tc/column-names` | returns `[nil nil nil]` — wrong |
| `tc/column :date` | works, but returns raw int64 micros, not `:packed-instant` |
| `tc/column :asset` | returns dict codes `[0 1 0]`, not `["B" "A" "B"]` |
| `(:date sd)` keyword lookup | `nil` |
| `(:date (tc/first sd))` | `nil` |
| `tc/rows` | row contains asset code `0`, not `"B"` |
| `tc/select-columns` | throws `Cannot create dataset from empty column map` |
| `tc/select-rows` | works |
| `tc/order-by :asset` | sorts by dict codes, not strings — wrong order |
| `tc/concat` | throws `ClassCastException` |
| `tc/info` | throws `AbstractMethodError: StratumDataset.iterator() is abstract` |

So “just include the namespace” is necessary but not sufficient for the bar
warehouse. The missing pieces are:

- `PColumnNames`/`PColumn` protocol support,
- seq/iterator support for `tc/info` and friends,
- a fix for `PSelectColumns`,
- dict-aware string column access and ordering,
- packed-instant date columns,
- `ILookup`-style keyword column access (or consumers moved to `ds/column`),
- `tc/concat` support if concatenation is needed.

Without upstream fixes, a local wrapper implementing the missing protocols is
the only way to return a stratum value directly. That wrapper is effectively a
conversion layer, just a lazy one.

## Benchmark

Run:

```bash
clojure -X:experience
# or
clojure -X:experience :asset-count 10 :rows-per-asset 500 :repeat 2
```

The benchmark compares:

- `:query-only` — the stratum `st/q` row query alone
- `:rows` — query + `quanta.bar.db.stratum.impl.ds/query-rows->bars-ds`
  (current warehouse path)
- `:columns` — two columnar queries + `tech.v3.dataset/new-dataset`
- `:columns+sort` — the same columnar build, then
  `tc/order-by [:asset :date]` on the tech dataset
- `:sort-only` — sorting an already-built columnar tech dataset

On 50 assets × 1,000 rows (`50,000` rows) on JDK 25:

| Path | Time |
|---|---:|
| `:query-only` | ~160 ms |
| `:rows` (current) | ~170–240 ms |
| `:columns` (source order) | ~550–680 ms |
| `:columns+sort` | ~625–780 ms |
| `:sort-only` | ~75–145 ms |

A component breakdown from the same run:

| Stage | Time |
|---|---:|
| materialize source arrays | ~1–3 ms |
| two columnar queries | ~160–250 ms |
| build tech dataset | ~350–690 ms |
| `tc/order-by [:asset :date]` | ~75–145 ms |

So removing `ORDER BY` from stratum does make it return columns, and sorting
the tech dataset afterwards does produce the correct result
(`row path equals sorted columnar path? true`). But the total is still
~3–4× slower than the row path. Sorting accounts for only ~75–145 ms; the
columnar query plus tech-dataset construction is the dominant cost.

Note that the unsorted columnar result does not equal the row path in the
benchmark because `ORDER BY asset` is lexicographic (`ASSET-1`, `ASSET-10`,
`ASSET-2`, …) while the generated storage order is numeric. Sorting the tech
dataset after construction fixes that.

The row path splits roughly into ~160 ms query + ~45 ms conversion. The
columnar path is slower because it scans twice, builds a StringTable for
`:asset`, converts dict codes and packed dates, and constructs a tech dataset
column-by-column.

## Recommendation

- Keep the row-map → `tc/dataset` conversion for full bar-series reads.
- Including `stratum.tablecloth` alone is not sufficient; see the interop
  probe above. The dict strings, packed dates, column names, ordering and
  seq/iterator protocols are still missing.
- The “don’t sort in stratum, sort the tech dataset afterwards” variant works
  and produces an equal dataset, but is ~3–4× slower end-to-end. Sorting is
  only ~75–145 ms; the columnar build is the bottleneck.
- Use `stratum.tablecloth` + `tech.v3.dataset/new-dataset` only where the
  source is a `StratumDataset` and the columns are numeric.
- Revisit `:result :columns` if upstream fixes the 7-column cap and the
  index-backed projection bug.
- A modest optimization would build tech columns in one pass from the `st/q`
  result maps, avoiding the second map allocation in
  `query-rows->bars-ds`. Expected saving is small (~20–40 ms of a ~210 ms
  path), since the query itself dominates.