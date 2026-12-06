# Experience

Investigations and benchmarks run against this codebase.

- [Stratum → tech.ml.dataset conversion](stratum-techml-dataset-conversion.md)
- [Conversion benchmark](src/experience/stratum_conversion_benchmark.clj)

Run the benchmark with JDK 22+:

```bash
clojure -X:experience
clojure -X:experience :asset-count 10 :rows-per-asset 500 :repeat 2
```