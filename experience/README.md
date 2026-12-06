# Experience

Investigations and benchmarks run against this codebase.

- [Stratum → tech.ml.dataset conversion](stratum-techml-dataset-conversion.md)
- [Conversion benchmark](src/experience/stratum_conversion_benchmark.clj)
- [Tablecloth interop probe](src/experience/stratum_tablecloth_probe.clj)

Run the benchmark with JDK 22+:

```bash
clojure -X:experience
clojure -X:experience :asset-count 10 :rows-per-asset 500 :repeat 2
clojure -X:experience-tablecloth
```