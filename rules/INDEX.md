# Rule index

39 rules. Load the category file named in the last column for full detail (detection cues, explanation, faulty code, remediation, corrected code, exceptions, verification).

## By severity (default severity; adjust with context)

| Rule | Severity | Category | Languages | Title | File |
|---|---|---|---|---|---|
| SPK024 | critical | shuffle | Python, Java | `broadcast()` on a large table | `rules/02-shuffle-joins.md` |
| SPK001 | high | driver-memory | Python, Java | Unbounded `collect()` pulls the whole dataset to the driver | `rules/01-driver-memory.md` |
| SPK002 | high | driver-memory | Python | Unbounded `toPandas()` pulls the whole dataset to the driver | `rules/01-driver-memory.md` |
| SPK004 | high | shuffle | Python, Java | `groupByKey()` shuffles every value with no map-side combine | `rules/02-shuffle-joins.md` |
| SPK006 | high | recompute | Python, Java | Spark action inside a loop re-runs the lineage every iteration | `rules/04-recompute-caching-correctness.md` |
| SPK007 | high | parallelism | Python, Java | Collapsing to a single partition: `coalesce(1)` / `repartition(1)` | `rules/03-parallelism-and-io.md` |
| SPK008 | high | shuffle | Python, Java, SQL | Cartesian / cross join | `rules/02-shuffle-joins.md` |
| SPK016 | high | driver-memory | Python, Java | Looping over collected rows on the driver | `rules/01-driver-memory.md` |
| SPK022 | high | io | Python, Java | JDBC read without partitioning runs on one connection | `rules/03-parallelism-and-io.md` |
| SPK025 | high | shuffle | Python, Java, SQL | Joining two un-aggregated fact tables on a non-unique key (row explosion) | `rules/02-shuffle-joins.md` |
| SPK026 | high | correctness | Python, Java | Non-deterministic expression used to split or label data that is recomputed | `rules/04-recompute-caching-correctness.md` |
| SPK027 | high | io | Python, Java | `partitionBy` on a high-cardinality column (small-files explosion) | `rules/03-parallelism-and-io.md` |
| SPK030 | high | serialization | Python, Java | Per-record resource creation (connection, client, model, compiled regex) | `rules/06-serialization-udf.md` |
| SPK031 | high | driver-memory | Python, Java | Large local collection built on the driver and turned into a DataFrame/RDD | `rules/01-driver-memory.md` |
| SPK003 | medium | serialization | Python, Java | Row-at-a-time UDF blocks Catalyst optimisations | `rules/06-serialization-udf.md` |
| SPK005 | medium | plan | Python, Java | `withColumn()` / `withColumnRenamed()` in a loop builds a huge plan | `rules/05-query-plan.md` |
| SPK009 | medium | serialization | Python, Java | Dropping to the RDD API bypasses the optimizer | `rules/06-serialization-udf.md` |
| SPK010 | medium | recompute | Python, Java | Same DataFrame feeds several actions without `cache()` | `rules/04-recompute-caching-correctness.md` |
| SPK012 | medium | io | Python, Java | `inferSchema` triggers an extra full pass and unstable types | `rules/03-parallelism-and-io.md` |
| SPK013 | medium | recompute | Python, Java | `count()` used to test for emptiness | `rules/04-recompute-caching-correctness.md` |
| SPK015 | medium | plan | Python, Java | `union()` in a loop (or `reduce` over union) creates a deep plan | `rules/05-query-plan.md` |
| SPK019 | medium | config | Python, Java, shell/YAML submit configs | Risky Spark configuration set in code or submit scripts | `rules/07-config-and-streaming.md` |
| SPK023 | medium | serialization | Python, Java | Large object captured in a UDF or lambda closure | `rules/06-serialization-udf.md` |
| SPK028 | medium | shuffle | Python, Java | Null or default join/group keys cause one huge partition (skew) | `rules/02-shuffle-joins.md` |
| SPK029 | medium | shuffle | Python, Java, SQL | Window function used only to pick the latest/top row per key | `rules/02-shuffle-joins.md` |
| SPK032 | medium | driver-memory | Python | pandas UDF / `applyInPandas` group can exceed worker memory | `rules/01-driver-memory.md` |
| SPK034 | medium | io | Python, Java, SQL | Partition pruning defeated by wrapping the partition column | `rules/03-parallelism-and-io.md` |
| SPK035 | medium | config | Python, Java | Hard-coded credentials in source | `rules/07-config-and-streaming.md` |
| SPK036 | medium | plan | Python, Java | Iterative algorithm without `checkpoint()` (lineage grows each iteration) | `rules/05-query-plan.md` |
| SPK037 | medium | config | Python, Java | Structured Streaming state without a watermark or bounded retention | `rules/07-config-and-streaming.md` |
| SPK038 | medium | io | Python, Java | Partitioned write without repartitioning by the partition column | `rules/03-parallelism-and-io.md` |
| SPK011 | low | recompute | Python, Java | `cache()` / `persist()` never unpersisted | `rules/04-recompute-caching-correctness.md` |
| SPK014 | low | shuffle | Python, Java | Global sort or whole-row `distinct` triggers a full shuffle | `rules/02-shuffle-joins.md` |
| SPK017 | low | io | Python, Java, SQL | `SELECT *` / `select("*")` defeats column pruning | `rules/03-parallelism-and-io.md` |
| SPK021 | low | serialization | Java | Typed Dataset lambdas and opaque encoders | `rules/06-serialization-udf.md` |
| SPK033 | low | parallelism | Python, Java | Hard-coded partition counts | `rules/03-parallelism-and-io.md` |
| SPK039 | low | recompute | Python, Java | Cache misuse: used once, cached before a filter, or `MEMORY_ONLY` on large data | `rules/04-recompute-caching-correctness.md` |
| SPK018 | info | recompute | Python, Java | `show()` left in production code | `rules/04-recompute-caching-correctness.md` |
| SPK020 | info | shuffle | Python, Java | Join strategy not chosen for a small side (information) | `rules/02-shuffle-joins.md` |

## Grep cheat sheet

Use these patterns to find candidate lines, then read the surrounding function and apply the rule's cues and exceptions. A pattern hit is a candidate, not a finding.

- `\.collect\(\)|collectAsList\(` → SPK001, SPK016
- `toPandas\(` → SPK002, SPK016
- `groupByKey` → SPK004
- `\.join\(|crossJoin|CROSS JOIN` → SPK008, SPK020, SPK024, SPK025, SPK028
- `broadcast\(|hint\("broadcast"` → SPK024, SPK020
- `row_number\(|Window\.` → SPK029
- `orderBy\(|\.sort\(|distinct\(|dropDuplicates\(` → SPK014
- `coalesce\(1\)|repartition\(1\)` → SPK007
- `repartition\(\d+|coalesce\(\d+` → SPK033
- `partitionBy\(` → SPK027, SPK038
- `inferSchema` → SPK012
- `select\("\*"\)|select \*` → SPK017
- `jdbc` → SPK022
- `\.filter\(.*(date_format|cast|substr)` on partition columns → SPK034
- `\.cache\(|persist\(|unpersist\(` → SPK010, SPK011, SPK039
- `\.count\(\) *(==|!=|>|<)` → SPK013
- `\.show\(` → SPK018
| action (`count|collect|write|toPandas|show`) inside `for|while` or a comprehension | SPK006 |
- `withColumn|withColumnRenamed` inside `for|while|reduce` → SPK005
- `\.union\(|unionByName|reduce\(` → SPK015
- `while|for` loops that reassign a DataFrame many times → SPK036
- `rand\(|randn\(|monotonically_increasing_id|uuid\(|sample\(` → SPK026
- `udf\(|@udf|udf\.register` → SPK003, SPK023
- `\.rdd\b|javaRDD|toJavaRDD` → SPK009
- `MapFunction|FilterFunction|Encoders\.(kryo|javaSerialization)` → SPK021
- `foreach\(|\.map\(` bodies that call `connect|Client\(|requests\.|re\.compile` → SPK030
- `applyInPandas|GROUPED_MAP|cogroup` → SPK032
- `createDataFrame\(|parallelize\(|createDataset\(` → SPK031
- `\.config\(|conf\.set|--conf|spark-defaults` → SPK019
- `password|secret|token|api_key` → SPK035
- `readStream|writeStream|foreachBatch|withWatermark` → SPK037

## Rules with no single grep pattern (find by reading the data flow)

SPK010 (derived variables sharing one lineage), SPK025 (join of two non-aggregated fact tables), SPK028 (null/default key skew), SPK029 (window to pick latest row), SPK026 (non-determinism across actions), SPK023 (large captured objects).
