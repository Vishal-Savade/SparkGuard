## Grep cheat sheet (hand-maintained; INDEX.md is generated from this file)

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
