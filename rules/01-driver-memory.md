# Driver and memory rules

Rules in this file: SPK001, SPK002, SPK016, SPK031, SPK032.

### SPK001 · Unbounded `collect()` pulls the whole dataset to the driver
**Severity:** high · **Category:** driver-memory · **Languages:** Python, Java · **Spark:** all

**Look for:** `.collect()` / `.collectAsList()` with no arguments on a DataFrame, Dataset or RDD that comes from a table or file read and has no `limit/take/head/first/sample` before it. Lower the severity if the data was aggregated to a few rows first (`groupBy` on a low-cardinality key, `agg` without `groupBy`).
**Not Spark:** `gc.collect()`, pandas objects, Java `stream.collect(Collectors...)` (takes an argument).

**Why it matters:** `collect()` materialises every row in driver memory. It works on dev samples and fails in production with `OutOfMemoryError` or `Total size of serialized results ... is bigger than spark.driver.maxResultSize` (default 1g). The failure appears only when data grows.

**Faulty code**
```python
rows = spark.read.parquet("gs://curated/orders").filter("dt = '2026-12-01'").collect()
for r in rows:
    notify(r.order_id)
```
```java
List<Row> rows = spark.read().parquet("gs://curated/orders").filter("dt = '2026-12-01'").collectAsList();
```

**Remediation:** Keep the work on executors. If the driver really needs rows, bound them first. For side effects per row, use `foreachPartition`. If the data is a result, write it to storage instead of returning it.

**Corrected code**
```python
orders = spark.read.parquet("gs://curated/orders").filter("dt = '2026-12-01'")
orders.foreachPartition(notify_partition)                 # distributed side effects
sample = orders.limit(100).collect()                      # bounded, if the driver needs a peek
orders.write.mode("overwrite").parquet("gs://out/orders") # or persist the result
```
```java
ds.foreachPartition((ForeachPartitionFunction<Row>) it -> notifyPartition(it));
List<Row> sample = ds.limit(100).collectAsList();
```

**Exceptions:** Aggregates known to return a handful of rows (`df.agg(...)`, `groupBy("status").count()` on an enum) are fine; say why in the review.
**Verify:** Spark UI > driver memory and the result size of the job; `df.count()` of the exact DataFrame being collected.

---

### SPK002 · Unbounded `toPandas()` pulls the whole dataset to the driver
**Severity:** high · **Category:** driver-memory · **Languages:** Python · **Spark:** all (Arrow: 2.3+)

**Look for:** `.toPandas()` on a DataFrame with no `limit/sample` before it and no aggregation to small output. Also `createDataFrame(pandas_df)` of large frames.

**Why it matters:** `toPandas()` collects all rows into one pandas DataFrame on the driver. Pandas often needs 2 to 5 times the memory of the Parquet size, especially with string columns. Without Arrow it is also very slow (row-by-row conversion).

**Faulty code**
```python
pdf = spark.table("features").toPandas()
model.fit(pdf[["a", "b"]], pdf["y"])
```

**Remediation:** Select only needed columns, bound the rows, enable Arrow, or keep the computation distributed (`mapInPandas`, `applyInPandas`, Spark ML).

**Corrected code**
```python
spark.conf.set("spark.sql.execution.arrow.pyspark.enabled", "true")
pdf = spark.table("features").select("a", "b", "y").sample(0.01, seed=7).limit(500_000).toPandas()
# or stay distributed
spark.table("features").groupBy("segment").applyInPandas(fit_per_segment, schema=out_schema)
```

**Exceptions:** Final tiny results (a few thousand rows) for plotting or reports.
**Verify:** `df.count()` and `len(df.columns)` for the converted frame; driver heap in Spark UI.

---

### SPK016 · Looping over collected rows on the driver
**Severity:** high · **Category:** driver-memory · **Languages:** Python, Java · **Spark:** all

**Look for:** `for r in df.collect():`, `for (Row r : ds.collectAsList())`, list comprehensions over `collect()`, `toPandas().iterrows()` / `.itertuples()`.

**Why it matters:** Two problems at once: the whole dataset is held on the driver (OOM risk), and the loop runs on a single thread, so a cluster of many cores does one core's work.

**Faulty code**
```python
total = 0
for r in orders.collect():
    total += r.amount * r.fx_rate
```
```java
double total = 0;
for (Row r : orders.collectAsList()) { total += r.getDouble(0) * r.getDouble(1); }
```

**Remediation:** Express the loop as a Spark expression. If rows must be handled one at a time on the driver, stream them with `toLocalIterator()` (one partition in memory at a time).

**Corrected code**
```python
total = orders.agg(F.sum(F.col("amount") * F.col("fx_rate")).alias("t")).first()["t"]
for r in orders.toLocalIterator():      # only if serial driver processing is unavoidable
    handle(r)
```
```java
double total = orders.agg(sum(col("amount").multiply(col("fx_rate")))).first().getDouble(0);
```

**Exceptions:** Loops over a small collected list of distinct keys (for example 5 country codes) that then launch Spark jobs: still check SPK006.
**Verify:** Row count of the iterated DataFrame; wall-clock of the loop vs. one Spark job.

---

### SPK031 · Large local collection built on the driver and turned into a DataFrame/RDD
**Severity:** high · **Category:** driver-memory · **Languages:** Python, Java · **Spark:** all

**Look for:** `spark.createDataFrame([... for i in range(N)])`, `sc.parallelize(list(range(N)))`, `createDataFrame(pandas_df)`, `createDataset(bigList, enc)` where N is in the millions, or lists built by reading large local files.

**Why it matters:** The full list lives in driver memory (a Python tuple costs roughly 80+ bytes), is serialised to the executors in one go, and creates large tasks. 20 million tuples is often 2 GB or more before Spark touches it.

**Faulty code**
```python
ids = spark.createDataFrame([(i,) for i in range(20_000_000)], ["id"])
```

**Remediation:** Generate data on the executors (`spark.range`), or read it from storage in a distributed way.

**Corrected code**
```python
ids = spark.range(20_000_000)                       # column "id", generated distributedly
lookup = spark.read.parquet("gs://ref/ids")         # or load from storage
```
```java
Dataset<Long> ids = spark.range(20_000_000L);
```

**Exceptions:** Small lookup lists (hundreds to a few thousand elements).
**Verify:** Driver memory at job start; size of serialized tasks in the Spark UI.

---

### SPK032 · pandas UDF / `applyInPandas` group can exceed worker memory
**Severity:** medium · **Category:** driver-memory · **Languages:** Python · **Spark:** 3.0+

**Look for:** `groupBy(...).applyInPandas(...)`, `GROUPED_MAP`, `cogroup(...).applyInPandas(...)`, especially keyed by a column with default or skewed values (`customer_id`, `user_id`, `device_id`). Scalar `pandas_udf` and `mapInPandas` work in batches (`spark.sql.execution.arrow.maxRecordsPerBatch`, default 10000) and are lower risk.

**Why it matters:** `applyInPandas` loads one whole group into a pandas DataFrame in a Python worker. A single huge group (guest account, bot, default ID) can exceed worker memory (`spark.executor.pyspark.memory` / memoryOverhead) and fail the whole stage. The same groups also straggle.

**Faulty code**
```python
def p95(pdf):
    return pd.DataFrame({"customer_id": [pdf.customer_id.iloc[0]], "p95": [pdf.amount.quantile(0.95)]})
feats = txns.groupBy("customer_id").applyInPandas(p95, "customer_id string, p95 double")
```

**Remediation:** Prefer built-in aggregates, which are streamed and combined partially. Use `applyInPandas` only for logic that has no SQL equivalent, and cap or pre-aggregate large groups.

**Corrected code**
```python
feats = txns.groupBy("customer_id").agg(F.expr("percentile_approx(amount, 0.95)").alias("p95"))
```

**Exceptions:** Per-group model fitting where groups are known to be small and bounded.
**Verify:** Row count of the largest groups: `df.groupBy(key).count().orderBy(F.desc("count")).show(10)`.
