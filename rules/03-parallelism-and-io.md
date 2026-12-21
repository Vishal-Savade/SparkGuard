# Parallelism, partitioning and I/O rules

Rules in this file: SPK007, SPK012, SPK017, SPK022, SPK027, SPK033, SPK034, SPK038.

### SPK007 · Collapsing to a single partition: `coalesce(1)` / `repartition(1)`
**Severity:** high · **Category:** parallelism · **Languages:** Python, Java · **Spark:** all

**Look for:** `coalesce(1)`, `repartition(1)` before a write or heavy transformation, `.rdd.coalesce(1)`. Check what feeds it: a tiny aggregate is fine, a fact table is not.

**Why it matters:** `coalesce(1)` can pull the whole upstream computation into one task (no shuffle boundary), so everything before it runs single-threaded. One executor must hold or spill all the data, and one very large output file is produced.

**Faulty code**
```python
enriched.coalesce(1).write.mode("overwrite").csv("gs://out/enriched")
```

**Remediation:** Keep parallelism for the heavy work. If a single file is required, aggregate down first and only then collapse. For large outputs, write many right-sized files and merge downstream if needed.

**Corrected code**
```python
summary = enriched.groupBy("country").agg(F.sum("amount").alias("amt"))
summary.coalesce(1).write.mode("overwrite").csv("gs://out/summary")     # tiny: fine
enriched.repartition(64).write.mode("overwrite").parquet("gs://out/enriched")
```

**Exceptions:** Output already small (hundreds of rows to a few MB).
**Verify:** Task count of the final stage in Spark UI; output file size.

---

### SPK012 · `inferSchema` triggers an extra full pass and unstable types
**Severity:** medium · **Category:** io · **Languages:** Python, Java · **Spark:** all

**Look for:** `.option("inferSchema", True/"true")`, `inferSchema=True`, JSON/CSV reads with no `.schema(...)`.

**Why it matters:** Spark scans the input once to infer types before the real job. On large CSV/JSON this is a full extra pass. Inference can also produce different types on different days (an ID that is numeric one day and string the next), breaking downstream joins.

**Faulty code**
```python
orders = spark.read.option("header", True).option("inferSchema", True).csv(path)
```

**Remediation:** Provide the schema (DDL string or `StructType`). Prefer a typed columnar format (Parquet/ORC) upstream if you control the source.

**Corrected code**
```python
orders = spark.read.option("header", True).schema("order_id string, amount double, updated_at timestamp").csv(path)
```
```java
Dataset<Row> orders = spark.read().option("header", true).schema("order_id string, amount double, updated_at timestamp").csv(path);
```

**Exceptions:** Exploratory notebooks, one-off small files.
**Verify:** Extra job before the main job in Spark UI disappears.

---

### SPK017 · `SELECT *` / `select("*")` defeats column pruning
**Severity:** low · **Category:** io · **Languages:** Python, Java, SQL · **Spark:** all

**Look for:** `.select("*")`, `spark.sql("select * from ...")`, reading wide tables and keeping every column through joins and shuffles.

**Why it matters:** Parquet/ORC are columnar: unused columns need not be read at all. Carrying every column through joins and shuffles multiplies I/O and shuffle size, especially for wide or nested columns.

**Faulty code**
```python
df = spark.sql("select * from curated.orders o join curated.customers c on o.customer_id = c.id")
```

**Remediation:** Select needed columns as early as possible, before joins and shuffles.

**Corrected code**
```python
orders = spark.table("curated.orders").select("order_id", "customer_id", "amount")
customers = spark.table("curated.customers").select("id", "country")
df = orders.join(customers, orders.customer_id == customers.id)
```

**Exceptions:** Narrow tables; final pass-through copy jobs.
**Verify:** `explain()` `ReadSchema` lists only the needed columns.

---

### SPK022 · JDBC read without partitioning runs on one connection
**Severity:** high · **Category:** io · **Languages:** Python, Java · **Spark:** all

**Look for:** `.format("jdbc")` or `.jdbc(...)` reads without `partitionColumn/lowerBound/upperBound/numPartitions` (or `predicates`).

**Why it matters:** Without partition options the whole table is read by a single task through a single connection. It is slow and one executor must hold all of it.

**Faulty code**
```python
df = spark.read.format("jdbc").option("url", url).option("dbtable", "orders").load()
```

**Remediation:** Partition on an evenly distributed numeric/date column, push the filter into a subquery, and set a sensible `numPartitions` (the database must be able to serve that many connections).

**Corrected code**
```python
df = (spark.read.format("jdbc").option("url", url)
      .option("dbtable", "(select id, amount, dt from orders where dt >= '2026-01-01') q")
      .option("partitionColumn", "id").option("lowerBound", 1).option("upperBound", 50_000_000)
      .option("numPartitions", 16).option("fetchsize", 10000).load())
```

**Exceptions:** Very small tables.
**Verify:** Stage has `numPartitions` tasks; DB session count during the read.

---

### SPK027 · `partitionBy` on a high-cardinality column (small-files explosion)
**Severity:** high · **Category:** io · **Languages:** Python, Java · **Spark:** all

**Look for:** `write.partitionBy("order_id")`, `user_id`, `session_id`, timestamps with seconds, any near-unique column.

**Why it matters:** Each distinct value becomes a directory with at least one file. Millions of tiny files and directories make listing, committing and later reads slow and expensive (especially on object stores like GCS/S3), and metadata services struggle.

**Faulty code**
```python
df.write.mode("overwrite").partitionBy("order_id").parquet(path)
```

**Remediation:** Partition only by low-cardinality columns that queries filter on (date, region). Aim for output files of roughly 128 to 512 MB. If point lookups by id are needed, use bucketing or a table format with clustering rather than directories.

**Corrected code**
```python
df.repartition("dt").write.mode("overwrite").partitionBy("dt").parquet(path)
df.repartition(64).write.mode("overwrite").parquet(path)       # no partition directories
```

**Exceptions:** Cardinality in the tens to low thousands with substantial data per value.
**Verify:** `gsutil ls -r` / file count and average file size after a run.

---

### SPK033 · Hard-coded partition counts
**Severity:** low · **Category:** parallelism · **Languages:** Python, Java · **Spark:** all

**Look for:** `repartition(200)`, `coalesce(10)`, `numPartitions=...` literals unrelated to data size or cluster; `spark.sql.shuffle.partitions` set in code.

**Why it matters:** A constant tuned for yesterday's data is wrong when volume changes: too few partitions cause spill/OOM, too many cause scheduler overhead and tiny files.

**Faulty code**
```python
df = df.repartition(200)
```

**Remediation:** Prefer AQE (Spark 3.x) to size shuffle partitions, or derive the count from input size (target 100 to 200 MB per partition). If a literal is intentional, comment why.

**Corrected code**
```python
spark.conf.set("spark.sql.adaptive.enabled", "true")
spark.conf.set("spark.sql.adaptive.advisoryPartitionSizeInBytes", "128m")
df = df.repartition("customer_id")       # key-based, count decided by shuffle.partitions + AQE
```

**Exceptions:** Fixed number of outputs required by a consumer.
**Verify:** Shuffle read size per task in the Spark UI (target roughly 100 to 200 MB).

---

### SPK034 · Partition pruning defeated by wrapping the partition column
**Severity:** medium · **Category:** io · **Languages:** Python, Java, SQL · **Spark:** all

**Look for:** Reads of tables partitioned by `dt`/`date`/`region` where the filter uses a function or cast on the partition column or filters a different, derived column; filters applied only after a `union` of all partitions.

**Why it matters:** Spark prunes directories only when the predicate is directly on the partition column (and deterministic). Wrapping it (`date_format`, `cast`, `substr`) or filtering another column scans all partitions.

**Faulty code**
```python
df = spark.table("curated.events").filter(F.date_format("event_ts", "yyyy-MM-dd") == "2026-12-01")
```

**Remediation:** Filter on the partition column directly with a literal or computed bound (computed in Python, not per-row).

**Corrected code**
```python
df = spark.table("curated.events").filter(F.col("dt") == "2026-12-01")
df = spark.table("curated.events").filter(F.col("dt").between("2026-12-01", "2026-12-07"))
```

**Exceptions:** Table is not partitioned by that column.
**Verify:** `explain()` shows `PartitionFilters: [...]`; number of files read in Spark UI.

---

### SPK038 · Partitioned write without repartitioning by the partition column
**Severity:** medium · **Category:** io · **Languages:** Python, Java · **Spark:** all

**Look for:** `write.partitionBy("region")` (low-cardinality) on a DataFrame with many partitions and no preceding `repartition` by the same column.

**Why it matters:** Every write task holds rows for many regions, so each task creates a file in every region directory: files = tasks x regions. Result: thousands of small files per region.

**Faulty code**
```python
df.write.mode("overwrite").partitionBy("region").parquet(path)       # df has 2000 partitions
```

**Remediation:** Repartition by the partition column first so each region's rows are co-located. If one region is huge, add a salt so a region spans a few tasks.

**Corrected code**
```python
df.repartition("region").write.mode("overwrite").partitionBy("region").parquet(path)
df.repartition(8, "region", (F.rand(7) * 4).cast("int")).write.partitionBy("region").parquet(path)   # up to 4 tasks per region
```

**Exceptions:** Only a handful of input partitions.
**Verify:** Files per partition directory and their sizes after the write.
