# Recomputation, caching and determinism rules

Rules in this file: SPK006, SPK010, SPK011, SPK013, SPK018, SPK026, SPK039.

Spark is lazy: every action re-executes the full lineage of the DataFrame it is called on, unless that data is cached or checkpointed.

### SPK006 · Spark action inside a loop re-runs the lineage every iteration
**Severity:** high · **Category:** recompute · **Languages:** Python, Java · **Spark:** all

**Look for:** `count()`, `collect()`, `first()`, `take()`, `write...`, `toPandas()` inside `for`/`while`/comprehensions, especially on a DataFrame defined outside the loop.

**Why it matters:** Each iteration launches a new job over the whole lineage. Runtime multiplies by the iteration count.

**Faulty code**
```python
for c in ["a", "b", "c"]:
    print(c, df.filter(F.col(c).isNull()).count())
```
```java
for (String c : cols) { System.out.println(c + " " + df.filter(col(c).isNull()).count()); }
```

**Remediation:** Compute everything in one pass with a single aggregation. If a loop is unavoidable, cache the shared input and unpersist it afterwards.

**Corrected code**
```python
nulls = df.agg(*[F.sum(F.col(c).isNull().cast("int")).alias(c) for c in ["a", "b", "c"]]).first().asDict()
```
```java
Row r = df.agg(sum(col("a").isNull().cast("int")), sum(col("b").isNull().cast("int"))).first();
```

**Exceptions:** Loop over a few partitions each writing a separate output, with independent inputs.
**Verify:** Number of jobs in Spark UI drops from N to 1.

---

### SPK010 · Same DataFrame feeds several actions without `cache()`
**Severity:** medium · **Category:** recompute · **Languages:** Python, Java · **Spark:** all

**Look for:** One DataFrame (or DataFrames derived from it, such as `train`/`test`/`summary`) used by two or more actions (`count`, `write`, `collect`, `show`, `toPandas`, `foreach`) with no `cache/persist/checkpoint`. Look through derived variable names: the same lineage can hide behind several variables.

**Why it matters:** Each action re-reads the sources and re-runs shuffles and UDFs. If the lineage includes a window, a join or a UDF, every extra action repeats that cost.

**Faulty code**
```python
print("rows:", df.count())
df.write.parquet(out)
summary = df.groupBy("country").agg(F.sum("amount"))
summary.write.csv(out2)
```

**Remediation:** Persist once after the expensive part, run all actions, then unpersist in `finally`. Alternatively write the result first and compute the other outputs from the written files.

**Corrected code**
```python
from pyspark import StorageLevel
df = df.persist(StorageLevel.MEMORY_AND_DISK)
try:
    df.write.parquet(out)
    df.groupBy("country").agg(F.sum("amount")).write.csv(out2)
finally:
    df.unpersist()
```
```java
df.persist(StorageLevel.MEMORY_AND_DISK());
try { df.write().parquet(out); } finally { df.unpersist(); }
```

**Exceptions:** Cheap lineage (a single Parquet read plus filter) where re-reading is faster than caching.
**Verify:** Jobs in Spark UI re-reading the same source; "Storage" tab shows the cached data.

---

### SPK011 · `cache()` / `persist()` never unpersisted
**Severity:** low · **Category:** recompute · **Languages:** Python, Java · **Spark:** all

**Look for:** `.cache()`/`.persist(...)` with no matching `.unpersist()` in the same function or job, especially in long-running or looping code.

**Why it matters:** Cached blocks keep occupying storage memory, evicting more useful data and increasing spill in the rest of the job or in streaming/long-lived sessions.

**Faulty code**
```python
df = expensive.cache()
df.count()
df.write.parquet(out)
```

**Remediation:** Release the cache when the last consumer has finished; use `try/finally`.

**Corrected code**
```python
df = expensive.cache()
try:
    df.write.parquet(out)
finally:
    df.unpersist()
```

**Exceptions:** Cache returned to a caller who owns its lifecycle.
**Verify:** Spark UI > Storage is empty at the end of the job.

---

### SPK013 · `count()` used to test for emptiness
**Severity:** medium · **Category:** recompute · **Languages:** Python, Java · **Spark:** all (`isEmpty`: Scala/Java 2.4+, PySpark 3.3+)

**Look for:** `df.count() == 0`, `if df.count():`, `df.count() > 0`, `rdd.count() == 0`.

**Why it matters:** `count()` scans everything (and runs the full lineage) to answer a yes/no question.

**Faulty code**
```python
if df.count() == 0:
    sys.exit("no data")
```

**Remediation:** Use `isEmpty()` or fetch one row.

**Corrected code**
```python
if df.isEmpty():                    # PySpark 3.3+; older: len(df.take(1)) == 0
    sys.exit("no data")
```
```java
if (ds.isEmpty()) { throw new IllegalStateException("no data"); }
```

**Exceptions:** The count itself is reused (logged and cached).
**Verify:** No full-scan job before the real work.

---

### SPK018 · `show()` left in production code
**Severity:** info · **Category:** recompute · **Languages:** Python, Java · **Spark:** all

**Look for:** `df.show()`, `df.show(n)`, `df.printSchema()` is fine (no job); `.show()` outside `if DEBUG`, tests or notebooks.

**Why it matters:** `show()` is an action. It launches a job (and recomputes an uncached lineage) that production runs do not need.

**Faulty code**
```python
enriched.show()
enriched.write.parquet(out)
```

**Remediation:** Remove, or guard behind a debug flag / log level.

**Corrected code**
```python
if os.getenv("SPARK_DEBUG") == "1":
    enriched.show(20, truncate=False)
```

**Exceptions:** Notebooks and interactive exploration.
**Verify:** Job list contains only the jobs you intended.

---

### SPK026 · Non-deterministic expression used to split or label data that is recomputed
**Severity:** high · **Category:** correctness · **Languages:** Python, Java · **Spark:** all

**Look for:** `F.rand()`, `F.randn()`, `monotonically_increasing_id()`, `uuid()`, `current_timestamp()`, `sample()` without seed, used to build train/test splits, ids or buckets, on a DataFrame that is not cached, comes out of a shuffle, and feeds more than one action.

**Why it matters:** Each action recomputes the lineage and evaluates the expression again. After a shuffle (or on task retries) row order inside partitions can change, so the same row can get a different value. A row can then land in both train and test (leakage), in neither, or an id can change between two writes. Results become silently non-reproducible.

**Faulty code**
```python
feats = feats.withColumn("sample_key", F.rand())
train = feats.filter("sample_key < 0.8")
test = feats.filter("sample_key >= 0.8")
```

**Remediation:** Derive the split from a deterministic function of a stable key, or materialise the data (cache/checkpoint/write) before splitting and seed the sampler.

**Corrected code**
```python
bucket = F.abs(F.xxhash64("customer_id")) % 100        # xxhash64: Spark 3.0+
train = feats.filter(bucket < 80)
test = feats.filter(bucket >= 80)
```

**Exceptions:** Sampling that does not need to be reproducible or exclusive.
**Verify:** `train.join(test, key).count()` should be 0; `train.count() + test.count()` equals the total.

---

### SPK039 · Cache misuse: used once, cached before a filter, or `MEMORY_ONLY` on large data
**Severity:** low · **Category:** recompute · **Languages:** Python, Java · **Spark:** all

**Look for:** `.cache()` on a DataFrame read by a single action; `.cache()` placed before a selective filter or projection; `persist(StorageLevel.MEMORY_ONLY)` for data larger than cluster memory; caching a raw read that is cheap to re-read.

**Why it matters:** Caching costs memory and time to materialise. If the data is used once, or is cached before it is reduced, you pay the cost and gain nothing; `MEMORY_ONLY` silently drops partitions that do not fit and recomputes them.

**Faulty code**
```python
raw = spark.read.parquet(path).cache()          # then used by one write
out = raw.filter("dt = '2026-12-01'").select("id")
```

**Remediation:** Cache the reduced, reused DataFrame (after filter and projection), and prefer `MEMORY_AND_DISK`.

**Corrected code**
```python
out = spark.read.parquet(path).filter("dt = '2026-12-01'").select("id").persist(StorageLevel.MEMORY_AND_DISK)
```

**Exceptions:** Iterative algorithms that reuse the full dataset many times.
**Verify:** Spark UI > Storage: fraction cached, and whether it is read more than once.
