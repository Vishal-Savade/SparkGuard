# Query plan size and lineage rules

Rules in this file: SPK005, SPK015, SPK036.

### SPK005 · `withColumn()` / `withColumnRenamed()` in a loop builds a huge plan
**Severity:** medium · **Category:** plan · **Languages:** Python, Java · **Spark:** all (`withColumns`: 3.3+)

**Look for:** `for c in cols: df = df.withColumn(...)`, `reduce(lambda d, c: d.withColumn(c, ...), cols, df)`, comprehensions with `withColumn`. Severity grows with the number of iterations (dozens or hundreds is the real risk; six is minor).

**Why it matters:** Each call adds a projection node that Catalyst must analyse and re-optimise. Hundreds of iterations make planning take minutes on the driver ("stuck before the first job"), can cause `StackOverflowError`, and bloat the generated code.

**Faulty code**
```python
for c in feature_cols:
    df = df.withColumn(c + "_scaled", (F.col(c) - mean[c]) / std[c])
```
```java
for (String c : featureCols) { df = df.withColumn(c + "_scaled", col(c).minus(mean.get(c)).divide(std.get(c))); }
```

**Remediation:** Build all expressions in a list and apply one `select` (or `withColumns` on Spark 3.3+).

**Corrected code**
```python
df = df.select("*", *[((F.col(c) - mean[c]) / std[c]).alias(c + "_scaled") for c in feature_cols])
# Spark 3.3+: df = df.withColumns({c + "_scaled": (F.col(c) - mean[c]) / std[c] for c in feature_cols})
```
```java
List<Column> cols = new ArrayList<>(); cols.add(col("*"));
for (String c : featureCols) cols.add(col(c).minus(mean.get(c)).divide(std.get(c)).alias(c + "_scaled"));
df = df.select(cols.toArray(new Column[0]));
```

**Exceptions:** A handful of iterations (under about 10).
**Verify:** Time between submit and first job; `df.explain()` length.

---

### SPK015 · `union()` in a loop (or `reduce` over union) creates a deep plan
**Severity:** medium · **Category:** plan · **Languages:** Python, Java · **Spark:** all

**Look for:** `total = total.union(part)` in a loop, `functools.reduce(DataFrame.union, dfs)`, one `spark.read` per file/date followed by union.

**Why it matters:** Repeated unions build a left-deep plan with one node per input. Planning gets slow and very deep plans can overflow the driver stack.

**Faulty code**
```python
total = None
for p in paths:
    part = spark.read.parquet(p)
    total = part if total is None else total.union(part)
```

**Remediation:** Read all paths in one call. For genuinely different sources, union a list in one operation or in a balanced tree, and checkpoint if hundreds.

**Corrected code**
```python
total = spark.read.parquet(*paths)
# or, different schemas by name:
from functools import reduce
total = reduce(lambda a, b: a.unionByName(b, allowMissingColumns=True), dfs)   # only for a modest number of inputs
```
```java
Dataset<Row> total = spark.read().parquet(paths.toArray(new String[0]));
```

**Exceptions:** Under about 10 inputs.
**Verify:** Planning time; `explain()` depth.

---

### SPK036 · Iterative algorithm without `checkpoint()` (lineage grows each iteration)
**Severity:** medium · **Category:** plan · **Languages:** Python, Java · **Spark:** all

**Look for:** `while` / `for` loops that reassign `df = f(df)` many times (graph algorithms, convergence loops, incremental updates) with no `checkpoint()`/`localCheckpoint()` and no `cache` plus periodic truncation.

**Why it matters:** The lineage grows every iteration. Planning slows, memory on the driver rises, and a failure late in the loop recomputes everything from the start. Plans eventually fail with `StackOverflowError`.

**Faulty code**
```python
for i in range(200):
    ranks = step(ranks, edges)
```

**Remediation:** Truncate the lineage every N iterations with `checkpoint()` (reliable, needs a checkpoint directory) or `localCheckpoint()` (faster, less fault tolerant).

**Corrected code**
```python
spark.sparkContext.setCheckpointDir("gs://tmp/checkpoints")
for i in range(200):
    ranks = step(ranks, edges)
    if i % 10 == 9:
        ranks = ranks.checkpoint()
```

**Exceptions:** Few iterations (under about 10).
**Verify:** Plan size (`explain()`) stays flat across iterations.
