# Shuffle and join rules

Rules in this file: SPK004, SPK008, SPK014, SPK020, SPK024, SPK025, SPK028, SPK029.

### SPK004 · `groupByKey()` shuffles every value with no map-side combine
**Severity:** high · **Category:** shuffle · **Languages:** Python, Java · **Spark:** all

**Look for:** `rdd.groupByKey()`, `JavaPairRDD.groupByKey()`, `Dataset.groupByKey(...)` followed by `mapGroups`/`flatMapGroups` that only aggregate.

**Why it matters:** All values for a key are shuffled and held together in one task. Hot keys cause skew, spills and OOM. `reduceByKey` and DataFrame aggregates combine partially on the map side first, so far less data crosses the network.

**Faulty code**
```python
counts = pairs.groupByKey().mapValues(sum)
```
```java
JavaPairRDD<String, Integer> counts = pairs.groupByKey().mapValues(v -> sumOf(v));
```

**Remediation:** Use an associative reduction (`reduceByKey`, `aggregateByKey`) or DataFrame `groupBy().agg()`.

**Corrected code**
```python
counts = pairs.reduceByKey(lambda a, b: a + b)
counts_df = df.groupBy("k").agg(F.sum("v").alias("v"))
```
```java
JavaPairRDD<String, Integer> counts = pairs.reduceByKey(Integer::sum);
Dataset<Row> countsDf = df.groupBy("k").agg(sum("v").alias("v"));
```

**Exceptions:** The full list of values per key is genuinely needed and groups are small.
**Verify:** Shuffle write size on the stage in Spark UI before and after.

---

### SPK008 · Cartesian / cross join
**Severity:** high · **Category:** shuffle · **Languages:** Python, Java, SQL · **Spark:** all

**Look for:** `a.join(b)` with no condition, `.crossJoin(`, `CROSS JOIN` in `spark.sql`, join conditions that do not reference both sides, `spark.sql.crossJoin.enabled=true`.

**Why it matters:** Output rows = rows(a) x rows(b). Two million-row tables yield a trillion rows. Even with a small side it needs a nested-loop strategy.

**Faulty code**
```python
pairs = customers.join(offers)                       # every customer x every offer
```
```java
Dataset<Row> pairs = customers.join(offers);
```

**Remediation:** Add the real join condition. If a cross join is genuinely needed (small x small), make that explicit and broadcast the small side.

**Corrected code**
```python
pairs = customers.join(offers, customers.segment == offers.segment)
pairs = customers.crossJoin(F.broadcast(small_offers))   # explicit, small side broadcast
```

**Exceptions:** Small lookup grids (for example dates x 20 categories).
**Verify:** `df.explain("formatted")` shows `CartesianProduct` or `BroadcastNestedLoopJoin`.

---

### SPK014 · Global sort or whole-row `distinct` triggers a full shuffle
**Severity:** low · **Category:** shuffle · **Languages:** Python, Java · **Spark:** all

**Look for:** `orderBy`/`sort` on the full dataset before a write or collect, `distinct()` and `dropDuplicates()` with no subset on wide DataFrames.

**Why it matters:** A global sort range-partitions and sorts every row; `distinct()` shuffles every column of every row. Often the order is never used, or only the top N is needed.

**Faulty code**
```python
df.orderBy("amount").write.parquet(out)          # sorted output nobody reads in order
top = df.orderBy(F.desc("amount")).collect()[:10]
```

**Remediation:** Drop the sort, use `sortWithinPartitions`, or use `limit` after the sort (Spark turns `orderBy` + `limit` into a top-N that avoids a full sort). Deduplicate on the real key.

**Corrected code**
```python
df.write.parquet(out)
top = df.orderBy(F.desc("amount")).limit(10).collect()
dedup = df.dropDuplicates(["order_id"])
```

**Exceptions:** Output must be globally ordered (range-partitioned files for downstream merge).
**Verify:** `explain()` shows `TakeOrderedAndProject` after the fix.

---

### SPK020 · Join strategy not chosen for a small side (information)
**Severity:** info · **Category:** shuffle · **Languages:** Python, Java · **Spark:** 2.x/3.x

**Look for:** Joins where one side is a small dimension/lookup (store, country, config, risk table) and there is no `broadcast()` or hint. Check how the small side is built: views, derived DataFrames and tables without statistics are often not auto-broadcast.

**Why it matters:** Without a hint Spark broadcasts only when estimated size is under `spark.sql.autoBroadcastJoinThreshold` (default 10 MB). A sort-merge join shuffles the large side needlessly.

**Faulty code**
```python
out = orders.join(stores, "store_id")             # stores is ~2k rows but has no stats
```

**Remediation:** Hint the small side. Confirm it really is small first (rule of thumb under a few hundred MB after projection).

**Corrected code**
```python
out = orders.join(F.broadcast(stores.select("store_id", "region")), "store_id")
```
```java
Dataset<Row> out = orders.join(broadcast(stores.select("store_id", "region")), "store_id");
```

**Exceptions:** Both sides large (use sort-merge, check skew); AQE can switch strategies at runtime on Spark 3.x.
**Verify:** `explain()` shows `BroadcastHashJoin`; no large shuffle of the big side.

---

### SPK024 · `broadcast()` on a large table
**Severity:** critical · **Category:** shuffle · **Languages:** Python, Java · **Spark:** all

**Look for:** `broadcast(x)` or `.hint("broadcast")` where `x` is a fact/event/transaction table, a table described as large (millions to billions of rows), or the output of another big join. Also huge `spark.sql.autoBroadcastJoinThreshold` values.

**Why it matters:** A broadcast table is collected to the driver then sent to every executor. Spark's hard limits are 8 GB and 512 million rows; well before that you hit driver and executor OOM or `Cannot broadcast the table that is larger than 8GB`. A forced broadcast also overrides a good sort-merge plan.

**Faulty code**
```python
joined = txns.join(F.broadcast(events), "customer_id")     # events: billions of rows
```

**Remediation:** Remove the hint for large tables. Aggregate the large side to the grain you need first (see SPK025), or let AQE and sort-merge handle it. Broadcast only genuinely small sides.

**Corrected code**
```python
ev_f = events.groupBy("customer_id").agg(F.count("*").alias("n_events"))
joined = txns.join(ev_f, "customer_id", "left")
```

**Exceptions:** The side is small and bounded (confirm by row count or table size).
**Verify:** Row count and bytes of the broadcast side; Spark UI > SQL > broadcast exchange data size.

---

### SPK025 · Joining two un-aggregated fact tables on a non-unique key (row explosion)
**Severity:** high · **Category:** shuffle · **Languages:** Python, Java, SQL · **Spark:** all

**Look for:** A join between two event/transaction-style tables on a key that is not unique on both sides (`customer_id`, `user_id`, `account_id`), followed by aggregations (`sum`, `count`, `percentile`).

**Why it matters:** For each key the join emits (rows_left x rows_right). A customer with 1,000 transactions and 500 events becomes 500,000 rows. Output explodes, and aggregates computed afterwards are wrong because rows are duplicated (sums and counts inflated, percentiles distorted).

**Faulty code**
```python
joined = txns.join(events, "customer_id")
feats = joined.groupBy("customer_id").agg(F.sum("amount"), F.count("*"))
```

**Remediation:** Reduce each side to one row per join key (or the exact grain needed) before joining. Check uniqueness assumptions explicitly.

**Corrected code**
```python
t = txns.groupBy("customer_id").agg(F.sum("amount").alias("amount"), F.count("*").alias("n_txn"))
e = events.groupBy("customer_id").agg(F.count("*").alias("n_events"))
feats = t.join(e, "customer_id", "left")
```

**Exceptions:** The business really needs the cross product per key (rare).
**Verify:** `joined.count()` vs. `txns.count()`; `df.groupBy(key).count().filter("count > 1")` on each side.

---

### SPK028 · Null or default join/group keys cause one huge partition (skew)
**Severity:** medium · **Category:** shuffle · **Languages:** Python, Java · **Spark:** all (AQE skew join: 3.0+)

**Look for:** Joins or `groupBy` on nullable or defaulted keys (`customer_id`, `user_id`, `session_id`) with guest/anonymous traffic; sentinel values (`0`, `-1`, `'unknown'`, `'N/A'`); a few very large customers.

**Why it matters:** All rows with the same key (including NULL on the preserved side of outer joins and in `groupBy`) go to one task. That task runs long, spills or OOMs while the rest of the cluster idles. Adding more executors does not help.

**Faulty code**
```python
df = orders.join(customers, orders.customer_id == customers.id, "left")   # many NULL customer_id
```

**Remediation:** Isolate the hot value: filter nulls/defaults out of the join, process them separately, and union back. Enable AQE skew handling (Spark 3.x). For genuinely hot keys, salt them.

**Corrected code**
```python
known = orders.filter("customer_id is not null").join(customers, orders.customer_id == customers.id, "left")
guest = orders.filter("customer_id is null")
df = known.unionByName(guest, allowMissingColumns=True)          # Spark 3.1+
# salting a hot key
SALT = 16
big = big.withColumn("salt", (F.rand() * SALT).cast("int"))
small = small.withColumn("salt", F.explode(F.array([F.lit(i) for i in range(SALT)])))
joined = big.join(small, ["key", "salt"]).drop("salt")
```

**Exceptions:** Data profiling shows the key is evenly distributed.
**Verify:** `df.groupBy(key).count().orderBy(F.desc("count")).show(10)`; Spark UI stage task-time max vs. median.

---

### SPK029 · Window function used only to pick the latest/top row per key
**Severity:** medium · **Category:** shuffle · **Languages:** Python, Java, SQL · **Spark:** 3.0+ for max_by

**Look for:** `row_number().over(Window.partitionBy(k).orderBy(...desc()))` followed by `filter(rn == 1)`; `max(...).over(...)` used to filter to the max.

**Why it matters:** The window shuffles every row by key and sorts within each key. A `groupBy` with `max(struct)` aggregates partially before the shuffle, so far fewer rows move when keys have many versions. Benefit is small if keys are already nearly unique.

**Faulty code**
```python
w = Window.partitionBy("order_id").orderBy(F.col("updated_at").desc())
latest = orders.withColumn("rn", F.row_number().over(w)).filter("rn = 1").drop("rn")
```
```java
WindowSpec w = Window.partitionBy("order_id").orderBy(col("updated_at").desc());
Dataset<Row> latest = orders.withColumn("rn", row_number().over(w)).filter("rn = 1").drop("rn");
```

**Remediation:** Aggregate with `max` over a struct whose first field is the ordering column; the remaining fields travel with the max. Ties are broken by the following fields, which makes the result deterministic.

**Corrected code**
```python
cols = [c for c in orders.columns if c not in ("order_id", "updated_at")]
latest = (orders.groupBy("order_id")
          .agg(F.max(F.struct("updated_at", *cols)).alias("m"))
          .select("order_id", "m.*"))
```
```java
// Same idea: groupBy("order_id").agg(max(struct(col("updated_at"), col("a"), col("b"))).alias("m")).select("order_id", "m.*")
```

**Exceptions:** Top-N per key with N > 1, or rank semantics with ties; the window is the right tool.
**Verify:** Compare row counts and sample keys between both versions; shuffle size in Spark UI.
