# Spark review rules (single-file bundle)

This file contains the full procedure, report format and all 39 rules. Use it when your AI tool accepts one instruction file.


# Part 1: Procedure

# Spark review rules

You review Spark code against a fixed rule library. No scripts are needed: you search the repo, read the code,
apply the rules, and report findings with evidence and fixes.

Rule library: `rules/INDEX.md` (start here), then the category files in `rules/`. Report format: `REPORT_TEMPLATE.md`.
(Paths are relative to this folder; in a repo install it is usually `.spark-review-rules/` or `.claude/skills/spark-review-rules/`.)

## How to run a review

1. **Scope.** Decide what to review: the whole repo, a folder, named files, or a PR/diff.
   - Repo/folder: find Spark files by searching for `pyspark`, `SparkSession`, `org.apache.spark` in `.py` and `.java` files.
   - PR/diff: `git diff --name-only <base>...HEAD`, then review only changed files and, within them, changed lines plus enough context to judge them.
   - Skip tests, notebooks' output cells, generated code, and vendored folders unless asked.
   - Scala and SQL-only files are out of scope for exact rules; apply the same ideas by judgment and say so.
2. **Load rules.** Read `rules/INDEX.md` (rule list, severities, and a grep cheat sheet). Read the category file(s) for the
   rules you will check. For a full review load all seven; for a quick check start with critical/high rules.
3. **Find candidates.** For each Spark file, use the cheat sheet patterns to locate candidate lines, then read the surrounding
   function in full. Do not judge from a single line.
4. **Judge in context.** For every candidate, follow the data: where does the DataFrame come from, how big can it be, was it
   aggregated or limited, is it cached, is it in a loop or hot path? Check the rule's **Exceptions** section. Decide a verdict:
   - `confirmed`: clearly matches the rule and no mitigation visible.
   - `likely`: matches, but impact depends on something you cannot see; name it.
   - `needs_context`: cannot decide statically; say exactly what to check (a row count, a config, the Spark UI).
   - `false_positive`: matches the pattern but is safe here; one sentence why.
5. **Look beyond the cheat sheet.** The rules also cover issues with no single grep pattern (SPK010 hidden behind derived
   variables, SPK025 row explosion, SPK028 skew, SPK026 non-determinism, SPK029 window use). Read the data flow of each job
   once end to end and ask: what is the largest dataset, where does it shuffle, what runs per row, what comes back to the driver?
6. **Report.** Produce the Markdown report and the JSON report from `REPORT_TEMPLATE.md`. Save them (default
   `spark-review-report.md` and `spark-review-report.json` in the repo root, or where the user says). In chat, summarise:
   gate, the top 3 to 5 findings (rule id, file:line, one-line fix), what you dismissed and why, and any assumptions.
7. **Fix only if asked.** When the user asks you to fix findings, apply the rule's corrected pattern with minimal diffs,
   preserve behaviour (call out any difference, such as null versus empty-string handling), and keep each fix in its own commit
   or hunk. Never "fix" a `needs_context` finding without the missing fact.

## Rules for good reviews

- **Evidence or silence.** Every finding needs `file:line`, the offending snippet, the rule id, and a concrete failure mode or cost.
  If you cannot say what breaks or what it costs, do not report it.
- **Context decides severity.** The same `collect()` is critical on a fact table and fine on 10 aggregated rows. State sizes you
  assumed. You may raise or lower the rule's default severity; say why.
- **No invented numbers.** Do not claim "3x faster". Say what is removed (one shuffle, N recomputations) and how to verify it
  (Spark UI stage, `explain("formatted")`, row counts).
- **Be specific to this code.** Use the user's variable names in remediation snippets. Check that corrected code is valid for
  their Spark version (rules note the minimum version where it matters).
- **Do not pad.** Few correct findings beat many speculative ones. Dismissed items go in the appendix, not the main list.
- **Same pattern many times?** Group repeated instances of one rule in one file into a single finding listing all lines.
- **Mention non-Spark issues briefly** (hard-coded secrets, SPK035) if you see them; do not go hunting for general code quality.

## Typical user prompts

- "Review this repo for Spark performance and memory issues using the spark-review-rules."
- "Check this PR's Spark changes against the rules and give me the report."
- "Will `jobs/orders_daily_etl.py` OOM or be expensive? Explain with rule ids and fixes."
- "Fix all confirmed high/critical findings from the report, one commit per rule."


# Part 2: Report format

# Report format

Always produce both files. Findings use the same ids in both.

## 1. Markdown report (`spark-review-report.md`)

```markdown
# Spark Review: <repo or job name>
**Gate:** FAIL | WARN | PASS · **Scope:** <repo / diff vs base / files> · **Files reviewed:** N · **Date:** YYYY-MM-DD
**Assumptions:** <data sizes, Spark version, cluster, anything unknown>

## Summary
| Severity | Count |
|---|---|
| Critical | 0 | ... (High, Medium, Low, Info)

2 to 5 sentences: the biggest risks first, then what to fix first.

## Fix first
1. F001 `path/file.py:44` SPK001 Unbounded collect. <one-line fix>

## Findings
### Critical / High / Medium / Low / Info
#### F001 · <rule title> (SPK001)
`path/file.py:44` · severity · verdict · confidence
```python
<offending snippet, 1-6 lines>
```
**Why here:** <how it applies to this code: variable names, data size reasoning>
**Impact:** <failure mode or cost>
**Fix:** <explanation>
Before / After code blocks tailored to this code.
**Verify:** <how to confirm>

## Dismissed
- F0xx `path:line` SPKxxx: <one-sentence reason>

## Needs context
- F0xx <exact fact to check>
```

Gate rule: **FAIL** if any critical/high finding is `confirmed` or `likely`; **WARN** if any medium; else **PASS**.

## 2. JSON report (`spark-review-report.json`)

```json
{
  "tool": "spark-review-rules",
  "version": "1.0",
  "generated_at": "2026-12-21T10:00:00Z",
  "scope": {"type": "repo|diff|files", "base": "origin/main", "files_reviewed": 12},
  "assumptions": ["orders table is ~50M rows/day", "Spark 3.3"],
  "gate": "fail",
  "summary": {"critical": 0, "high": 2, "medium": 3, "low": 1, "info": 0, "dismissed": 2},
  "findings": [
    {
      "id": "F001",
      "rule_id": "SPK001",
      "title": "Unbounded collect() pulls the whole dataset to the driver",
      "severity": "high",
      "category": "driver-memory",
      "verdict": "confirmed",
      "confidence": "high",
      "file": "jobs/orders_daily_etl.py",
      "lines": [44],
      "snippet": "top = df.orderBy(F.desc(\"amount\")).collect()[:10]",
      "reasoning": "df is the full enriched orders partition; every row is returned to the driver, then sliced.",
      "impact": "Driver OOM above heap size; full global sort for 10 rows.",
      "remediation": {
        "summary": "Use limit(10) before collect so Spark does a top-N.",
        "before": "top = df.orderBy(F.desc(\"amount\")).collect()[:10]",
        "after": "top = df.orderBy(F.desc(\"amount\")).limit(10).collect()"
      },
      "verify": "explain() shows TakeOrderedAndProject"
    }
  ],
  "dismissed": [{"id": "F002", "rule_id": "SPK007", "file": "jobs/orders_daily_etl.py", "lines": [43], "reason": "Aggregate of ~200 rows; single file is intended."}],
  "needs_context": [{"id": "F003", "rule_id": "SPK028", "file": "jobs/orders_daily_etl.py", "lines": [34], "check": "Share of NULL customer_id and max vs median task time in the join stage."}]
}
```

Severity values: critical, high, medium, low, info. Verdicts: confirmed, likely, needs_context, false_positive.
Categories: driver-memory, shuffle, parallelism, io, recompute, correctness, plan, serialization, config.
Keep `lines` as integers; one finding may list several lines for the same rule in one file.


# Part 3: Rule index and grep cheat sheet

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


# Part 4: Rules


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


# Serialization, UDF and closure rules

Rules in this file: SPK003, SPK009, SPK021, SPK023, SPK030.

### SPK003 · Row-at-a-time UDF blocks Catalyst optimisations
**Severity:** medium · **Category:** serialization · **Languages:** Python, Java · **Spark:** all

**Look for:** `@udf`, `F.udf(`, `spark.udf.register(`, `udf(` in PySpark and Java. Check the body: simple string, math, null handling, dictionary lookups and `if/else` logic have built-in equivalents.

**Why it matters:** A Python UDF ships every row from the JVM to a Python worker and back (pickle), and Catalyst cannot see inside it (no pushdown, no codegen). It is typically 10 to 100 times slower than built-ins. JVM UDFs avoid the transfer but remain opaque.

**Faulty code**
```python
@F.udf("string")
def normalize(s):
    return s.strip().lower() if s else None
df = df.withColumn("name", normalize("name"))
```

**Remediation:** Replace with built-ins (`when`, `lower`, `trim`, `regexp_extract`, `transform`, joins for lookups). If logic is truly custom, use a vectorised `pandas_udf`.

**Corrected code**
```python
df = df.withColumn("name", F.when(F.col("name") != "", F.lower(F.trim("name"))))   # null and "" -> null, like the UDF
@F.pandas_udf("double")
def zscore(v: pd.Series) -> pd.Series:
    return (v - v.mean()) / v.std()
```
```java
df = df.withColumn("name", when(col("name").notEqual(""), lower(trim(col("name")))));
```

**Exceptions:** Logic that cannot be expressed in SQL (call into a native library, ML model scoring) after vectorising.
**Verify:** `explain()` no longer shows `BatchEvalPython`; compare outputs on edge cases (null, empty string).

---

### SPK009 · Dropping to the RDD API bypasses the optimizer
**Severity:** medium · **Category:** serialization · **Languages:** Python, Java · **Spark:** all

**Look for:** `df.rdd`, `df.rdd.map(...)`, `.javaRDD()`, `.toJavaRDD()`, `rdd.foreach`, then `createDataFrame` back.

**Why it matters:** Converting to RDD materialises Row objects (and pickled Python objects in PySpark), loses Tungsten binary format, Catalyst and AQE. In PySpark, every row crosses the JVM-Python boundary.

**Faulty code**
```python
pairs = df.rdd.map(lambda r: (r.k, r.v * 2)).reduceByKey(lambda a, b: a + b)
```

**Remediation:** Express the logic with DataFrame functions and aggregates.

**Corrected code**
```python
pairs = df.groupBy("k").agg(F.sum(F.col("v") * 2).alias("v"))
```

**Exceptions:** `df.rdd.getNumPartitions()`, rare low-level control needing custom partitioners.
**Verify:** Plan shows whole-stage codegen and no `MapPartitionsRDD` conversions.

---

### SPK021 · Typed Dataset lambdas and opaque encoders
**Severity:** low · **Category:** serialization · **Languages:** Java · **Spark:** 2.x/3.x

**Look for:** `ds.map((MapFunction<...>) ..., encoder)`, `filter((FilterFunction<...>) ...)`, `flatMap`, `Encoders.kryo(...)`, `Encoders.javaSerialization(...)`.

**Why it matters:** Lambdas deserialize rows into JVM objects, and Catalyst cannot push a lambda filter into the data source or generate code for it. Kryo/Java-serialization encoders store one binary blob per object, so no columnar operations or column pruning work.

**Faulty code**
```java
Dataset<Row> adults = people.filter((FilterFunction<Row>) r -> r.getInt(1) >= 18);
Dataset<Foo> foos = ds.map((MapFunction<Row, Foo>) r -> toFoo(r), Encoders.kryo(Foo.class));
```

**Remediation:** Use column expressions for filters and projections. Use bean or product encoders for typed Datasets.

**Corrected code**
```java
Dataset<Row> adults = people.filter(col("age").geq(18));
Dataset<Foo> foos = df.as(Encoders.bean(Foo.class));
```

**Exceptions:** Complex per-row logic with no SQL equivalent.
**Verify:** `explain()` shows `PushedFilters` after the change.

---

### SPK023 · Large object captured in a UDF or lambda closure
**Severity:** medium · **Category:** serialization · **Languages:** Python, Java · **Spark:** all

**Look for:** UDFs or `map`/`foreach` lambdas that reference module-level or enclosing-scope objects: big dicts, sets, lists, ML models, `self` of a large class, pandas frames, DB client objects. Also code that builds such an object from `toPandas()`.

**Why it matters:** The function and everything it references is pickled (Python) or Java-serialized and shipped with tasks, and deserialized in each worker. Large closures slow task launch, increase memory, and fail with serialization or `Task too large` warnings.

**Faulty code**
```python
MERCHANT_RISK = dict(zip(risk_pdf.merchant_id, risk_pdf.score))     # 5M entries
@F.udf("double")
def risk(m): return MERCHANT_RISK.get(m, 0.5)
```

**Remediation:** Turn lookups into joins. If a UDF is unavoidable, use a broadcast variable and reference `.value`. Load models inside `mapInPandas`/`mapPartitions` once per partition, not per row.

**Corrected code**
```python
risk_df = spark.read.parquet("gs://ref/merchant_risk").select("merchant_id", F.col("score").alias("risk"))
df = df.join(risk_df, "merchant_id", "left").fillna({"risk": 0.5})
# fallback
bc = spark.sparkContext.broadcast(small_dict)
@F.udf("double")
def risk2(m): return bc.value.get(m, 0.5)
```

**Exceptions:** Small constants (under a few KB).
**Verify:** Serialized task size in Spark UI; driver and executor memory.

---

### SPK030 · Per-record resource creation (connection, client, model, compiled regex)
**Severity:** high · **Category:** serialization · **Languages:** Python, Java · **Spark:** all

**Look for:** `rdd.foreach(fn)` / `map(fn)` / UDF bodies that call `connect(...)`, create HTTP/DB/Kafka/gRPC clients, load models, `re.compile`, `new SimpleDateFormat`, open files, per row.

**Why it matters:** The resource is created and torn down once per record. With millions of rows this means millions of connections (connection storms against the database), huge latency, and often throttling or outages on the target system.

**Faulty code**
```python
def write_audit(row):
    conn = pymysql.connect(host="audit-db", user="etl", password=pwd)
    conn.cursor().execute("insert into audit values (%s, %s)", (row.id, row.p95))
    conn.commit(); conn.close()
feats.rdd.foreach(write_audit)
```
```java
ds.foreach((ForeachFunction<Row>) r -> { try (Connection c = DriverManager.getConnection(url)) { /* insert one row */ } });
```

**Remediation:** Create the resource once per partition and batch the work (`foreachPartition`, `mapPartitions`, `mapInPandas`), or use the built-in JDBC writer.

**Corrected code**
```python
def write_partition(rows):
    conn = pymysql.connect(host=host, user=user, password=pwd)
    try:
        with conn.cursor() as cur:
            cur.executemany("insert into audit values (%s, %s)", [(r.id, r.p95) for r in rows])
        conn.commit()
    finally:
        conn.close()
feats.foreachPartition(write_partition)
```
```java
ds.foreachPartition((ForeachPartitionFunction<Row>) it -> {
    try (Connection c = DriverManager.getConnection(url)) { /* batch insert all rows in 'it' */ }
});
```

**Exceptions:** Resource creation is cheap and in-process.
**Verify:** Connection count on the target during the run.


# Configuration, secrets and streaming rules

Rules in this file: SPK019, SPK035, SPK037.

### SPK019 · Risky Spark configuration set in code or submit scripts
**Severity:** medium (varies by setting, see table) · **Category:** config · **Languages:** Python, Java, shell/YAML submit configs · **Spark:** 3.x unless noted

**Look for:** `.config("spark.*", ...)`, `conf.set(...)`, `SparkConf().set(...)`, `spark-submit --conf`, `spark-defaults.conf`, Airflow/Dataproc operator `properties`.

| Setting | Risky value | Problem | Severity |
|---|---|---|---|
| `spark.driver.maxResultSize` | `0` | No cap: a large `collect` OOMs the driver | high |
| `spark.sql.autoBroadcastJoinThreshold` | `-1` (disabled) | All small-table joins become shuffle joins | medium |
| `spark.sql.adaptive.enabled` | `false` | No runtime partition coalescing, skew-join handling or strategy switching | medium |
| `spark.sql.shuffle.partitions` | tiny (e.g. 4) or huge (e.g. 50000) | Giant partitions that spill, or scheduler overhead | medium |
| `spark.sql.crossJoin.enabled` | `true` | Accidental cartesian joins no longer fail fast | medium |
| `spark.memory.fraction` | `> 0.9` | No room for user objects and metadata | medium |
| `spark.driver.memory`, `spark.driver.cores` | set inside application code | No effect in client mode (JVM already started) | low |
| `spark.sql.execution.arrow.pyspark.enabled` | `false` | Slow `toPandas()` and pandas UDF transfer | low |

**Why it matters:** These settings remove safety limits or disable optimisations. They are often copied between jobs without understanding.

**Faulty code**
```python
spark = (SparkSession.builder
         .config("spark.sql.autoBroadcastJoinThreshold", "-1")
         .config("spark.driver.maxResultSize", "0")
         .config("spark.sql.shuffle.partitions", "4")
         .getOrCreate())
```

**Remediation:** Remove the override unless a measurement justifies it, and document why. Set driver and executor resources at submit time, not in code. Leave AQE on.

**Corrected code**
```python
spark = (SparkSession.builder
         .config("spark.sql.adaptive.enabled", "true")                    # default on Spark 3.2+
         .config("spark.sql.adaptive.coalescePartitions.enabled", "true")
         .getOrCreate())
```

**Exceptions:** A measured, commented override.
**Verify:** Spark UI > Environment shows effective values; compare stage metrics before and after.

---

### SPK035 · Hard-coded credentials in source
**Severity:** medium · **Category:** config · **Languages:** Python, Java · **Spark:** all

**Look for:** `password=`, `secret`, `token`, `api_key`, JDBC URLs with `user=...&password=...`, service account JSON in the repo, keys passed with `.option("password", "...")`.

**Why it matters:** Secrets in source end up in version control, logs and Spark UI environment pages. It is not a performance problem, but it is the most common serious finding in data jobs and should be reported in the same review.

**Faulty code**
```python
conn = pymysql.connect(host="audit-db", user="etl", password="s3cret")
```

**Remediation:** Read from a secret manager (for example Google Secret Manager) or environment variables injected at submit time; never print them. Rotate any secret that was committed.

**Corrected code**
```python
conn = pymysql.connect(host=os.environ["AUDIT_HOST"], user=os.environ["AUDIT_USER"], password=os.environ["AUDIT_PASSWORD"])
```

**Exceptions:** None (test fixtures should use fake values clearly labelled as such).
**Verify:** `git log -S` for the secret in history; rotate if found.

---

### SPK037 · Structured Streaming state without a watermark or bounded retention
**Severity:** medium · **Category:** config · **Languages:** Python, Java · **Spark:** 2.1+ (watermarks)

**Look for:** `readStream` jobs with `groupBy`, `dropDuplicates`, stream-stream `join`, or `window` aggregations and no `withWatermark(...)`; `foreachBatch` doing driver-side collects; extremely small `trigger` intervals.

**Why it matters:** Without a watermark, state for aggregations/dedup/joins grows forever and eventually exhausts memory or the state store, usually weeks after deployment. `foreachBatch` with `collect()` repeats SPK001 every micro-batch.

**Faulty code**
```python
counts = events.groupBy("user_id").count()          # unbounded state
dedup = events.dropDuplicates(["event_id"])         # unbounded state
```

**Remediation:** Define event-time and a watermark that matches how late data can arrive, and aggregate by windows so old state is dropped.

**Corrected code**
```python
counts = (events.withWatermark("event_ts", "15 minutes")
          .groupBy(F.window("event_ts", "5 minutes"), "user_id").count())
dedup = events.withWatermark("event_ts", "1 hour").dropDuplicates(["event_id", "event_ts"])
```

**Exceptions:** Intentionally bounded key space (a few thousand keys).
**Verify:** Streaming query progress `stateOperators.numRowsTotal` stays bounded over days.
