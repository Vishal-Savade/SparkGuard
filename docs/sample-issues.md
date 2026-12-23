# Sample issues
 
Three filled-in examples of the issue templates. Copy the level of detail, not the content. Use synthetic or anonymised code only.
 
---
 
## 1. False positive
 
**Title:** `[False positive] SPK001 on a 10-row groupBy collect`
**Template:** Report a false positive · **Label:** `false-positive`
 
**Rule id:** SPK001
 
**Code that was flagged**
```python
status_counts = enriched.groupBy("status").count().collect()      # <10 distinct statuses
```
 
**Why it is fine here**
`status` is an enum with fewer than 10 values, so the collect returns at most 10 rows regardless of input size. The rule already
lowers severity after a `groupBy`, but the AI still reported it as `high` and did not read the comment.
 
**AI tool and model used:** Cursor, agent mode
 
**Suggested change (optional):** In the SPK001 *Look for* section, say explicitly that a `groupBy` on a low-cardinality column
followed by `collect()` should be `needs_context` at most, and tell the reviewer to check the cardinality of the key.
 
---
 
## 2. Missed issue
 
**Title:** `[Missed] Reading hundreds of thousands of tiny input files`
**Template:** Report a missed issue · **Label:** `missed-issue`
 
**Code**
```python
events = spark.read.parquet("gs://raw/events/")     # ~600k files, avg 40 KB, written by a streaming sink
daily = events.filter("dt = '2026-12-01'").groupBy("type").count()
```
 
**What went wrong in practice**
The job spent several minutes listing files on the driver before the first task started, then launched tens of thousands of tiny
tasks (Spark UI: median task input about 100 KB, scheduler delay larger than run time). The AI found nothing because no rule
covers the read side; SPK027 and SPK038 only cover how files are written.
 
**Closest existing rule:** SPK027 (small files, but on write)
 
**AI tool and model used:** GitHub Copilot agent mode
 
**Suggested direction:** A read-side rule: compact the source (or fix the writer), partition the layout by date so pruning applies,
and tune `spark.sql.files.maxPartitionBytes` / `spark.sql.files.openCostInBytes` as a stop-gap.
 
---
 
## 3. Propose a rule
 
**Title:** `[Rule] Comparing a column to None/null with == or !=`
**Template:** Propose a rule · **Label:** `new-rule`
 
**Problem and cost**
In Spark SQL semantics, `col = NULL` evaluates to NULL, never true. In PySpark `F.col("x") == None` therefore matches no rows and
`!= None` also matches no rows. The query runs successfully and returns silently wrong results (empty output, or all null-key rows dropped).
It looks correct in review.
 
**Faulty code**
```python
missing = df.filter(F.col("customer_id") == None)       # always empty
present = df.filter(F.col("customer_id") != None)       # also always empty
```
 
**Corrected code**
```python
missing = df.filter(F.col("customer_id").isNull())
present = df.filter(F.col("customer_id").isNotNull())
same = df.filter(F.col("a").eqNullSafe(F.col("b")))     # null-safe equality when both sides can be null
```
 
**Evidence**
Spark SQL documentation on NULL semantics (comparison operators return NULL when an operand is NULL; use `IS NULL` /
`<=>`). Reproducible in a local session: `spark.range(3).withColumn("x", F.lit(None)).filter(F.col("x") == None).count()` returns 0.
 
**Spark version(s) and language(s):** all versions; Python (Java: `col("x").equalTo(null)` has the same behaviour)
 
**When is the pattern acceptable?**
Never intentionally. A comparison against a non-null literal is fine.
 
**Proposed id and placement:** SPK040, category `correctness`, severity high, in `rules/04-recompute-caching-correctness.md`.
 
---
 
## Tips for good issues
 
- One problem per issue. Link related issues instead of bundling.
- Show the smallest code that reproduces the problem or the false alarm.
- Say how you know: Spark UI numbers, `explain()` output, a row count, a documentation link.
- Name the AI tool and model. Behaviour differs a lot between models, and that helps us tune the wording.
- Never paste confidential code, table names, paths or data.
 