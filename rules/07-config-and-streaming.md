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
