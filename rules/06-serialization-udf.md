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
