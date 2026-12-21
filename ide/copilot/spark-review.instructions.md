---
applyTo: "**/*.py,**/*.java"
---

When reviewing, explaining, or changing Apache Spark code (files importing `pyspark`, `SparkSession`, or `org.apache.spark`),
apply the rules in `.spark-review-rules/rules/` (index: `.spark-review-rules/rules/INDEX.md`).
For a full repo or PR review, follow `.spark-review-rules/SKILL.md` and produce the report described in
`.spark-review-rules/REPORT_TEMPLATE.md`. Avoid patterns the rules mark as faulty (for example unbounded `collect()`/`toPandas()`,
Python UDFs where built-ins exist, `coalesce(1)` on large data, actions inside loops, `partitionBy` on high-cardinality columns).
