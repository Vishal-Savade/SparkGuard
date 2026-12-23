---
applyTo: "**/*.py,**/*.java"
---

When reviewing, explaining, or changing Apache Spark code (files importing `pyspark`, `SparkSession`, or `org.apache.spark`),
apply the rules in `.sparkguard/rules/` (index: `.sparkguard/rules/INDEX.md`).
For a full repo or PR review, follow `.sparkguard/SKILL.md` and produce the report described in
`.sparkguard/REPORT_TEMPLATE.md`. Avoid patterns the rules mark as faulty (for example unbounded `collect()`/`toPandas()`,
Python UDFs where built-ins exist, `coalesce(1)` on large data, actions inside loops, `partitionBy` on high-cardinality columns).
