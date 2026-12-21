---
trigger: model_decision
description: Review Spark (PySpark/Java) code against the spark-review-rules library for performance, shuffle/skew, driver-memory, caching, I/O and config problems.
---

For Spark review requests, read `.spark-review-rules/SKILL.md` and follow it. Rules live in `.spark-review-rules/rules/`
(start with `INDEX.md`). Produce `spark-review-report.md` and `spark-review-report.json` per `.spark-review-rules/REPORT_TEMPLATE.md`.
Only report findings with file:line evidence; do not edit code unless asked to fix.
