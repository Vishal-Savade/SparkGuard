---
trigger: model_decision
description: Review Spark (PySpark/Java) code against the sparkguard library for performance, shuffle/skew, driver-memory, caching, I/O and config problems.
---

For Spark review requests, read `.sparkguard/SKILL.md` and follow it. Rules live in `.sparkguard/rules/`
(start with `INDEX.md`). Produce `sparkguard-report.md` and `sparkguard-report.json` per `.sparkguard/REPORT_TEMPLATE.md`.
Only report findings with file:line evidence; do not edit code unless asked to fix.
