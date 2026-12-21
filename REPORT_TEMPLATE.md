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
