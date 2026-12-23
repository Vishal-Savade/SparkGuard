# SparkGuard

[![validate](https://github.com/YOUR_GITHUB_USER/sparkguard/actions/workflows/validate.yml/badge.svg)](https://github.com/YOUR_GITHUB_USER/sparkguard/actions/workflows/validate.yml)
[![License: Apache-2.0](https://img.shields.io/badge/License-Apache_2.0-blue.svg)](LICENSE)

**An open rule library that lets your AI coding assistant review Apache Spark code (PySpark and Java) for performance,
shuffle/skew, driver-memory, caching, I/O and configuration problems, before the job ever runs.**

No agent to install and no service to run. SparkGuard is a set of plain Markdown rules. Each rule explains what to look for, why
it hurts, shows the faulty code, the fix and the corrected code. Point Claude Code, Cursor, GitHub Copilot, Windsurf or any
agent that can read files at it, and ask it to check your repo.

> Spark is lazy and distributed, so the expensive mistakes (an unbounded `collect()`, a window where a `groupBy` would do, a
> broadcast of a billion-row table) look innocent in code review and only show up as a failed or very expensive production run.
> SparkGuard moves that feedback to the pull request.

## What you get

- **39 rules** in 7 themes, each with detection cues, explanation, faulty code, remediation, corrected code, exceptions and a way to verify.
- **A review procedure** (`SKILL.md`) that makes the AI judge findings in context, dismiss false positives with a reason, and cite evidence.
- **A report format**: Markdown for humans, JSON for dashboards, PR comments and tickets, with a pass/warn/fail gate.
- **IDE adapters** for Cursor, Copilot, Windsurf and `AGENTS.md`, plus a single-file bundle for tools with one instruction file.
- **Sample jobs with an answer key** (`tests/`) so you can check how well your AI follows the rules.

| Theme | Rules | Examples |
|---|---|---|
| Driver and memory | 5 | unbounded `collect()` / `toPandas()`, looping over collected rows, huge driver-built lists |
| Shuffle and joins | 8 | `groupByKey`, cartesian joins, `broadcast()` on large tables, many-to-many fact joins, null-key skew |
| Parallelism and I/O | 8 | `coalesce(1)`, `partitionBy` on unique keys, `inferSchema`, unpartitioned JDBC, defeated partition pruning |
| Recompute, caching, determinism | 7 | actions in loops, uncached reuse, `count()` for emptiness, `rand()` splits on recomputed data |
| Query plan | 3 | `withColumn`/`union` in loops, iterative jobs without checkpoints |
| Serialization and UDFs | 5 | Python UDFs, RDD API, per-row connections, large closures |
| Config, secrets, streaming | 3 | risky settings, hard-coded credentials, streaming state without watermarks |

Full list: [`rules/INDEX.md`](rules/INDEX.md).

## Quick start (60 seconds)

```bash
git clone https://github.com/YOUR_GITHUB_USER/sparkguard.git
cd your-spark-repo
mkdir .sparkguard
cp -r ../sparkguard/SKILL.md ../sparkguard/REPORT_TEMPLATE.md ../sparkguard/rules .sparkguard/
```

Then add the one-file adapter for your tool (see [`ide/README.md`](ide/README.md)):

| Tool | Copy |
|---|---|
| Claude Code / Claude.ai | the whole folder to `.claude/skills/sparkguard/` (no adapter needed) |
| Cursor | `ide/cursor/sparkguard.mdc` to `.cursor/rules/` |
| GitHub Copilot | `ide/copilot/*` to `.github/instructions/` and `.github/prompts/` |
| Windsurf | `ide/windsurf/sparkguard.md` to `.windsurf/rules/` |
| Codex, Aider, other agents | append `ide/AGENTS.md` to your `AGENTS.md` |
| Single instruction file only | use `sparkguard.all.md` (about 68 KB) |

## Using it

In your IDE's chat or agent mode:

```
Using .sparkguard/SKILL.md, review the Spark code under src/ and write the report.
```
```
Review only my changes vs origin/main against the SparkGuard rules.
```
```
Does jobs/customer_features.py have driver-memory or shuffle problems? Cite rule ids.
```
```
Apply the fixes for all confirmed high and critical findings from sparkguard-report.json, one commit per rule.
```

The AI replies with the gate and the top findings and saves `sparkguard-report.md` and `sparkguard-report.json`.

A finding looks like this in the JSON report:

```json
{
  "id": "F001", "rule_id": "SPK025", "severity": "high", "verdict": "confirmed",
  "file": "jobs/customer_features.py", "lines": [33],
  "reasoning": "txns and events are both fact tables joined on customer_id; rows per customer multiply and p95 is computed over duplicates.",
  "remediation": {"summary": "Aggregate each side to one row per customer before joining.",
                  "before": "txns.join(events, \"customer_id\")",
                  "after": "t.join(e, \"customer_id\", \"left\")  # t, e = per-customer aggregates"}
}
```

## Try it on the samples

`tests/pyspark/` holds three realistic jobs (two with seeded problems, one clean) and `tests/EXPECTED.md` is the answer key.
Ask your AI to review the folder **without** reading `EXPECTED.md`, then compare. A good run reports the seeded problems,
dismisses the look-alike traps, and gives the clean job a PASS.

## How it works

1. **Scope**: repo, folder, files, or a diff against a base branch.
2. **Find candidates** with the grep cheat sheet in `rules/INDEX.md`, then read the surrounding function.
3. **Judge in context**: how big is the data, is it bounded or cached, is it in a loop, what do the rule's *Exceptions* say.
   Verdicts: `confirmed`, `likely`, `needs_context`, `false_positive`.
4. **Report** with `file:line` evidence, impact, a fix tailored to your code and how to verify it.

Because findings are judged by an AI model, treat them as a senior-reviewer-style first pass. Static analysis cannot see data
volume, skew or the physical plan: use the Spark UI and `explain()` to confirm fixes that matter.

## Rule anatomy

Every rule has the same sections, enforced in CI: **Look for**, **Why it matters**, **Faulty code**, **Remediation**,
**Corrected code**, **Exceptions**, **Verify**. See [`CONTRIBUTING.md`](CONTRIBUTING.md) to add or improve one.

## Contributing

Rules are improved by real-world feedback. The most valuable contributions are false-positive reports, missed issues and new
rules backed by evidence (Spark UI screenshots, plans, benchmarks). Start with [`CONTRIBUTING.md`](CONTRIBUTING.md).

```bash
python tools/build.py check    # validate rules and generated files (also runs in CI)
python tools/build.py build    # regenerate rules/INDEX.md and sparkguard.all.md after editing rules
```

## Reporting issues

Use the issue forms: **Report a false positive**, **Report a missed issue**, **Propose a rule**. Good issues are small, synthetic
and say how you know (Spark UI numbers, `explain()`, docs). See worked examples in [`docs/sample-issues.md`](docs/sample-issues.md).

## Scope and limits

- PySpark and Java are covered by exact rules. Scala and Spark SQL files are only covered by judgment.
- Written for Spark 3.x; rules note where a fix needs a minimum version.
- Rules are guidance, not a guarantee. Exceptions exist and every rule lists them.

## License and trademarks

Licensed under the [Apache License 2.0](LICENSE).

Apache Spark and Spark are trademarks of the Apache Software Foundation. SparkGuard is an independent community project and is
not affiliated with, endorsed by, or sponsored by the Apache Software Foundation.
