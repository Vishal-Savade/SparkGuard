---
name: spark-review-rules
description: Rule-based review of Apache Spark code (PySpark and Java) for performance bottlenecks, shuffle and skew problems, driver and executor memory risks, recomputation, small-files and I/O problems, risky configs and non-deterministic logic, without running the code. Use whenever the user asks to check, review, audit, lint or optimise a Spark / PySpark / Dataproc / Databricks repository, folder, file, pull request or diff against best-practice rules, or asks "will this job OOM / be slow / be expensive". Contains 39 rules, each with detection cues, an explanation, faulty code, remediation and corrected code, and produces a Markdown plus JSON report.
---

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
