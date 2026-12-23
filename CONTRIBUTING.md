# Contributing to SparkGuard

Thanks for helping make Spark code reviews better. Contributions of every size are welcome.

## Ways to contribute

Not sure what a good issue looks like? See [`docs/sample-issues.md`](docs/sample-issues.md).

1. **Report a false positive**: your AI flagged something that was fine. Open an issue with the *False positive* template.
   These become new *Exceptions* or sharper *Look for* cues.
2. **Report a missed issue**: a real problem the rules did not catch. Use the *Missed issue* template.
3. **Propose a new rule** with the *Propose a rule* template, or open a PR directly.
4. **Improve an existing rule**: clearer explanation, better example, Java variant, Spark-version note.
5. **Add an IDE adapter** or improve install docs (`ide/`).
6. **Add test samples** (`tests/`) with an updated `tests/EXPECTED.md`.

## Ground rules

- **Evidence over opinion.** A rule must describe a real failure mode or cost. Include where you observed it: a Spark UI
  observation, a query plan, a benchmark, or a link to Spark documentation or the relevant JIRA.
- **No internal or confidential material.** Examples must be synthetic. No company names, table names, paths or data.
- **Code must be correct.** Faulty examples should really be faulty; corrected examples should run on the stated Spark
  version. Say the minimum version when a fix needs one (for example `withColumns` needs 3.3+).
- **Keep examples small.** The shortest snippet that shows the problem and the fix.
- **Explain exceptions.** Every rule says when the pattern is fine, so the AI can dismiss false positives.
- **Neutral tone.** Describe the problem and cost, not people or products.

## Rule template

Each rule lives in one of the `rules/0*.md` files (pick the theme) under a heading in exactly this form:

````markdown
### SPK0NN · Short title of the problem
**Severity:** high · **Category:** shuffle · **Languages:** Python, Java · **Spark:** all

**Look for:** Code patterns and signals, including what is NOT Spark (to avoid false positives).

**Why it matters:** The failure mode or cost, in plain language.

**Faulty code**
```python
# minimal faulty example
```
```java
// Java variant if the syntax differs
```

**Remediation:** What to do and why it works.

**Corrected code**
```python
# minimal corrected example
```

**Exceptions:** When the pattern is acceptable.
**Verify:** How to confirm (Spark UI metric, `explain()` output, row counts).
````

Allowed values:
- **Severity:** `critical` (will very likely fail or corrupt results at scale), `high` (large avoidable cost or probable OOM),
  `medium` (real inefficiency, conditional risk), `low` (hygiene), `info`.
- **Category:** `driver-memory`, `shuffle`, `parallelism`, `io`, `recompute`, `correctness`, `plan`, `serialization`, `config`.

## Rule IDs

- New rules take the **next free number** (`SPK040`, `SPK041`, ...).
- **IDs are never reused or renumbered**, because people store them in reports and suppressions. To retire a rule, keep the
  heading, mark the title `(deprecated)` and explain the replacement in the body.
- Update the `Rules in this file:` line at the top of the rule file.
- If the rule has a useful grep pattern, add it to `rules/cheatsheet.md`.

## Workflow

```bash
git checkout -b rule/spk040-short-name
# edit rules/0X-....md (and rules/cheatsheet.md if useful)
python tools/build.py build      # regenerates rules/INDEX.md and sparkguard.all.md
python tools/build.py check      # must pass; CI runs the same check
```

If you change the review procedure, report format, or an adapter, keep `SKILL.md`, `REPORT_TEMPLATE.md`, `ide/` and the README
consistent. Run the sample test (`tests/`) with your AI tool when you can and mention the result in the PR.

Open a pull request using the template. A maintainer will review for correctness, clarity and false-positive risk.

## Licensing

By contributing you agree that your contribution is licensed under the Apache License 2.0 (the same as the project).

## Conduct

Participation is governed by the [Code of Conduct](CODE_OF_CONDUCT.md).
