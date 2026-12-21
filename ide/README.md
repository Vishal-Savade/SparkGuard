# Installing the rules in an AI-enabled IDE

The rules are plain Markdown, so any tool whose AI can read files and search the repo can use them. Two steps:

1. **Copy the rule library into the repo** as `.spark-review-rules/` (this folder minus `ide/` and `tests/` is enough:
   `SKILL.md`, `REPORT_TEMPLATE.md`, `rules/`). Commit it so the whole team shares it.
2. **Add the small adapter for your tool** so the AI knows when to use it. Adapters below are thin pointers to the folder.

| Tool | Adapter file | Copy it to |
|---|---|---|
| Claude Code / Claude.ai skills | none (the folder is a skill) | `.claude/skills/spark-review-rules/` (whole folder) |
| Cursor | `cursor/spark-review.mdc` | `.cursor/rules/spark-review.mdc` |
| GitHub Copilot (VS Code, JetBrains) | `copilot/spark-review.instructions.md`, `copilot/spark-review.prompt.md` | `.github/instructions/` and `.github/prompts/` |
| Windsurf | `windsurf/spark-review.md` | `.windsurf/rules/spark-review.md` |
| Codex, Aider, other agents | `AGENTS.md` (append its contents) | repo-root `AGENTS.md` |

Adapter formats change between IDE versions. If one does not load, keep the instruction text and put it wherever your tool
reads project instructions (for example the repo-wide instructions file).

**Tools that accept only one instruction file or have size limits:** use `spark-review-rules.all.md` (the whole library in one file)
instead of the folder, and point your adapter at it.

## How people use it

In the IDE chat or agent mode, ask for example:
- "Review this repo against the Spark rules and write the report."
- "Check my staged changes against the Spark rules."
- "Does `jobs/customer_features.py` have driver-memory or shuffle problems? Cite rule ids."
- "Apply the fixes for all confirmed high and critical findings, one commit per rule."

The AI should reply with the gate and top findings and save `spark-review-report.md` and `spark-review-report.json`.
Use the JSON for dashboards, PR comments or ticket creation.

## Using it in CI (optional)

Run your AI agent headless with the same prompt on pull requests, read `gate` from the JSON, and fail the check when it is `fail`.
Because findings come from an AI judging context, keep a human in the loop for blocking decisions.
