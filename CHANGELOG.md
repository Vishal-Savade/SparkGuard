# Changelog

All notable changes are documented here. The project follows [Semantic Versioning](https://semver.org): rule additions are minor
versions, changes that alter the meaning, severity or ID of an existing rule are major versions, wording fixes are patches.

## [Unreleased]

## [1.0.0] - 2026-12-21

### Added
- 39 rules (SPK001 to SPK039) across driver memory, shuffle and joins, parallelism and I/O, recomputation and determinism,
  query plan, serialization and UDFs, and config, secrets and streaming.
- Review procedure (`SKILL.md`) and report format (`REPORT_TEMPLATE.md`) with Markdown and JSON outputs and a pass/warn/fail gate.
- Adapters for Cursor, GitHub Copilot, Windsurf and `AGENTS.md`; single-file bundle `sparkguard.all.md`.
- Sample PySpark jobs and answer key in `tests/`.
- `tools/build.py` to validate rules and regenerate the index and bundle; CI workflow.
