## What does this change?

<!-- New rule / rule improvement / adapter / docs / tests -->

## Evidence (for rule changes)

<!-- Spark UI observation, plan, benchmark, or link to Spark docs / JIRA -->

## Checklist

- [ ] Rule has all sections: Look for, Why it matters, Faulty code, Remediation, Corrected code, Exceptions, Verify
- [ ] Examples are synthetic (no company or confidential material) and the corrected code is valid for the stated Spark version
- [ ] New rule uses the next free `SPK0NN` id; no ids renumbered or reused
- [ ] `Rules in this file:` line updated; grep pattern added to `rules/cheatsheet.md` if useful
- [ ] Ran `python tools/build.py build` and `python tools/build.py check`
- [ ] Added a `CHANGELOG.md` entry under Unreleased
- [ ] (If procedure/adapters changed) tried the sample test in `tests/` with an AI tool
