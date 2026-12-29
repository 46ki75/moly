# Agent instructions

Read [CONTRIBUTING.md](CONTRIBUTING.md) before making changes. Report verification
limits explicitly; do not imply that mock-provider tests validate a live service.

## Independent review loop

For each PR you implement:

1. Ask a fresh, independent subagent to review the full diff against the target
   branch. Keep the review read-only: no edits, builds, tests, external services,
   or access to `.env` or credentials.
2. Verify each finding yourself. Fix confirmed issues and explain rejected
   findings with evidence. For bugs, reproduce the failure with a deterministic
   regression test before fixing it. Rerun the relevant checks.
3. After any change to the diff, repeat with a new reviewer. Merge only after
   a completed review of the final diff leaves no actionable findings and the
   required checks pass. Record the outcome and verification limits in the PR.
   If review is unavailable or incomplete, leave the PR open and report why.
