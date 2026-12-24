# Reviewing 999K

Use the [PR template](.github/PULL_REQUEST_TEMPLATE.md). Start with the exact
commit under review. Give the first reader the goal, base and diff before you
share any previous verdicts. Assign each role to a different reviewer.

| Role | What to verify |
| --- | --- |
| A · First reader | Trace the change from its public entry point. Identify assumptions, callers and failure paths. |
| B · User | Install the candidate in a clean profile. Run the affected feature in its real host. Record the host and OS versions. |
| C · Compatibility | Upgrade from a supported older version. Verify existing state, restart and rollback or safe refusal. |
| D · Recovery | Reproduce the original failure. Try an interrupted operation or invalid input, retry and check unaffected peers. |
| E · Distribution | Inspect the package, versions, permissions and hashes. For a release, use the exact assets in the staging directory. |
| F · Reproduction | Start from the named commit and independently repeat the highest-risk check. Report the command and observed result. |

The reviewers come from a minimum of two vendors, and not from the vendor of
the author.

## Mailbox changes

Run a change to mailbox behavior on each route with an old and deep queue: old
handled mail, unconfirmed answers, damaged rows and more open mail than one
page of 100 rows.

A permitted input that gives an error is a defect. A document that tells how to
avoid the error is not a sufficient fix.

For changes confined to root Markdown files and Markdown under `docs/`,
keep A and F and remove the other rows. For every other change, complete
all six rows. Adapt the checks to the change. For example, for a CI policy,
test an old PR description, a failed review and a corrected resubmission.

## Repeat recovery scenarios

Run `cargo xtask verify` for formatting, Clippy, the release build, Rust tests
and recovery checks. Use `cargo xtask recovery --rounds 2` for recovery alone
or `cargo xtask onboarding` for local onboarding with Orca installed.

Run these commands from the repository root. The catalog and installer tests
require Git, Python 3.12+, Node and npm. Set `PYTHON` to select an interpreter.
CI runs two rounds with fresh fixtures.
The first failure stops the run. A skipped or missing case also fails it.

When a review finds a recovery bug, first reproduce it against the old code.
Interrupt the operation, change a related input, retry twice and check both
the affected resource and its neighbors. Add the case to the matching suite
and register its passing output in `examples/xtask/main.rs`. Keep the failure and the
successful rerun in local evidence. Record live checks separately.

## Record the result

- Use `git rev-parse HEAD` on the PR branch. Enter the full SHA after
  `Reviewed commit:`. Use a short reviewer name without spaces. Give the
  action, environment and observed result in the last column. Keep logs and
  screenshots in the ignored `.local/` directory. Redact private data.
- Use **PASS** for verified behavior, **FAIL** for an observed defect,
  **BLOCKED** for a missing prerequisite, and **UNVERIFIED** for missing
  evidence. Reassign a timed-out or silent worker. A required result stays
  open until a reviewer supplies the evidence.
- For a live peer claim, record pairing, wake, ACK, linked reply and display
  in the originating chat for each affected peer. Check other peers while
  one is unavailable. Use the hosted checks and approval rules in
  [AGENTS.md](AGENTS.md).
- After a push, repeat the affected checks and confirm each result against
  the new head. Update the PR description. CI checks the table structure,
  commit, names and verdicts. Keep the original reports with the reviewer,
  head SHA, host and observed results. The final reviewer checks each row
  against its report. CI cannot authenticate a name in a table.

An incomplete or stale report leaves the required **Review evidence** check
waiting on a new commit. **Awaiting review reports** confirms only that the
table was read. Edit the PR description to run the check again. A reported
failure, invalid entry or removal of evidence after a verdict fails the check.
Keep **Review evidence** required on `main`. Each pass checks the current
description, including when someone reruns only the final job.

Check a local PR description before submitting it with
`python3 -B .github/scripts/review_gate.py --body .local/pr.md`.
Use a full checkout with `origin/main` available.

## Host and release checks

Use a trusted checkout on a Mac with Orca Desktop, Python 3.12+, Node 24 and
npm. Run the commands from the repository root.

```sh
cargo build --locked --release --bin 999k
python3.12 scripts/smoke-paseo.py target/release/999k
python3.12 scripts/smoke-orca.py
```

Paseo uses a temporary daemon, runs the plugin demo and initializes MCP
with the packaged hook's peer arguments. Orca uses a fresh
desktop profile, checks the requested permissions and renders the setup panel.
For the release check, pass the final Orca archive to the Orca script.
For a UI change, also exercise the changed control in the app.

The PR must pass Review evidence, Version-only merge scope, Rust and Paseo CI,
and Release packages. The [release procedure](packaging/README.md#verify-and-publish)
rechecks the merged PR and runs both hosts against the staged release.
After publication, track GitHub, Orca Community and Paseo separately.
A pending registry review keeps that channel open.
