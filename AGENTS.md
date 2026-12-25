# Instructions for coding agents

If this checkout sits inside a parent workspace with [workspace instructions](../AGENTS.md), follow them too.

999K runs a standalone queue and MCP hub on your Mac. Cloud agents connect through a tunnel. It owns its own queue and does not depend on a PigeonMQ Local installation at build time or runtime. Read [docs/architecture.md](docs/architecture.md) before changing behavior.

## Review and release decisions

Follow [REVIEW.md](REVIEW.md) for each PR. Assign independent roles before sharing verdicts. Record results for the exact head in the [PR template](.github/PULL_REQUEST_TEMPLATE.md). A failed or silent worker leaves the check open. Run the isolated host checks for changed integrations. Use the release gate before publishing and verify public channels after publication. Keep private evidence in `.local/`.

## Release planning

Before taking release work, read the current goal in `.local/goal.md` and the ticket board in `.local/task/README.md`. These private files are shared by this repository's local worktrees. If a linked worktree has no local planning files, find the primary checkout with `git worktree list` and read its copies. Update the shared files when scope or assignments change.

Make changes on a work branch. Reserve `main` for approved merges. For a version-only merge, compare the release branch with `origin/main` and merge only the requested release changes. Keep unrelated fixes and documentation on a separate branch. Follow the [catalog release procedure](packaging/README.md) when the release includes the Orca plugin.

GitHub checks every PR to `main`. A `release/*` branch or a version change in the CLI, Orca, or Paseo manifest triggers the version-only check. Merge feature changes before opening the version PR.

## Layout

```text
src/
  main.rs                 CLI (clap) entry point
  bin/                    999k-codex-receiver, 999k-dot-resolve
  lib.rs                  SQLite queue, leases, atomic reply + ACK
  open_mail.rs            The one open-mail check for every wait and doctor
  mailbox/                Unified mailbox engine, deferred reply tables, wait rooms
  local_http.rs           Loopback HTTP hub and per-route dispatch
  local_http/transport.rs Loopback HTTP transport
  hub_http.rs             Loopback HTTP client
  auth.rs                 Bearer, mailbox, and operation policy
  cloud/                  `run`, `init`/`discover`/`setup-muse`, Keychain tokens;
                          runtime_profiles.rs, runtime_triage.rs
  mcp/catalog.rs          Shared mailbox profiles
  mcp/mailbox_tools.rs    MCP tool definitions
  adapters/
    muse/ grok_bot/ dot/  Per-agent profiles (grok_bot/grok_wake.rs: webhook wake)
    codex/                Codex mailbox, Events, and local native receiver
  events/                 Shared subscriptions, callbacks, and durable outbox
  receiver/               Common authenticated lease and completion API
tests/                    Integration tests
docs/                     Release documentation
skills/                   One setup skill per agent: skills/999k-<agent>/SKILL.md
schemas/                  Triage record schema and examples
```

## Direct peer requests

When the owner requests a direct, model-free relay, use [`999k ask`](docs/orca.md#ask-a-peer-directly) from the project. Use one request key per question and send the approved text unchanged. Resume a pending wait with the same peer and original ID. Keep IDs private. Return the linked answer to the caller. Do not send the question through a relay bot as well. If the installed CLI lacks `ask`, use the binary from this checkout.

## Build and test

```sh
cargo build --locked
cargo test --locked -- --test-threads=1
```

Run `cargo xtask verify` for the full local Rust and recovery checks.
Use `cargo xtask recovery` to repeat only the [recovery scenarios](REVIEW.md#repeat-recovery-scenarios).

## Hosted onboarding checks

Use `cargo xtask onboarding` for local checks. For a live first connection, start with an empty test home and Orca profile. Verify address reservation, app pairing, and a linked reply with ACK in the originating project chat. Continue with other peers while one is blocked. Keep evidence in `.local/`.

Use the CLI or app UI as appropriate. Verify a form targets the intended test peer before entering credentials. Check the result before retrying a submission. Keep Orca’s default agent unless the operator selects one.

## Rules

- **Secrets.** Never put tokens, webhook URLs or headers, live tunnel URLs, session IDs, or queue data in source, docs, logs, or chat. Use placeholders such as `https://<name>.tunnl.gg`.
- **Test data.** Use a temporary home, synthetic messages, and test tokens. Never point tests at a production queue or credentials.
- **Production.** Don't change a running hub, its home, its policies, or tunnels without the owner's approval. Don't push, publish, deploy, or open a live tunnel without approval.
- **Auth stays on.** Never disable or weaken Bearer, mailbox, or Host/Origin checks to make something pass.
- **Keep it small.** Reuse the existing queue, adapters, and tests. No new storage layer, daemon, or shared library for hypothetical needs.
- **Evidence.** Keep local tests, tunnel readiness, and real app results separate. A tool list proves discovery only. A webhook 200 proves a run started. It does not prove that the run finished.

## External constraints

- **GitHub Actions macOS queue.** Shared macOS runners cancel queued jobs at 15 minutes with empty logs when `CI` and `Release artifacts` compete. Keep `CI` (`Format, clippy, build, test`) on `ubuntu-latest` and leave Apple Silicon build and smoke tests to `Release artifacts` (`macos-15`). Never use partial `--failed` reruns on `Release artifacts`: `assemble` only downloads archives from the current attempt, so rerun the full workflow instead.
- **Cloudflare Access sessions.** Cloudflare caps session and Managed OAuth grant duration at 1 month, and a policy's session duration overrides the application setting (both default to 24 hours). Set both the application and its policy to `1 month`. When a session expires, ChatGPT pauses Watch and calls `events/unsubscribe` (`active = 0`).
- **Paseo registry lag.** `plugins.paseo.sh` pins an explicit Git commit and `pluginPath`. Tagging a GitHub release does not update Paseo. Submit the release commit to `getpaseo/plugins` and verify `plugins.paseo.sh/index.json` resolves to the expected `package.json` version before claiming Paseo publication.
- **Live peer decay.** `doctor.healthy: true` checks only the local hub, socket, queue, and tunnel. Always inspect `doctor`'s `peers.by_peer` and `warnings` to catch inactive Dot Watch subscriptions, rejected GrokBot webhooks, stalled Cue/Instinct email triggers, or stopped Muse pollers.
- **External resource hygiene.** Update existing connectors, Orca bots, and Cloudflare Access apps in place instead of creating new named copies (such as `Dot-previous`, `999K-previous`, or `isolated candidate`). Reuse the shared `P-999K Dot Shared` wildcard app for Dot testing; if a temporary external resource is unavoidable, delete it in the same script (`trap`) before reporting done. Never create one-off ChatGPT scheduled tasks for release or status checks (use local `999k doctor` and `999k trace`, keeping only the persistent Dot Watch active). Treat a cutover as incomplete until retired connectors, bots, and legacy home files flagged by `999k doctor` are removed.

## Docs

- `docs/` is for release readers. Plain, short English.
- When you run [agent triage](docs/architecture.md#agent-triage) on an agent, write `<home>/triage/<agent>.json` (the default home is `.local`) so that it matches [the triage schema](schemas/triage.schema.json). Update the [capability table](docs/agents.md#capability-table) and add a dated entry to the [research log](docs/research.md). Write `unknown` rather than guess. The file must not contain tokens or live hosts. See [Triage file to init](docs/architecture.md#triage-file-to-init) for the isolated staging rules.
- Update user docs when a command, flag, file, or behavior changes.
- Work logs, trial notes, and handoffs go in `.local/` (gitignored), not in `docs/`. Private source paths behind research labels are in `.local/research-sources.md`.
