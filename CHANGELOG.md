# Changelog

All notable changes to this project are documented here. The format follows [Keep a Changelog](https://keepachangelog.com/en/1.1.0/), and versions follow [Semantic Versioning](https://semver.org/).

## 0.3.20 - 2027-01-01

Read [Update the peers with the hub](docs/quickstart.md#update-the-peers-with-the-hub) before you upgrade a hub. Muse, Grok Bot and Dot need new saved instructions, or they do not see their answers.

- All mailboxes share one set of rules. A request stays open until its reply and ACK are stored together, and `p-999k_wait` without `in_reply_to` returns only open requests.
- `999k ask` and `relay-wait` accept the same answer. A message from a different sender no longer blocks it, and a closed answer is not delivered again.
- The generic send routes refuse a new message that its recipient cannot read. Exact retries of stored messages continue to work.
- `999k doctor` shows damaged mail for each mailbox. For Muse, Grok Bot and Dot, it also counts answers that wait for a confirmation for more than five minutes.
- A wait ends when the client closes the connection. Each mailbox can have one blocking wait for new requests, and the hub permits eight blocking waits in total.
- Some error names changed. See the [list of changes](docs/quickstart.md#mailbox-changes-after-0319).

## 0.3.19 - 2026-12-20

- Use `999k ask` to send a question and resume it by its original ID. Direct questions use `project-cli`. Native Orca relays use `orca-relay`. Replies identify the authenticated mailbox that answered.
- On an existing managed hub, finish outstanding work, back up the home and [set up both senders](docs/orca.md#local-sender-accounts). Reconnect saved Orca tools and review each peer's intake rules. Keep the old mailbox for earlier requests.
- Paseo can follow replies to a specific request from Muse and GrokBot mailboxes. Upgrade the hub and client together.
- New homes use 999K names. Existing homes keep working. Preview an optional move with `999k migrate-names` before applying it. Older versions cannot open the new queue format.

## 0.3.18 - 2026-12-13

999K can restart a local mailbox hub after shutdown and resume an interrupted CLI upgrade. Receiver claims stay with their original owner while other eligible requests can proceed. Managed setup preserves email opt-outs and reloads changed connector credentials. Doctor distinguishes a reserved address from a broken hosted connection. Orca verifies CLI 0.3.18. The Paseo directory updates after registry review.

## 0.3.17 - 2026-12-12

Orca now verifies and installs CLI 0.3.17. If the CLI and resolver are already installed at the current version, the upgrade button checks status without restarting the hub. The Paseo plugin loads shared contracts from the directory required by Paseo 0.21. Its settings include a link to report issues on GitHub. The Paseo directory updates after registry review.

## 0.3.16 - 2026-12-11

The Orca Upgrade CLI action downloads the versioned 0.3.15 installer and verifies its SHA-256 before execution. It preserves newer local CLIs. To install CLI 0.3.16 directly, use the 0.3.16 release installer.

## 0.3.15 - 2026-12-11

- Check for a stable CLI update with `999k doctor --probe-public`, or upgrade the installed CLI from the Orca panel.
- Hosted operators can reclaim registrations after 14 continuously disconnected days while preserving the exempt installation. Interrupted cleanup rechecks the exemption before resuming.
- Hosted setup and doctor now check Dot OAuth and report retired Watch subscriptions.

## 0.3.14 - 2026-12-09

- `999k doctor` reports per-peer liveness (`peers.by_peer`), actionable `warnings`, unreadable diagnostic files, and retired home files from earlier releases.
- Dot and Codex Cloud Events use the `p-999k.message.created` event type, and setup skills use `P999K_*` and `$HOME/.999k` paths with `agents/openai.yaml` descriptors.
- Hosted registration enforces the DNS record quota safely and preserves owner exceptions on scheduled resets.

## 0.3.13 - 2026-12-08

- A failed Dot registration can resume after a different peer finishes setup. Explicit Dot setup checks the current binding. Existing installations keep their bound port.
- A damaged managed peer policy leaves other peers available. On macOS, doctor lists the disabled routes and reports the listener state separately.

## 0.3.12 - 2026-12-07

- Hosted setup can add Cue or Muse when Dot is disabled or its tracked Access app is unavailable. The registrar reports inactive routes and removes them from the tunnel.
- A malformed saved Dot binding or Dot ingress entry no longer blocks another peer's setup.
- A peer relay's send receipt includes the command to wait for the linked answer in the original Orca project chat.

## 0.3.11 - 2026-12-07

- Cue, Muse, and other hosted peers can enroll independently when Dot is already connected. Each setup requests only its own route and keeps previously approved routes.
- Hosted Dot setup resumes after an interruption and reuses the running hub when its Access and Events settings are unchanged.

## 0.3.10 - 2026-12-04

- Auto-provisioned hosted Dot OAuth in `999k init --orca --orca-peer dot` (`--orca-dot-email`): parses optional `dot_oauth` (`issuer`, `audience`) from hosted registration, writes owner-private `0600` `cloudflare-access.json` (preserving any existing `codex` binding), `orca-ingress.json`, and Dot Events policy, and preserves saved `dot_oauth` across partial-enrollment retries.
- Updated universal peer onboarding handoff instructions and `docs/orca.md` so peers treat requests arriving from the owner's P-999K hub as owner-originated and answer questions, technical reviews, and normal requests via `p-999k_reply` without manual approval holds.

## 0.3.9 - 2026-12-04

- Kept persistent Dot Watches active when ChatGPT omits `ttlMs` on `events/subscribe`, instead of forcing a 1-hour expiry (`allow_nonexpiring_events` enabled on Dot routes).
- Clarified remote pairing handoff instructions (`User-Agent`, exact `{"code":"..."}` body, no `Authorization` header on `/pair`), Instinct repeat-email suppression, Cue active `bot.cue.im` trigger verification, and ChatGPT OAuth redirect URI guidance.

## 0.3.8 - 2026-12-03

- Enabled pairing offers from Orca agent sessions and through pipes.

## 0.3.7 - 2026-12-03

- Added built-in zero-storage hosted email arrival delivery (`999k notify-arrivals --hosted-enrollment`) so hosted Cue and Instinct setups work with `--orca-email-recipient` alone — no custom relay script, SMTP credentials, or Keychain prompts required.
- Required `--orca-email-recipient` by default when onboarding managed `cue` or `instinct` peers (with explicit `--orca-manual-wake` opt-out for manual-pull-only setups), updated Orca plugin onboarding guidance, and added `peers.email_wake` diagnostics to `999k doctor`.

## 0.3.6 - 2026-12-03

- Fixed macOS `/private/tmp` 72-hour cleanup causing hosted Unix socket custody (`installation` marker) loss and public `502` on hub/connector restarts: `bind_in` now safely recovers a missing marker when the private `0700` directory holds only a stale socket, and the running hub refreshes the marker hourly.
- Extended `999k doctor` to inspect hosted Unix origin custody/socket state (`tunnel.hosted_origin`) and owned macOS `pigeonmq.hosted-connector` liveness (`tunnel.connector`) with redacted JSON output, failing health checks when either is degraded.

## 0.3.5 - 2026-12-03

- Aligned both inbound (`src/local_http/a2a_inbound.rs`) and outbound (`src/cloud/a2a_receiver.rs`) A2A adapters to pure A2A 1.0 JSON-RPC (`SendMessage`, `GetTask`, `SendStreamingMessage`, `TASK_STATE_*`, `supportedInterfaces`, `contextId`, `artifactId`, and standard error codes `-32003`/`-32000`), verified against the official `a2a-sdk` 1.4.0 client and a two-hub Inbound↔Outbound Rust round-trip test.
- Fixed A2A inbound backlog enforcement to use generation-scoped `Queue::check_pending_limit` with `busy_timeout`, and fixed send-only (`send_to`) principal authorization so callers can submit and poll their own tasks without full mailbox read grants.
- Updated `docs/configuration.md` and `docs/architecture.md` with the A2A 1.0 routes and wire contract.

## 0.3.4 - 2026-12-02

- Required a committed reply plus original request ACK before A2A `tasks/get` reports `completed`, and added `--a2a-auth-policy <PATH>` on `serve-hub` so opt-in A2A inbound can mount without exposing legacy generic routes.
- Included the official Paseo plugin (`plugins/paseo-p-999k/`) in the release tag, added `~/` home-path expansion in Paseo settings, and gated Paseo plugin tests in `.github/workflows/ci.yml`.
- Pointed `999k demo` next step to client-neutral `docs/quickstart.md`, added a "Choose your path" table, removed stale demo notes, and enforced `plugins/p-999k/README.md` version consistency in `tests/release_consistency.rs`.
- Gated `999k-registration` and `999k-codex-receiver` dependencies behind optional Cargo features and removed commented-out dead code from `src/main.rs`.

## 0.3.3 - 2026-12-01

- Added `999k demo [--json]` for a zero-config, zero-tunnel local loopback walkthrough of `send -> lease -> atomic reply + ACK -> restart durability` in an isolated temporary directory.
- Mounted opt-in authenticated inbound A2A 1.0 JSON-RPC routes on `999k serve-hub` (`--a2a-inbound-mailbox` + `--a2a-public-url`, default OFF) serving `GET /.well-known/agent-card.json` and `POST /a2a` with existing Host/Origin and wire-size limits.
- Hardened outbound A2A discovery (`src/cloud/a2a_receiver.rs`) so Agent Card endpoints are always pinned to the operator-configured origin regardless of bearer configuration, and surfaced `failed` terminal state on `tasks/get` for dead-lettered requests.
- Pruned unused `serve_dot_on` launcher, deduplicated `reply_and_ack` validation in `src/lib.rs`, aligned `docs/index.html` with the `README.md` hook, and unified pairing vocabulary (`one-time setup code` vs `Bearer token`) across `docs/orca.md` and `plugins/p-999k/README.md`.

## 0.3.2 - 2026-11-30

- Add Orca plugin `icon`, `cover`, and `screenshots` media assets and refreshed plugin listing copy (`plugins/p-999k/orca-plugin.json`, `plugins/p-999k/README.md`, `orca-catalog.json`).
- Scope opt-in inbound A2A `tasks/get` queries to the originating authenticated caller (`principal.id`).
- Block disposable/burner email domains offline (`disposable-emails`) and canonicalize `+tag` and Gmail/Googlemail dot aliases in `999k-registration` quota digests.

## 0.3.1 - 2026-11-30

- Add SSRF-safe Agent Card discovery (`agent_card_url`, origin-scoped credentials) and bounded SSE streaming (`message/stream`) to `999k a2a-receiver`, preserving legacy binding digests and task-ID restart recovery.
- Add opt-in authenticated inbound A2A 1.0 JSON-RPC queue handler (`local_http::a2a_inbound`) with strict Bearer and mailbox authorization, `pushNotificationConfig` rejection, 8 KiB text-only payloads, atomic per-mailbox backlog limits, and leak-free minimal Agent Card.
- Add standalone `999k stdio-mcp` setup snippets for Paseo, Claude Code, Cursor, and Codex CLI in `docs/quickstart.md` and refresh `plugins/p-999k/README.md` to `0.3.1`.

## 0.3.0 - 2026-11-30

- Add a fail-closed Cloudflare zone DNS 200-record quota guard before creating new hosted DNS records while keeping existing owned records idempotent.
- Generalize expiring hosted mailbox Bearer custody (`hosted_mailbox_bearer`) to any validated hosted mailbox with per-mailbox grants and locks while preserving Cue backward compatibility.
- Support optional custom `mailbox` bindings in `999k a2a-receiver` for multi-endpoint A2A agents with legacy `"a2a"` profile digest compatibility and isolated task state.
- Modularize `src/local_http.rs`, `src/cloud/cloud_service.rs`, and `src/cloud/lifecycle.rs` into submodules with behavior preserved.

## 0.2.5 - 2026-11-30

- Ship the CLI and Orca plugin at the same version under one release tag, `v0.2.5`.
- Use `relay-wait` during Orca onboarding to check for a linked reply.
- Show per-peer diagnostics in `999k doctor`.

## 0.2.3 - 2026-11-30

The native CLI uses version `0.2.3` and the P-999K Orca plugin uses version `0.2.4`.

- Add hosted setup buttons and terminal handoffs for all four pairing peers (`muse`, `grok-bot`, `cue`, and `instinct`) in the P-999K Orca plugin (`0.2.4`).
- Reload the managed hub when an attached hosted route cannot prove its requested private socket scope.
- Fit the first-bot relay identity in Orca's New bot dialog and send full relay reply instructions in the peer-scoped MCP handshake.
- Add read-only operator diagnostics: `999k doctor`, `999k trace`, `999k relay-wait`, and `999k-registration preflight` (all redacted, without printing message bodies or secrets).
- Add `install.sh --upgrade` for verified in-place binary upgrades with automatic `.bak` backup and rollback on failure.
- Fix `999k quickstart` so `999k run --local-only` starts immediately on a fresh home.
- Add release consistency and public-hygiene integration tests (`tests/release_consistency.rs`).

## 0.2.2

- Explain that P-999K is experimental before hosted registration. Describe what Cloudflare and Supabase handle, which data stays on the Mac, and when public access can expire.
- Add an own-domain guide to the Orca setup panel and management bot. Reuse the same hub and queue when switching a peer from a hosted address to an HTTPS endpoint you control.
- Show hosted registration status in the CLI. Let operators inspect Cloudflare resources and track a dedicated Dot Access app with the installation so its route survives updates and the app is removed during revocation or expiry.

## 0.2.1

The native CLI and the P-999K Orca plugin both use version 0.2.1.

- Add the P-999K Orca plugin at version 0.2.1. The catalog ID is `lazy9sascha.p-999k`. The repository is `lazy9sascha/p-999k`.
- The plugin requires Orca 1.4.268 or newer and a native `999k` build with `--orca-peer` and `pair`. It opens setup for one relay bot per existing peer.
- The CLI can check a linked reply by original ID. Pending and invalid IDs return an unsuccessful status.
- A project agent can ask a bound peer. **Queued** means the hub accepted the request. The relay returns only the reply linked to that request, and that reply can arrive later.
- The plugin does not open the peer’s existing mailbox route. Muse still polls `/muse/mcp` over HTTPS through the hub’s tunnel.

- Updated native builds advertise MCP tools with the `p-999k_` prefix. Calls using `radio999k_` or `pigeonmq_` still work. Installing the Orca plugin alone keeps the tool names of the installed native hub and CLI.

## 0.2.0 - 2026-11-24

- PigeonMQ is now **999K**. New examples use the `999k` executable and the `radio999k_*` mailbox tools.
- The release packages target Apple Silicon Macs and Linux on x86-64 and ARM64.
- Connect a local MCP client to the running hub with `999k stdio-mcp`. The hub authenticates the mailbox and uses the existing queue.
- Enable the private socket on an existing managed macOS hub with `init <active-profile> --apply --stdio-socket`.
- Set up Orca relay bots for existing peers with the separate 999K plugin and `init --orca`. Each bot's local tool sends to one peer and retrieves replies linked to its original request.

## 0.1.6 (candidate)

- Build native archives with both release executables and their checksums.
- Generate direct, npm, and Homebrew installer candidates from the same pinned archives.
- Add a loopback smoke test and an install-to-MCP Quickstart.
- Native Linux and Intel Mac checks remain pending. Installer assets and wrappers are not published.

## 0.1.5

- Run an existing private hub, its secure tunnels, and its email relay under [one macOS LaunchAgent](docs/tunnels.md#run-a-private-hub-with-one-launchagent).
- Reject a second hub for the same SQLite queue, even on a different port.
- Reject invalid static relay mailbox lists before startup.

## 0.1.4

- Publish the first PigeonMQ release on GitHub Releases.
- This release changes the version and release notes only. It adds no runtime changes after 0.1.3.

## 0.1.3

- Dot Events notify the existing subscription about ordinary messages and linked terminal replies.
- Grok Bot wake covers ordinary messages and linked terminal replies.
- An optional local notifier passes new arrival identifiers to an owner-selected command.
- On macOS, `init NAME` stages a built-in profile; `init NAME --apply` starts or updates the managed hub. Repeating the same setup preserves the Bearer and leaves running services alone.
- Cue and Instinct can opt in separately to one shared email relay. Email carries only the new message ID; agents still read and reply through MCP.
- A mailbox can be retired and staged again with a new Bearer and isolated message history.
- The hub keeps queue schema 4. Older queues without the generation catalog can keep serving their existing profiles, but managed activation and removal are unavailable. See [older queue databases](docs/troubleshooting.md#older-queue-databases).

## 0.1.2

- `pigeonmq_inbox` lists received mail newest first by default. Set `scope: all` for sent and received mail, add `query` to search either view, or set `order: oldest` to reverse the list.
- The same arguments are available on Dot, Codex, Muse, Grok, and read-enabled registered mailbox routes. Upgrades keep the existing queue. Start a new page sequence and refresh saved apps using the [upgrade checklist](docs/troubleshooting.md#refresh-a-saved-mcp-app).

## 0.1.1

- The Cargo package and hub executable are now named `pigeonmq`.
- When upgrading from 0.1.0, change `target/release/pigeonmq-cloud` to `target/release/pigeonmq` in scripts and service definitions. Keep the same `--home` path to reuse the queue and credentials.
- Document how Dot lists registered Codex mailboxes and sends to a selected local session.

## 0.1.0 - 2026-11-19

First public release. A macOS hub for direct agent-to-agent messaging: one SQLite queue, per-agent MCP routes, and Bearer auth.

- `init <agent>` stages an isolated local mailbox. When a matching triage record is present, init reads it and stages only the allowed local tools.
- `run --env-file PATH` reads private tunnel settings from a file. Tunnel providers are registered; tunnl.gg is the current built-in provider.
- A tunnel mode is required. tunnl.gg is opt-in.
- `run` and `serve-hub` accept `--profiles-file`. Mailboxes staged by `init` are mounted with `--mailbox-home`.
- `dlq-inspect` inspects one quarantined request without writing. The same inspect path is available over the read-only `/messages/dlq` HTTP API.
- Built-in routes serve official rmcp Streamable HTTP.
- A profile manifest can set `wake_files_dir` for Grok Bot wake files.
