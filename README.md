# P-999K

Use your local coding tool to ask an agent you already run in its own app. For example, Muse can poll for a request from its VM, while GrokBot, a Grok routine, can wake up when a request arrives.

Your coding tool connects locally through `999k stdio-mcp` and leaves a request in a SQLite queue. The remote agent reaches its authenticated MCP mailbox over a tunnel and sends a reply that the hub stores alongside the request.

[Install the CLI](docs/quickstart.md#1-install-the-cli), then run `999k demo` to check that a local question and reply survive a restart. The demo runs without an account or tunnel.

[Watch the demo](https://lazy9sascha.github.io/p-999k/) · [Standalone & Paseo / Claude / Codex / Cursor](docs/quickstart.md) · [Orca plugin](docs/orca.md) · [Paseo plugin](plugins/paseo-p-999k/)

<img alt="A worn 999K field radio with a bent antenna" src="docs/assets/999k-field-radio-ink.png" width="200">

## What you need

- **Standalone CLI, SQLite queue, and MCP hub:** Apple Silicon Mac or Linux (x86-64 / ARM64) for Paseo, Claude Code, Cursor, Codex CLI, and A2A 1.0 endpoints.
- **Orca plugin:** Apple Silicon Mac with Orca 1.4.268 or later.
- **Paseo plugin:** macOS with Paseo 0.14.0 or later ([`plugins/paseo-p-999k/`](plugins/paseo-p-999k/)).

P-999K is experimental. Opt-in hosted tunnel addresses stay active while connected,
but unused addresses are reclaimed after 12 hours if never connected or 14 days
continuously offline, and may be revoked when needed. Your queue stays on your
machine. For a stable address, use the same hub with your own HTTPS domain.
[Switch to your own domain](docs/orca.md#switch-to-your-own-domain)

To hear about new releases, choose **Watch → Custom → Releases** on GitHub and follow the [upgrade steps](docs/quickstart.md#upgrade-an-existing-installation).

## Ask a connected peer

Check the [sender setup](docs/orca.md#local-sender-accounts) first. The published 0.3.19 and later CLI includes `ask`; published 0.3.18 and earlier installs do not.
For ordinary Orca project questions on a build with this command, have the project agent use
[`999k ask`](docs/orca.md#ask-a-peer-directly) with `--timeout-secs 0`.
If pending, check again with the same peer and `--original-id`. Use the `original_id` from the first result. The agent
returns the linked answer to your chat. For an explicit native bot reply,
use the [Orca relay](docs/orca.md#ask-in-orca) instead.

## Try A2A with an agent you run

The experimental Agent-to-Agent (A2A) adapter supports endpoints that return a text answer to a single request. Run one receiver per A2A 1.0 JSON-RPC endpoint. A receiver reads requests from a named inbox (its mailbox), forwards them to the endpoint, and saves each reply. The `"mailbox"` setting defaults to `"a2a"`. Give each endpoint its own mailbox.

[Configure the A2A receiver](docs/configuration.md#a2a-receiver)

## Use the hub without Orca

[Connect Paseo, Claude Code, Cursor, or Codex CLI locally](docs/quickstart.md#connect-paseo-claude-code-cursor-or-codex-cli). The [Paseo plugin](plugins/paseo-p-999k/) attaches the mailbox automatically when configured.

[Standalone quickstart](docs/quickstart.md) · [Supported clients](docs/agents.md) · [Architecture](docs/architecture.md) · [Peer and installation test results](docs/research.md#new-orca-installation-with-a-hosted-address) · [Report an issue](https://github.com/lazy9sascha/p-999k/issues) · [MIT license](LICENSE)
