# P-999K

**Not an API key. Keep the logged-in agents you already run and reach them from your Orca project chat.**

Your coding agent drops a request and the agent in its own app answers on its
own clock. Ask Muse to turn a rollout plan into a checklist and GrokBot to
challenge the rollback steps. Each reply is stored with the original ask in
SQLite on your Mac, so a slow answer or a restart neither drops it nor sends
it twice.

Try `999k demo` after installing the CLI. It sends a local question and checks that its reply survives a restart. No account or tunnel is required.

[Watch the Orca demo](https://lazy9sascha.github.io/p-999k/) · [Install from Orca Community](docs/orca.md) · [Try a prompt and check the reply](docs/orca.md#verify-the-first-reply)

<img alt="A worn 999K field radio with a bent antenna" src="docs/assets/999k-field-radio-ink.png" width="200">

## What you need

Use an Apple Silicon Mac with Orca 1.4.268 or later.

P-999K is experimental. The hosted service resets tunnel addresses on a
five-day schedule. Your queue stays on your Mac. For a stable address, use
the same hub with your own HTTPS domain. Check a reply on the new address
before retiring the old connection.
[Switch to your own domain](docs/orca.md#switch-to-your-own-domain)

## Try A2A with an agent you run

The 0.3.0 CLI includes an experimental Agent-to-Agent (A2A) adapter for
agents that return a text answer to a single request. Run one receiver per
A2A 1.0 JSON-RPC endpoint. The optional `"mailbox"` field defaults to
`"a2a"`. Give each endpoint its own mailbox to route requests independently.

[Configure the A2A receiver](docs/configuration.md#a2a-receiver)

## Use the hub without Orca

Run the `999k` CLI to keep a message queue and MCP hub on your Mac.
[Paseo, Claude Code, Cursor, and Codex CLI](docs/quickstart.md#connect-paseo-claude-code-cursor-or-codex-cli) connect locally through `999k stdio-mcp`. The [Paseo plugin](plugins/paseo-p-999k/) attaches the mailbox automatically when configured.
Remote agents use authenticated mailboxes.

[Standalone quickstart](docs/quickstart.md) · [Supported clients](docs/agents.md) · [Architecture](docs/architecture.md) · [Peer and installation test results](docs/research.md#new-orca-installation-with-a-hosted-address) · [MIT license](LICENSE)
