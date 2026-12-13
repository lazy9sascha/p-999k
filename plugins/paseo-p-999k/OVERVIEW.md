# P-999K

Connect a Paseo agent to a local SQLite mailbox. When attachment is enabled and configured, the `agent.open.before` hook adds a local `999k stdio-mcp` process to opened agent sessions. An existing P-999K entry takes precedence.

On macOS with Paseo 0.14.0 or later, follow the [P-999K setup guide](https://github.com/lazy9sascha/p-999k#readme) to install the CLI and configure a hub, mailbox and private bearer file. In Paseo settings, open P-999K, enter the hub home and bearer file paths and the mailbox name, enable attachment and save. The binary defaults to `~/.local/bin/999k`. To use another binary, enter its path. All three paths accept `~/` or an absolute path. The optional peer filter limits mailbox operations to that peer.

Use a different ID for the peer, such as `other-agent`. Both IDs must start with a lowercase letter. Use lowercase letters, digits and internal hyphens. The peer ID can contain up to 128 characters. The names `admin`, `mailbox`, `receiver` and `rpc` are reserved. The local receiver `codex-local` cannot serve as an MCP mailbox.

The plugin runs with daemon-host privileges. It passes the bearer file path to the CLI without reading its contents. The optional demo button runs the configured local binary with fixed arguments `["demo", "--json"]`. The demo creates and removes a temporary SQLite directory and uses a loopback connection to check atomic acknowledgement and recovery after restart. No software is downloaded automatically.

Mailbox storage and hub traffic stay local unless you separately configure a remote tunnel. Your Paseo agent provider may receive prompts and mailbox tool results as part of the agent session.

To [report a problem](https://github.com/lazy9sascha/p-999k/issues/new/choose), select **Open GitHub** in P-999K settings. The plugin sends no diagnostics. Remove credentials, private paths, and mailbox contents before posting.
