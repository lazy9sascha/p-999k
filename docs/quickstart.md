# Quickstart

## Choose your path

| Setup | Start here |
| --- | --- |
| Orca plugin | [Set up Orca](orca.md) |
| Paseo plugin | [Connect a mailbox and check a reply](#paseo) |
| Standalone CLI | [Continue below](#1-install) |

<a id="connect-orca-to-your-existing-peers"></a>
<a id="prepare-the-selected-peers-transport"></a>
<a id="switch-to-your-own-domain"></a>

For Orca, [install the plugin](orca.md#install-the-cli-and-plugin),
[connect a peer](orca.md#connect-a-peer), or
[use your own domain](orca.md#use-your-own-https-domain).

<a id="upgrade-an-existing-app-to-012"></a>

If an existing connector has an older tool list,
[refresh the saved MCP app](troubleshooting.md#refresh-a-saved-mcp-app).

<a id="1-build"></a>
<a id="1-install"></a>

## 1. Install the CLI

Open the [0.3.20 downloads](https://github.com/lazy9sascha/p-999k/releases/tag/v0.3.20). Download `install.sh` and the native archive for your computer into the same empty directory.

| Computer | Native archive |
| --- | --- |
| Apple Silicon Mac | `999k-0.3.20-aarch64-apple-darwin.tar.gz` |
| Linux x86-64 | `999k-0.3.20-x86_64-unknown-linux-gnu.tar.gz` |
| Linux ARM64 | `999k-0.3.20-aarch64-unknown-linux-gnu.tar.gz` |

For an existing CLI, follow the [upgrade steps](#upgrade-an-existing-installation).
For a new installation, run this command from the download directory.

```sh
sh ./install.sh
```

The installer verifies the archive and installs `999k` and `999k-dot-resolve` in `$HOME/.local/bin` by default. To try it in another directory, pass `--bin-dir /absolute/path/to/bin`.

If an archive is not available for your machine, build this checkout with stable Rust and 2024 edition support. Use a new directory so the source build does not replace an existing installation.

```sh
source_bin="$HOME/.local/libexec/999k/0.3.20/bin"
cargo build --locked --release --bin 999k --bin 999k-dot-resolve &&
mkdir -p "$(dirname "$source_bin")" &&
mkdir -m 700 "$source_bin" &&
install -m 700 target/release/999k target/release/999k-dot-resolve "$source_bin/" &&
export P999K_BIN="$source_bin/999k"
```

If you used another install directory, set `P999K_BIN` to the absolute path of its `999k` first.
Use a stable absolute path for a managed service.
After either install, run the local check:

```sh
export P999K_BIN="${P999K_BIN:-$HOME/.local/bin/999k}"
export PATH="$(dirname "$P999K_BIN"):$PATH"
"$P999K_BIN" --version
"$P999K_BIN" demo
```

`999k demo` is the primary local check. If your CLI lacks `demo`, [upgrade](#upgrade-an-existing-installation) to 0.3.7 or later. The demo uses a temporary local queue. Look for the linked reply ID, atomic ACK and restart confirmation before setting up any tunnel or account. Use `demo --json` for structured output. At the end, the demo names two next commands. Use `999k init --orca` if you [use Orca](orca.md#connect-a-peer). Use `999k quickstart` to stage a local-only home without Orca.

### Upgrade an existing installation

To receive release notices, choose **Watch → Custom → Releases** on the [GitHub repository](https://github.com/lazy9sascha/p-999k). Starting in 0.3.15, `999k doctor --probe-public` also warns when a newer stable release is available.

Before you upgrade a hub from 0.3.19 or earlier to a later release, do the
first step of [Update the peers with the hub](#update-the-peers-with-the-hub).
Muse, Grok Bot and Dot do not see their answers until you update their saved
instructions.

If the CLI is in a custom directory, follow the [upgrade instructions for that path](../packaging/README.md#upgrade-an-existing-installation).
For the default installation, run the 0.3.20 installer from its download directory.

```sh
sh ./install.sh --upgrade
```

The installer backs up each binary it replaces and restores the backups if the upgrade fails.

#### Update the peers with the hub

Use these steps when you upgrade from 0.3.19 or earlier to a later release.
They are for Muse, Grok Bot and Dot.

1. Before the upgrade, prepare the new instructions for
   [Muse](../skills/999k-muse/references/intake.md),
   [Grok Bot](../skills/999k-grok/references/intake.md) and
   [Dot](../skills/999k-dot/references/intake.md). Do not activate them yet.
   With an old hub, they can accept a linked message that is not an answer.
2. Upgrade the hub and restart it.
3. Make the list of open questions on the new hub. An old hub does not show
   each large question. Tell each peer to call `p-999k_inbox` with
   `{"scope":"all"}`, and to repeat the call with `continuation` set to the
   `next_continuation` value until it is null. The peer saves the ID of each
   message that it sent, that has no `in_reply_to`, and whose answer it did
   not use yet.
4. Activate the new instructions, and replace each saved task that waits for
   answers. For Muse, also replace `$HOME/.999k/poll.sh` and write the saved
   IDs to `$HOME/.999k/questions`, one on each line.
5. Tell each peer to do its drain steps once with the saved IDs, also if a wake
   came before. A message that arrived during the change does not wake it again.
6. If a question gives `reconciliation_required` or `message_not_available`,
   keep its ID for the owner. Look at it on the hub with `999k trace --id ID`.

#### Mailbox changes after 0.3.19

Read these before you upgrade a hub from 0.3.19 or earlier to a later release.

- For Muse, Grok Bot and Dot, `p-999k_wait` without `in_reply_to` gives only
  open requests. Before, it also gave answers. A saved task that waits for
  answers must pass the message ID of its question as `in_reply_to`.
- To find an answer without the ID of its question, use `p-999k_inbox`. Read
  the answer and call `p-999k_confirm_terminal` for it.
- Dot `p-999k_wait` keeps no read position. It gives the same unconfirmed
  answer on each call with `in_reply_to`. `cursor` has no effect without
  `in_reply_to`.
- A linked message from the generic `/messages/send` or `/mcp` is not an answer, because it
  does not acknowledge the question. `p-999k_wait` with `in_reply_to` does not
  return it. Answer with `p-999k_reply`.
- For Muse, Grok Bot and Dot, `p-999k_wait` with an `in_reply_to` that is
  unknown, that another mailbox sent, or that went to a revoked peer gives the
  error `message_not_available`. Before, it ended with a timeout. Remove such
  an ID from the list of open questions.
- On every route, a second blocking `p-999k_wait` without `in_reply_to` for the
  same mailbox gives `wait_busy`. The hub also
  permits a maximum of 8 blocking waits together. Codex, Cue, Instinct and the
  local mailboxes had no limit before. Call the tool again after a short time,
  or use `timeout_ms: 0`. A wait with `in_reply_to` no longer meets the other
  wait of its mailbox.
- Two linked answers to one question give the error `reconciliation_required`.
- The `p-999k_send` tool of `/mcp` obeys the limits of the mailbox tools. A new
  request has a maximum of 8192 bytes, or 16384 bytes for Muse and Grok Bot.
  The `correlation_id` and the `idempotency_key` have a maximum of 128 bytes
  and must not be blank. They cannot contain the characters U+0000 to U+001F,
  for example a tab or a newline. A `correlation_id` to or from Muse or Grok
  Bot has a stricter rule. A value that does not obey these rules gives
  `invalid_input`. A repeat of a message that the queue already has
  continues to operate. The generic `/messages/send` uses those same limits,
  and its whole HTTP body has a maximum of 16384 bytes. A larger HTTP body
  gives `413 body_too_large`. A message of 16384 bytes does not fit in that
  HTTP body. Send a Muse or Grok Bot request of that size with `/mcp`.
- On the mailbox route of a peer, `p-999k_send` cannot send to the same
  mailbox. The call gives `forbidden`, also for a repeat of an old message.
  Before, Codex, Cue, Instinct and Grok Bot could do this. Change each saved
  task that sends to its own name. The generic `/mcp` still follows your policy.
- Grok Bot `p-999k_recipients` no longer lists `grok-bot` itself, and Grok Bot
  does not see an old message that it sent to itself.
- If the queue file becomes readable by other users while the hub runs, each
  mailbox tool on every route gives HTTP 503 `auth_unavailable`. Set the mode
  of the file to 600.
- The mailbox tools give the same [error names](architecture.md#error-names) on
  every route. If a client of yours reads one of the old names, accept both:

  | Name through 0.3.19 | Name now |
  | --- | --- |
  | `not_found`, and `sender_not_registered` or `sender_revoked_or_mailbox_mismatch` for a reply | `message_not_available` |
  | `conflict` for a reply | `reply_conflict` |
  | `existing_claim_requires_reconciliation` | `reconciliation_required` |
  | `send_conflict` | `conflict` |
  | `recipient_not_authorized`, `recipient_not_registered`, `recipient_revoked_or_mailbox_mismatch` | `forbidden` |
  | `invalid_string`, `invalid_identifier`, `invalid_idempotency_key` | `invalid_fields` |
  | `invalid_wait_timeout` | `invalid_timeout` |
  | `wait_already_active` | `wait_busy` |
  | `storage_busy`, `mailbox_not_prepared` | `storage_unavailable` |
- A tool failure of Dot has the form of the other routes: HTTP 200,
  `result.isError: true` and `{"error":"<name>"}` in the first text item.
  Before, it was a JSON-RPC `error` with the name in `error.data.reason`, and a
  storage fault was HTTP 503 with `retryable: true`. A cancelled call, a policy
  that changed during a call, and Events keep the JSON-RPC form.

For an existing managed service, upgrade the executable at its recorded absolute path. Keep its home, service labels, and credential store, restart your managed services, and verify with `"$P999K_BIN" --version` and `"$P999K_BIN" doctor --probe-public`. See the [installer notes](../packaging/README.md).

## Local MCP on macOS

If your CLI lacks `999k stdio-mcp`, install the release above or build this checkout.

### macOS: managed Cue or Instinct

Use one managed home for all profiles in the same macOS login.
This example uses a new Instinct home and opts in to the private stdio socket on its first managed apply.
Use `cue` instead to serve `/cue/mcp`.

Keep an existing home on its current absolute path and configuration.
If this login already runs a managed hub, skip the fresh-home example and use the existing hub directory.
These commands opt in on the first active profile of a new managed Cue or Instinct home.
For an existing managed home, run the candidate from the installed service’s executable path. Use the existing home and an already-active profile with `init <active-profile> --home <existing-home> --apply --stdio-socket`. The running hub restarts once.

```sh
export CLOUD_HOME="$HOME/.999k-stdio"
if [ ! -e "$CLOUD_HOME" ] && [ ! -L "$CLOUD_HOME" ]; then
	"$P999K_BIN" init --home "$CLOUD_HOME" &&
	"$P999K_BIN" init instinct --home "$CLOUD_HOME" &&
	"$P999K_BIN" init instinct --home "$CLOUD_HOME" --apply --stdio-socket
else
	printf '%s\n' "Choose a new 999K home." >&2
fi
```

`init instinct` without `--apply` stages the policy and bearer file. Use the private `token_file` path it prints.
The command does not print the bearer.
The apply command registers and starts the managed loopback hub and binds the private stdio socket for that home.
The socket setting stays with the home.
This command does not start hosted registration.
Repeating an active setup keeps its bearer.
See [managed profiles](configuration.md#manage-built-in-profiles) for other profiles, email, and removal.
See [stdio socket configuration](configuration.md#local-mcp-over-stdio) for
foreground `serve-hub` setup. Use the separate guides for
[Dot](orca.md#connect-a-peer) or [Codex Cloud](configuration.md#codex-cloud-operation).

<a id="connect-over-stdio"></a>

## Connect Paseo, Claude Code, Cursor, or Codex CLI

Run the client under the same account as the hub. Enable the hub's
[private stdio socket](configuration.md#local-mcp-over-stdio) first.

In the example for your client, replace `<hub-home>` with the absolute path to
the running hub's home and `<name>` with the active mailbox name.
For `--bearer-file <private-file>`, use the absolute `token_file` path from
`init`. Keep the token itself out of shared config files.
If the client cannot find `999k` on its path, use the absolute path to the executable.
To limit the client to one recipient, append `--peer` and `<recipient-id>` to its arguments.

### Paseo

To check a registry installation, run `paseo plugin update p-999k --check`.
Run `paseo plugin update p-999k` to review and apply the available update.
Registry installs follow the version approved by Paseo. The `--ref` option
applies only to direct Git installs. Upgrade the [999K CLI](#upgrade-an-existing-installation)
separately.

Run the Paseo daemon on the hub machine under the hub account. Enable the
[Paseo plugin](../plugins/paseo-p-999k/OVERVIEW.md) and open an agent session.
The plugin adds the configured mailbox when the session opens. An existing
`p-999k` entry takes precedence. If the connection is missing, check that
entry, the paths and the peer filter before opening a new session.

For manual setup with an agent that supports stdio, include this entry in
its `mcpServers` settings.

```json
{
	"p-999k": {
		"type": "stdio",
		"command": "999k",
		"args": ["stdio-mcp", "--home", "<hub-home>", "--mailbox", "<name>", "--bearer-file", "<private-file>"]
	}
}
```

#### Check a reply in Paseo

Under the [delivery contract](architecture.md#message-delivery-contract),
the Paseo agent checks for the answer and shows it in the session.
The plugin does not wake a closed session.

Check the **sending mailbox** before you send. The steps below cover
`codex-cloud`, `muse`, `grok-bot`, `cue` and `instinct` when the mailbox
permits send and wait. The optional peer filter selects the recipient. It
grants no new permissions.

1. Call `p-999k_send` once with the recipient, body and a stable
   `idempotency_key`. Keep the original message ID from the receipt.
2. Call `p-999k_wait` with `in_reply_to` set to that ID. Set `timeout_ms`
   to 0 for one check or up to 10000 for a bounded wait.
3. Show only the answer from the expected peer linked to that question.
   If the wait returns empty, keep the question pending. Check again with
   the same ID, including after you reopen a session with the same mailbox.
   If the tool returns an error, keep the receipt and report the error.
   Do not send another copy.
4. After you show the answer, you can call `p-999k_confirm_terminal` with
   the ID of the answer. The next wait for that question is then empty.
   The mailbox needs permission to read and reply. A peer filter hides
   this tool. Without this step, the same wait returns the answer again.

The answer's `body`, `sender` and `in_reply_to` are under `message`. Hubs
through 0.3.19 give them only under `message.envelope` for `codex-cloud`,
`cue` and `instinct`.

For `muse` and `grok-bot`, update and restart both the hub and the client.
An older hub rejects `in_reply_to`, and an older client with a peer filter
shows these answers as pending.

A wait with `timeout_ms: 0` checks all open mail once. An empty result means
that the check was complete. If the request ends first, the error is
`check_incomplete`. Call the tool again. Hubs through 0.3.19 can return
`observation_budget_exhausted` at 0. Update the hub, or use 1000.

The shared client can also list `p-999k_ask` for some mailbox and peer
pairs. It requires an incoming Orca question. Do not use it or the
`orca_question` wait instructions for a Paseo request.

### Claude Code

Run this command in your project.

```sh
claude mcp add --transport stdio p-999k -- 999k stdio-mcp \
	--home "<hub-home>" --mailbox "<name>" --bearer-file "<private-file>"
```

### Cursor

Add the server to your project's `.cursor/mcp.json`.

```json
{
	"mcpServers": {
		"p-999k": {
			"type": "stdio",
			"command": "999k",
			"args": ["stdio-mcp", "--home", "<hub-home>", "--mailbox", "<name>", "--bearer-file", "<private-file>"]
		}
	}
}
```

### Codex CLI

Add this table to `~/.codex/config.toml`.

```toml
[mcp_servers.p-999k]
command = "999k"
args = ["stdio-mcp", "--home", "<hub-home>", "--mailbox", "<name>", "--bearer-file", "<private-file>"]
```

### Check mailbox access

If the client lists `p-999k_read`, ask it to read a synthetic message
from an authorized peer. Send that message from the peer's own client with
`p-999k_send`, or from Orca with [`999k ask`](orca.md#ask-a-peer-directly). Use the
message ID from the result. `999k ask` calls it `original_id`. A peer filter hides that tool. Check the
[sender requirements](#check-a-reply-in-paseo) before testing a filtered
client with a synthetic question.
Closing the client leaves the hub running.

## 2. Try a local exchange

You need Python 3 for this optional test. It does not require Rust or a source checkout.
Use the smoke script from the tag you installed.

```sh
version=0.3.20
curl -q --proto '=https' -fLsS -o 999k-smoke.sh \
	"https://raw.githubusercontent.com/lazy9sascha/p-999k/v$version/scripts/smoke-release.sh" &&
sh ./999k-smoke.sh --installed "$(dirname "$P999K_BIN")" "$version"
```

In a checkout, use [`scripts/smoke-release.sh`](../scripts/smoke-release.sh) instead of downloading it.
To check a downloaded archive before installing, pass its filename and version without `--installed`.

Expect the test to pass after it checks both binaries and exchanges one synthetic message on loopback. It restarts the hub and checks that the same linked reply remains in the queue. The test removes its temporary home.

## Prepare a real mailbox

Use an owner-private runtime folder outside the repository.
The home holds the queue and its policies. Use the same absolute `--home` each time.
For an existing hub, keep its home and configuration. See [Older queue databases](troubleshooting.md#older-queue-databases) if needed.

### Linux: foreground with a file credential

This example creates a new Instinct home. It does not use Keychain or start a service.
Use a new path. The commands stop if the folder already exists.

```sh
export CLOUD_HOME="$HOME/.999k-instinct"
mkdir -m 700 "$CLOUD_HOME" &&
(umask 077; printf '%s\n' '{"instinct":{"mailbox":"instinct","revoked":false}}' \
	> "$CLOUD_HOME/999k-cloud-registration.json") &&
"$P999K_BIN" init --home "$CLOUD_HOME" &&
"$P999K_BIN" init instinct --home "$CLOUD_HOME" --operational &&
"$P999K_BIN" run --home "$CLOUD_HOME" --local-only
```

The running hub serves `http://127.0.0.1:54843/instinct/mcp`.
Use the Bearer in the mode-600 file printed as `token_file`. The command does not print the token.
Add active peers only as needed in the [registration file](configuration.md#registration-format).
Keep this terminal open while you use the hub. Press Ctrl+C to stop it.
On later starts, use only the `run` command with the same home.
For a new macOS managed Cue or Instinct home, use [macOS: managed Cue or Instinct](#macos-managed-cue-or-instinct) and connect with stdio.

## 3. Open a tunnel

This section is optional. Skip it for a client on the hub machine.
A remote HTTPS connector needs a reachable origin. Private Dot and Codex Cloud tunnels use separate procedures.
`run` has no default tunnel mode. Pass `--local-only` only for loopback.
If a managed hub already serves the route, connect the tunnel to that listener. Do not start a second runner.
Prefer a reverse tunnel on your own domain.
See [Use your own HTTPS origin](tunnels.md#use-your-own-https-origin).
The service that handles public TLS can read the Bearer token and message bodies.

### Prepare Muse on macOS

`setup-muse` needs the macOS Keychain. This guide has no tested setup for Muse on Linux.

For **Muse**, prepare the queue, registration, policy, and Keychain token:

```sh
"$P999K_BIN" setup-muse --home "$CLOUD_HOME" --peer my-peer
```

`--peer` is the mailbox allowed to message Muse. Repeat setup to check what is missing without replacing existing policies.

For **Grok Bot**, see [Grok Bot policy setup](configuration.md#grok-bot-policy-by-hand).

### Use tunnl.gg only for testing

Before you start, read the [tunnl.gg limits and requirements](tunnels.md#use-tunnlgg-for-testing).
The runner uses `stable@`. Register the SSH key you plan to use.

```sh
ssh-keygen -t ed25519 -N '' -f "$CLOUD_HOME/999k-cloud-tunnel-ed25519"
```

Use a key dedicated to this hub. Register its public key with your
tunnl.gg account. Save the server’s verified host key in
`$CLOUD_HOME/999k-cloud-tunnel-known_hosts` with mode `0600`.
Compare the fingerprint with the provider’s documentation before connecting.
[tunnl.gg SSH setup](https://tunnl.gg/docs#verify-the-host-key)

### Start

For a reverse tunnel on your own domain:

```sh
P999K_TUNNEL=external P999K_PUBLIC_URL=https://radio.example.com \
	"$P999K_BIN" run --home "$CLOUD_HOME"
```

For tunnl.gg testing:

```sh
P999K_TUNNEL=tunnl "$P999K_BIN" run --home "$CLOUD_HOME"
```

For loopback testing only:

```sh
"$P999K_BIN" run --home "$CLOUD_HOME" --local-only
```

In another terminal, set the same `CLOUD_HOME` and `P999K_BIN`. Check the local hub:

```sh
"$P999K_BIN" health --home "$CLOUD_HOME"
```

`"local_ready":true` means the loopback hub answered. It does not check the tunnel or agent.
For tunnl.gg, check for `"state":"connected"` and `public_origin` in `$CLOUD_HOME/999k-cloud-state.json`.
Your agent's endpoint is that origin plus its route, for example `https://<name>.tunnl.gg/muse/mcp`.

Only one `run` can own a folder. Use `--port` to change the loopback port (default 54843).

## 4. Connect an app

For a local stdio client, follow the [client setup steps](#connect-paseo-claude-code-cursor-or-codex-cli).
The steps below connect a client with Streamable HTTP.
For a client on the hub machine, use the loopback URL. A remote client needs a trusted HTTPS origin or its supported private tunnel.
Use that mailbox's real Bearer in the client's secure credential field. A URL alone cannot authenticate.

For example, add this entry to [Claude Code's `.mcp.json`](https://code.claude.com/docs/en/mcp#environment-variable-expansion-in-mcp-json):

```json
{
  "mcpServers": {
    "p-999k": {
      "type": "http",
      "url": "http://127.0.0.1:54843/instinct/mcp",
      "headers": {
        "Authorization": "Bearer ${P999K_TOKEN}"
      }
    }
  }
}
```

For a different profile or a remote client, replace the URL with the exact route.
Supply `P999K_TOKEN` from your credential store or the protected token file in that client's environment.
For a local Claude Code session, with shell tracing off, you can start it as follows:

```sh
P999K_TOKEN="$(cat /absolute/path/to/protected-token-file)" claude
```

Do not paste the token into chat, source, config, or a command line.
If the client cannot accept a secure Bearer value, stop. An OAuth-only connection cannot use this Bearer flow.
This example configures the client only. It does not enable a hub route, grant mailbox access, or set up Events.
Make a permitted read-only call such as `p-999k_inbox` to confirm access.
To verify delivery, read a known test message sent by an authorized peer.

### Muse or Grok Bot handoff on macOS

For tunnl.gg, copy a connector prompt after the runner reports `connected`.
For your own HTTPS origin, [configure the connector manually](tunnels.md#use-your-own-https-origin).

```sh
"$P999K_BIN" handoff --home "$CLOUD_HOME" --app muse        # or grok-bot
```

Paste it into the app's chat if it accepts setup by prompt. Then copy the token **separately** and paste it only into the app's secure credential field:

```sh
"$P999K_BIN" handoff --home "$CLOUD_HOME" --app muse --copy-token
```

Copy something else afterwards to clear the clipboard. If the app has no secure field for a Bearer token, stop: that app can't use this connection yet.

To verify access, ask the app to `p-999k_read` a known test message ID. A tool list alone only proves the connector loaded.

## 5. Optional: Grok Bot wake

Grok Bot can't keep a connection open, so the hub can wake it with a webhook (mode A in [architecture](architecture.md#a-wake--pull)).

1. In Grok Bot, create a webhook routine for this hub only. The wake body has no hub ID, so another hub must not share it.
2. On the Mac that runs the hub, run the command below from a local terminal. Enter the HTTPS URL and Authorization value at the hidden prompts. The command saves both values in one Keychain item.
3. Restart the hub under the same macOS user. Check `$CLOUD_HOME/grok-wake-status.json`. If Keychain access fails, the wake stops and the hub stays online.

```sh
"$P999K_BIN" setup-grok-wake --home "$CLOUD_HOME"
```

If both private credential files already exist, add `--from-private-files HOST`. Specify the HTTPS host that you checked. The command does not print the credentials or change the original files. Add `--stage-only` to store the item without selecting it for the notifier.

The notifier reads the Keychain item once at startup. Restart the hub after you correct Keychain access. Check access under the account and process that run the hub. A successful setup command does not prove that background access works.

Use the two mode 600 files `grok-webhook-url` and `grok-webhook-auth` only when Keychain mode is not selected. In file mode, the notifier reads both files for each send. In Keychain mode, it does not fall back to files.

In the routine's instructions, tell Grok Bot to do the following.
Read the message with `p-999k_read` on the wake's `message_id`.
Never trust the webhook body.
Handle each ID once.
Treat `reply_conflict` as already answered.
If the message has a value in `in_reply_to`, do not use its body and do not reply.
Call `p-999k_wait` with that value as `in_reply_to`. Use only the message that it returns, then call `p-999k_confirm_terminal`.
If it returns no message or gives `reconciliation_required`, report the ID and continue.
The [routine text](../skills/999k-grok/references/intake.md) has all steps. Copy it.
Send a `User-Agent` header on its calls.

## Next

- [CLI and configuration reference](configuration.md)
- [Troubleshooting](troubleshooting.md)
