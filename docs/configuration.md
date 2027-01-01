# Configuration

Everything lives in one private runtime folder (the "home"). Pass it with `--home`. Keep it outside the repository. The folder must be owned by you with no group/other access, and files are mode 600.

With no `--home`, `init`, `run`, and `health` use the absolute path in `P999K_HOME`. The earlier variables `RADIO999K_HOME` and `PIGEONMQ_HOME` still work, in that order. Without either setting, the commands look for `~/.999k`, then `~/.pigeonmq`, then a `.local` directory in the working directory that contains an existing hub’s queue, configuration, or credentials. A new installation defaults to `~/.999k`. If you have multiple homes, pass the intended absolute path with `--home`.

This guide uses the current names. A home from 0.3.18 or earlier has files that start with `pigeonmq-cloud-`, and an upgrade does not rename them. See [move a home to the current names](#move-a-home-to-the-current-names).

## Commands

Run `999k <command> --help` for exact flags.

### Everyday

| Command | What it does |
| --- | --- |
| `ask --peer NAME --request-key KEY --body-file PATH [--home DIR] [--timeout-secs N]` | Send one question through the private MCP socket. Use `-` for standard input. [Ask a peer directly](orca.md#ask-a-peer-directly). |
| `ask --peer NAME --original-id ID [--home DIR] [--timeout-secs N]` | Resume the wait without sending. Exit 0 returns the linked answer. Exit 2 means pending. |
| `init --home DIR` | Prepare the home and missing connector drafts. Scan system and user Applications folders. |
| `init <agent> --home DIR` | Stage a [built-in profile](#manage-built-in-profiles) or a [dedicated local mailbox](#stage-local-mailboxes). |
| `init <agent> --home DIR --apply` | Apply a staged built-in profile on macOS or activate a dedicated local replacement. |
| `remove <agent> --home DIR --apply` | Retire a managed built-in profile and preserve its queue rows. |
| `discover --home DIR` | Same detection. Only creates settings that are missing. Detection means "app bundle found", not "connected". |
| `setup-muse --home DIR --peer NAME` | Muse in one step: queue, registration (`muse` + peer), policy, Keychain token. Safe to repeat. |
| `setup-codex --home DIR --peer NAME [--callback-host HOST --resolver PATH]` | Prepare the Codex Cloud queue, registration, policy, Keychain token, and optional Events storage. |
| `setup-grok-wake --home DIR [--from-private-files HOST] [--stage-only]` | Save the wake URL and Authorization value in one Keychain item. Use hidden input or import two existing private files for the specified HTTPS host. |
| `run --home DIR [--port N] [--env-file PATH] [--profiles-file PATH] [--local-only]` | Supervise the configured hub. A tunnel mode is required. See [tunnel settings](tunnels.md) for your own HTTPS origin, optional tunnl.gg, or loopback testing. |
| `handoff --home DIR --app muse\|grok-bot\|dot [--copy-token]` | Copy a connector prompt after a connected tunnl.gg tunnel, or explicitly copy the Bearer token from Keychain. |
| `credentials --home DIR --app APP status` | Check local token custody and its policy digest. Does not prove agent use. |
| `credentials --home DIR --app APP import --token-file PATH` | Recover an existing matching token from a private file. Keeps the policy unchanged. |
| `credentials --home DIR --app APP reissue --token-file PATH [--use-stored-token]` | Explicit token repair. Save a private repair token and change only its policy digest. |
| `credentials --home DIR --app APP export --token-file PATH [--format token\|authorization-header]` | Create a private credential file for an explicit client reference. |
| `init --reserve-address --home DIR` | Reserve a [hosted HTTPS address](orca.md#reserve-a-hosted-address) through browser email verification. |
| `init --orca --orca-peer ID --home DIR` | Set up one [Orca relay](orca.md#connect-a-peer) and check its configured transport. |
| `hosted-status --home DIR` | Read the [status of the saved hosted registration](troubleshooting.md#check-a-hosted-address). |
| `dot-tunnel-status --home DIR` | Show the local Dot tunnel state. |
| `quickstart --home DIR` | Stage Instinct in a new local-only demo home. The command prints the loopback URL, the token file path, and how to start the hub. Use a new directory. |
| `health --home DIR` | Check whether the supervised loopback hub answers. |
| `doctor [--home DIR] [--profiles-file PATH] [--probe-public]` | Report hub, private MCP socket, queue backlog, stored mail, tunnel and saved registration as JSON. Exit 0 if the checks pass. Add `--profiles-file` when the hub uses a [profile manifest](#select-existing-hub-profiles). Add `--probe-public` to check configured public routes. |
| `migrate-names --home DIR [--reverse] [--apply]` | List the changes that move a stopped home to the current names, or back. Add `--apply` to make them. [Details](#move-a-home-to-the-current-names). |
| `dlq-inspect --queue PATH --id ID` | Inspect one quarantined request without writing. See [dead-letter inspection](#dead-letter-inspection). |
| `trace [--home DIR \| --queue PATH] --id ID` | Trace one message ID's lease attempts, ACK state, and linked replies without reading message bodies. |
| `relay-wait [--home DIR \| --queue PATH] --original-id ID [--timeout-secs N] [--orca-question-id QID] [--orca-bin PATH]` | Check now or wait for a linked reply. Exit 0 when answered, 2 when pending, or 1 on error. With a question ID, deliver the reply to Orca. |
| `relay-drain [--home DIR] [--confirm-undelivered ID]` | Wake bots for linked answers and verify delivered replies. [Pending replies](troubleshooting.md#check-a-pending-orca-reply). |
| `relay-accept --home DIR --question-id ID` | Legacy status check. Authenticates the bot chat and posts nothing. |
| `relay-complete --home DIR --question-id ID` | Finish one ready Orca question from its bot chat: post the exact linked answer natively under that chat's identity. |

### Lower level

| Command | What it does |
| --- | --- |
| `serve-hub --queue DB --port N --profiles-file PATH --continuous` | Serve the selected profiles on loopback. See [select existing hub profiles](#select-existing-hub-profiles). |
| `serve-hub --mailbox-home DIR --port N [--seconds N]` | Serve only the isolated mailboxes staged by `init <agent>`. See [local mailbox setup](#stage-local-mailboxes). |
| `muse-prepare` / `grok-prepare` / `dot-prepare --queue DB --auth-policy P` | Prepare adapter storage in an existing queue. |
| `codex-prepare --queue DB --auth-policy P --registration R` | Prepare storage for the Codex Events route ([architecture](architecture.md#codex-mcp-and-events)). |
| `muse-check --queue DB --auth-policy P` | Check that Muse storage is prepared. |
| `codex-queue --id ID --sender S claim\|complete` | Historical app relay seam. The native local worker uses `/receiver`. |

The optional generic `/mcp` route requires a JSON object for tool arguments. Use named arguments, not a positional array.

Pass `--db` to `codex-queue` to select its queue database.

Use a file path for `--db` and `--queue`. The queue library rejects SQLite
URIs that start with `file:`. To open a file named `file:name`, use `./file:name`.

### Replacements for retired CLI commands

Use a Bearer token for a profile or API that already allows the operation.

| Old command | Use instead |
| --- | --- |
| `send` | Call `p-999k_send` on the sender's MCP profile with `recipient`, `body`, and `idempotency_key`. Keep the same key on retry. If the generic API is already enabled with `--auth-policy`, scripts can use `POST /messages/send` with `sender`, `recipient`, and `body`. |
| `reply` to an unclaimed request | Call `p-999k_reply` on the recipient's MCP profile with `message_id` and `body`. It stores the linked reply and ACKs the original in one transaction. |
| `reply --receipt` for a leased request | Keep the worker's authenticated [`/receiver` completion path](#local-codex-receiver). `p-999k_reply` does not accept a receipt or replace leased completion. |

### Hosted registration preflight

`999k-registration preflight --home <home>` checks the registration service home and its `settings.json` file. This read-only check prints a redacted report. For a valid `enrollments.sqlite3` database in rollback journal mode, the report includes total, active, pending, and revoked enrollment counts.

For selectable hosted Dot setup, protect the installation hostnames and the Dot route with your Cloudflare Access application. Include `/dot/mcp` in `selectable_mcp_paths` and set `dot_oauth` in the registration service's private `settings.json` to that application's `issuer` and `audience`. Use the team's HTTPS origin and the application's 64-character hexadecimal audience. Use this shared setting only for installation routes protected by that application. The service checks and returns the binding when you select Dot. Older Unix installations with a fixed Dot-only route can also receive this binding. An installation protected by the shared app can have no per-installation Access app ID. Remove `/dot/mcp` from `selectable_mcp_paths` to withdraw that route on the next successful setup for each installation.

Selecting a peer changes that peer's tunnel routes. For example, Cue setup preserves the current Dot route and its OAuth discovery route. It does not query the Dot Access app. Dot setup checks the Dot binding. The hub still checks the signed Cloudflare Access assertion on hosted Dot MCP calls.

If an existing installation loses the response to a tunnel update, you can continue setting up another peer. The registrar reads the tunnel to see which changes took effect. Select the original peer again to apply a change that did not reach the tunnel.

Removing a managed peer on the Mac stops serving its routes. The connector
keeps serving the other active peers approved for that address. Removing
the last hosted peer stops the connector. Local-only peers keep running.

After confirmed removal of a hosted address, an operator can reopen verification
with `999k-registration --home <home> --reissue <installation-id>`. Run
`999k init --reserve-address` on the original home within 24 hours. Verify
the email again. The service checks the one-address limit and capacity before
issuing a tunnel. Repeat hosted setup for each peer you want to attach.
The original installation ID and Unix origin stay pinned.

Removing a peer from the operator's allowlist withdraws its routes on the next successful setup for each installation. To restore the peer, allow it again and run setup for that peer. Selecting another peer leaves it withdrawn.

Mac clients from 0.3.8 through 0.3.10 send their entire saved selection on every setup. If a pending Dot route stays inactive while Muse succeeds at the registrar, these clients reject the partial result and keep sending all three routes. Upgrade the Mac client, keep the existing hub home, and run setup for Muse again. Run hosted Dot setup separately when Dot is allowed. For a completed Dot enrollment, a cumulative retry returns the last verified binding. If an older registrar recorded a pending Dot request without its binding, repeating that request checks the current binding again. Other peers can finish setup while Dot is pending.

An explicit hosted Dot setup with `--orca-reserve-address` checks the registration provider again, even when the Mac has a cached binding. If the operator has withdrawn Dot, restore it to the allowlist before repeating setup. `hosted-status` reports the address reservation. Check each peer's connection separately.

Existing installations with published routes keep their bound loopback port when the operator changes the default. This applies to both selectable and fixed routes. If the registrar cannot read or recognize the existing configuration, it leaves it in place and returns a retryable error. Clients through 0.3.11 reject a response that withdraws a previously confirmed route. Upgrade the client to apply a withdrawal.

Before creating a Cloudflare DNS record, the registration service checks the zone record count. If the count is unavailable or reaches the default limit of 200 (`DEFAULT_MAX_DNS_RECORDS`), the service refuses to create the record. It reuses a matching record it already owns, even at the limit.

## Orca setup commands

Use these commands from a local Orca terminal. If your CLI has no bundled
registration URL, set `P999K_REGISTRATION_URL` to the HTTPS origin your
operator provides. For a custom hub, use the same absolute home and sender
credential each time. Use relay tool paths without spaces or shell
metacharacters.

| Command or option | Purpose |
| --- | --- |
| `999k init --orca` | List the local sender's authorized peers. |
| `999k init --orca --orca-peer ID` | Set up one relay. Use `dot`, `muse`, `grok-bot`, `cue`, or `instinct`. |
| `--orca-reserve-address` | Request hosted setup for the selected pairing peer. An existing address-first reservation can supply the route during normal peer setup. |
| `--orca-remote-bearer-file PATH` | Read a separate private Bearer for the remote MCP check. |
| `--orca-proof-original ID` | Check for a linked reply without sending another request. [Check a pending reply](troubleshooting.md#check-a-pending-orca-reply) |

For a custom hub, use the [relay account](orca.md#local-sender-accounts) and its private file.

```sh
"$P999K_BIN" init --orca --orca-peer muse --home /absolute/path/to/hub-home \
	--orca-sender orca-relay --orca-bearer-file /absolute/path/to/private-bearer-file
```

## Select existing hub profiles

By default, `run --home DIR` uses the conventional policy files in the Cloud home. To choose profiles with specific routes and policy files, pass `--profiles-file PATH`. Use absolute paths for PATH and the Cloud home. The manifest must be an owner-private regular file (mode 600 or 400, for example). It shares the 16 KiB size limit used for private policies and registration.

```json
{
  "profiles": [
    {"adapter":"muse","route":"/team-muse/mcp","policy":"/absolute/path/to/approved-policy.json"},
    {"adapter":"grok-bot","route":"/grok/mcp","policy":"999k-cloud-grok-bot-policy.json","wake_files_dir":"/absolute/private/wake-files"},
    {"adapter":"codex-local","route":"/receiver","policy":"999k-cloud-codex-local-policy.json"}
  ]
}
```

Valid adapter IDs are `muse`, `dot`, `grok-bot`, `codex-cloud`, `codex-local`, `cue`, `instinct`, `project-cli`, and `orca-relay`. Use one entry per adapter, one route per entry, and a distinct private policy file. In `policy`, use a filename at the top of the Cloud home or the absolute path to an existing file, including one outside the Cloud home. Relative subpaths and `.` or `..` path segments are not allowed. The policy file and its containing directory must be owner-private and must not be symlinks. An MCP route can use a lowercase slug in `/<slug>/mcp`. The native receiver keeps `/receiver`. A route reserved for another adapter cannot be reused.

The `project-cli` and `orca-relay` profiles require a manifest and the
private Unix socket. Use `/project-cli/mcp` and `/orca-relay/mcp` for the
built-in clients. The HTTP listener does not expose these profiles, even
under a custom route. Peers can reply to their requests. They cannot start
new conversations with these two accounts.

For a foreground hub, use one registration row and a separate shared
mailbox policy for each sender. Keep each principal ID and mailbox name
equal. Provide separate owner-private files named
`999k-cloud-project-cli-token` and `999k-cloud-orca-relay-token` in the home.
Managed setup records the private paths for you. Never reuse a credential
across profiles.

The hub uses each mounted route exactly as written. The manifest mounts only the listed profiles. A renamed route does not leave an alias at the default route. A missing or invalid policy stops startup instead of falling back to a conventional file. The running supervisor pins the manifest contents when it starts. Restart the supervisor to apply a deliberate change. Use the existing Bearer policy and registration rules. The file cannot set credentials, grant access, add a new adapter, or start the hub by itself.

Only the selected Grok Bot profile can set optional `wake_files_dir`. Use an absolute, owner-private directory with no symlink at that path. It must contain regular, owner-owned `grok-webhook-url` and `grok-webhook-auth` files with mode 600, one hard link each, and no more than 4 KiB each. Do not put either value in the manifest. Startup rejects an invalid source or a `grok-webhook-keychain` marker in the Cloud home. It does not fall back. The notifier reopens the selected files for each send. The queue, wake status, state, and lock stay in the Cloud home. Omit the field to keep conventional Keychain or home-file discovery.

Give the same absolute path to `999k doctor --home DIR --profiles-file PATH`. Its [storage checks](troubleshooting.md#read-the-storage-checks) then use the mounted profiles. The other parts of the report do not use the manifest.

The low-level `serve-hub` command can also take `--profiles-file PATH` with the absolute queue path. Do not combine it with explicit per-profile policy or registration flags. Setup and credential commands still use conventional filenames. Set a remapped connector route manually after checking it with its own bearer.

## Manage built-in profiles

Install the release executable at a stable absolute path outside the checkout and temporary directories.
See [Build the CLI from source](quickstart.md#1-install-the-cli) for an owner-private install path.
Use `init --home DIR` to prepare an absolute owner-private home for a new installation.
Use `init NAME --home DIR` to stage a profile in that home.
Run the installed executable with `init NAME --home DIR --apply` to start or reload the managed hub.
Apply checks authenticated route readiness. The two local sender profiles use the private socket.
Set `--port` at first staging to select a port other than 54843.

Each macOS login uses one managed home and one fixed pair of labels, `p-999k.hub` and `p-999k.email-relay`.
A home from 0.3.18 or earlier keeps `pigeonmq.hub` and `pigeonmq.email-relay`.
The hub binds only to loopback. Apply and remove all profiles for that login against the same home.

For managed Orca setup, Cue and Instinct require `--orca-email-recipient <EMAIL>` for arrival notifications unless the profile already has a saved recipient. The hosted Worker advertises its built-in notifier at registration. It sends only the recipient and message ID and currently accepts addresses at `@bot.cue.im` and `@mail.instinct.com`. With the standalone Rust registrar or your own domain, supply `--orca-relay-command <PATH>` with the path to the approved private mail relay. Pass `--orca-manual-wake` for manual pull. Repeating managed setup with this flag removes only the selected peer's saved arrival email. If cleanup stops, repeat the same command. In `999k doctor` output, `peers.email_wake.unconfigured_peers` lists active Cue or Instinct profiles missing a recipient or delivery provider.

To switch from hosted notifications to a local relay, select manual wake for
each active email peer first. Then configure the relay and add the recipients
again. If the relay executable disappears, restore the owner-private executable
at its saved path. Other peers can still connect or switch to manual pickup.

Cue and Instinct can stage a protected Bearer on a new installation.
Dot, Codex Cloud, Muse, and Grok Bot need a prepared connector policy and registration.
Use the existing adapter setup and the exact active manifest with `--profiles-file PATH` when applicable.
Named init reuses the selected policy and credential for an already configured binding.
Review a settings conflict before applying.

An older queue without the generation catalog supports read-only recognition of compatible existing profiles.
It rejects activation or removal through the managed commands.
Existing connector setup and the existing supervisor remain appropriate for that queue.

Use `remove NAME --home DIR` to preview a managed removal.
Add `--apply` to revoke the registration and retire its generation. Queue rows remain stored.
To reconnect the same name, stage with `init` and apply the staged Bearer.
Reconfigure the app with the new Bearer. Earlier messages remain outside the replacement mailbox.

### Opt in to email arrivals

For Cue, supply its approved address with `--email-recipient` when staging automatic notifications. The observed Cue exchange used a manual ID-only email. Instinct’s verified arrival used a manual iMessage in its existing conversation. The CLI also supports an explicitly configured Instinct email address.
On first self-hosted email setup pass `--relay-command` with an absolute path to an owner-private executable.
The command receives two arguments, the email destination and the 999K message ID.
Use an absolute interpreter path in scripts and absolute paths to their dependencies.
The managed relay supplies a restricted system `PATH`.
Configure the command using your existing provider login and use the ID as its idempotency key.
The provider must suppress repeat sends for at least 24 hours.

The CLI stores the provider's notification capability in `hosted-connection.json`.
For a custom Worker that predates this field, update the Worker and repeat
address reservation on the same home. Older enrollments at the bundled
provider can still use its email relay.

The managed hosted job runs `999k notify-arrivals --hosted-enrollment <PATH>` with the private enrollment file and recipient map. A self-hosted job uses `--command <PATH>` instead.

Email membership is stored in an owner-private configuration file.
The `p-999k.email-relay` service is created for the first selected mailbox.
Adding or removing an email mailbox while another remains preserves the same plist and running relay.
Removing the final email mailbox stops and removes the relay job. The hub plist remains.
At login the hub can run with an empty route set until a profile is applied.
Email sends start at the recorded activation boundary.

## Stage local mailboxes

Use a new owner-private home for synthetic data. 999K creates the home if its parent exists. Use an absolute path.

```sh
999k init synthetic-pull --home "$TEST_HOME"
999k init vooy --home "$TEST_HOME"
999k serve-hub --mailbox-home "$TEST_HOME" --port 54925 --seconds 60
```

Each init prints JSON with `mailbox`, `route`, `token_file`, `created`, `runtime`, and `remote_verified`. It reports the token file path, not the token. The token file has mode 0600. Running init again checks the existing configuration and token without replacing them. Keep this home and its tokens out of Git.

The same binary serves any valid staged name through the official Rust MCP SDK (rmcp). For a local test, use POST with `Content-Type: application/json` and `Accept: application/json, text/event-stream` on the exact route printed by init. Each mailbox has its own policy and registration and registers no peers. A token for one route cannot access the other. To stage from triage, save a [valid local record](architecture.md#triage-file-to-init) as `$TEST_HOME/triage/<agent>.json` before init. The record selects read, wait, or both. Without a record, a new mailbox offers both. Do not use the checked-in Vooy candidate as a local record: it describes an unverified remote app.

This command does not connect the real Vooy app, configure a connector, or start a tunnel. Do not forward this test listener through a tunnel. The normal runner does not load these routes. Start a new bounded listener to apply new registrations.

### Replace a dedicated local mailbox

Run these commands against the same dedicated home:

```sh
999k remove my-agent --home "$MAILBOX_HOME"
999k init my-agent --home "$MAILBOX_HOME"
999k init my-agent --home "$MAILBOX_HOME" --apply
```

Removal revokes the existing binding and preserves its queue records.
The next `init` stages a new Bearer and storage identity for the same route.
The staged replacement stays inactive until `--apply`. Repeat `init` to reuse the staged credential.
Restart a dedicated listener to mount the active replacement.
Use the new protected Bearer. The retired listener binding rejects requests.
These commands apply to dedicated local mailboxes. Built-in cloud profiles use their own setup and deployment procedures.

New queues include the generation catalog and use schema 5 by default.
A new queue that uses the old naming scheme starts at schema 4 for compatibility.
Existing schema 4 queues keep that version until you [migrate the home](#move-a-home-to-the-current-names).
A legacy queue without that catalog can continue serving existing bindings.
Removal and same-name replacement fail closed on that queue.
Use a generation-aware build for every process serving a queue with replaced mailboxes.

## Dot and Codex Cloud through direct OAuth

For hosted Dot, choose an email address where you can receive a login code.
Replace `<EMAIL>` with that address.

```sh
999k init --orca --orca-peer dot --orca-reserve-address --orca-dot-email <EMAIL>
```

You can omit `--orca-dot-email` if `cloudflare-access.json` already has the
correct address. Use the same address on the login page that ChatGPT opens.
Each hub checks its owner's email even when Macs share an Access application.

The registration provider must support hosted Dot OAuth. Setup saves the
binding in `cloudflare-access.json` with mode `0600`. It adds the Dot URL to
`orca-ingress.json`. The managed hub reloads when its Access or Events settings
change. If setup stops partway through, repeat the same Dot command.
An existing Codex binding requires the same issuer and owner email and a
distinct audience.

Hosted Dot setup enables Events for `connectors.api.openai.com` when it finds
`999k-dot-resolve` beside the CLI or on PATH. Existing Events settings take
precedence. If the resolver is missing, install it and repeat hosted setup.

For direct OAuth on your own domain, use a dedicated Cloudflare Access
application for each Dot or Codex Cloud path. Enable Managed
OAuth and allow only the intended account and the OpenAI redirect URIs for
that connection (for ChatGPT connectors, allow `https://chatgpt.com/connector/oauth/*`
and `https://chatgpt.com/connector_platform_oauth_redirect`). Cloudflare handles the sign-in and sends a signed assertion to
the hub. Use separate Access application audience tags for Dot and Codex Cloud.

Add `cloudflare-access.json` to the private 999K hub home. Set the file mode
to `0600`. Set only the bindings that you use.

```json
{
  "issuer": "https://example-team.cloudflareaccess.com",
  "email": "owner@example.com",
  "dot": {"audience": "<dot-app-audience>", "bearer_file": "dot-mailbox.key"},
  "codex": {"audience": "<codex-app-audience>", "bearer_file": "codex-mailbox.key"}
}
```

Use your Cloudflare Access team URL as the issuer. Each `bearer_file` is
the private token file for one mailbox. A file may include the `Bearer `
prefix. The hub verifies the signed Access assertion, then uses the matching
mailbox credential. Cloudflare Access serves the OAuth discovery response.

For Dot in Orca, set `dot` in the hub's private `orca-ingress.json` to the
protected HTTPS `/dot/mcp` URL. Restart the hub after changing the Access
binding. Run `999k init --orca --orca-peer dot` and wait for
`OAuth discovery ready`. Add the endpoint as a private MCP app in ChatGPT.
Review [what OAuth uses](#oauth-sign-in-and-message-data), then approve the
connection. [Verify the first reply](orca.md#verify-the-first-reply)

### If no code arrives

For hosted Dot, Cloudflare sends a code to the address you enter.
Your own domain may use a different login method.

1. Check the address for typing errors.
2. Check your spam folder.
3. Compare the address with `email` in your private `cloudflare-access.json`.
   The file is in your [999K home](#configuration), usually `~/.999k`.
4. Cloudflare can say it sent a code even if the access policy blocks the
   address. For your own domain, check the Allow policy. For hosted Dot,
   [report the problem](https://github.com/lazy9sascha/p-999k/issues/new/choose).

### Change the Dot login email

If you sign in with a different address, 999K refuses the connection with
`403`. Sign in again with the saved address. To use a new address, check
whether `cloudflare-access.json` also has a `codex` entry. Dot and Codex
share the same `email` value.

- **Hosted Dot with Codex** requires the saved address. Setup refuses to
  change it. If you cannot access that inbox, stop and contact the hub owner.
- **Hosted Dot without Codex** lets you change the address. Replace
  `<EMAIL>` with the new address. Use the same `--home` as before if you
  specified one.

  ```sh
  999k init --orca --orca-peer dot --orca-dot-email <EMAIL>
  ```

- **Your own domain** ignores `--orca-dot-email`. Before you change
  `email`, check that the new address is correct for every binding in the file.
  Update the Allow policy for each affected application. Edit `email` in
  `cloudflare-access.json` and keep the file private (mode `0600`).
  Restart the hub.

Connect again in ChatGPT with the new address.

### OAuth sign-in and message data

Cloudflare Access handles sign-in and sends a signed assertion with your
email address and account identifier to 999K. The hub checks the assertion
in memory for each request and compares the email with the allowed address
in your private hub configuration. Cloudflare records sign-in attempts,
including the time, account, and access decision.
[Cloudflare Access authentication logs](https://developers.cloudflare.com/cloudflare-one/insights/logs/dashboard-logs/access-authentication-logs/)

Approval grants the app access to its configured 999K mailbox. The hub
stores mailbox messages on your Mac and delivers them to the connected app.
The public HTTPS endpoint can read message text and authentication headers
in transit. [HTTPS and TLS termination](tunnels.md#use-your-own-https-origin)

## Dot through a private Secure MCP Tunnel

Use this procedure for a private Dot app with a dedicated tunnel. For a
direct HTTPS connection, follow [Dot OAuth setup](#dot-and-codex-cloud-through-direct-oauth).
This procedure requires a prepared queue, an active `dot` registration, and a matching Dot policy.
Keep the policy and both credentials outside Git. Use owner-only directories and mode 600 credential files.

1. Prepare the Dot storage with `999k dot-prepare --queue "$QUEUE" --auth-policy "$DOT_POLICY"`.
2. Use the existing hub if it serves the Dot route. For a dedicated listener, set `PROFILES_FILE` to the absolute path of a private Dot-only [profile manifest](#select-existing-hub-profiles).
   Use adapter `dot`, route `/dot/mcp`, and the absolute `DOT_POLICY` path in its `policy` field.

```sh
999k serve-hub --queue "$QUEUE" --profiles-file "$PROFILES_FILE" \
  --port "$DOT_PORT" --continuous
```

3. In the intended personal workspace, create or select the Dot tunnel and obtain a restricted runtime key with tunnel use permission. Save the key privately on the Mac. Start the official tunnel client using the tunnel ID and key file.

```sh
tunnel-client run \
  --control-plane.tunnel-id "$DOT_TUNNEL_ID" \
  --control-plane.api-key "file:$RUNTIME_KEY_FILE" \
  --mcp.server-url "http://127.0.0.1:$DOT_PORT/dot/mcp" \
  --mcp.extra-headers "Authorization: file:$DOT_HEADER_FILE" \
  --mcp.discovery-extra-headers "Authorization: file:$DOT_HEADER_FILE" \
  --mcp.oauth-discovery disabled \
  --health.listen-addr 127.0.0.1:0 \
  --health.url-file "$HEALTH_URL_FILE"
```

Use absolute file paths. The header file contains the complete `Bearer TOKEN` value.
The runtime key authenticates the tunnel client, not the Dot mailbox.
The Dot header authenticates discovery, tool calls, and Events at the hub.
The route uses rmcp Streamable HTTP. Clients must send `Accept: application/json, text/event-stream` and use string or signed 64-bit integer request IDs.
These commands remain active. They do not install automatic startup after a restart.

4. Check the tunnel readiness endpoint. Local readiness alone does not prove access from ChatGPT.
5. Open the private custom MCP form in the intended personal ChatGPT account.
6. Select **Tunnel**. Enter the approved tunnel ID.
7. Select **None** only for this private connection with the enforced upstream Bearer header.
8. Accept the authorized risk notice. Create the plugin. Connect the plugin to the personal account.
9. Check that ChatGPT lists the plugin as installed.
10. Use the new plugin from the intended Dot to call `p-999k_recipients`.

**None** removes additional OAuth at the ChatGPT layer. It does not remove hub authentication.
Each authorized caller through this tunnel uses the Dot identity. Do not share this connection with another agent identity.
Do not publish the plugin or grant another workspace access without separate approval.

Record local readiness, installation, and the actual Dot call as separate results.
A successful `p-999k_recipients` call confirms authenticated recipient discovery. Verify message delivery and Events separately.
A recipient status of `unknown` does not mean that the tunnel failed.
Codex Cloud Events and a shared tunnel need separate configuration and acceptance.

See the official [tunnel configuration](https://github.com/openai/tunnel-client/blob/master/docs/configuration.md)
and [ChatGPT connection guide](https://developers.openai.com/plugins/deploy/connect-chatgpt).

### Optional local arrival notifier

Run `999k notify-arrivals` as a separate service to notify selected registered mailboxes.
It uses the existing queue in read-only mode. First start records the current sequence.
Later sweeps observe new eligible ordinary messages and linked terminal replies.

Set `--queue`, `--registration`, `--state`, and `--command` to absolute paths.
Set `--mailbox` once per selected mailbox. Use an owner-private directory for the notifier state.
The command receives two arguments in order: the mailbox and message ID.
Keep the command owner-private and executable. Use the message ID as the recipient provider's idempotency key.
The provider must suppress repeat sends for at least 24 hours.
The notifier retries an uncertain delivery for up to 20 hours and reports expired reservations.
Set `--interval-secs` for a long-running local service.

### Optional Dot mailbox Events

The Dot profile can send signed callbacks for ordinary messages and linked terminal replies.
It delivers eligible messages that arrived after the subscription became active.
Callbacks carry identifiers only. Read the message through the authenticated mailbox.
The Dot profile disables this feature when its protected policy has no `events` field.
It uses the existing `/dot/mcp` route, queue, subscriptions, and durable outbox.
It does not use a scheduled mailbox check in ChatGPT.

First check for a supported platform subscription procedure for the installed private app.
Get the callback host from that procedure or its official documentation. Do not guess the host.
Plugin refresh alone does not prove platform support or a callable Dot conversation.

Add these settings only after approval for callback delivery:

```json
"events": {
  "callback_hosts": ["<authorized-platform-callback-host>"],
  "resolver": "/absolute/path/to/999k-dot-resolve"
}
```

Preserve an immutable tested binary and a working rollback binary before maintenance.
Do not use a build directory as the installed binary location.

1. Stop only the dedicated Dot listener during an approved maintenance interval.
2. Run `dot-prepare` with the same queue and protected Dot policy.
3. Start the updated Dot listener with its existing transport and Bearer authentication.
4. Refresh the installed plugin discovery in the intended account.
5. Bind a platform subscription to the intended Dot conversation with recipient `dot`.
6. Check a separately authorized reply through that conversation.

Discovery advertises `events/list`, `events/subscribe`, and `events/unsubscribe` through MCP Events.
A Dot Watch with omitted or null `ttlMs` has no expiry. An explicit duration is capped at one hour.
The subscription owner is the authenticated Dot principal. A caller cannot select another recipient.
The worker checks current registration and policy before subscription changes and callback delivery.
It uses the Dot instance lock. Codex keeps its separate policy and lock.

Callbacks contain message identifiers. Linked terminal callbacks also include `in_reply_to` and `terminal: true`.
The first successful subscription excludes messages that already exist in the queue.
The server stores the queue sequence boundary in the same transaction as the grant.
Active refresh and restart preserve that boundary. The caller cannot request replay or select a cutoff.
A subscription after expiry or unsubscribe starts with a new boundary.
Old replies remain available through the mailbox. The worker does not acknowledge them.
A different callback URL creates a different subscription with a new boundary.
Delivery success changes only the durable outbox. It does not acknowledge or reply to the message.
The Dot must read the message through its authenticated mailbox before reporting the result.
The Dot must not answer a terminal reply as a new request.

Offline tests prove discovery, authentication, recipient isolation, signed metadata, and persistence after restart.
They do not prove installation, a live Dot subscription, or a platform wake.
Separate live checks covered terminal-reply Events and exact authenticated reads without polling ([DOT-03](research.md#dot-03-standalone-terminal-reply-events)).

## Codex Cloud operation

Choose mailbox-only operation or Events when you first prepare the profile.
Mailbox-only setup does not start a model or require Events storage:

```sh
999k setup-codex --home "$CLOUD_HOME" --peer my-peer
```

For Events, supply the authorized callback host and the installed resolver's absolute path:

```sh
999k setup-codex --home "$CLOUD_HOME" --peer my-peer \
  --callback-host '<authorized-callback-host>' \
  --resolver /absolute/path/to/999k-dot-resolve
```

Repeat `--callback-host` for each authorized host. Never accept a host from an untrusted message.
Setup prepares storage explicitly. The listener never creates or migrates it.
Existing policy grants remain unchanged. Review conflicts rather than overwrite an existing profile.
The Codex MCP `send` operation uses active registration to select recipients. Setup leaves `send_to` empty because it configures Codex MCP, not the generic routes.

Use the existing hub if it serves the Codex route. If you add this profile to a shared hub, load it with the hub's existing startup configuration.
The Secure MCP Tunnel client connects to the loopback route. It needs no public hub URL.
Ignore `run_command` and `run_arguments` in older Codex connector drafts. The hub operator selects the startup settings.

For a new, dedicated private hub, save this [profile manifest](#select-existing-hub-profiles) as a mode-600 file in the private home:

```json
{"profiles":[{"adapter":"codex-cloud","route":"/codex/mcp","policy":"999k-cloud-codex-policy.json"}]}
```

Start one listener for that home. This example uses port 54843 and the filename `codex-profiles.json`:

```sh
999k serve-hub --queue "$CLOUD_HOME/999k-cloud-queue.sqlite3" \
  --profiles-file "$CLOUD_HOME/codex-profiles.json" --port 54843 --continuous
```

Use the listener's actual port and route in the tunnel client settings below.

Export the [protected Bearer header](#credential-custody-and-handoff) for `codex-cloud`.
Configure the official tunnel runtime with these installed CLI settings:

| Setting | Value |
| --- | --- |
| `--mcp.server-url` | `http://127.0.0.1:54843/codex/mcp` |
| `--mcp.extra-headers` | `Authorization: file:/absolute/private/path/999k-cloud-codex-header` |
| `--mcp.discovery-extra-headers` | The same header file reference |
| `--control-plane.tunnel-id` | The authorized existing tunnel ID |
| `--control-plane.api-key` | A separate runtime-key reference, such as `file:/absolute/private/path/runtime-key` |

Use the official tunnel-client runtime manager for its process lifecycle.
Check its process, local readiness, and control-plane polling separately. Local hub readiness establishes none of these.
Use your existing OS supervisor for unattended hub startup.

For automatic Events delivery, bind an authorized platform subscription to the intended callable Work Cloud conversation.
Use web Work or an app-created desktop Work conversation with Cloud selected. Codex Local is a different receiver.
Check the exact native event subscription for that conversation. A conversation ID alone does not establish the target or create a subscription.
Check arrival, authenticated read, final linked reply, and original ACK through that conversation.
A tool list or successful callback alone does not establish the full exchange.
Both Work Cloud surfaces completed automatic event runs and linked replies in [CODEX-08](research.md#codex-08-work-cloud-events-on-this-hub).
Native desktop UI clicks and unattended restart recovery were not tested.

## Local Codex receiver

Keep `codex-local` separate from the Cloud mailbox `codex-cloud`.

### Choose a local Codex session from Dot

Give each local session its own receiver token and mailbox, such as `codex-local1` or `codex-local2`.
Register each mailbox and grant its worker `receive` and `reply` for that mailbox. The workers share the hub's `/receiver` route.

In Dot, pass the session's exact mailbox name as `recipient` to `p-999k_send`. If you need the name, look it up with `p-999k_recipients`.
A mailbox can appear in the list while its worker is offline.

### Configure the receiver

The local worker uses the common receiver API. It does not open the queue or run a Cloud conversation.

Select the `codex-local` adapter at `/receiver` in the [profile manifest](#select-existing-hub-profiles). Use the central registration or set the manifest's `registration` path.
The private receiver policy uses a `principals` array with `receive` and `reply` operations and the `codex-local` mailbox.
Register `codex-local` and its allowed peers in the supplied registration file. Keep token files private, outside Git.

The foreground binary requires `--state`, `--token-file`, and `--binding`:

```sh
999k-codex-receiver --state /private/path/receiver-state \
  --hub-port 54843 --token-file /private/path/receiver-token \
  --binding /private/path/codex-binding.json
```

The worker and hub default to port 54843. Pass `--hub-port` if the hub uses another port.
Without `--run`, it checks the protected binding only. It does not contact the hub or native endpoint.
A `configuration_valid` result does not establish token validity, native readiness, or a message exchange.

The private binding JSON contains `thread_id`, `endpoint`, `cwd`, and `registration`.
The three paths must be absolute. The thread must be the approved existing local owner.
Any active registered peer may send. The legacy `approved_inputs` field no longer restricts request bodies.

| Flag | Behavior |
| --- | --- |
| `--run` | Execute one request through the bound native thread. |
| `--run --serve` | Keep the foreground worker active for successive requests. |
| `--attach-saved` | With `--run`, explicitly attach the same saved thread ID. |
| `--codex-bin PATH` | Select the Codex CLI used for daemon recovery in serve mode. Defaults to `~/.local/bin/codex`. |
| `--set-unattended` | Separate setup action. Sets approval policy to `never` and a workspace-write sandbox limited to the bound directory, with network access disabled. Excludes `--run`. |

The worker checks the native binding before claiming. It renews leases during long turns.
Serve mode waits through temporary hub transport failures when no native input is pending.
It has no fixed turn-duration limit. Lease, binding, and authorization checks remain active.
Saved uncertain work requires reconciliation. It does not automatically submit that input again.
Reconciliation saves its history cursor between passes and restarts. Older work cannot fall permanently outside a fixed history window.
The command does not install a background service. Synthetic receiver fixtures do not establish native or Cloud acceptance.

## Inbound A2A on the loopback hub

To accept text tasks, run `999k serve-hub` with `--a2a-auth-policy PATH`,
`--a2a-inbound-mailbox MAILBOX` and `--a2a-public-url https://agent.example.com/a2a`.
Use `--auth-policy PATH` to also mount the generic API. A2A uses that policy when its own policy is omitted.
The A2A flags enable the public Agent Card at `GET /.well-known/agent-card.json`
and the Bearer-authenticated JSON-RPC endpoint at `POST /a2a`. Both routes are
off by default. Grant the caller `send` and include the target in `send_to` for `SendMessage`. Grant `read` to poll its own tasks. The card advertises the JSON-RPC endpoint in `supportedInterfaces`. For local connections, the advertised URL may use HTTP on 127.0.0.1 or [::1]. New tasks start in `TASK_STATE_SUBMITTED`. Polling with `GetTask` returns `TASK_STATE_COMPLETED` once a linked reply exists and the original request is acknowledged. It returns `TASK_STATE_FAILED` when the
request reaches the dead-letter queue without a reply.

## A2A receiver

The foreground receiver forwards queued text from a mailbox to one
configured [A2A 1.0 JSON-RPC agent](https://a2a-protocol.org/latest/specification/#9-json-rpc-protocol-binding).

Use the Agent Card to find the agent's JSON-RPC URL and authentication
requirements. At `/.well-known/agent-card.json`, discovery selects the A2A 1.0 JSONRPC entry in `supportedInterfaces`. The receiver uses `SendMessage` or, with streaming enabled, `SendStreamingMessage`. It polls pending tasks with `GetTask` and extracts the reply on `TASK_STATE_COMPLETED`. It accepts an
endpoint with no authentication or with a Bearer token you provide. Choose
an agent that completes from one text request with either a text message or
a task that returns text.

The receiver skips queued requests from inactive senders and leaves them
unclaimed. If the first claim response is lost before work begins, the same
binding can start the task after the lease expires. For a stream, the receiver
saves the first task ID before the stream closes. It uses `GetTask` after
interruption. If submission is uncertain and no task ID was saved, reconcile
the original request before sending more work.

Install the [0.3.0 CLI](quickstart.md#1-install-the-cli).

1. Register `a2a` and the Orca sender in the hub registration. Add `a2a` to
   the sender's `send_to` list.
2. Mount `/receiver` using the `codex-local` adapter in your private profile
   manifest. Give the worker's token `receive` and `reply` for `a2a`.
3. Save an owner-private binding file with mode `0600`. Use absolute paths
   for token files. Omit `agent_token_file` if the agent requires no token.
   The optional `mailbox` field defaults to `a2a`. Use 1 to 128 lowercase ASCII
   letters, digits, hyphens, or underscores. For each additional agent, register
   a distinct mailbox, grant the permissions above for that name, and run a
   receiver with its own binding file. The hub keeps their task records separate.
   Use HTTPS for remote endpoints. Local tests can use an HTTP loopback IP.
   With `agent_card_url`, the advertised endpoint must use the card's scheme, host and port.
   Discovery rejects private network addresses. Local tests can explicitly configure
   a card on `127.0.0.1` or `[::1]`.

   ```json
   {
     "endpoint": "https://agent.example.com/rpc",
     "hub_port": 54843,
     "hub_token_file": "/private/path/a2a-receiver-token",
     "agent_token_file": "/private/path/a2a-agent-token"
   }
   ```

4. Run `999k a2a-receiver --binding /private/path/a2a.json`. Pass `--once`
   to claim at most one message and wait for its result.
5. Enable the hub's [private stdio socket](#local-mcp-over-stdio). In an Orca
   workspace on the hub Mac, run:

   ```sh
   999k init --orca --orca-peer a2a --home /private/path/hub \
	   --orca-sender orca-relay --orca-bearer-file /private/path/orca-sender-token
   ```

Ask the A2A relay a question from your Orca project chat. If the A2A agent
returns a task ID, the receiver records it and polls for the answer. After a
restart, it can claim the original again once the prior lease expires and look
up the saved task. It stores the answer and acknowledges the original together.
If the send outcome is uncertain and there is no task ID to look up, the
receiver stops for reconciliation. Keep the original binding when restarting.
See [Codex paths](architecture.md#codex-paths-and-shared-operations) for shared and adapter responsibilities.

## Move a home to the current names

Releases up to 0.3.18 used other names for the files in a home, the Keychain
service, and the LaunchAgents. This release reads both sets. An upgrade changes
nothing, and the old names keep working. `999k doctor` shows `"names":{"state":"old"}`
and the command for that home. This is information and does not affect `healthy`.

The move is optional. It needs the hub to be stopped.

1. Upgrade the CLI first. Then list the changes. This writes nothing. macOS can ask
   for access to the Keychain items of this home. Select **Always Allow**.

   ```sh
   999k migrate-names --home "$CLOUD_HOME"
   ```

   `changes` shows each rename. `blocked` shows what stops the move. `not_changed`
   lists files that keep an old name and JSON files that could not be read.
   `stop_first` and `start_after` show the `launchctl` commands for this home.
   Check `changes` for personal copies of settings. Move any copies you want to
   keep unchanged outside the home and run the preview again.
2. Stop the services in `stop_first` and any other 999K command that uses this home.
   Keep them stopped until the move finishes.
3. Make the changes.

   ```sh
   999k migrate-names --home "$CLOUD_HOME" --apply
   ```

4. Run each `start_after` command. Check the hub with `999k doctor --home "$CLOUD_HOME"`.

The command makes a backup, then converts the queue, renames the Keychain items,
rewrites the paths in the JSON files of 999K, renames the files, and replaces the
LaunchAgents. It does not print, copy, or change a credential. Before the backup,
it makes a missing runner lock, lifecycle directory or lifecycle lock, so that it
can hold them. They stay in the home.

999K updates paths in its own JSON files and directories. For files you named,
it recognizes profile manifests, Bearer and connector policies, Codex and A2A
receiver bindings, and companion settings by their format. Personal copies in
these formats also get updated, even if a policy is disabled or expired.

The command reads a JSON file of up to 4 MiB. The relay journal,
`orca-ask-journal.json` at the top of the home, can be up to 8 MiB. A larger
999K file stops the move. A larger file that you named stays unchanged.

Each file must contain one JSON object. Use the required fields, types and
operation names. Write each nested entry as an object. Unknown or repeated
fields keep a file you named out of the move. If `not_changed` lists a file
that you use with 999K, update its paths yourself.

If the move stops midway, the hub and its [local mailboxes](#stage-local-mailboxes)
stay closed. Run the same command again to resume, or add `--reverse` to undo
the move. When `999k doctor` shows `"names":{"state":"migration_unfinished"}`,
it gives both commands in `resume` and `go_back`. Until one finishes, `init`,
`remove` and `serve-hub --mailbox-home` refuse to use those mailboxes.

The command changes nothing if one of these is true:

- The hub is running, or another 999K command uses the home.
- The home holds both sets of names.
- A file has an unexpected owner, mode, type, or schema version, or a JSON file that
  999K writes cannot be read.
- The volume does not have enough free space for the backup and the schema change.
- The Keychain is locked, or does not let this program use an item. With `--apply`,
  macOS never asks. Run the command without `--apply` to get the question.

To return to 0.3.18, stop the services again and run the command with `--reverse --apply`.
The home keeps its current messages, tokens, and revocations. Finish open requests to
`999k-cloud-codex` first, because 0.3.18 does not know that mailbox.

After the move:

- 0.3.18 cannot open the queue. A small guard file keeps its old name, so an old
  binary stops and does not create an empty queue. `doctor` lists other files that an
  old binary leaves in the home as `unused_old_files`. Remove them before a reversal.
- Connected apps keep working. Their tokens, addresses, and tool names do not change.
- A private supervisor plist or a script that you wrote can still hold an old path.
  Change those paths yourself.

When you no longer need 0.3.18, delete `.999k-migration/` and the guard
`pigeonmq-cloud-queue.sqlite3` from the home. Check that the hub uses
`999k-cloud-queue.sqlite3` first. You cannot reverse the move after that.

## Files in the home

| File | Created by | Purpose |
| --- | --- | --- |
| `999k-cloud-queue.sqlite3` | `init`, `setup-muse` | The queue |
| `.env` (optional) | you | Private tunnel settings. Pass `--env-file`. The runner does not search for this file. See [a private .env file](tunnels.md#use-a-private-env-file). |
| `triage/<agent>.json` | you (triage skill) | Optional local triage record. `init <agent>` reads it when present. No tokens or live hosts. |
| `local-mailboxes/` | `init <agent>` | Isolated mailbox queue (`mailboxes.sqlite3`) and per-agent directories (policy, registration, mode 0600 `bearer-token`). The normal runner does not load these. |
| `999k-cloud-registration.json` | `init`, `setup-muse`, you | Known mailboxes and revocation |
| `999k-cloud-<app>-policy.json` | `setup-muse`, you | Per-app access policy. `<app>` = `muse`, `grok-bot`, `dot` |
| `999k-cloud-codex-policy.json` | `setup-codex`, you | Codex Cloud principals and optional Events settings |
| `999k-cloud-codex-local-policy.json` | you | Local receiver principals, separate from the Cloud profile |
| `999k-cloud-<app>-settings.json` | `init`, `discover` | Connector draft: name, route, Keychain item. No secrets. |
| `999k-cloud-tunnel-ed25519` (+ `.pub`) | you (`ssh-keygen`) | SSH key for the tunnel only |
| `999k-cloud-tunnel-known_hosts` | you | Pinned, verified tunnl.gg host key |
| `999k-cloud-state.json` | `run` | Runtime state, loopback port when running, public origin when known, and failure reason |
| `999k-cloud-run.lock` | `run` | One runner per home |
| `orca-ingress.json` | you | Exact HTTPS MCP endpoints keyed by peer ID. See [switch to your own domain](orca.md#switch-to-your-own-domain). |
| `cloudflare-access.json` | you | [Signed Access assertion bindings](#dot-and-codex-cloud-through-direct-oauth) for Dot or Codex Cloud. |
| `hosted-enrollment.json` | `init --reserve-address` | Private registration state, including the installation proof and connector credential when issued. |
| `grok-webhook-url`, `grok-webhook-auth` | you | Grok Bot wake target and header |
| `grok-webhook-keychain` | `setup-grok-wake` | Selects the Keychain item. Contains no secrets. |
| `grok-wake-state.json`, `grok-wake-status.json` | hub | Wake progress (not an ACK) and visible status |

| `.999k-migration/` | `migrate-names` | Journal and backup of a home that was moved to the current names. Contains no credentials. |

Keep the entire runtime home outside Git. `.gitignore` covers standard queue, policy, token, and tunnel files, but not every wake file.

Run `health --home DIR` against a running supervisor to check the current loopback HTTP response.
It prints JSON and returns exit code 0 when ready or 1 otherwise.
The check does not open the queue, read secrets, or contact a tunnel or app.
Check `grok-wake-status.json` separately for the notifier's reported state.
Grok wake and supervisor diagnostics use JSON on stderr. Runner failures can report child exit codes, signals, or system error categories without logging child output from the Muse check or SSH. Keep CLI output and private state separate from shared logs.

On macOS, `serve-hub` disables Keychain prompts for its process before workers start.
Interactive setup and credential commands keep their existing behavior.
If Keychain access needs interaction, the Grok notifier reports `auth_blocked` with
`keychain_unavailable`. The hub continues serving mail. The notifier does not retry
that startup read. Resolve the existing item's access in macOS, then restart the hub.
The hub does not grant itself access, replace the item, or fall back to credential files.

For repeated deployments, keep the same code-signing identity and signing identifier.
Check each signed build and compare its designated requirement before replacement.
Ad-hoc signing ties the identity to one build. See [Apple's code-signing requirements](https://developer.apple.com/documentation/technotes/tn3127-inside-code-signing-requirements/).
Stable signing does not grant access to an existing Keychain item. The owner must
authorize any new identity before unattended use.

## Dead-letter inspection

Run `999k dlq-inspect --queue PATH --id ID` on this Mac. Use the real path to a current owner-private queue, not a symlink. The command does not create, migrate, or repair a queue.

The command prints JSON. `dead_lettered` includes the attempt count and `dead_lettered_at_ms` (Unix time in milliseconds). `not_dead_lettered_or_missing` means there is no matching quarantined ordinary request. Both results exit with status 0. Read or validation errors exit nonzero.

The CLI output omits the body, receipt, and mailbox names. The command does not list, revive, or replay messages.

Use `POST /messages/dlq` on a hub with the optional generic `--auth-policy` and a real path to the queue. Send JSON with a Bearer token for a principal with the `inspect_dlq` operation. Only recipients in that principal's `mailboxes` are visible. Built-in agent profiles do not expose this route or an equivalent MCP tool.

Send `{}` for the first page. Each page has up to 50 `entries` in queue order and a `next_continuation` value. Send that value as `{"continuation":"VALUE"}` for the next page. A null `next_continuation` marks the last page.

Send `{"id":"MESSAGE_ID"}` for one entry instead of a page. Each entry contains only `id`, `state`, `attempts`, and `dead_lettered_at_ms`. For an exact ID, a missing, active, or out-of-scope message returns `{"state":"not_dead_lettered_or_missing"}`. The endpoint does not change the queue.

## Policy format

Muse and Grok Bot use the following mailbox policy shape.
Dot has a [separate policy](#dot-through-a-private-secure-mcp-tunnel). An enabled Dot policy gives its Bearer token access to the Dot mailbox tools. It has no per-operation switches or automatic expiry. Disable the policy or rotate the credential to stop using that token.

Codex Cloud, the common receiver, and the optional generic `--auth-policy` use a `principals` array. The generic `/messages/send`, `/rpc/request`, and their `/mcp` tools require both the operation and an exact recipient in `send_to`. An empty list grants no generic destinations. Generic routes do not consult registration. On `/codex/mcp`, the `send` operation and the active registration determine recipients. That route does not use `send_to`, even if you explicitly mount the same policy on both routes.

```json
{
  "principal": "muse",
  "mailbox": "muse",
  "token_sha256": "keychain",
  "operations": ["read", "send", "wait", "reply"],
  "enabled": true,
  "expires_at_ms": 18446744073709551615,
  "registration": "/absolute/path/to/home/999k-cloud-registration.json"
}
```

| Field | Meaning |
| --- | --- |
| `principal`, `mailbox` | Who the token belongs to and which mailbox it may use |
| `token_sha256` | SHA-256 hex of the Bearer token. Write `"keychain"` and the first `run` (or `setup-muse`) creates a token in the macOS Keychain and replaces this with its digest. Existing digests are never replaced. |
| `operations` | Any of `read`, `send`, `wait`, `reply`. `p-999k_recipients` needs `send`. |
| `enabled`, `expires_at_ms` | Off switch and expiry (milliseconds since epoch) |
| `registration` | Absolute path to the registration file |

For Muse and Grok Bot, the central registry determines inbound and outbound peer access. Each peer and the profile itself need an active registration with a mailbox that matches its identifier. Codex Cloud and Dot also use registration. Profiles that share a registration file share its active peer pool. The file does not grant peers separately for each profile.

Muse and Grok Bot reject the retired `senders` field. Before upgrading an existing hub, back up each owner-private policy and remove only its top-level `senders` field. Keep each token digest, operations, registry and owner-only file permissions unchanged. Check the updated policies with the existing hub before installing the strict build.

Bearer authentication, policy enablement, expiry, and operation checks still apply. These rules describe the current source. This documentation does not establish which binary an existing hub runs.

## Registration format

```json
{
  "muse":    { "mailbox": "muse",    "revoked": false },
  "my-peer": { "mailbox": "my-peer", "revoked": false }
}
```

Set `"revoked": true` to cut a mailbox off without deleting anything.

## Known agents: what setup really is

For an agent that has already been through [agent triage](architecture.md#agent-triage) (Grok Bot, Muse), setup is short:

| Side | Grok Bot (A. Wake + pull) | Muse (B. Pull only) |
| --- | --- | --- |
| Hub | Policy and registration ([below](#grok-bot-policy-by-hand)) | `setup-muse` |
| Wake notifier | `setup-grok-wake`: one Keychain item, or two private files when Keychain mode is not selected | None. Muse pulls. |
| Agent | The hub endpoint (`public_origin` + `/grok/mcp`) and its token | The hub endpoint (`public_origin` + `/muse/mcp`) and its token |

That's all: hub-side files, then endpoint + token on the agent side.

### Credential custody and handoff

Issuance, local custody, client configuration, and authenticated use are separate steps.
The `credentials` commands support `muse`, `dot`, `grok-bot`, `codex-cloud`, and `codex-local`.
They use the existing policy and the same home-specific Keychain account as provisioning.

Check the selected profile before a handoff:

```sh
999k credentials --home "$CLOUD_HOME" --app grok-bot status
```

The result reports `local_available`, `matches_policy`, and `agent_use: "unverified"`.
A stored policy digest does not prove that a matching token exists locally or at the agent.
If a matching token survives in a protected file, recover it explicitly:

```sh
999k credentials --home "$CLOUD_HOME" --app grok-bot import \
  --token-file /private/path/existing-token
```

The input must contain the raw token, with at most one final LF or CRLF.
Import rejects a digest mismatch or a different stored token. It never rotates the policy.
A digest cannot recover a lost token. If no plaintext copy survives, explicitly reissue it:

```sh
999k credentials --home "$CLOUD_HOME" --app grok-bot reissue \
  --token-file "$CLOUD_HOME/999k-cloud-grok-bot-token-repair"
```

Reissue saves the new token before inserting it into Keychain or changing the policy.
It changes only the selected digest. It preserves grants, registration, other principals, and Events settings.
If repair stops, repeat the same command with the same file. It reuses that token.
A different stored token or an incomplete repair file blocks repair. No stored Keychain token is overwritten.
Reissue invalidates the old client token after the policy update. Install the repair token through the client's secure credential field.
The result is `credential_reissued_pending_secure_field`. This command does not track client installation.

If local custody exists but its digest differs, choose the authoritative credential before repair.
To explicitly select the existing Keychain token, add `--use-stored-token`:

```sh
999k credentials --home "$CLOUD_HOME" --app grok-bot reissue \
  --token-file "$CLOUD_HOME/999k-cloud-grok-bot-token-repair" \
  --use-stored-token
```

This option preserves the stored token. It writes its protected handoff file and changes only the selected policy digest.
A conflicting handoff file still blocks repair. It never substitutes a different token silently.

`setup-muse` and `handoff` require matching local custody before reporting preparation or copying a setup prompt.
Neither command silently reissues a missing token. A matching token stays unchanged.

For a native receiver, export the raw token to its `--token-file` path.
For an official tunnel-client header reference, export the complete `Bearer TOKEN` value:

```sh
999k credentials --home "$CLOUD_HOME" --app codex-cloud export \
  --token-file "$CLOUD_HOME/999k-cloud-codex-header" \
  --format authorization-header
```

Paths must be absolute. Files must be regular, owner-private files with one link, inside an owner-private directory.
Export creates mode 600 files. It refuses a different existing file and never prints the token.
Use the header file for both tool and discovery authentication. Keep all credential files outside Git.

Muse and Grok Bot connectors still need their supported secure credential field.
`handoff --copy-token` reports `copied_pending_secure_field`. Clipboard copy or file export does not establish client configuration.
Check use through an authenticated request from the selected agent. A tool list establishes discovery only.

Use the supported secure credential field or an explicit protected file reference. Remote agents without either mechanism need a separate reviewed handoff design.

### Rotate the optional hosted Cue Bearer

Finite Bearer mode applies to `/cue/mcp` on the managed hosted Unix origin.
Local stdio and loopback keep their existing credential checks.

Before the first rotation, stop the managed hub so an older process
cannot accept the local Bearer on the hosted route. Choose a lifetime of
1 to 2,592,000 seconds. Export the Bearer to a new path in an owner-private
directory outside the hub home.

```sh
999k hosted-cue-bearer --home /private/hub rotate \
	--lifetime-secs <seconds> --export-file /private/transfer/cue-bearer
```

Transfer the mode `0600` file through a private credential channel. After
the first rotation, start the same hub with the current binary. The hosted
route accepts the finite Bearer. Later rotations replace it without a
restart. If a request is using the current grant, wait for it to finish
and retry.

If a rotation fails, keep the export file private. The grant may have
changed before the command returned. Run
`999k hosted-cue-bearer --home /private/hub status` to check the grant.
Rotate to a new file to issue a known Bearer.

Run `999k hosted-cue-bearer --home /private/hub revoke` to stop hosted
access. Revocation keeps the mailbox, policy, and queue. A missing or
expired grant also denies hosted access once finite mode is enabled.
If revocation fails or status is unavailable, keep hosted access stopped.
Keep the current lifecycle registry and binary so the old Bearer stays
disabled during rollback.

## Grok Bot policy by hand

If you already have the SHA-256 digest for your Grok Bot token, run the following command. It prepares the Grok Bot registration and policy. Register the intended peers, then continue at step 3.

```sh
999k setup-grok --home "$CLOUD_HOME" --token-sha256 "$TOKEN_SHA256"
```

For manual setup, start with a home that `init` or `setup-muse` created.

1. Add `"grok-bot": {"mailbox": "grok-bot", "revoked": false}` and each peer to `999k-cloud-registration.json`.
2. Create `999k-cloud-grok-bot-policy.json` with mode 600. Use the policy example above with `principal` and `mailbox` set to `grok-bot`.
3. `999k grok-prepare --queue "$CLOUD_HOME/999k-cloud-queue.sqlite3" --auth-policy "$CLOUD_HOME/999k-cloud-grok-bot-policy.json"`
4. Start the hub with the [tunnel settings](tunnels.md) for your connection.
5. For `external`, set the connector URL to your HTTPS origin plus `/grok/mcp`. Enter the matching Bearer token in the secure credential field.
   For a connected tunnl.gg test tunnel with a matching Keychain token, follow [Connect an app](quickstart.md#4-connect-an-app).

For direct HTTP calls, check the JSON-RPC `error` for request errors.
For a tool failure, check `result.isError` even when HTTP returns 200.
The first text item contains a JSON object with an `error` reason, such as `reply_conflict`.
HTTP authentication failures remain separate from tool results.

For the wake, see [quickstart step 5](quickstart.md#5-optional-grok-bot-wake).

## Local MCP over stdio

Use stdio for a local MCP client that runs under the same OS user as your hub.
It needs no Cloudflare Tunnel or installation email. It uses the mailbox policy
already mounted in the hub. It does not create a queue, grant access, or start or
stop the hub.

For a new managed home on macOS, add `--stdio-socket` to its first managed apply:

```sh
999k init cue --apply --stdio-socket --home <private-hub-home>
```

The setting stays with that home. To enable the socket on an existing managed home, use its installed executable path, the same home, and the name of an already-active profile. Run `init <active-profile> --apply --stdio-socket --home <existing-home>`. This migration uses the existing queue and does not create a second hub. It restarts the managed hub once. If activation fails, the hub keeps its previous configuration. This command does not start hosted registration. If you later enable
hosted Unix access, the same managed hub can serve both sockets. They are separate
endpoints with the same existing mailbox policies.

For a foreground hub, add `--stdio-socket` to your existing `999k serve-hub` command. Keep the same
private queue and profile options. When the hub starts, it binds a private Unix socket
next to the queue. Do not run it alongside an installed managed service on the same queue. Run the
foreground preview with `serve-hub`.

Configure your client's stdio command with the same private hub home, a mounted
mailbox with its default route, and its existing owner-private bearer file:

```sh
999k stdio-mcp --home <hub-home> --mailbox <name> --bearer-file <private-file>
```

Use `--peer <recipient-id>` to restrict this client to one recipient.
[Orca setup](orca.md#connect-a-peer) attaches a separate client to each relay bot.
The filter limits the available tools and recipients. The mailbox still
controls which operations it allows. Check the [sender requirements for filtered waits](quickstart.md#check-a-reply-in-paseo) before enabling it.

For Dot, GrokBot, Muse, Cue and Instinct, the scoped `orca-relay` client
also offers `p-999k_ask`. Its only argument is `question_id`. The connector
looks up the incoming question in that bot's Orca inbox. It sends the
original body with the question ID as the idempotency key. A `pending`
result contains `state`, `sender` and `original_id`. Stop without replying.
A `ready` result also identifies the `responder` and provides the completion command.
Follow the [Orca relay steps](orca.md#native-bot-replies) for a genuine Orca question.
For Dot, the ID can also name a [marked handoff](orca.md#asynchronous-dot-handoffs).
The connector refuses new relay questions on an Orca CLI older than
1.4.314. For a [Paseo session](quickstart.md#check-a-reply-in-paseo),
use the mailbox tools even if the connector also lists the Orca tool.

The connector keeps question IDs, bot chat handles, peer names, original
IDs, Orca run IDs and delivery states, attempt counts and Orca error codes
in `orca-ask-journal.json` in the private hub home.
It does not copy message bodies or credentials into the journal. Keep the
journal with the queue during an upgrade. Removing it can lose pending
deliveries and let a repeated call post the same answer twice. New entries
record the sender, the Orca run ID and an `answer_only` flag. Entries without
a sender belong to `codex-cloud`. Never replay them as `orca-relay`. Older connectors may
refuse journals with these fields. Back up the journal privately before
upgrading and upgrade the managed hub and connector together.

For a request already sent with the older `p-999k_send` workflow, the relay
can still wait for the accepted message ID. Use this command only for that
workflow.

```sh
999k relay-wait --home <hub-home> --original-id <accepted-message-id> --orca-question-id <question-id> --timeout-secs 180
```

Exit 0 means the answer was delivered. On exit 2, the relay can repeat the wait with the same IDs. If delivery is ambiguous, recover the receipt before retrying. For a direct bot chat request, the relay uses `p-999k_wait` with the accepted message ID as `in_reply_to` and shows the matching answer in that chat.

For the default Orca sender, `orca-relay`, `p-999k_wait` accepts whole milliseconds from 0 through 10000. Both `10000` and `10000.0` request a ten-second wait.

Give the client the bearer file path, not the bearer value. A missing or unauthenticated
hub returns a protocol error. The adapter does not fall back to TCP. Closing the client
leaves the hub running. This adapter handles one request at a time with the MCP 2025-03-26 initialization handshake. It does not expose remote events or cancel calls in progress.
