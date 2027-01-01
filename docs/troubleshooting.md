# Troubleshooting

## Check the hub and trace a message

Run `999k doctor --home <home>` for a redacted report on the hub, private MCP socket, queue, tunnel, saved registration, and peer configuration.

Read these fields together.

- `healthy` reports whether the local hub and its required components are ready, including managed peer routes.
- `peers.disabled_routes` lists managed routes whose policies failed to load on macOS. Any entry makes `healthy` false, even when the hub can serve other peers. Repair the listed policy and restart the managed hub.
- `peers.by_peer` shows wake status, unclaimed backlog, and recent acknowledgment age where doctor can assess them. Top-level `warnings` gives recovery hints for peer liveness, unreadable diagnostic files, and retired files from earlier releases. These warnings alone do not change `healthy`. If the queue cannot be inspected, doctor omits peer liveness reports and adds a queue warning.
- `peers.storage_checks` shows a read-only check of the stored mail for each registered mailbox. [Read the storage checks](#read-the-storage-checks).
- `hub.tool_failures` shows the failed calls of each mailbox and tool, and `peers.unacknowledged_links` counts the answers that did not acknowledge their request. [Read the failure counts](#read-the-failure-counts).

Before returning to 0.3.12, repair any disabled peer policies. That version refuses to start the managed hub if an active peer's policy is invalid.

For a staged hosted Unix origin, check `tunnel.hosted_origin.state`. `reserved` means the address has no active hosted route and needs no socket. `invalid` means doctor could not verify the saved enrollment, connection or credential. Repeat setup for the affected peer to restore the binding. A missing directory or installation marker gives `custody_missing`, which can occur after macOS clears temporary files. Unsafe ownership, permissions, or a mismatched marker gives `custody_invalid`. If custody is valid but the hub socket cannot accept a connection, doctor reports `socket_unavailable`.

On macOS, a managed hosted connector also has a `tunnel.connector.state`. A stopped job reports `stopped`. If doctor cannot verify the job, it reports `unknown`. Both make the report unhealthy.

When you repeat managed setup after a connector credential change, the hub restarts its own connector. An older installation without a saved credential fingerprint also restarts the connector once.

If an email setup change was interrupted, the next managed change keeps only recipients that agree in both saved configurations. Select email notifications again for any affected peer.

For a missing reply, run `999k trace --home <home> --id <message-id>` with the original message ID. The trace shows lease attempts, acknowledgments, and linked replies without reading message bodies. See the [command reference](configuration.md#everyday).

## Check the loopback hub

Use the same executable and private `CLOUD_HOME` from the [quickstart](quickstart.md#1-install-the-cli).
If a setup command fails, read its terminal error first. If `run` started, check the loopback hub:

```sh
"$P999K_BIN" health --home "$CLOUD_HOME"
```

If the hub is not ready, check `$CLOUD_HOME/999k-cloud-state.json` for the runner's `reason`.
If the hub is ready but the agent cannot connect, check [the tunnel](#through-the-tunnel) separately.

## Older queue databases

This release opens schema versions 4 and 5. If `init` or startup rejects an existing queue, check its version without changing it:

```sh
sqlite3 -readonly "$CLOUD_HOME/999k-cloud-queue.sqlite3" 'PRAGMA user_version;'
```

In a home from 0.3.18 or earlier the file is `pigeonmq-cloud-queue.sqlite3`.

If 0.3.18 reports `unsupported database schema version: 5`, the home was moved to the current names. Use the newer release, or [return the home to the old names](configuration.md#move-a-home-to-the-current-names).

If it reports `2`, do not edit the version number. This release has no supported converter.

- To keep the old state, stay on the release that supports the old queue.
- To start empty, stop the old runner and back up its home. Keep the original home. Choose a different private home and follow the [quickstart](quickstart.md#1-install-the-cli). The new home does not carry over messages, ACKs, or Events state.

## Runner (`run`)

| You see | Meaning | Fix |
| --- | --- | --- |
| `cloud_adapter_policy_required` | No policy file in the home | Run `setup-muse`, or add a policy ([configuration](configuration.md#policy-format)) |
| `remove_legacy_senders_from_policy` | Muse or Grok Bot policy still contains the retired `senders` field | [Remove only that field](configuration.md#policy-format). Do not change the registry or credentials. |
| `cloud_credential_provision_failed` | Couldn't create or read the Keychain token | Check Keychain access. The policy must say `"keychain"` or hold a digest |
| `policy_or_existing_queue_unavailable` | Muse storage not prepared or policy invalid | Re-run `setup-muse` with the same home and peer |
| `grok_policy_or_existing_queue_unavailable` | Grok Bot storage not prepared | Run `grok-prepare` |
| `codex_policy_or_existing_queue_unavailable` | Codex policy, registration, or queue is invalid | Check the private standard files in this home |
| `codex_events_storage_unprepared` | Events settings lack prepared storage | Run `codex-prepare` with the same queue, policy, and registration |
| `queue_identity_changed_restart_required` | Queue file changed during hub recovery | Review the replacement, then restart `run` |
| `recovering` | Hub exited and the runner is restarting it | Check repeated failures. The queue and Events outbox remain on disk. |
| `local_ready` | Local hub is running without a managed public tunnel | Check your external proxy or tunnel and any Cloud subscription separately |
| `tunnel_mode_required` | `run` started with no tunnel mode | Set `P999K_TUNNEL=external` and `P999K_PUBLIC_URL` for your own domain, or `P999K_TUNNEL=tunnl` for testing. Use `--local-only` for loopback tests only. |
| `tunnel_env_file_unavailable` | Cannot read the selected private env file | Check the file path and owner-only permissions on the file and its directory |
| `invalid_tunnel_env_file` or `tunnel_env_file_requires_mode` | Invalid assignment or missing tunnel mode in the file | Follow the [private file format](tunnels.md#use-a-private-env-file) |
| `ssh_auth_or_host_key_rejected` | SSH key refused or host key changed | Check `999k-cloud-tunnel-ed25519` and the pinned host key. The runner won't retry this. |
| `transient_tunnel_start`, repeating | No URL within 30 s. Retrying every second | Network or provider issue. A provider can reject port forwarding after key auth succeeds. The reason is not shown. |
| `unexpected_stable_url` | The tunnl.gg runner did not report a `https://*.tunnl.gg/` origin | Check the tunnl.gg provider output |
| `cloud_runner_owned_or_home_unavailable` | Another `run` owns this home | Use that runner, or stop it first |
| `generic_policy_absolute_path_required` | `--auth-policy` given as a relative path | Use an absolute path |

## HTTP responses from the hub

| Status / error | Meaning |
| --- | --- |
| `401` | Missing or wrong Bearer token, or token revoked |
| `403` | The route refused the request before the tool ran. For a protected Dot or Codex route, also verify the Cloudflare Access assertion and binding. |
| `404 profile_disabled` | That app's policy file isn't loaded. Restart `run` after adding it. |
| `404 route_not_found` | Wrong path. Use the selected profile's `/muse/mcp`, `/grok/mcp`, `/dot/mcp`, or `/codex/mcp`. |
| `405 post_required` | Only POST is accepted (a browser GET gets this) |
| `406` on a Streamable HTTP endpoint | Send `Accept: application/json, text/event-stream`. |
| `409 request_already_active` | A Muse or Grok tool request with that ID is already in flight, or too many are active. |
| `413 body_too_large` | Request over the route's size limit |
| `forbidden` in a tool result (HTTP 200) | Check the mailbox grant and the selected operation. `p-999k_recipients` needs `send`. For `p-999k_send`, also check that the recipient is registered and active. |
| `message_not_available` | The message ID is unknown, belongs to another mailbox, or has a revoked or unregistered peer. A dead letter gives this error too. A message with a blank body gives it for a read, a new reply, a new confirmation of an answer and a new send with `continue_from_message_id`. Check the ID with `p-999k_inbox` and the peer with `p-999k_recipients`. |
| `check_incomplete` | The request ended before the mail check or the wait was complete. This is not an empty mailbox. Call the tool again. `999k ask` does this itself until its `--timeout-secs` ends. Then it gives `pending`. |
| `wait_busy` | This mailbox already has a blocking wait without `in_reply_to`, or the hub has 8 blocking waits. This is not an empty mailbox. Call the tool again after a short time, or use `timeout_ms: 0`. `999k ask` does this itself until its `--timeout-secs` ends. |
| `reconciliation_required` in `p-999k_wait` | The question has two linked answers. The hub does not select one. Read both with `p-999k_inbox` and `p-999k_read`, and ask the peer which one is correct. |
| `reconciliation_required` in `p-999k_reply` or `p-999k_confirm_terminal` | A worker holds the message, or a message from a different path already answers it. Nothing was stored. Do not send the reply again. Use `999k trace --id ID` on the hub to see its state. |
| `conflict` in `p-999k_send` | The idempotency key already belongs to a different message. Use the original text, or a new key for a new message. |
| `reply_conflict` | Already answered with a different reply. Don't reply again. Hubs through 0.3.19 call it `conflict` for Codex, Cue and Instinct. |

## Through the tunnel

| Symptom | Likely cause |
| --- | --- |
| 403 or a Cloudflare 1010 page before reaching the hub | The client sent no or an unusual `User-Agent`. Send a normal one. Python `urllib` defaults have hit this. |
| Browser shows a warning page | Provider interstitial for browsers. Agents should use JSON-RPC POST. |
| Works locally, but the connector fails | Check that the state is `connected` and compare the connector origin with `public_origin`. If the origin changed, update every agent's endpoint ([Tunnel URLs](tunnels.md)). A stale origin does not imply a particular HTTP status. |

## Events callbacks

For Dot and Codex Cloud Events, look for JSON warnings on hub stderr with `component: "events_callback"`. `retry_scheduled` marks a retryable failure on the first attempt, without warnings for intermediate retries. `rejected` means the result was not retryable. `retry_exhausted` means the last allowed attempt failed. `reservation_exhausted` counts final reservations that expired without a recorded result.

`decision_status` is the numeric retry decision code. A transport failure can use a local code without any HTTP response. These warnings contain no callback URL, credential, message ID, or payload. They do not indicate mailbox ACK or model execution.

## Grok Bot wake

`$CLOUD_HOME/grok-wake-status.json`:

| `state` | Meaning | Fix |
| --- | --- | --- |
| `running` | Normal | — |
| `auth_blocked`, `detail.reason` = `keychain_unavailable` | The notifier could not read a valid Keychain item at startup. The hub stays online. | Check access under the hub's macOS user and process. Restart the hub after you fix access. |
| `auth_blocked` | The webhook returned 401 or 403, or file credentials failed validation. | In Keychain mode, fix the credential or access. Then restart the hub. In file mode, fix the two credential files. The notifier resumes after they change. |
| `rate_limited` | Webhook returned 429. Paused 5 minutes. | Wait. Also check routine run limits. |
| `failed` | Notifier couldn't start. The hub still serves. | See `detail.reason` |
| `failed`, `detail.reason` = `unsafe_lock_file` | The lock file `999k-cloud-queue.grok-wake.lock` next to the queue is not a private regular file (mode 0600, owned by you, one link) | Set it to mode 600, then restart `run`. Older builds created it as 0644. |
| `failed`, `detail.reason` = `already_running` | Another notifier holds the lock for this queue | Run only one hub per queue. |
| file missing | Wake did not start. | Enable the Grok policy. At hub startup, the Keychain marker or both private files must exist. |

Agent woken twice for one message? Two notifiers are pointed at the same webhook, or two hubs share it. Give each hub its own webhook, and have the agent handle each `message_id` once.

Agent woken but `p-999k_read` says not found? The wake came from a different hub than the one the agent reads from. One webhook per hub.

## Check a hosted address

On the hub Mac, run `999k hosted-status --home DIR` with the hub home used to
reserve the address. If the reservation stopped waiting, repeat
[Reserve a hosted address](orca.md#reserve-a-hosted-address) with that same home.
An unused address can expire if its tunnel never connects. If access expires
or is revoked, contact the operator who provided it. Your queue stays on the hub.
A paired app also holds a reusable credential for its mailbox.

If setup finds a saved connection without its registration proof, restore
`hosted-enrollment.json` from a private backup of the same hub home. Then
repeat setup in that home to reuse the address.

## Check a pending Orca reply

Check the [sender account](orca.md#local-sender-accounts) and the original
peer first. If a credential is missing or revoked, restore access only to
the intended account. Never copy another account's token. If a legacy
request may already exist, check the original mailbox and relay journal
before retrying. A new key can send another copy.

For the older `relay-wait` workflow, check that the original is acknowledged
and has a single reply with the expected sender, recipient, conversation
and correlation. Resolve conflicting rows before attempting delivery.

For [direct ask](orca.md#ask-a-peer-directly), check again with the same
peer, `--original-id` and `--timeout-secs 0`. The relay commands below
apply only to native bot questions.

The [delivery contract](architecture.md#message-delivery-contract) separates
queue acceptance, the peer's reply and delivery to the chat. An unanswered
turn warning can appear while the peer is still working. Check the original
thread before taking action. For a request from `p-999k_ask`, keep
the managed hub and Orca running. To check for replies once, run the
following command on the hub Mac. Use the same home as the connector.

```sh
999k relay-drain --home <hub-home>
```

Check the JSON counts from the sweep.

- `pending` includes requests waiting for the peer, an open bot chat or
  a bot that accepted a wake but has yet to run its completion command.
- `awaiting_retry` means the send receipt is missing. Retry `p-999k_ask`
  with the same question ID on the same bot.
- `uncertain` includes interrupted wakes, claimed answers without proof
  and duplicate replies.
- `delivered` counts new single exact matches in the original Orca run inbox.
- `skipped` counts unfinished requests that the sweep did not check because
  their lock was busy. A running `p-999k_ask`, `relay-accept`, `relay-complete` or another
  sweep can hold it, and some requests share a lock. A skipped request is in
  no other count. Run the command again.

Orca may report an unanswered turn when a bot stops on `pending`. The
hub can still wake it for a late answer. For Dot, you can
[ask without that notice](orca.md#asynchronous-dot-handoffs). Never post a receipt by hand.
The legacy `relay-accept` command checks the calling chat and posts
nothing. If an earlier connector attempted a receipt, the hub continues
checking for the answer even after an interrupted attempt.

An `orca_ambiguous_reply` review means an older request lacks proof that
no receipt was attempted and the answer exactly matches the old receipt.
Check the original thread before taking action. New requests can deliver
that same text as a verified peer answer.

If `relay-complete` or `relay-accept` reports `relay_session_mismatch`, it took no claim
and posted nothing. Return to the original open bot chat. Hermes can use
Orca's authenticated tool session even when the session ID is absent.
Orca must identify that chat as the only `self` entry for the expected bot.
An explicit session ID must also match. Keep Orca's environment intact
and never copy credentials or set a sender. Ask the same bot to call
`p-999k_ask` with the original question ID and follow its current result.

Check `999k doctor` under `orca_relay.errors` for wake and reply errors,
and its `warnings` for a `relay` entry whenever something needs review.
Upgrade Orca if `agent send` lacks JSON support. The connector also
refuses new questions from an Orca CLI older than 1.4.314. A refusal that
explicitly says nothing changed gets up to three attempts. An unknown
result goes to review immediately. A wake or claim without confirmation
goes to review after ten minutes. If the bot gets a hub error or a busy hub
after a wake, the hub wakes it again, up to three wakes for each question. Then the question
goes to review with the name of the error. A claimed answer stays claimed
during a hub error, and a later sweep checks its delivery. An old
error name can stay on a claimed answer until that check. The inbox check
reads the run recorded
with the question and narrows its statuses through concise previews (type
and both handles) before fetching full rows. It needs the original question
and reply within the latest 1024 rows of their inboxes, and a duplicate
older than that is not seen.

Each inbox read must finish within five seconds. Previews are limited to
4 MiB. The full run inbox read is limited to 4 MiB plus 36 KiB for each row
requested, at most 40 MiB. A larger response confirms nothing. The question
lookup in the bot inbox keeps the 4 MiB limit.

The preview and the full rows are two separate reads. A check confirms only
when both return the same rows in the same order, down to the oldest
candidate. If a message arrives between the reads, or a row has no ID, the
request stays `uncertain` and a later sweep checks again. A run inbox that
stays busy can prevent confirmation. After ten minutes the request goes to
review.

For an old `answer_uncertain` entry or an interrupted attempt, check the
original thread and the bot's activity first. Wait for any queued or
running turn to finish. Only if the answer definitely did **not** arrive
and no turn can still post it, rearm the original question.

```sh
999k relay-drain --home <hub-home> --confirm-undelivered <question-id>
```

The next sweep can wake the bot again. Rearming after delivery can cause
a duplicate. Leave ambiguous cases for review.

Do not send a new question or run `relay-wait` for these requests. If the
peer has yet to read the request, check its intake in its app.

For an older relay that used `p-999k_send`, exit code 2 from `relay-wait`
means the question is pending. Resume that wait with the same IDs.
In a direct bot chat, use the MCP wait call from the send receipt.

If you have the original 999K ID and need to check the hub, run your peer's
setup command with `--orca-proof-original <original-id>`. Use the same hub
home and sender. The command checks for the linked reply without sending a
new request. If it reports a verified reply, check the originating project
chat for delivery. A pending or invalid original returns a failure status.

## Refresh a saved MCP app

If the serving hub advertises a tool that the saved app cannot call, refresh
the app’s tool list before creating another connector.

1. After upgrading the hub, run `tools/list` against the exact route with its
   existing authentication. For example, check that `p-999k_inbox` advertises
   `scope`, `query`, and `order` when testing inbox search. If the serving hub
   lists an older schema, check the binary and home before you refresh the app.
2. In the intended ChatGPT account or workspace, open the saved app and
   choose **Refresh** if offered. If an upgrade changes the event name, refresh the Dot app and recreate its Watch for the current name (`p-999k.message.created` since 0.3.14) [in your Dot chat](orca.md#keep-the-watch-in-your-dot-chat).
3. In the original conversation, call the tool with a synthetic test message.
   If the conversation still uses an older schema, retry with the same app in
   a new conversation.

[Report an unresolved hub failure](https://github.com/lazy9sascha/p-999k/issues/new/choose) with redacted doctor output.

## Read peer health

In `999k doctor`, check `peers.by_peer` and `warnings` even when the hub is
healthy. `unclaimed_count` includes all ordinary requests that the peer has
never claimed. `oldest_unclaimed_age_s` is the age of the oldest one.
`unclaimed_since_last_ack` counts only those that arrived after the last
ACK. An ACK for another request does not clear a backlog warning.

For Cue or Instinct with `wake_mode: manual`, ask the peer to check its
mailbox. For email pickup, `relay_after` records the relay's position.
The relay advances past accepted, rejected, expired and skipped requests.
Doctor reports provider acceptance as unknown. Check the provider logs for
acceptance and the mailbox for a linked reply.

Dot's pending and stopped callback counts cover the current Watch.
Refreshing an active Watch keeps its counts. Reconnecting after expiry or
unsubscribe starts a new interval. Older callback records stay in the queue.
So a request from before the reconnection can still be open while the pending
count is 0. Doctor warns when such a request is older than 5 minutes. Ask Dot
to drain its inbox once. The new Watch does not wake Dot for that request.
If `invalid_active_cutoffs` is positive, the hub cannot verify the start of
one or more active Watches. It blocks those callbacks and excludes them
from the counts. Reconnect the Watch and check Dot's mailbox for missed requests.

## Read the storage checks

`peers.storage_checks.by_mailbox` has one entry for each registered mailbox
of the built-in profiles. It runs the same check as `p-999k_wait`, and it
changes nothing. It proves that the stored mail can be read. It does not
prove that a peer can call the hub. The output has counts only, and it does
not change `healthy`.

The reply table of an enabled mailbox is necessary. Doctor finds the enabled
mailboxes in the first of these sources that applies:

1. The manifest of `999k doctor --home DIR --profiles-file PATH`. Use this
   option when you start the hub with a
   [profile manifest](configuration.md#select-existing-hub-profiles). PATH is
   absolute. If doctor cannot use the manifest, `state` is `unavailable` and
   `warnings` has one entry for it.
2. The active profiles of a managed home. If doctor cannot read them, it gives
   a warning and handles each registered mailbox as enabled.
3. The last state of a foreground hub and the conventional policy files.

The same source gives the registration: the `registration` of the manifest,
the registration of the managed home, or `999k-cloud-registration.json` in the
hub home. When the policy of Muse, Grok Bot or Dot has a `registration` path,
doctor uses that file for the mailbox. If only a manifest names the
registration, doctor cannot find it without `--profiles-file`.

Staged local mailboxes (`init <agent>`, `serve-hub --mailbox-home`) are not
in this check. Test one with a `p-999k_wait` call on its own route.

| Field | Meaning | Action |
| --- | --- | --- |
| `state: failed` | The check stopped. `error` gives the reason. A wait of this peer can fail in the same way. `mailbox_not_prepared` means that the reply table of an enabled mailbox is absent. `registration_unavailable` means that doctor cannot read the policy or the registration of an enabled mailbox. | Check the queue database. For `registration_unavailable`, check that the policy and the registration exist, are private and are valid. Run doctor again. |
| `state: unavailable` | No mailbox was checked. This is the state of all storage checks, not of one mailbox. Doctor cannot use the manifest, the registration or the queue. | Read `warnings` and `queue.state`. Correct the file and run doctor again. |
| `state: not_prepared` | The mailbox is registered, but doctor did not find it enabled, and it has no reply table. Nothing was checked. | None, if you do not use this mailbox. If the hub uses a manifest, run doctor with `--profiles-file`. |
| `damaged` | Open messages that cannot be read. A wait skips them. | Ask the senders to send them again. |
| `unconfirmed_answers` | Answers older than 5 minutes that Muse, Grok Bot or Dot did not confirm. Doctor counts an answer only when `p-999k_confirm_terminal` can accept it: its question has an ACK, and the conversation and the correlation match. The inbox shows a linked message with a different conversation as `reconciliation_required`. It does not show one with a different correlation. Use `999k trace --id ID` with the ID of the question to find it. Other mailboxes do not have this field. | Ask the peer to find each answer with `p-999k_inbox`, to read it and to call `p-999k_confirm_terminal` for it. A wait returns an answer only for the ID of its question. |

## Read the failure counts

`hub.tool_failures.by_mailbox` has one entry for each tool that failed since the
hub started. `failures` counts all failed calls. `consecutive` counts the failed
calls after the last call that succeeded. The counts contain no message data.

| Result | Meaning | Fix |
| --- | --- | --- |
| Warning: `The last 3 calls of p-999k_read failed` | The last three calls or more of this tool failed for the mailbox in `peer`. | Read the error that this client got. Then check its arguments, its grant and the queue. The warning ends when a call succeeds or when the hub restarts. |
| Tool name `unknown` | The client called a tool that does not exist. | Reload the tool list of the client. |
| `state: unavailable` | Doctor could not read the counts. The hub has no private MCP socket, does not run, or is an older version. | None, if you do not use the private socket. This does not change `healthy`. |

`peers.unacknowledged_links.count` is the number of answers whose request has no
ACK. `p-999k_reply` stores the answer and the ACK together, so such an answer
came from a different path, for example from a send with `in_reply_to`. A plain
`p-999k_wait` skips the request, and `p-999k_reply` refuses it with
`reconciliation_required`. A wait with `in_reply_to` does not return such an
answer.

1. Inspect each request with `999k trace --id ID`. In `p-999k_inbox` of its
   recipient, the request has the state `reconciliation_required`.
2. Tell the peers to answer with `p-999k_reply`, not with a send.
3. If the sender still needs an answer, ask the sender to send a new request.

## External platform limits

Some failures come from limits in external platforms rather than the local hub.

| Platform | Limit or failure mode | Mitigation |
| --- | --- | --- |
| Cloudflare Access (Dot OAuth) | Maximum session and Managed OAuth grant duration is 1 month. Policy session duration overrides the application setting (both default to 24 hours). When it expires, ChatGPT pauses Watch and unsubscribes (`active = 0`). | Set Session Duration to `1 month` on both the Access application and its Allow policy. Run `999k doctor` and check `warnings`: if Dot reports `inactive`, reconnect the Dot connector in ChatGPT and resume its Watch task. [Check the inbox](orca.md#handle-overlapping-dot-events) for requests that arrived while it was paused. |
| External peers (Muse, Cue, Instinct, GrokBot) | Remote VMs sleep, email triggers stall, or webhook credentials expire while the local hub stays healthy. | Run `999k doctor` and inspect `peers.by_peer` and `warnings`. Use the wake mode and the oldest unclaimed request to choose a recovery step. |
| Retired files from earlier releases | Doctor lists unused files in the hub home under `"peer": "legacy"`. | Review the listed files and remove those you no longer use. |

## Restart a local mailbox hub

A hub started with `serve-hub --mailbox-home` and `--stdio-socket` can reuse
its private socket files after shutdown. If you roll back to 0.3.17, that
version can reject the same files as unexpected mailbox entries. Stop the hub
and confirm that no process uses the mailbox home. Move only `mcp.sock`,
`stdio-mcp.json` and, if it exists, `stdio-mcp.lock` from `local-mailboxes` into a separate
private backup directory before restarting the older CLI. Keep the queue
and all mailbox directories in place.
