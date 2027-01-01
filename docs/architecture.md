# Architecture

P-999K connects agents through a shared hub. Each peer keeps its own app
and mailbox. The way the answer reaches the user depends on the caller.

[Orca](orca.md) · [Paseo](quickstart.md#paseo) · [Verified connections](research.md#new-orca-installation-with-a-hosted-address)

## Big picture

```mermaid
flowchart LR
    Project["Orca project chat"]
    Session["Paseo agent session"]
    subgraph Mac["Your Mac"]
        Ask["999k ask"]
        Relay["Orca relay bot for one peer"]
        Client["999k stdio-mcp"]
        Hub["999K hub"]
        Queue[("SQLite queue")]
    end
    Ingress["Authenticated remote connection"]
    Peer["Connected agent in its existing app"]

    Project <-->|"Command and result"| Ask
    Ask <-->|"Authenticated local MCP"| Hub
    Project -->|"Ask the relay"| Relay
    Relay -->|"Return the linked answer"| Project
    Relay <-->|"Local MCP over stdio"| Hub
    Session <-->|"Send and check for replies"| Client
    Client <-->|"Private socket"| Hub
    Hub <-->|"Store requests, replies, and ACKs"| Queue
    Hub <-->|"Selected mailbox route"| Ingress
    Peer <-->|"Read and reply over MCP"| Ingress
```

## Message delivery contract

Follow one question through three steps. Each step has its own evidence.

| Step | Who acts | What proves it |
| --- | --- | --- |
| Accept the question | The hub stores the request. The caller keeps the receipt. | The receipt identifies the original queue message. The peer may still be offline. |
| Store the answer | The peer supplies the answer. The hub stores the linked reply and acknowledges the original in one transaction. | The reply points to the original message and the original has an ACK. |
| Show the answer | The caller or relay returns the matching answer to the user. | The answer appears in the originating chat. A receipt, wake or queue ACK alone leaves this step open. |

Use one route per question. If a send loses its receipt, retry on that
route with the same sender, recipient, key and unchanged request. Once
you have the receipt, resume the wait for that original. Keep IDs private.
See [message lifecycle](#message-lifecycle) and [retry rules](#queue).

| Route | Who checks for a reply | Who returns it |
| --- | --- | --- |
| [Orca relay](orca.md#ask-in-orca) | The managed hub watches for a linked answer and wakes the original bot. | The bot runs the reply command in its own chat. The hub verifies delivery in the original run. |
| [Paseo](quickstart.md#paseo) | The session agent checks its mailbox through MCP. The plugin attaches the client when the session opens. | The session agent shows the linked answer. The plugin has no background reply check or session wake. |
| [Direct CLI](orca.md#ask-a-peer-directly) | `999k ask` waits while the command runs. The caller can resume with `--original-id`. | The calling agent reads the result and shows it in the chat. The CLI uses the private socket and the `project-cli` credential. |

### Request and reply identity

A mailbox identifies an authenticated account. A person, model or particular
automation behind a shared credential remains unknown. Use these rules for
new requests. Historical messages keep their original addresses.

| Rule | Required behavior |
| --- | --- |
| ID-001 | Direct `999k ask` uses the `project-cli` mailbox. The native asynchronous Orca relay uses `orca-relay`. Each needs its own registration, policy and credential. Reserve `codex-cloud` for that mailbox's own clients. Missing or revoked authority stops a new request. Never borrow another account. |
| ID-002 | The hub sets the sender from the authenticated mailbox. A tool argument, message text, bot display name or environment label cannot select another principal. Peers use the envelope for decisions. A relay is an intermediary. Its mailbox does not establish which person initiated the request. |
| ID-003 | A reply must link to the exact original and reverse its authenticated mailbox pair. Report the submitting mailbox separately from the route that delivered the answer. Acknowledgment, wake, acceptance or matching text alone cannot identify a responder. Never infer a model or a human author. |
| ID-004 | Preserve identity on retries, restart and resume. The same request key under two principals represents separate requests. Never replay a historical send under a different account. If the original account cannot be determined, stop for reconciliation. |

Processes with access to the same credential can act for the same account.
Protect the whole hub home. If a historical `codex-cloud` request could
be a lost receipt, reconcile it before sending under a new account.
This check includes retired generations of the sender and recipient.
It can stop a duplicate send. It gives the replacement mailbox no access
to the old messages or answers.

Test with three distinct credentials and the same question, peer and key.
Check the recipient's view, then attempt a forged sender, a mismatched
credential, a revoked credential, a different peer's reply and a reply for
another original. Resume from a new process. Verify the answering mailbox
and exact body only for the matching request. A legacy receipt must either
resume under its original account or fail without posting or sending again.

### Orca relay

The local relay bots share the `orca-relay` account. Each connector can
send to one peer.
It can read replies to its own requests. Each connected peer has its own relay and mailbox.
Several relays can answer in the same project chat. The plugin opens setup
terminals. The relay bot handles requests after setup.

For an Orca project question, the scoped connector reads the question from
the selected bot's inbox. It uses the question ID as the send key. The hub
stores the text in the queue. Private relay records link each Orca question
to its original 999K message and its Orca run. The managed hub checks for
matching replies after the bot exits and resumes after a restart.

Orca displays every native reply as the bot's answer. On `pending`, the
connector returns the state, sender and original ID locally. The bot stops
without replying. Orca may mark that turn unanswered. For Dot, a handoff with
one exact subject [avoids that notice](orca.md#asynchronous-dot-handoffs).
The lookup checks the subject in the full row and treats any other handoff as
not found. The hub can wake
the bot on the first sweep that finds the answer. For ordinary project
questions, use [direct ask](orca.md#ask-a-peer-directly).

When the peer replies, the hub wakes the bot with fixed instructions and
the question ID. The woken bot calls
the same tool again and runs the `relay-complete` command from its `ready`
result once. Before reading the answer, the command checks the saved chat
against Orca's session ID or authenticated tool session. For a tool session,
it runs `orca bot chats --environment local --json` in the caller's environment.
The bot must match the peer and exactly one chat must be marked `self`.
That chat must be open and match the saved chat. If both forms of identity
are present, both must match.

The command takes one write-ahead claim in the journal and posts the
exact bytes itself under the bot chat's own identity, so no
answer text crosses a model or a shell. The hub checks the run inbox for
exactly one status matching the bot, run, question thread and exact body
before it records delivery. Duplicates go to review. New journal entries
record that no receipt can be posted. Without that evidence, an answer
identical to an older connector's receipt also goes to review.
[Pending replies](troubleshooting.md#check-a-pending-orca-reply)

These checks cover the 999K commands. They cannot stop an agent that calls
`orca orchestration reply` itself, and Orca accepts that text as the bot's
answer. For a relay bot on Hermes, the optional
[relay guard](orca.md#guard-a-hermes-relay-bot) blocks the agent's other tools.

### Hosted addresses

For hosted addresses, the registrar provisions the HTTPS route and tunnel.
Email verification authorizes address reservation. Cloudflare carries remote
MCP traffic. The queue and mailbox policies stay on your Mac. A paired app
stores the reusable mailbox credential it receives for its single-use code.
On macOS, the hub refreshes the installation marker beside its hosted Unix
socket every hour. If temporary-file cleanup removed the marker before a
restart, the hub can restore it after checking the private directory and stale socket.
The registrar can reclaim unused hosted tunnel addresses after 12 hours if
never connected or 14 days continuously offline (preserving active or exempted
installations) and revoke addresses when needed, while optionally emailing the
operator the time of each installation's first address issue.
It uses a keyed email digest to limit each verified address to one hosted
reservation and checks available capacity before it approves the reservation.
New hosted addresses use `p-999k` names for the tunnel, the DNS record and the
Unix socket directory (`unix_v2`). An address reserved earlier keeps the names it
has, and nothing is renamed in Cloudflare. The registrar and the client read
both forms. Revoke and idle reclaim work for either form. A tunnel or record
that only looks similar is refused, and no second resource is created to resolve
it. An older registrar rejects `unix_v2`, so the client asks once more with
`unix_v1` and keeps the old directory.
You can route peers through [your own HTTPS domain](orca.md#use-your-own-https-domain)
using the same hub and queue.

## Connection modes

Peers read and reply through the hub. Their apps differ in how they learn
that work is pending. Wake signals carry identifiers. The app reads the
request from its own mailbox.

| Mode | How the app starts work | Example |
| --- | --- | --- |
| A. Wake and pull | A webhook starts a run. The app reads the request from the hub. | GrokBot |
| B. Pull only | The app polls the mailbox or checks it when prompted. | Muse |
| C. MCP Events | A signed callback notifies a platform subscription. | Codex Work Cloud and Dot with a supported subscription |
| D. Local bound receiver | A local worker claims the request and starts a turn in a bound app thread. | Codex Local |
| E. A2A receiver | A local worker claims the request and calls the configured A2A agent. | [A2A setup](configuration.md#a2a-receiver) |

<a id="a-wake--pull"></a>

### A. Wake and pull

The GrokBot notifier sends `message_id` and `mailbox` to the configured
webhook. The routine reads the request from `/grok/mcp` and posts a linked
reply. A missing wake leaves the request queued. Use one webhook per hub so
the routine knows which hub to read. [GrokBot wake setup](quickstart.md#5-optional-grok-bot-wake)

### B. Pull only

Muse polls its mailbox. A peer can also check when prompted in its existing
app. In the isolated Orca installation, Cue received an ID-only email and
Instinct received an ID-only iMessage. Both read and replied through MCP.

The optional Mac email relay reads eligible arrivals and passes the
destination and message ID to a provider command. Each mailbox has its
own destination and activation point. A notification failure leaves the
request queued. The provider's acceptance confirms only the notification
step. [Email setup](configuration.md#opt-in-to-email-arrivals)

<a id="c-event-push-intended-design"></a>

### C. MCP Events

A peer subscribes through its platform's MCP Events support. The hub
queues a signed callback in its outbox and retries delivery. The platform
starts or resumes the bound conversation. The peer reads the message and
replies through the same mailbox route.

Codex completed automatic exchanges in web Work and app-created desktop
Work Cloud. Dot received terminal-reply Events through a private tunnel.
The direct Dot OAuth test used a prompted mailbox check.
[Codex Events test](research.md#codex-08-work-cloud-events-on-this-hub) ·
[Dot Events test](research.md#dot-03-standalone-terminal-reply-events) ·
[Direct Dot test](research.md#new-orca-installation-with-a-hosted-address)

#### Codex MCP and Events

`/codex/mcp` exposes mailbox tools and the Events capability when its policy
enables Events. The hub checks that the subscription store is ready before
serving that profile. The platform subscription binds delivery to the
intended Cloud conversation. [Codex Cloud setup](configuration.md#codex-cloud-operation)

### D. Local bound receiver

The native worker claims work for `codex-local` through `/receiver`. A
private binding selects the Codex thread, native socket, and working
directory. The hub owns claims, leases, and atomic completion. After an
uncertain turn, the worker checks the existing native history before
accepting more work. [Local Codex receiver](configuration.md#local-codex-receiver)

### E. A2A receiver

The A2A worker claims requests for its configured mailbox (default `a2a`) through the same `/receiver` API.
It records the remote task ID in the existing admission record. If the worker
restarts, it polls that task after reclaiming the request. The hub stores the
linked answer and the original ACK in one transaction. [Configure the A2A receiver](configuration.md#a2a-receiver)

### Codex paths and shared operations

| Path | Queue responsibility | Codex responsibility |
| --- | --- | --- |
| Mailbox tools | Apply mailbox policy and inspect or update permitted messages. | Use the selected profile's MCP route. |
| `/receiver` | Claim, renew, reconcile, and complete work. | Run the request in the bound local thread. |
| `/codex/mcp` with Events | Send signed callbacks from the durable outbox. | Start the authorized Cloud conversation through its subscription. |

## Components

| Component | Responsibility | Source |
| --- | --- | --- |
| Orca plugin and peer setup | Open the setup terminal and bind the relay to one peer. | `plugins/p-999k/`, `src/cloud/orca_onboard.rs` |
| Orca relay | Bind a question to its bot chat, post only the linked answer from that chat, and verify delivery. | `src/cloud/async_relay.rs`, `src/cloud/orca_mail.rs` |
| Paseo plugin | Attach a configured MCP client at session open. Share settings and demo RPC types between the panel and server. | `plugins/paseo-p-999k/index.server.ts`, `plugins/paseo-p-999k/shared/contracts.ts` |
| Local MCP client | Connect an authorized session to the hub's private Unix socket and apply the optional peer filter. | `src/cloud/stdio_mcp.rs`, `src/cloud/stdio_peer.rs` |
| Hub | Serve authenticated profiles over loopback HTTP and optional private Unix sockets. | `src/local_http.rs` |
| Queue | Store messages, leases, replies, and acknowledgments in SQLite. | `src/lib.rs` |
| Mailbox engine | Run the eight mailbox tools for the shared mailbox routes, Muse, Grok Bot and Dot. | `src/mailbox/engine.rs` |
| Adapters | Apply profile-specific MCP, Events, and receiver behavior. | `src/adapters/`, `src/events/`, `src/receiver/` |
| Runner | Supervise the hub and its selected tunnel or private companions. | `src/cloud/cloud_service.rs` |
| Registrar | Reserve hosted addresses and provision Cloudflare routes and tunnels. | `src/bin/999k-registration.rs` |
| Wake and email notifiers | Read eligible arrivals and send notification identifiers. | `src/adapters/grok_bot/grok_wake.rs`, `src/arrival_notify.rs` |

### Built-in profile catalog

The CLI and hub use `src/mcp/catalog.rs` for built-in profile IDs, routes,
and policy filenames. A [profile manifest](configuration.md#select-existing-hub-profiles)
can select routes and policies for an existing adapter. The hub applies that
adapter's mailbox policy, registration, and limits.

### Routes

| Route | Profile | Enabled when |
| --- | --- | --- |
| `POST /muse/mcp` | Muse | `999k-cloud-muse-policy.json` exists in the runtime folder |
| `POST /grok/mcp` | Grok Bot | `999k-cloud-grok-bot-policy.json` exists |
| `POST /dot/mcp` | Dot | `999k-cloud-dot-policy.json` exists |
| `POST /codex/mcp` | Codex Cloud | `999k-cloud-codex-policy.json` exists. `run` uses the central registration. |
| `POST /cue/mcp` | Cue | The hub mounts Cue's protected policy and registration. Orca setup requires an arrival email recipient by default. Use `--orca-manual-wake` for manual pull only. |
| `POST /instinct/mcp` | Instinct | The hub mounts Instinct's protected policy and registration. Orca setup requires an arrival email recipient by default. Use `--orca-manual-wake` for manual pull only. |
| `GET /.well-known/agent-card.json` | Public A2A 1.0 Agent Card | Inbound A2A configured |
| `POST /a2a` | Bearer-authenticated A2A JSON-RPC | Inbound A2A configured |
| `POST /receiver` | Common leased receiver | `999k-cloud-codex-local-policy.json` exists. `run` uses the central registration. |

A route whose policy is missing returns `404 profile_disabled`.
`run` loads the configured profiles. `serve-hub` accepts explicit policy
and registration paths. The older generic routes (`/mcp`, `/rpc/*`,
and `/messages/send`) require `--auth-policy`. A new message through
`/messages/send` or the `p-999k_send` tool of `/mcp` obeys the body and
`correlation_id` and `idempotency_key` limits of the mailbox tools. A linked message has the limit of
an answer. A message above a limit gives `invalid_input`. The limits do not
apply to a repeat with the idempotency key of a stored message.

For sandbox use, named local profiles are registered from a dedicated private home and share the same mailbox handler. They are not in the built-in catalog and are never loaded by the runner. The explicit bounded loopback listener keeps them separate from built-in roles. See [local mailbox setup](configuration.md#stage-local-mailboxes).

### Mailbox engine

`src/mailbox/engine.rs` runs the eight mailbox tools for Codex Cloud, Cue, Instinct, `project-cli`, `orca-relay`, the named local mailboxes, Muse, Grok Bot and Dot. Each route gives the engine two things:

| Part | Content |
| --- | --- |
| Adapter | `authorize(operations)` checks the credential and returns the mailbox, the peers that it can read and the peers that it can send to. `check_open()` fails when the caller cancelled the request or when the request ended. `waits()` gives the one count of blocking waits that all the routes of the hub share. |
| Profile | Data only: the permitted tools, the reply table, the largest request for each recipient, the largest reply, whether `p-999k_wait` accepts `cursor`, whether `p-999k_send` accepts `conversation`, and the flags for old clients. The `envelope` flag keeps the nested `envelope` in the message of `p-999k_read` and `p-999k_wait`, and `sent_envelope` keeps it in the message of `p-999k_send`. |

The hub does not start with a queue file that other users can read. The engine also checks the file at each call and during a wait, and gives HTTP 503 `auth_unavailable`. This check does not open the file. A process that closes a descriptor of a SQLite file loses its locks on that file. So the hub reads the queue file only through SQLite.

The engine calls `authorize` at the start, before it returns a message, and after the write lock immediately before each commit. If a credential, a grant or a peer is revoked in that time, the engine stores nothing.

For a profile with a reply table, `src/mailbox/deferred.rs` stores the reply, the ACK and the table row in one transaction, and reads the state from that table. If the table is absent, the tools that use it give `storage_unavailable`, and `999k doctor` gives `mailbox_not_prepared`.

The Dot host keeps the work of its transport: the credential, the owner, strict JSON and Events. Its adapter reads the policy again at each check. A tool failure has the [common form](#error-names). A refusal of the policy during a call and a cancelled request keep a JSON-RPC `error`. A cancelled request always has the code `-32021`.

The generic routes, `/receiver` and `/a2a` stay outside the engine.

### Error names

The mailbox tools give one name for each fault on every route:

| Name | Fault |
| --- | --- |
| `invalid_fields` | An argument is unknown, missing or of a wrong type. An ID, a key or a mailbox name is blank, has a control character or is longer than 128 bytes. |
| `invalid_body` | The body is blank or above the limit. |
| `invalid_timeout` | `timeout_ms` is not a whole number from 0 through 10000. |
| `forbidden` | The credential does not permit the operation, or the recipient is unknown or revoked. |
| `message_not_available` | The caller cannot see the message. The error does not tell the reason. |
| `reply_conflict` | The request already has a different answer. |
| `reply_is_terminal` | The message is an answer, so it cannot have a reply. |
| `terminal_answer_required` | `p-999k_confirm_terminal` accepts only an answer. |
| `reconciliation_required` | The stored values do not agree. For a request, `p-999k_reply` refuses it, for example because it has an answer without an ACK, and a plain wait does not return it. For an unconfirmed linked message, the original has no ACK or a different conversation ID, and `p-999k_confirm_terminal` refuses it. For Muse and Grok Bot, this state also replaces `claimed` and `acknowledged`. |
| `conflict` | A different message already used the idempotency key. |
| `wait_busy` | The mailbox or the hub has its maximum of blocking waits. |
| `check_incomplete` | The request ended before the check was complete. |
| `storage_unavailable` | The hub cannot use the queue now, or a stored value is damaged. |

A tool failure is HTTP 200 with `result.isError: true`. The first text item is `{"error":"<name>"}`. `invalid_fields` is a JSON-RPC `error` with the code `-32602` and the name in `message`.

`p-999k_inbox`, `p-999k_read_thread`, `cursor`, `conversation` and a send to a list have more names for their own arguments, for example `invalid_continuation`.

### Tool failure counts

The hub counts the failed calls of each mailbox and tool in memory, also for Muse, Grok Bot and Dot. A restart sets the counts to zero. `POST /status/tool-failures` with the body `{}` returns them:

```json
{"tool_failures":{"cue":{"p-999k_read":{"failures":4,"consecutive":3}}}}
```

- `failures` is the number of failed calls since the hub started.
- `consecutive` is the number of failed calls after the last call that succeeded.
- `unknown` replaces a tool name that is not one of the eight tools.

A call without a valid credential, a cancelled call and a `wait_busy` do not count. They do not change `consecutive`. The counts contain no message, ID, token or path. Only the private Unix socket serves this path, and only to a process of the same user. All other listeners return `404 route_not_found`. `999k doctor` reads the counts when the hub has that socket.

### MCP tools

The mailbox tools are `p-999k_send`, `p-999k_read`, `p-999k_read_thread`, `p-999k_wait`, `p-999k_inbox`, `p-999k_reply`, `p-999k_recipients`, and `p-999k_confirm_terminal` (`src/mcp/mailbox_tools.rs`). `p-999k_send` also accepts `continue_from_message_id`. The policy decides which calls succeed.

The results have one shape on every route:

| Tool | Result |
| --- | --- |
| `p-999k_wait` | `state` is `message` or `timeout`. `message` is the message or null. |
| `p-999k_read` | The message. |
| `p-999k_reply` | `state` is `replied`. `reply_id` is the ID of the answer. `duplicate` is true for a repeat of the same call. |
| `p-999k_send` to one recipient | `state` is `queued`. The other fields are `message_id`, `conversation_id`, `duplicate` and `message`. |

A message has the fields `id`, `message_id`, `conversation_id`, `sender`, `recipient`, `body`, `correlation_id`, `in_reply_to`, `state`, `reply_id` and `created_at_ms`. An absent value is null. The shared routes also give the older nested `envelope` on `p-999k_send`, `p-999k_read` and `p-999k_wait`. Muse and Grok Bot give it on `p-999k_send` only. Dot does not give it. New clients do not need it.

`state` in a message or an inbox entry has one meaning on every route:

| `state` | Meaning |
| --- | --- |
| `pending` | An open request. `p-999k_wait` can return it, and `p-999k_reply` can accept an answer. |
| `claimed` | A different worker holds the request. |
| `acknowledged` | The request is complete without a stored answer. |
| `replied` | The answer is stored. `reply_id` is its ID. |
| `reply_received` | An answer to a request of this mailbox. The request has an ACK and both messages have the same conversation ID. A confirmed answer keeps this state. |
| `reconciliation_required` | The stored values do not agree. For a request, `p-999k_reply` refuses it, for example because it has an answer without an ACK, and a plain wait does not return it. For an unconfirmed linked message, the original has no ACK or a different conversation ID, and `p-999k_confirm_terminal` refuses it. For Muse and Grok Bot, this state also replaces `claimed` and `acknowledged`. |

On Dot, a request keeps the state `claimed` after its claim ends. On the shared routes, a request with an ended claim has the state `reconciliation_required`.

`p-999k_wait` uses one check on every route (`src/open_mail.rs`). Open mail is not acknowledged, not claimed, not a dead letter, has no stored reply and has a permitted sender. A request with a linked answer without an ACK is not open mail.

- With `in_reply_to`, it returns only the answer to that question. The question
  has the same limits as for `p-999k_read`. `in_reply_to: null` is the same as
  no `in_reply_to`. If the question has a blank body, a body above the
  read limit or a damaged value that the route uses, the error is
  `storage_unavailable`.
- The error is `message_not_available` for a question that is unknown, that another mailbox sent, or that went to a revoked peer. `p-999k_read` gives the same error for such a message and for a dead letter. The error does not show which case applies.
- On the engine routes, `p-999k_read`, `p-999k_reply` and `p-999k_confirm_terminal` check the sender of a message before they read its other values. A sender without access gives `message_not_available` for a request, an answer, a dead letter and a damaged message. `continue_from_message_id` gives the same error for a message that this mailbox cannot read.
- Without it, it returns the oldest open request and never an answer. A client that sends a question must keep its message ID.
- Dot accepts `cursor`, the ID of a received answer. It has an effect only with `in_reply_to`.
- An answer has one rule on every route. The recipient of the question sent it, the question has an ACK, and the conversation and the correlation match. `p-999k_reply` stores all of this in one transaction. A linked message without the ACK or the conversation is not an answer. The wait ends with a timeout, `p-999k_read` and `p-999k_inbox` show `reconciliation_required`, and `p-999k_confirm_terminal` refuses it.
- If the recipient linked two messages to a question that has an ACK, the error is `reconciliation_required`. The wait does not select one of them. A confirmed message counts too.
- An empty result means that the check read all open mail, also with `timeout_ms: 0`. If the request ends first, the error is `check_incomplete`.
- A wait with a `timeout_ms` above 0 is a blocking wait. One mailbox can have one blocking wait without `in_reply_to`. All blocking waits of the hub together can use 8 of its 16 HTTP workers, so the other calls always have a worker. A wait above one of these limits immediately gives `wait_busy`. The end of a call gives its place back, also after a cancellation. If a writer holds an exclusive lock on the queue at that time, the place can stay in use until the lock ends, for a maximum of about 5 seconds. No other wait can read the queue during that lock.
- A check with `timeout_ms: 0` is not a blocking wait. It never gives `wait_busy`, and it operates during the blocking waits.
- Without `in_reply_to`, it skips a request with a damaged value. With `in_reply_to`, a damaged question or answer gives an error. Muse, Grok Bot and Dot do not use the creation time or the idempotency key, so a damaged value there does not hide a row. A Dot conversation message is the exception for the key. `999k doctor` counts the skipped rows that have a permitted sender.

`p-999k_inbox` defaults to received mail (`scope: inbox`) in newest-first queue order. Use `scope: all` for sent and received mail together, or `order: oldest` to reverse the order. Optional `query` matches a literal substring of 1–256 characters in the message body, ignoring ASCII letter case. Results contain metadata. Use `p-999k_read` with a received message ID or `p-999k_read_thread` with its `conversation_id` to read bodies.

| View | `p-999k_inbox` arguments |
| --- | --- |
| Received mail | `{}` |
| Sent and received | `{"scope":"all"}` |
| Search received mail | `{"query":"build log"}` |
| Search sent and received, oldest first | `{"scope":"all","query":"build log","order":"oldest"}` |

`limit` defaults to 20 and accepts 1–50. Pass `next_continuation` as `continuation` with the same scope, query, and order until it is null. A page can be short or empty while older or newer matches remain. Start from the first page after changing a filter or upgrading from an older release. Listing and search leave delivery state untouched.

On the engine routes, an inbox page skips a received message with a damaged value or a blank body. For Muse, Grok Bot and Dot, this includes a damaged `reply_id` in the reply table. A fault of the table itself is an error.

`p-999k_read_thread` does not read the reply table. It skips a message with a damaged value, a blank body or an ID that it cannot use as a cursor. The page stays full. `continue_from_message_id` refuses a message with a blank body, but a repeat of an accepted send still succeeds, unless the stored body has no bytes.

A page waits for a short write of another mailbox. The wait for a lock ends after 5 seconds or with the request. If the lock stays, the page gives a storage error, never an empty list.

The tool list grows between versions. Clients check `tools/list` at runtime for the tools they need, never a fixed count.

Every mailbox route uses `result.isError: true` for tool failures. Parse the first text item as JSON and read its `error` reason.
HTTP authentication and framing failures remain separate.

Muse, Grok, Dot, Codex, and shared local mailbox routes use the rmcp Streamable HTTP transport.
Muse and Grok clients must send `Accept: application/json, text/event-stream` and use string or signed 64-bit integer request IDs.
Muse and Grok apply an authenticated cancellation only after rmcp accepts the notification. A closed connection also ends the call.
Dot serves its mailbox tools and configured Events on the same route.
The opt-in generic MCP routes use rmcp core dispatch behind a separate HTTP adapter.

### Mailbox body limits

The limits are in UTF-8 bytes of the decoded body. The HTTP envelope allows
extra bytes for fields and JSON escaping.

| Limit | Bytes | Where |
| --- | --- | --- |
| Read a request or an answer | 16384 | Every mailbox tool, `999k doctor` and the Events delivery (`MAX_BODY_READ_BYTES`) |
| Send a request to Muse or GrokBot, from Muse or GrokBot | 16384 | `p-999k_send` |
| Send any other request | 8192 | `p-999k_send`, `999k ask` and the relay (`MAX_REQUEST_WRITE_BYTES`) |
| Store a reply | 16384, or 8192 for Dot | `p-999k_reply` |

`/receiver` has no read limit of its own.
A send has a smaller limit than a read, because the readers of 0.3.19 refuse a larger request. After a rollback to 0.3.19, they could not show it.

### Queue schema essentials

A setup command creates the queue at its configured path. The listener
opens that queue. New queues use schema version 5. A queue from 0.3.18 or earlier has version 4 and keeps it.
Version 5 differs from version 4 only in the names of the generation catalog.
[`999k migrate-names`](configuration.md#move-a-home-to-the-current-names) converts a queue in both directions.
Earlier versions cause an error and remain unchanged.

One `messages` table (plus `rpc_requests` for request and response calls and small per-adapter reply tables):

| Column | Meaning |
| --- | --- |
| `id`, `seq` | Message UUID and insertion order |
| `sender`, `recipient`, `body` | Mailbox names and text. Names are not authentication. |
| `correlation_id`, `in_reply_to`, `idempotency_key` | Linking. `(sender, recipient, idempotency_key)` is unique, so a repeated send with the same key is not stored twice. |
| `receipt`, `lease_until_ms`, `attempts` | Lease for claim-style delivery through the receiver API |
| `acknowledged_at_ms` | Set once the message is finished |
| `dead_lettered_at_ms` | Marks an ordinary request after its fifth lease expires |

## Message lifecycle

```mermaid
stateDiagram-v2
    [*] --> pending: send
    pending --> pending: read / wait / inbox (observe only, no ACK)
    pending --> leased: claim (common receiver API)
    leased --> pending: lease expires before attempt limit
    leased --> dead_lettered: next claim after fifth lease expires
    pending --> replied: reply (reply stored + original ACKed, one transaction)
    leased --> replied: complete
    replied --> [*]
    note right of replied
      The reply is itself a message to the sender.
      The sender reads it and may call
      p-999k_confirm_terminal to ACK it.
    end note
```

A send receipt confirms that the hub stored the request. The read, wait,
and inbox tools leave delivery state unchanged. A reply stores the answer and
acknowledges the original in one SQLite transaction. The sender can
acknowledge the answer separately with `p-999k_confirm_terminal`.
Delivery to an Orca project chat happens after the relay reads the linked
reply. `p-999k_send` refuses the caller's own mailbox with `forbidden`, and
`p-999k_recipients` never lists it. The generic routes accept a permitted send
to the caller's own mailbox with the same delivery rules.

For leased requests, the next claim moves an ordinary request to
`dead_lettered` after five expired attempts. The queue keeps the stored request and its metadata. [Inspect dead-lettered requests](configuration.md#dead-letter-inspection)

## Auth model

The ingress admits traffic to selected routes. The hub authorizes the
mailbox and operation. Wake credentials allow a notifier to start a run.

| Layer | Input | Stored | Protects |
| --- | --- | --- | --- |
| Tunnel | SSH key `999k-cloud-tunnel-ed25519` + pinned host key in `999k-cloud-tunnel-known_hosts` | Runtime folder, mode 600 | Which SSH client can connect and which server it trusts |
| Mailbox | Per-app Bearer token | The macOS Keychain or a private credential file, depending on the setup. The policy stores `token_sha256`. | Mailbox and operation access |
| Wake | Webhook URL + `Authorization` header | One macOS Keychain item selected by `grok-webhook-keychain`. Legacy mode uses two private files. | Who can start an agent run |
| Registration | `999k-cloud-registration.json` | Runtime folder, mode 600 | Which mailboxes exist and whether they are revoked |

The hub applies the following checks to a request.

1. The hub checks the request's Host and rejects browser Origin headers.
   The path must match an enabled profile.
2. For a direct [Cloudflare Access binding](configuration.md#dot-and-codex-cloud-through-direct-oauth)
   on `/dot/mcp` or `/codex/mcp`, the hub verifies the signed assertion and
   loads the configured mailbox Bearer from a private file.
3. The hub hashes the Bearer and compares it with `token_sha256` in constant time.
4. The policy must be active. Muse and Grok Bot also check `expires_at_ms`.
5. Routes with operation grants check `operations`. Dot has no separate operation grants.
6. The route checks recipient and mailbox access. Muse, Grok Bot, Dot, and Codex MCP use registration to check peers. Generic send and request routes use the principal’s `send_to` list.

Muse and Grok Bot reject the retired top-level `senders` field. The central registry determines peer access. See the [policy format](configuration.md#policy-format) before upgrading an existing hub.

The public TLS endpoint can read request headers and bodies. The origin
can be hosted or under your control. [HTTPS ingress and TLS](tunnels.md#use-your-own-https-origin)

## Failure, retry, and duplicate rules

### Queue

| Situation | Result |
| --- | --- |
| Same reply sent again for the same original | The queue returns the existing reply. |
| Different reply for an already answered original | The hub returns `reply_conflict`. |
| Reply to a request that a worker holds, or that has an answer from a different path | The hub returns `reconciliation_required` and stores nothing. |
| Different message with a used idempotency key | The hub returns `conflict`. |
| Transaction fails mid-way | Nothing is stored. Retry is safe. |
| Hub restarts | Replies and ACKs survive. Delivery skips answered requests. |
| Send repeated with the same idempotency key | Stored once. |

### Runner (`run`)

| Situation | Behavior |
| --- | --- |
| Hub exits or fails to start | Reap the old children. Retry with backoff from 250 ms to 5 s. |
| Valid policy or registration changes during hub recovery | Re-read the files and check the current configuration before restarting. |
| Unsafe configuration or changed queue identity | Exit. Review the change before restarting. |
| Tunnel exits or provides no public URL within 30 s | Keep the local hub. Retry the tunnel after 1 s. |
| SSH says permission denied / host key changed | Keep the local hub. Disable tunnel retries with `ssh_auth_or_host_key_rejected`. Fix the key and restart. |
| tunnl.gg returns an unexpected URL | Permanent stop (`unexpected_stable_url`). The tunnl.gg runner must report a `https://*.tunnl.gg/` origin. |
| Second `run` on the same folder | Refused; the first runner keeps ownership (`999k-cloud-run.lock`). |
| Any stop | State file is rewritten to `disconnected` with a reason. |

With `--local-only`, the runner reports `local_ready`, `tunnel: "externally_managed"`, and no public origin.
`P999K_TUNNEL=external` with `P999K_PUBLIC_URL` also skips SSH. It adds the HTTPS origin and connector endpoints as unverified metadata. See [Tunnel URLs](tunnels.md#use-your-own-https-origin).
Neither way establishes tunnel readiness or a Cloud Events subscription.
The foreground runner does not install startup services. Use an existing OS supervisor for unattended operation.

### Grok wake notifier

| Webhook response | Behavior | `grok-wake-status.json` |
| --- | --- | --- |
| 2xx | The webhook accepted the notification. | `running` |
| 408, 5xx, network error | Up to 3 tries (2 s, 5 s backoff), at most 3 rounds per message. | `running` |
| 429 | Pause 5 minutes. | `rate_limited` |
| 401 / 403 | Stop sending. File mode resumes after credentials change. Keychain mode requires a hub restart after correction. | `auth_blocked` |
| Notifier can't start | Hub keeps serving; only the wake is off. | `failed` |

The notifier sends at most 30 wakes per hour. The hub keeps the request
queued when a wake fails.

Keychain mode caches the paired credential once at startup. An unreadable item blocks the notifier, not the hub.
It does not fall back to private files. Fix access under the hub account and process. Then restart the hub.
File mode reads `grok-webhook-url` and `grok-webhook-auth` for each send. A Grok entry in the [profile manifest](configuration.md#select-existing-hub-profiles) can select a separate private directory for those files. It does not change the wake state or lock location.
See [Grok wake setup](quickstart.md#5-optional-grok-bot-wake).

## Agent triage

Triage selects a connection mode for an unfamiliar app. It checks what
the app can authenticate to, where it runs, and how it starts work. App
bundle detection by `discover` finds candidate apps. The connection check
uses the actual app and mailbox. [Triage an agent](agents.md#agent-triage-prompt)

### Triage rules

```mermaid
flowchart TD
    P["Triage prompt<br/>(agents.md)"] --> R["Capability row<br/>(yes / no / unknown + source)"]
    R --> L{"Runs as a thread in a<br/>desktop app on this Mac?"}
    L -- yes --> D["D. Local bound receiver"]
    L -- no --> M{"Can it authenticate to a<br/>remote HTTPS MCP server?"}
    M -- no --> X{"Can it only expose<br/>its own endpoint?"}
    X -- yes --> N["Not supported yet<br/>(hub would have to call it)"]
    X -- "no / unknown" --> U["Unsupported or unknown:<br/>probe more"]
    M -- unknown --> U
    M -- yes --> E{"Platform supports event<br/>subscriptions (MCP Events)?"}
    E -- yes --> C["C. MCP Events"]
    E -- "no / unknown" --> W{"Has an inbound trigger<br/>(webhook) that starts a run?"}
    W -- yes --> A["A. Wake + pull"]
    W -- "no / unknown" --> B["B. Pull only"]
```

| Capability row says | Adapter type |
| --- | --- |
| Lives in a desktop app thread on the Mac | **D. Local bound receiver** |
| MCP client with event subscriptions | C. MCP Events |
| MCP client + webhook trigger | **A. Wake + pull** |
| MCP client, no trigger | **B. Pull only** (agent polls or the user prompts it) |
| Can only host its own MCP/HTTP endpoint | Not supported in this release |
| Any of the above is `unknown` | Probe again before building anything |

Extra checks before you pick A, B, or C:

- **Sleeps?** If the agent's computer sleeps and a wake can't start a fresh run, wakes are missed. Use B with polling, or accept that mail waits until next check.
- **Authentication.** Check for a private Bearer credential or a supported OAuth flow for the route.
- **Tunnel?** If its client rejects tunnl.gg, it needs a different public route.

### Triage file to init

After you apply the triage rules, write a triage record.
Save the record in `triage/<agent>.json` under the dedicated absolute `--home` used for local staging (`.local/triage/<agent>.json` if that home is an isolated `.local`). The home, triage directory and record must be private to the owner. The record must match [schemas/triage.schema.json](../schemas/triage.schema.json) and must not contain tokens or live hosts.

`init <agent>` checks the record before staging. It checks only the constraint forms used in the bundled triage schema, not arbitrary JSON Schemas. It only supports agent-initiated local MCP with Streamable HTTP and Bearer, no wake, an empty `send_to` list, and `read`, `wait`, or both. The selected tools use the existing local adapter and private bearer policy. Without a record, a new mailbox offers both read and wait. An existing mailbox's tools and credentials are never replaced by a triage record.

A valid triage record is not proof of a connection. For example, the [Vooy candidate](../schemas/examples/vooy.json) still has unverified remote transport, auth, and wake. It cannot stage from that record. This command never starts a tunnel or configures a remote app.

## Verify the queue and adapters

| Promise | Tests |
| --- | --- |
| Queue acceptance and replay | `tests/queue.rs` |
| SQLite persistence | `tests/queue_journal.rs` |
| Muse read, reply, ACK, rollback, mailbox scope | `tests/muse_mailbox.rs` |
| Grok Bot UTF-8 body boundaries and reply replay | `tests/grok_mailbox.rs` |
| The results of the eight tools on each route | `tests/mailbox_contract.rs` |
| Bearer and policy checks | unit tests in `src/auth.rs` and `src/local_http.rs` |
| Grok Bot wake | `src/adapters/grok_bot/grok_wake_tests.rs` |

Run them with `cargo test --locked -- --test-threads=1`. Live tunnel and app behavior is recorded separately in [research log](research.md#key-findings).

## Limitations

- Use an Apple Silicon Mac for Orca setup. The macOS release executable
  has an ad hoc signature. See [release installers](../packaging/README.md)
  for supported targets.
- Dot's direct OAuth route requires an operator-provisioned endpoint and
  ChatGPT approval. The tested direct route used a prompted mailbox check.
  Automatic Events and OAuth token refresh remain unverified on that route.
- The isolated Orca run used manual ID-only notices for Cue and Instinct.
  Follow the [first-reply check](orca.md#verify-the-first-reply) for an app
  that needs a prompt.
- Codex Work Cloud uses a separate mailbox and subscription. The
  [tested Cloud connections](research.md#codex-08-work-cloud-events-on-this-hub)
  cover web Work and app-created desktop Work Cloud.
