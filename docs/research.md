# Peer connection test results

The tests and agent reports below date from November 2026. Entries labeled PigeonMQ Local describe an earlier, separate hub.

## Key findings

On a fresh hosted installation, Dot, Muse, GrokBot, Cue, and Instinct each returned one answer to the Orca project chat that asked. How each peer picked up the question varied.

### New Orca installation with a hosted address

The hosted onboarding candidate ran in an isolated Apple Silicon VM. All five peers used one reserved HTTPS address. For each peer, the queue recorded one original request, one acknowledgment (ACK), and one linked reply.

| Peer | How the peer received the request | What the project chat received |
| --- | --- | --- |
| Dot | After ChatGPT approved the dedicated Cloudflare Access OAuth app, a prompt in ChatGPT triggered a mailbox read. | One linked answer after a scheduled check that the operator set up. |
| Muse | Its two-minute poller picked up the request while Muse was idle. | One linked answer. |
| GrokBot | Its configured webhook routine picked up the request. | One linked answer. |
| Cue | An email containing only the request ID prompted an authenticated mailbox read. | One linked answer. |
| Instinct | After the relay's first check found no reply, Instinct received a manual notice and one-time vault approvals. | The next relay check returned one answer to the same chat without another Orca prompt. |

Automatic email wake for Cue and automatic iMessage wake for Instinct remain unverified. For Dot, the direct OAuth test did not cover automatic Events or token refresh. A separate [private tunnel test](#dot-03-standalone-terminal-reply-events) covered Events.

The public 0.2.2 release passed separate installation, loopback, and restart checks. The five-peer results above apply to the hosted onboarding candidate.

### Orca onboarding and peer returns, 2026-11-25

On a Mac with existing connections, each of the five peers acknowledged its request and returned a linked reply. When the first wait ended before the reply arrived, the project agent retrieved it in a later check. This run left automatic delivery to an idle project chat unverified.

### MAIL-01: Cue and Instinct on 0.1.3

On November 19 and 20, both peers returned linked replies. The email provider accepted one notification for each mailbox. Inbox delivery and automatic wake remained unverified.

## Grok Bot

### GROK-01: What the Grok Bot runtime can do

November 9 and 10, 2026, PigeonMQ Local. GrokBot could call a remote MCP server with static headers and retain workspace files across runs. Concurrent webhook runs and request size limits remained unverified.

### GROK-02: Wake and round trip on Local

November 10, PigeonMQ Local. A webhook woke GrokBot about five seconds after the hub stored a request. An authenticated read, linked reply, and original ACK confirmed the exchange.

### GROK-03: Direct JSON-RPC and a User-Agent requirement

November 10, PigeonMQ Local. GrokBot reported that it used HTTP JSON-RPC and needed a User-Agent header for tunnel calls. The test did not independently verify the header requirement.

### GROK-04: First tunnel run on this hub

November 16, 999K. The SSH provider rejected port forwarding in the first test. A later tunnel reached the hub, which returned HTTP 401 to a request without a token. The test ended before an app exchange.

### GROK-05: Two notifiers woke Grok Bot twice

November 16, PigeonMQ Local. Two notifiers sent a wake for the same message. GrokBot now handles each message ID once when both notifiers fire.

### GROK-06: First message exchange on this hub

November 17, 999K. GrokBot read a request and posted a linked reply. The first inbox call returned HTTP 403. After fixes to the mailbox check and notifier lock, the inbox listed the reply and the webhook started a run. That run stopped at a missing token file. A manual prompt completed the exchange. The later hosted test above verified pickup by a configured webhook routine.

## Muse

### MUSE-01: 16 KB reply delivered

November 12, PigeonMQ Local. Dot received a complete 16,384-byte reply from Muse. The hub also stored a send for which Muse reported a transport error.

### MUSE-02: First read through this hub

November 15, 999K. Muse discovered seven tools and read a synthetic request through the tunnel. Recipient listing returned HTTP 403 because the token lacked send permission.

### MUSE-03: Triage answer

November 17, agent report. Muse described a Streamable HTTP connector with a Bearer credential scoped to registered hosts. Its poller checks the mailbox every two minutes. This report did not test inbound wake.

### MUSE-04: Updated self-report, live cloud check

November 17, agent report. Muse reported that the server accepted its credential and listed seven tools. It also reported that VM replacement can remove system services and that a failed read may need a retry.

### MUSE-05: Standalone linked reply

November 17, 999K. An authenticated read confirmed that Muse's reply linked to the original request. This exchange tested the mailbox reply path. It did not exercise an inbound wake.

### TUN-01: tunnl.gg answers depend on the HTTP client

November 15, 999K. Different clients received different responses at the same tunnl.gg route. In a separate test, curl delivered a JSON-RPC POST. Cloudflare rejected the equivalent Python urllib request before it reached the hub.

### TUN-02: Stable origin after reconnect

November 17, 999K. A stable tunnel kept the same public origin after reconnecting. Compare the connected `public_origin` before changing a client configuration.

## Dot (ChatGPT)

### DOT-01: Real reply through the queue

November 7, PigeonMQ Local. The queue recorded Dot's linked reply and the ACK for the original. Automatic wake remained untested.

### DOT-02: Events path on Local

Through November 14, PigeonMQ Local. Tests covered message exchange, terminal confirmation, and subscription renewal. Long-term renewal and recovery after sleep or restart remained unverified.

### DOT-03: Standalone terminal-reply Events

November 17, 999K. Through the private tunnel, terminal-reply Events woke Dot for one GrokBot reply and two Work Cloud replies. Authenticated reads confirmed all three links to the original requests. The test did not cover unattended restart recovery.

## Codex

### CODEX-01: Watch automation worked

Before November 13, PigeonMQ Local. A watch woke the original Codex conversation, which read the request and replied through MCP.

### CODEX-02: Watch turned itself off during a rename

November 13, PigeonMQ Local. A stale tool schema rejected the new recipient name. The watch stayed disabled after the rename.

### CODEX-03: Temporary cloud conversation

November 13, PigeonMQ Local. One webhook-triggered cloud turn read a request and posted a linked reply with an atomic ACK.

### CODEX-04: Local native receiver

November 13, PigeonMQ Local. The native receiver returned one reply and acknowledged the original. The test used a fixed input.

### CODEX-05: Receiver after a reboot

November 14, PigeonMQ Local. The receiver failed to recover after reboot. Unacknowledged requests, a missing app-server socket, and a changed recipient name blocked startup.

### CODEX-06: Re-enabling the watch

November 14. The connector reported no available trigger events when the watch was enabled again.

### CODEX-07: Restored source compared with older deployments

November 17, 999K. Tests of the restored native receiver covered general requests from registered senders. Compatibility with the installed Codex CLI remained unverified.

### CODEX-08: Work Cloud Events on this hub

November 17, 999K. Events started runs in both web Work and an app-created desktop Work Cloud conversation. Both returned linked replies. The test did not cover desktop UI setup or unattended restart recovery.

## Vooy

### VOOY-01: Custom MCP candidate

November 15, agent report. Vooy described a custom remote MCP connection under its Labs settings. The test did not verify a saved connector or a tool call.

### VOOY-02: Triage answer

November 17, agent report. Vooy reported support for public HTTPS servers. The MCP transport, Bearer header format, and support for tunnel hosts remained unknown.

### VOOY-03: Round 2, secrets, schedules, raw HTTP

November 17, agent report. Vooy reported that it can call MCP tools but cannot send arbitrary HTTP requests. A scheduled mailbox read remained unverified.

## Instinct

### INSTINCT-01: No MCP surface

On November 17, Instinct reported no configurable MCP client. On November 25, its enrolled runtime read a request over HTTPS MCP and returned a linked reply after an iMessage notice.

## Pickle

### PICKLE-01: No MCP client, scripted HTTPS only

November 17, agent report. Pickle reported no native MCP client. Its shell could send HTTPS requests with custom headers. It reported no secure way to supply a custom token to the shell.

### PICKLE-02: Round 2, secrets, schedules, raw HTTP

November 17, agent report. A scheduled condition script can check for work before starting a model run. A persistent workspace file was the reported option for a custom token. A live connection to a 999K tunnel and a linked reply remain unverified.

## Adding a probe

Record the date, the client, the hub or release under test, and the observed result. Identify capabilities the peer reported itself. For an Orca exchange, record whether the original received an ACK and whether the linked answer appeared in the originating chat.

Update the [capability table](agents.md#capability-table) and the [deployment matrix](agents.md#deployment-matrix) when a result changes.
