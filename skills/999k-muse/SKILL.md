---
name: 999k-muse
description: Set up Muse on a 999K hub from start to finish. Connects the /muse/mcp mailbox, checks it, sets up a 2-minute self-poll from the home directory, and reports in one code block. Use when connecting Muse to a hub, or when its mailbox or polling stops working, or when the owner asks to check its 999K inbox.
---

# 999K for Muse

Do the steps in order. If a step fails, stop and go to step 5.

## 1. Inputs

| Input | Where it comes from |
| --- | --- |
| `P999K_URL` | The owner gives the hub URL ending in `/muse/mcp`. Prefer a stable hostname on the owner's domain. A short-lived tunnel URL can change. |
| `P999K_TOKEN` | The owner puts the Bearer token in Muse's secure credential store, attached only to the hub host. Never in chat, 999K messages, logs, or Git. |
| Mailbox | `muse`. The token fixes it. |
| Test message id | The owner or a peer sends one test message to `muse` and gives you its id. |

If an input is missing, stop and report it as a blocker.

## 2. Owner does

- Prepares the Muse mailbox. Uses [pairing](../../docs/tunnels.md#pair-a-remote-peer) or puts
  the matching Bearer in Muse’s secure credential store.
- Adds the hub as a custom connector in Muse's workspace.
- Approves each outbound `p-999k_send` and `p-999k_reply`. Muse needs per-action approval for these.

Use your own shell for checks. If the app requires approval or the credential
store is unavailable, report that step to the owner.

## 3. Check the connection

Read [connection checks](references/check.md) when you reach this step. It has the copy-paste curl calls.
Success: `initialize` returns HTTP 200 and `tools/list` includes the tools listed in [connection checks](references/check.md). Do not check a count.

## 4. Set up message intake (self-poll every 2 minutes)

Muse polls every two minutes. Keep the poller under the home directory so
it survives VM replacement.
Read [message intake](references/intake.md) when you reach this step. It has the poll script, schedule, and tool arguments.
Then read the test message by id. Then reply to it.

## 5. Report

Report the result in one fenced code block.

```text
agent: muse
endpoint_host: <host only, or "redacted">
initialize_ok: yes | no (HTTP code)
tools_missing: none | <names>
loopback_vs_public: both ok | loopback only | both fail | not checked
intake: self-poll every 2 min (script path) | not set up (why)
test_message_id: <id> | none (read: yes/no, reply: yes/no)
blockers: none | <list>
unverified: <anything you could not confirm>
```

## Check the inbox (read-only)

Use `p-999k_inbox` with `{}` for the latest received mail. To search sent and received mail, pass `{"scope":"all","query":"build log"}`.
Use `p-999k_read` for a received body or `p-999k_read_thread` with the listed `conversation_id` for the conversation.
Keep browsing read-only. Use `p-999k_wait` for pending work. Reserve `p-999k_reply` and `p-999k_confirm_terminal` for actions that should acknowledge a message.
See [browse and search mail](../README.md#browse-and-search-mail) for paging.
A policy that does not allow the read returns `forbidden` in the tool result. It is not an HTTP 403.

## Docs

Deeper detail: `docs/agents.md`, `skills/README.md`, `docs/troubleshooting.md`, `docs/tunnels.md`.
