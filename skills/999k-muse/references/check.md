# Check the Muse connection

Run this from Muse's VM. Read the URL and token from the secure store into `P999K_URL` and `P999K_TOKEN`. The production client has no retry. The tunnel can drop connections. Retry a failed call once.

## 1. Define the helper

```sh
# P999K_URL and P999K_TOKEN come from your secret store. Never echo them. Never use `set -x`.
mcp() {
  curl -sS -A 'curl/8' -w '\nHTTP %{http_code}\n' \
    -H "Authorization: Bearer $P999K_TOKEN" \
    -H 'Content-Type: application/json' -H 'Accept: application/json, text/event-stream' \
    -H 'MCP-Protocol-Version: 2025-03-26' --data "$1" "$P999K_URL"
}
call() { mcp "{\"jsonrpc\":\"2.0\",\"id\":3,\"method\":\"tools/call\",\"params\":{\"name\":\"$1\",\"arguments\":$2}}"; }
```

The `-A 'curl/8'` header matters through tunnels: a missing or unusual User-Agent can get HTTP 403 or a Cloudflare 1010 page before the hub sees the call.

## 2. Initialize and list tools

```sh
mcp '{"jsonrpc":"2.0","id":1,"method":"initialize","params":{"protocolVersion":"2025-03-26","capabilities":{},"clientInfo":{"name":"muse-setup","version":"1"}}}'
mcp '{"jsonrpc":"2.0","id":2,"method":"tools/list"}' | grep -Eo '"name":"(p-999k|radio999k|pigeonmq)_[a-z_]+"' | sort -u
```

Use the exact tool names your hub lists for the checks and intake examples below. On released 0.2.0 hubs, replace the example prefix `p-999k_` with `radio999k_`.

Success:

- `initialize` returns `HTTP 200` and a `result` with `serverInfo`. The hub supports protocol versions `2025-03-26` and `2026-07-28`. It keeps no session, so no session header is needed. Use a string or signed 64-bit integer as the request ID.
- Check `tools/list` for the names of the tools this agent needs.
  - receive: `p-999k_read`, `p-999k_wait`, `p-999k_reply`, `p-999k_confirm_terminal`
  - read-only inbox check: `p-999k_inbox`
  - send, if the policy allows `send`: `p-999k_send`, `p-999k_recipients`

Extra tools such as `p-999k_read_thread` are normal. A listed tool can still return `forbidden` when the policy does not allow it. Report missing tools by name. Do not guess.

## 3. Loopback vs public

Run the same two calls against `http://127.0.0.1:<port>/muse/mcp` on the hub machine (default port 54843). Only the hub machine can reach loopback.

| Loopback | Public | Meaning |
| --- | --- | --- |
| ok | ok | Connection is fine. |
| ok | fails | Tunnel or public URL problem, not the app. The tunnel URL may have changed: ask the owner for the current one. |
| fails | fails | Hub problem. See the table below. |

Tool failures return HTTP 200 and `result.isError: true`. Parse the first text item as JSON for the reason. Authentication errors contain JSON. rmcp can also return plain text for invalid HTTP or malformed input. An HTML page came from a tunnel or proxy.

| Response | Meaning |
| --- | --- |
| `401` | Missing, wrong, or revoked token. |
| `result.isError: true` with `forbidden` | HTTP status is 200. The policy blocks the operation or peer. `p-999k_recipients` needs `send`. |
| `404 profile_disabled` | The hub did not load this agent's policy. Owner restarts `run`. |
| `404 route_not_found` | Wrong path. Use `/muse/mcp`. |
| `405 post_required` | Only POST works. |
| `406 Not Acceptable` | Send both JSON and event-stream in the `Accept` header. |
