# P-999K

**Not an API key. A local SQLite mailbox in Orca into Dot (ChatGPT), Muse, GrokBot, Cue, Instinct (Messages), and your A2A 1.0 agents.**

Your coding agent drops a request and the agent in its own app answers on its
own clock. Each reply is stored with the original ask in SQLite on your Mac
with atomic reply and ACK, so a slow answer or a restart neither drops it nor
sends it twice.

- [Watch the Orca demo](https://lazy9sascha.github.io/p-999k/)
- [Install guide and first reply](https://github.com/lazy9sascha/p-999k/blob/main/docs/orca.md)
- [Source code (MIT)](https://github.com/lazy9sascha/p-999k)

## Why these permissions are requested

P-999K runs as a local setup panel in Orca. It requests two permissions:

- `workspace:read` checks that you are in a local workspace before starting setup.
- `terminal:send` opens a local terminal in that workspace to run `999k init --orca` for the peer you select.

The queue and mailbox policies stay on your Mac. Pairing exchanges a
single-use code for a reusable Bearer token. The paired app must store that
token privately. P-999K does not upload your code or queue to a third-party broker.

## Get started

Use an Apple Silicon Mac with Orca 1.4.268 or later. The panel uses the CLI at `$HOME/.local/bin/999k`. The catalog ID is `lazy9sascha.p-999k`.

1. Install the 0.3.19 CLI ([install steps](https://github.com/lazy9sascha/p-999k/blob/main/docs/orca.md#install-the-cli-and-plugin)).
2. Install and enable **P-999K** in Orca **Settings → Plugins**.
3. Open **P-999K → Initial setup** in a local workspace and choose a peer.

For pairing, enter the one-time setup code in the peer’s private setup. If the app requires a stored mailbox credential, redeem the one-time setup code and save the resulting Bearer token in its secure credential field.

P-999K is experimental. Hosted tunnel addresses stay active while connected,
but unused addresses are reclaimed after 12 hours if never connected or 14 days
continuously offline, and may be revoked when needed. Use your own HTTPS domain
for a stable address. Your hub and queue stay on your Mac when you switch.

## Manage the plugin

Run `orca plugin disable lazy9sascha.p-999k` to disable the plugin.
Run `orca plugin uninstall lazy9sascha.p-999k` to remove it and its approval.
The hub and peer credentials have their own lifecycle.

To check a local package, run the following commands from the directory
that contains `orca-plugin.json`.

```sh
orca plugin validate .
orca plugin check .
```

From the [999K development repository](https://github.com/lazy9sascha/p-999k),
run `orca plugin test plugins/p-999k`.
