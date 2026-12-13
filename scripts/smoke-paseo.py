#!/usr/bin/env python3
"""Check the packaged hook against the CLI and the demo RPC in a private Paseo daemon."""

import argparse
from contextlib import suppress
import json
import os
from pathlib import Path
import shutil
import signal
import socket
import subprocess
import tempfile
import time


PLUGIN = Path(__file__).resolve().parents[1] / "plugins/paseo-p-999k"
VERSION = "0.21.1"
ATTACH = r"""
import assert from "node:assert/strict";
import { execFileSync } from "node:child_process";
import contribute from "./package/index.server.ts";

const values = {
  enabled: true, hubHome: "~/hub/local-mailboxes", mailbox: "paseo",
  bearerFile: process.env.BEARER_FILE, peer: "other.agent",
};
const attach = contribute({
  registerSettings: ({ schema }) => ({
    read: async () => ({ status: "ready", values: schema.parse(values) }),
  }),
  handle() {},
  addHook(name, callback) {
    assert.equal(name, "agent.open.before");
    return callback;
  },
});
const session = { request: { agentId: "test", mcpServers: {} } };
assert.equal(await attach(session), undefined);
values.peer = "other-agent";
const { command, args } = (await attach(session)).mcpServers["p-999k"];
const init = { jsonrpc: "2.0", id: 1, method: "initialize", params: {
  protocolVersion: "2025-03-26", capabilities: {}, clientInfo: { name: "fixture", version: "1" },
}};
const reply = JSON.parse(execFileSync(command, args, {
  input: JSON.stringify(init) + "\n", encoding: "utf8", timeout: 10000,
}));
assert.equal(reply.result.protocolVersion, init.params.protocolVersion);
assert.ok(reply.result.instructions.includes("999K relay for other-agent."));
"""
CLIENT = """
import assert from "node:assert/strict";
import { readFileSync } from "node:fs";
import { createHostClient } from "@getpaseo/client/node";

const client = createHostClient(process.env.PASEO_LISTEN, {
  clientId: "p-999k-smoke",
  clientType: "cli",
  localCredential: () => readFileSync("profile/local-credential", "utf8").trim(),
  reconnect: { enabled: false },
});
function check(plugin) {
  assert.equal(plugin.id, "p-999k");
  assert.equal(plugin.enabled, true);
  assert.equal(plugin.status, "running", plugin.error);
}
try {
  await client.connect();
  check(await client.installDirectoryPlugin(process.cwd() + "/package"));
  check(await client.reloadPlugin("p-999k"));
  const catalog = await client.getPluginCatalog();
  assert.ok(catalog.find(item => item.id === "p-999k")?.clientBundle);
  assert.deepEqual(await client.invokePluginRpc("p-999k", "run-demo", {}), {
    ok: true, atomicAck: true, restartVerified: true, errorCode: null
  });
} finally {
  await client.close();
}
"""


def check_attachment(root, binary, env):
    home = root / "hub"
    home.mkdir(mode=0o700)
    staged = json.loads(subprocess.check_output(
        [binary, "init", "paseo", "--home", home], env=env, timeout=10))
    with socket.socket() as listener:
        listener.bind(("127.0.0.1", 0))
        port = str(listener.getsockname()[1])
    command = [binary, "serve-hub", "--mailbox-home", home, "--port", port,
               "--seconds", "30", "--stdio-socket"]
    with subprocess.Popen(command, stdout=subprocess.PIPE, env=env) as hub:
        try:
            if not json.loads(hub.stdout.readline())["local_stdio_socket"]:
                raise SystemExit("The isolated hub has no local MCP socket")
            subprocess.run(["node", "--input-type=module"], input=ATTACH, cwd=root,
                           env=dict(env, BEARER_FILE=staged["token_file"]), text=True,
                           timeout=20, check=True)
        finally:
            hub.terminate()
    print("Packaged Paseo hook and scoped MCP initialization passed")


def smoke(root, binary):
    profile = root / "profile"
    profile.mkdir()
    (profile / "config.json").write_text('{"pluginsEnabled":true}')
    sock = root / "daemon.sock"
    env = dict(HOME=str(root), PASEO_HOME=str(profile), PASEO_LISTEN=str(sock),
               PASEO_RELAY_ENABLED="false", TMPDIR=str(root), PATH=os.environ["PATH"])
    target = root / ".local/bin/999k"
    target.parent.mkdir(parents=True)
    shutil.copy2(binary, target)
    subprocess.run(["npm", "install", "--ignore-scripts", "--no-audit", "--no-fund",
                    f"@getpaseo/cli@{VERSION}", f"@getpaseo/client@{VERSION}"],
                   cwd=root, env=env, timeout=240, check=True)
    subprocess.run(["npm", "pack", "--ignore-scripts", "--silent", "--pack-destination", root],
                   cwd=PLUGIN, env=env, timeout=30, check=True)
    subprocess.run(["tar", "-xzf", next(root.glob("*.tgz"))], cwd=root, check=True)
    check_attachment(root, target, env)
    paseo = root / "node_modules/.bin/paseo"
    daemon = subprocess.Popen([paseo, "daemon", "run"],
                              cwd=root, env=env, start_new_session=True,
                              stdout=subprocess.DEVNULL, stderr=subprocess.DEVNULL)
    try:
        deadline = time.monotonic() + 45
        # The supervisor can listen before the plugin worker accepts requests.
        while not sock.is_socket() or subprocess.run(
            [paseo, "plugin", "ls", "--host", sock, "--json"], cwd=root, env=env,
            timeout=15, capture_output=True,
        ).returncode:
            if daemon.poll() is not None or time.monotonic() > deadline:
                raise SystemExit("Paseo failed to start on its private socket")
            time.sleep(0.2)
        subprocess.run(["node", "--input-type=module"], input=CLIENT, cwd=root, env=env,
                       text=True, timeout=60, check=True)
        print(f"Paseo {VERSION} install, reload, client bundle and demo RPC passed")
    finally:
        with suppress(ProcessLookupError):
            os.killpg(daemon.pid, signal.SIGTERM)
        with suppress(subprocess.TimeoutExpired):
            daemon.wait(timeout=10)
        with suppress(ProcessLookupError):
            os.killpg(daemon.pid, signal.SIGKILL)
        daemon.wait()


def interrupted(*_):
    raise KeyboardInterrupt


if __name__ == "__main__":
    parser = argparse.ArgumentParser(description=__doc__)
    parser.add_argument("binary", type=Path)
    signal.signal(signal.SIGTERM, interrupted)
    # Keep Unix socket paths below the macOS limit.
    with tempfile.TemporaryDirectory(dir="/tmp", prefix="paseo-smoke-") as directory:
        smoke(Path(directory), parser.parse_args().binary)
