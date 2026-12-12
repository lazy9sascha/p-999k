#!/usr/bin/env python3
"""Load the packaged plugin in a private Paseo daemon and exercise its demo RPC."""

import argparse
from contextlib import suppress
import os
from pathlib import Path
import shutil
import signal
import subprocess
import tempfile
import time


PLUGIN = Path(__file__).resolve().parents[1] / "plugins/paseo-p-999k"
VERSION = "0.21.1"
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
