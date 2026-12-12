#!/usr/bin/env python3
"""Install the reviewed Orca archive in a disposable Mac profile. Requires Python 3.12+."""

import argparse
import json
import os
from pathlib import Path
import shutil
import signal
import subprocess
import sys
import tarfile
import tempfile
import time

ROOT = Path(__file__).resolve().parents[1]
sys.dont_write_bytecode = True
sys.path.insert(0, str(ROOT / "packaging"))
from package_orca import package
from pin_orca_installer import PLUGIN, check_plugin_archive

KEY = "local.p-999k"


def smoke(root, archive):
    version = json.loads((PLUGIN / "orca-plugin.json").read_text())["version"]
    if archive:
        if archive.name != f"p-999k-{version}.tar.gz":
            raise ValueError("Expected the Orca archive for this checkout's version.")
        archive = shutil.copyfile(archive, root / archive.name)
        check_plugin_archive(root, version)
    else:
        archive = package(version, root)
    with tarfile.open(archive) as payload:
        payload.extractall(root, filter="data")
    folder = root / f"p-999k-{version}"
    cli = os.environ.get("ORCA_CLI_COMMAND") or "orca"
    env = dict(HOME=str(root), TMPDIR=str(root), PATH=os.environ["PATH"],
               ORCA_USER_DATA_PATH=str(root / "profile"), ORCA_SERVE_RUNTIME="electron")

    def invoke(*args, approval=False):
        proc = subprocess.run([cli, *args, "--json"], cwd=root, env=env,
                              capture_output=True, text=True, timeout=45)
        response = json.loads(proc.stdout)
        error = response.get("error", {})
        if approval and proc.returncode == 3 and error.get("code") == "approval_required":
            return error["data"]
        if approval or proc.returncode or not response["ok"]:
            raise RuntimeError(f"Orca {' '.join(args[:2])} failed ({error.get('code', proc.returncode)}).")
        return response["result"]

    if invoke("status")["app"]["running"]:
        raise RuntimeError("The new profile already has a running host.")
    command = [cli, "serve", "--bind", "127.0.0.1", "--refuse-public", "--no-pairing", "--json"]
    with subprocess.Popen(command, cwd=root, env=env, start_new_session=True,
                          stdout=subprocess.DEVNULL, stderr=subprocess.DEVNULL) as host:
        try:
            deadline = time.monotonic() + 45
            while host.poll() is None and time.monotonic() < deadline:
                status = invoke("status")
                if status["runtime"]["reachable"]:
                    if os.getpgid(status["app"]["pid"]) != host.pid:
                        raise RuntimeError("Orca reached another host.")
                    break
                time.sleep(0.3)
            else:
                raise RuntimeError("The isolated Orca runtime did not start.")

            invoke("plugin", "system", "on")
            install = ("plugin", "install", str(folder))
            request = invoke(*install, approval=True)
            grants = request["grants"]
            if (request["pluginKey"] != KEY or request["version"] != version
                    or request["source"]["path"] != str(folder)
                    or grants["execution"] != "trusted-worker"
                    or {c["kind"] for c in grants["capabilities"]} != {"workspace:read", "terminal:send"}
                    or grants["contributions"] != [{"kind": "panels", "name": "P-999K"}]):
                raise RuntimeError("Review the changed Orca plugin or its permissions.")
            installed = invoke(*install, "--approve", request["approvalFingerprint"])
            plugins = invoke("plugin", "list")["plugins"]
            matches = [p for p in plugins if p["pluginKey"] == KEY]
            if (len(matches) != 1 or matches[0]["version"] != version or matches[0]["needsReconsent"]
                    or matches[0]["status"] not in {"idle", "running"}
                    or matches[0]["source"]["contentHash"] != installed["contentHash"]):
                raise RuntimeError("The installed plugin did not match the approved archive.")
            panels = invoke("plugin", "check", str(folder))["panels"]
            if len(panels) != 1 or panels[0]["panel"] != "setup" or not panels[0]["elements"] or panels[0]["issues"]:
                raise RuntimeError("The setup panel did not render cleanly.")
            invoke("plugin", "test", str(PLUGIN))
            print(f"Orca {status['runtime']['appVersion']}: P-999K {version} installed, panel rendered and tests passed.")
        finally:
            if host.poll() is None:
                os.killpg(host.pid, signal.SIGTERM)
                try:
                    host.wait(timeout=8)
                except subprocess.TimeoutExpired:
                    os.killpg(host.pid, signal.SIGKILL)


def terminate(signum, frame):
    raise SystemExit(128 + signum)


if __name__ == "__main__":
    parser = argparse.ArgumentParser(description=__doc__)
    parser.add_argument("archive", type=Path, nargs="?", help="Use the final release archive instead of a fresh build")
    args = parser.parse_args()
    if sys.platform != "darwin":
        parser.exit(2, "This check needs Orca Desktop on macOS.\n")
    signal.signal(signal.SIGTERM, terminate)
    try:
        with tempfile.TemporaryDirectory(prefix="999k-orca-") as directory:
            smoke(Path(directory).resolve(), args.archive)
    except subprocess.TimeoutExpired:
        parser.exit(1, "Orca smoke test timed out.\n")
    except (KeyError, OSError, RuntimeError, ValueError, tarfile.TarError) as error:
        parser.exit(1, f"Orca smoke test failed: {error}\n")
