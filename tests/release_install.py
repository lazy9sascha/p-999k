#!/usr/bin/env python3
"""Offline smoke tests for the three installers using the same fixture archives."""

import hashlib
import io
import json
import os
from pathlib import Path
import platform
import shutil
import subprocess
import sys
import tarfile
import tempfile

REPO = Path(__file__).resolve().parents[1]
VERSION = json.loads((REPO / "plugins/p-999k/orca-plugin.json").read_text())["version"]
TARGETS = {
    ("Darwin", "arm64"): "aarch64-apple-darwin",
    ("Linux", "x86_64"): "x86_64-unknown-linux-gnu",
    ("Linux", "aarch64"): "aarch64-unknown-linux-gnu",
}


def run(*args, env=None, code=0):
    result = subprocess.run(args, env=env, text=True, capture_output=True, check=False)
    assert result.returncode == code, (args, result.returncode, result.stdout, result.stderr)
    return result


def archive(directory, target):
    path = directory / f"999k-{VERSION}-{target}.tar.gz"
    files = {
        "999k": f'#!/bin/sh\nprintf "%s\\n" "{target}:$1"\n',
        "999k-dot-resolve": '#!/bin/sh\nprintf "%s\\n" "resolver:$1"\n',
        "LICENSE": "Fixture license\n",
    }
    with tarfile.open(path, "w:gz") as tar:
        for name, text in files.items():
            data = text.encode()
            member = tarfile.TarInfo(name)
            member.size = len(data)
            member.mode = 0o755 if name != "LICENSE" else 0o644
            tar.addfile(member, io.BytesIO(data))
    return f"{hashlib.sha256(path.read_bytes()).hexdigest()}  {path.name}"


def write_command(path, body):
    path.write_text("#!/bin/sh\nset -eu\n" + body)
    path.chmod(0o755)


def recovery_loop(installer, scripts, home, env, old_bytes, reference):
    # Stop the rendered installer before, between and after the two renames.
    write_command(scripts / "mv", """
case $2 in
    */.999k-install.lock/999k)
        if [ "${FIXTURE_FAULT:-}" = before ]; then kill -KILL "$PPID"; exit 1; fi
        if [ "${FIXTURE_FAULT:-}" = pause ]; then echo ready; read -r proceed; fi ;;
esac
/bin/mv "$@"
case ${FIXTURE_FAULT:-}:$2 in
    between:*/.999k-install.lock/999k|after:*/.999k-install.lock/999k-dot-resolve)
        kill -KILL "$PPID" ;;
esac
""")
    expected = {name: (reference / name).read_bytes() for name in old_bytes}
    for index, fault in enumerate(("before", "between", "after", "pause")):
        dest = home / f"recovery {fault}"
        dest.mkdir()
        for name, data in old_bytes.items():
            (dest / name).write_bytes(data)
            (dest / name).chmod(0o755)
        args = ("sh", installer, "--upgrade", "--bin-dir", dest)
        guard = dest / ".999k-install.lock"
        old_guard = dest / ".pigeonmq-install.lock"
        if fault == "pause":
            with subprocess.Popen(args, env=dict(env, FIXTURE_FAULT=fault), text=True,
                                  stdin=subprocess.PIPE, stdout=subprocess.PIPE) as active:
                assert active.stdout.readline().strip() == "ready"
                failed = run(*args, env=env, code=1)
                assert "another installer" in failed.stderr and guard.is_dir() and old_guard.is_dir()
                assert all((dest / name).read_bytes() == data for name, data in old_bytes.items())
                # The mv child can still publish its file after the parent dies.
                active.kill()
                assert active.wait(timeout=10) == -9
                run(*args, env=env, code=1)
                active.communicate("continue\n", timeout=10)
                assert (dest / "999k").read_bytes() == expected["999k"]
        else:
            run(*args, env=dict(env, FIXTURE_FAULT=fault), code=-9)
            assert guard.is_dir() and old_guard.is_dir()
            for i, name in enumerate(old_bytes):
                assert (dest / name).read_bytes() == (expected if i < index else old_bytes)[name]
        if fault == "between":
            # A retry without a kernel lock must leave even a marked stage alone.
            write_command(scripts / "perl", "exit 1\n")
            run(*args, env=env, code=1)
            assert (guard / "999k-dot-resolve").read_bytes() == expected["999k-dot-resolve"]
            (scripts / "perl").unlink()
        unrelated = dest / "other"
        unrelated.write_text("keep")
        for _ in range(2):
            run(*args, env=env)
            assert unrelated.read_text() == "keep"
            assert not guard.exists() and not old_guard.exists()
            for name, data in expected.items():
                assert (dest / name).read_bytes() == data and os.access(dest / name, os.X_OK)
                assert {p.read_bytes() for p in dest.glob(f"{name}.bak.*")} == {old_bytes[name]}
    (scripts / "mv").unlink()

    # An older installer can still own an unmarked directory.
    for held, other in ((guard, old_guard), (old_guard, guard)):
        held.mkdir()
        staged = held / "999k"
        staged.write_text("active")
        for _ in range(2):
            failed = run(*args, env=env, code=1)
            assert str(held) in failed.stderr and "move" in failed.stderr
            assert staged.read_text() == "active" and not other.exists()
        held.rename(dest / f"aside {held.name}")
    # A stopped 0.3.18 installer leaves a marked stage under the earlier name only.
    (old_guard / "flock").mkdir(parents=True)
    (old_guard / "999k").write_text("partial")
    run(*args, env=env)
    assert not old_guard.exists()
    write_command(scripts / "perl", "exit 1\n")
    run(*args, env=env)
    assert not guard.exists() and not old_guard.exists()
    (scripts / "perl").unlink()
    print("Installer recovery loop passed")


def smoke(root):
    target = TARGETS[(platform.system(), platform.machine())]
    release, scripts, home, temp = [root / directory for directory in ("release", "scripts", "home", "temp")]
    for directory in release, scripts, home, temp:
        directory.mkdir()
    assets = {triple: archive(release, triple) for triple in TARGETS.values()}
    manifest = release / "SHA256SUMS"
    manifest.write_text("\n".join(assets.values()) + "\n")
    good_manifest = manifest.read_bytes()
    name = assets[target].split("  ")[1]
    fixture = release / name
    good_archive = fixture.read_bytes()

    # Never ask the launchd of the person who runs this test.
    write_command(scripts / "launchctl", """
[ "$1" = print ] || exit 64
case " ${FIXTURE_LOADED:-} " in *" ${2##*/} "*) ;; *) exit 113 ;; esac
""")
    write_command(scripts / "curl", """
while [ "$#" -gt 1 ]; do
    if [ "$1" = -o ]; then out=$2; shift; fi
    shift
done
case $1 in
    https://github.com/lazy9sascha/p-999k/releases/download/v@VERSION@/install.sh) cp "$FIXTURE_RELEASE/install.sh" "$out"; exit 0 ;;
    https://github.com/lazy9sascha/p-999k/releases/download/v@VERSION@/999k-@VERSION@-*.tar.gz) ;;
    *) exit 99 ;;
esac
printf '%s\\n' "${1##*/}" >> "$FIXTURE_DOWNLOADS"
cp "$FIXTURE_RELEASE/${1##*/}" "$out"
if [ -n "${FIXTURE_COMPETING_FILE:-}" ]; then
    printf '%s\n' 'other release' > "$FIXTURE_COMPETING_FILE"
fi
""".replace("@VERSION@", VERSION))
    downloads = root / "downloads"
    env = dict(os.environ, PATH=f"{scripts}:{os.environ['PATH']}", HOME=str(home), TMPDIR=str(temp),
               FIXTURE_RELEASE=str(release), FIXTURE_DOWNLOADS=str(downloads),
               npm_config_cache=str(root / "npm-cache"), npm_config_userconfig=str(root / "npmrc"))
    generate = (sys.executable, REPO / "packaging/render.py", VERSION, release)
    output = root / "output"
    run(*generate, output, env=env)
    installer = output / "install.sh"
    assert installer.read_bytes() == (output / "npm/install.sh").read_bytes()
    # Check the plugin against one exact native build, including a rejected substitution.
    plugin = root / "plugins/p-999k"
    shutil.copytree(REPO / "plugins/p-999k", plugin)
    shutil.copyfile(REPO / "LICENSE", root / "LICENSE")
    shutil.copytree(REPO / "packaging", root / "packaging")
    staged = release / "install.sh"
    shutil.copyfile(installer, staged)
    pin = (sys.executable, "-B", root / "packaging/pin_orca_installer.py", release)
    run(*pin, env=env, code=1)
    package = (sys.executable, root / "packaging/package_orca.py", VERSION, release)
    stale = Path(run(*package, env=env).stdout.strip())
    run(*pin, "--write", env=env)
    assert "archive differs" in run(*pin, env=env, code=1).stderr
    stale.unlink()
    current = Path(run(*package, env=env).stdout.strip())
    run(*pin, env=env)
    current.unlink()
    checked = (plugin / "setup.ts").read_bytes()
    assert hashlib.sha256(installer.read_bytes()).hexdigest().encode() in checked
    staged.write_bytes(installer.read_bytes() + b"exit 1\n")
    run(*pin, "--write", env=env, code=1)
    assert checked == (plugin / "setup.ts").read_bytes()
    staged.unlink()

    formula = (output / "p-999k.rb").read_text()
    for pins in assets.values():
        digest, filename = pins.split("  ")
        assert f'/v{VERSION}/{filename}"\n      sha256 "{digest}"' in formula
    if shutil.which("ruby"):
        run("ruby", "-c", output / "p-999k.rb", env=env)

    # Default and quoted custom install directories. Bad bytes must not replace a good pair.
    legacy = home / ".local/bin"
    legacy.mkdir(parents=True)
    write_command(legacy / "pigeonmq", "exit 91\n")
    write_command(legacy / "pigeonmq-dot-resolve", "exit 92\n")
    run("sh", installer, env=env)
    assert downloads.read_text().splitlines() == [name]
    assert run(home / ".local/bin/999k", "--version", env=env).stdout.strip() == f"{target}:--version"
    run(legacy / "pigeonmq", env=env, code=91)
    run(legacy / "pigeonmq-dot-resolve", env=env, code=92)
    # A different installer must use the requested release's script and pins.
    bootstrap = root / "older-install.sh"
    bootstrap.write_text(installer.read_text().replace(f"version='{VERSION}'", "version='0.0.1'"))
    shutil.copyfile(installer, release / "install.sh")
    custom = home / "custom bin"
    run("sh", bootstrap, "--bin-dir", custom, env=dict(env, PIGEONMQ_VERSION=VERSION))
    fetched = downloads.read_bytes()
    run("sh", installer, "--bin-dir", custom, env=env)
    assert downloads.read_bytes() == fetched
    # A pre-fetched archive uses the same pinned digest without another network request.
    sibling = installer.parent / name
    sibling.write_bytes(good_archive)
    local = home / "offline"
    run("sh", installer, "--bin-dir", local, env=env)
    assert (local / "999k").read_bytes() == (custom / "999k").read_bytes()
    sibling.write_bytes(good_archive + b"corrupt")
    failed = run("sh", installer, "--bin-dir", home / "bad local", env=env, code=1)
    assert "SHA-256 mismatch" in failed.stderr
    assert downloads.read_bytes() == fetched
    sibling.unlink()
    old = home / "old"
    old.mkdir()
    write_command(old / "999k", "exit 91\n")
    failed = run("sh", installer, "--bin-dir", old, env=env, code=1)
    assert "Existing file differs" in failed.stderr
    assert run(old / "999k", env=env, code=91).stdout == ""
    (old / "999k").unlink()
    (old / "999k-dot-resolve").symlink_to(custom / "999k-dot-resolve")
    failed = run("sh", installer, "--bin-dir", old, env=env, code=1)
    assert "Cannot replace non-regular file" in failed.stderr
    assert downloads.read_bytes() == fetched
    failed = run("sh", installer, "--bin-dir", old, "--upgrade", env=env, code=1)
    assert "Cannot replace non-regular file" in failed.stderr
    assert (old / "999k-dot-resolve").is_symlink()
    assert not (old / "999k").exists()
    (old / "999k-dot-resolve").unlink()

    old_bytes = {"999k": b"old main", "999k-dot-resolve": b"old resolver"}
    for binary, data in old_bytes.items():
        (old / binary).write_bytes(data)
        (old / binary).chmod(0o755)
    # Fail the second rename after the first binary has already changed.
    write_command(scripts / "mv", """
case $2 in */.999k-install.lock/999k-dot-resolve) exit 1 ;; esac
exec /bin/mv "$@"
""")
    run("sh", installer, "--upgrade", "--bin-dir", old, env=env, code=1)
    assert {p.name: p.read_bytes() for p in old.iterdir()} == old_bytes
    (scripts / "mv").unlink()
    # A successful rename can still leave a pair that fails final verification.
    write_command(scripts / "mv", """
/bin/mv "$@"
case $2 in */.999k-install.lock/999k-dot-resolve) echo corrupt > "$3" ;; esac
""")
    failed = run("sh", installer, "--upgrade", "--bin-dir", old, env=env, code=1)
    assert "installed executables do not match" in failed.stderr
    assert {p.name: p.read_bytes() for p in old.iterdir()} == old_bytes
    (scripts / "mv").unlink()
    for options in (("--run", "999k", "--upgrade"), ("--upgrade", "--run", "999k")):
        run("sh", installer, *options, env=env, code=1)
    upgraded = run("sh", bootstrap, "--upgrade", "--bin-dir", old, env=dict(env, P999K_VERSION=f"v{VERSION}", RADIO999K_VERSION="0.0.2", PIGEONMQ_VERSION="0.0.3"))
    assert f"Upgraded 999K {VERSION} in {old}" in upgraded.stdout
    if platform.system() == "Darwin":
        # A plist alone does not count. Only the labels that launchd has loaded are printed.
        agents = home / "Library/LaunchAgents"
        agents.mkdir(parents=True)
        for label in ("p-999k.hub", "pigeonmq.hub"):
            (agents / f"{label}.plist").touch()
        assert "No 999K service is loaded" in upgraded.stdout
        for loaded in (["pigeonmq.hub", "pigeonmq.email-relay"], ["p-999k.hub"], ["p-999k.hub", "pigeonmq.hub"]):
            result = run("sh", installer, "--upgrade", "--bin-dir", old,
                         env=dict(env, FIXTURE_LOADED=" ".join(loaded)))
            printed = [line for line in result.stdout.splitlines() if line.startswith("launchctl")]
            assert printed == [f'launchctl kickstart -k "gui/$(id -u)/{label}"' for label in loaded]
            assert ("both loaded" in result.stderr) == (len({label[0:4] for label in loaded}) == 2)
    for binary, data in old_bytes.items():
        backup, = old.glob(f"{binary}.bak.*")
        assert backup.read_bytes() == data and str(backup) in upgraded.stdout
        assert (old / binary).read_bytes() == (custom / binary).read_bytes()
        assert os.access(old / binary, os.X_OK)

    recovery_loop(installer, scripts, home, env, old_bytes, custom)

    raced = home / "competing install"
    foreign = raced / "999k-dot-resolve"
    failed = run("sh", installer, "--bin-dir", raced,
                 env=dict(env, FIXTURE_COMPETING_FILE=str(foreign)), code=1)
    assert "Existing file differs" in failed.stderr
    assert foreign.read_bytes() == b"other release\n"
    assert sorted(path.name for path in raced.iterdir()) == ["999k-dot-resolve"]

    fixture.write_bytes(good_archive + b"corrupt")
    bad = home / "bad download"
    failed = run("sh", installer, "--bin-dir", bad, env=env, code=1)
    assert "SHA-256 mismatch" in failed.stderr
    assert list(bad.iterdir()) == []
    new_dir = home / "bad upgrade"
    failed = run("sh", installer, "--upgrade", "--bin-dir", new_dir, env=env, code=1)
    assert "SHA-256 mismatch" in failed.stderr
    assert not new_dir.exists()
    assert run(custom / "999k-dot-resolve", "quoted value", env=env).stdout.strip() == "resolver:quoted value"
    rejected = root / "rejected"
    run(*generate, rejected, env=env, code=1)
    assert not rejected.exists()
    fixture.write_bytes(good_archive)

    # npm packs the embedded installer and resolves its bin links without registry or lifecycle scripts.
    pack = run("npm", "pack", "--offline", "--ignore-scripts", "--pack-destination", root,
               output / "npm", env=env).stdout.strip().splitlines()[-1]
    bundled = ("npm", "exec", "--offline", "--ignore-scripts", "--yes", f"--package={root / pack}", "--")
    assert run(*bundled, "999k", "two words", env=env).stdout.strip() == f"{target}:two words"
    fetched = downloads.read_bytes()
    assert run(*bundled, "999k-dot-resolve", "warm", env=env).stdout.strip() == "resolver:warm"
    assert downloads.read_bytes() == fetched
    assert run("sh", installer, "--run", "pigeonmq", "legacy", env=env).stdout.strip() == f"{target}:legacy"
    assert downloads.read_bytes() == fetched
    cached = home / f".local/share/999k/npm/{VERSION}-{target}/bin/999k"
    write_command(cached, "exit 91\n")
    fixture.write_bytes(good_archive + b"corrupt")
    failed = run(*bundled, "999k", "--version", env=env, code=1)
    assert "SHA-256 mismatch" in failed.stderr
    fixture.write_bytes(good_archive)
    assert run(*bundled, "999k", "--version", env=env).stdout.strip() == f"{target}:--version"

    # Intel Mac must stop before it downloads a binary for a different platform.
    write_command(scripts / "uname", 'case $1 in -s) echo Darwin;; -m) echo x86_64;; esac\n')
    fetched = downloads.read_bytes()
    failed = run("sh", installer, env=env, code=1)
    assert "No 999K" in failed.stderr
    assert downloads.read_bytes() == fetched
    assert "depends_on arch: :arm64" in formula and "x86_64-apple-darwin" not in formula

    manifest.write_text("\n".join(value for key, value in assets.items()
                                 if key != "aarch64-unknown-linux-gnu") + "\n")
    failed = run(*generate, rejected, env=env, code=1)
    assert "Missing release targets: aarch64-unknown-linux-gnu" in failed.stderr
    assert not rejected.exists()

    manifest.write_bytes(good_manifest + good_manifest.splitlines()[0] + b"\n")
    run(*generate, rejected, env=env, code=1)
    assert not rejected.exists()


if __name__ == "__main__":
    with tempfile.TemporaryDirectory(prefix="999k-install-test.") as directory:
        smoke(Path(directory))
    print("Direct and npm installer smoke tests, pinned archives, and formula checks passed.")
