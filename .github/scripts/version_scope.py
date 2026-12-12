"""Check the proposed release tree using Git objects. Requires Python 3.11+."""

import json
import re
import subprocess
import sys
import tomllib


def git(*args):
    return subprocess.check_output(["git", *args])


def contents(ref, path):
    return git("show", f"{ref}:{path}").decode()


CARGO = "Cargo.toml"
ORCA = "plugins/p-999k/orca-plugin.json"
SETUP = "plugins/p-999k/setup.ts"
PASEO = "plugins/paseo-p-999k/package.json"
VERSION_FILES = {
    CARGO, ORCA, PASEO, "Cargo.lock", "plugins/paseo-p-999k/package-lock.json",
    "README.md", "docs/index.html", "docs/orca.md", "docs/quickstart.md",
    "packaging/README.md", "plugins/p-999k/README.md", "plugins/paseo-p-999k/README.md",
    "tests/release_install.py", "tests/release_consistency.rs", "tests/orca_release_package.py",
}


def versions(ref):
    return (
        tomllib.loads(contents(ref, CARGO))["package"]["version"],
        json.loads(contents(ref, ORCA))["version"],
        json.loads(contents(ref, PASEO))["version"],
    )


def only_version_edits(before, after, changes):
    pattern = r"(?<![\d.])(" + "|".join(
        re.escape(v) for v in sorted({v for pair in changes for v in pair}, key=len, reverse=True)
    ) + r")(?!\d|\.\d)"
    old, new = re.split(pattern, before), re.split(pattern, after)
    return old[::2] == new[::2] and all(
        a == b or (a, b) in changes for a, b in zip(old[1::2], new[1::2])
    )


def only_installer_pin(before, after, old, new):
    def pin(version):
        return re.compile(
            rf"^export const upgradeVersion = '{re.escape(version)}'\n"
            r"const installerSha256 = '([0-9a-f]{64})'$", re.MULTILINE
        )

    previous = pin(old).search(before)
    current = pin(new).search(after)
    return bool(previous and current and old != new and previous[1] != current[1]
                and before.replace(previous[0], current[0], 1) == after)


def new_changelog_entry(before, after, targets):
    intro, marker, history = before.partition("\n## ")
    if not marker or not after.startswith(intro + marker) or not after.endswith(marker + history):
        return False
    entry = after[len(intro + marker):-len(marker + history)]
    return bool(entry.split()) and entry.split()[0] in targets and "\n## " not in entry


def new_catalog_entry(before, after, head, target):
    old, new = json.loads(before), json.loads(after)
    releases = new["plugins"][0]["releases"]
    entry = releases.pop(0)
    if old != new or entry["version"] != target:
        return False
    pin = entry["commit"]
    if not re.fullmatch(r"[0-9a-f]{40}", pin) or not re.fullmatch(r"[0-9a-f]{64}", entry["contentHash"]):
        return False
    return (subprocess.run(["git", "merge-base", "--is-ancestor", pin, head]).returncode == 0
            and git("rev-parse", f"{pin}:plugins/p-999k") == git("rev-parse", f"{head}:plugins/p-999k"))


def check(base, head, branch):
    base = git("merge-base", base, head).decode().strip()
    old, new = versions(base), versions(head)
    setup = contents(head, SETUP)
    # Historical releases predate the upgrade button.
    if "export const upgradeVersion =" in setup or "export const upgradeVersion =" in contents(base, SETUP):
        if len(set(new)) != 1 or f"export const upgradeVersion = '{new[1]}'" not in setup.splitlines():
            print("CLI, Orca, Paseo and the upgrade target must have the same version.")
            return False
    changes = {(a, b) for a, b in zip(old, new) if a != b}
    if not changes and not branch.startswith("release/"):
        print("Ordinary pull request.")
        return True

    targets = {b for _, b in changes}
    diff = git("diff", "--no-renames", "--raw", "-z", base, head).split(b"\0")
    rejected = []
    for header, raw_path in zip(diff[::2], diff[1::2]):
        path = raw_path.decode()
        old_mode, new_mode, _, _, status = header[1:].split()
        ok = False
        if status == b"M" and old_mode == new_mode == b"100644" and changes:
            if path in VERSION_FILES:
                ok = only_version_edits(contents(base, path), contents(head, path), changes)
            elif path == SETUP:
                ok = only_installer_pin(
                    contents(base, path), contents(head, path), old[1], new[1]
                )
            elif path == "CHANGELOG.md":
                ok = new_changelog_entry(contents(base, path), contents(head, path), targets)
            elif path == "orca-catalog.json":
                ok = new_catalog_entry(contents(base, path), contents(head, path), head, new[1])
        if not ok:
            rejected.append(path)
    for path in rejected:
        print(f"Outside version-only scope: {path!r}")
    return not rejected


if __name__ == "__main__":
    sys.exit(0 if check(*sys.argv[1:]) else 1)
