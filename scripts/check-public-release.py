#!/usr/bin/env python3
"""Audit the checked-out release. Exit 0 for pass, 1 for drift, 2 for check errors."""

import argparse
import hashlib
from http.client import HTTPException
import json
from pathlib import Path
import re
import shutil
import subprocess
import sys
from tempfile import TemporaryDirectory
from urllib.request import urlopen

ROOT = Path(__file__).resolve().parents[1]
REPO = "lazy9sascha/p-999k"
API = f"https://api.github.com/repos/{REPO}"
MIRROR = "stablyai/orca-community-mirror"
COMMUNITY = "https://raw.githubusercontent.com/stablyai/orca-community-plugins/main/orca-catalog.json"


class Drift(Exception):
    pass


def git(*args):
    return subprocess.check_output(["git", *args], cwd=ROOT, text=True).strip()


def fetch(url):
    with urlopen(url, timeout=30) as response:
        return json.load(response)


def github(tag, commit, *, latest=False):
    ref = fetch(f"{API}/git/ref/tags/{tag}")
    if ref["object"]["sha"] != git("rev-parse", f"refs/tags/{tag}"):
        raise Drift("Published Git tag differs from the local tag")
    release = fetch(f"{API}/releases/tags/{tag}")
    if release["draft"] or release["prerelease"] or release["tag_name"] != tag:
        raise Drift("Expected a public stable release")
    if latest and fetch(f"{API}/releases/latest")["tag_name"] != tag:
        raise Drift("The latest stable release points to a different version")
    version = tag[1:]
    plugin = f"p-999k-{version}.tar.gz"
    targets = ("aarch64-apple-darwin", "aarch64-unknown-linux-gnu", "x86_64-unknown-linux-gnu")
    expected = {f"999k-{version}-{target}.tar.gz" for target in targets}
    expected.update((plugin, "install.sh", "SHA256SUMS", "SHA256SUMS-orca"))
    assets = release["assets"]
    if len(assets) != len(expected) or {asset["name"] for asset in assets} != expected:
        raise Drift("Expected exactly seven release assets")

    with TemporaryDirectory() as directory:
        stage = Path(directory)
        digests = {}
        for asset in assets:
            name = asset["name"]
            url = f"https://github.com/{REPO}/releases/download/{tag}/{name}"
            with urlopen(url, timeout=60) as response, (stage / name).open("xb") as output:
                shutil.copyfileobj(response, output)
            digests[name] = hashlib.sha256((stage / name).read_bytes()).hexdigest()
            if asset["digest"] != f"sha256:{digests[name]}":
                raise Drift(f"Digest mismatch for {name}")
        if (stage / "SHA256SUMS-orca").read_text() != f"{digests[plugin]}  {plugin}\n":
            raise Drift("Orca archive checksum mismatch")
        result = subprocess.run([sys.executable, "-B", ROOT / "packaging/pin_orca_installer.py", stage])
        if result.returncode:
            raise Drift("Published assets failed the checkout's installer and archive checks")


def orca(tag, commit):
    version = tag[1:]
    project = json.loads((ROOT / "orca-catalog.json").read_text())
    local = project["plugins"][0]["releases"][0]
    pin = local["commit"]
    if local["version"] != version or not re.fullmatch("[0-9a-f]{40}", pin):
        raise Drift("Invalid Orca project pin")
    release_tree = git("rev-parse", f"{commit}:plugins/p-999k")
    if git("merge-base", pin, commit) != pin or git("rev-parse", f"{pin}:plugins/p-999k") != release_tree:
        raise Drift("Orca project pin does not match the release plugin tree")

    entries = [row for row in fetch(COMMUNITY)["plugins"] if row["id"] == "lazy9sascha.p-999k"]
    if len(entries) != 1:
        raise Drift(f"Expected one Orca listing, found {len(entries)}")
    entry = entries[0]["releases"][0]
    if entry["version"] != version or entry["commit"] != commit:
        raise Drift(f"Community lists {entry['version']} at {entry['commit']}")
    if not re.fullmatch("[0-9a-f]{64}", local["contentHash"]) or entry["contentHash"] != local["contentHash"]:
        raise Drift("Orca content hash mismatch")
    source = entries[0]["source"]
    ref = f"tags/{REPO}/p-999k/{version}"
    if (source["kind"] != "git" or source["url"] != f"https://github.com/{MIRROR}.git"
            or source["path"] != "plugins/p-999k" or source["ref"] != f"refs/{ref}"):
        raise Drift("Unexpected Orca Community source")
    mirror = fetch(f"https://api.github.com/repos/{MIRROR}/git/ref/{ref}")
    if mirror["object"]["sha"] != commit:
        raise Drift("Orca mirror does not point to the release commit")


def paseo(tag, commit):
    result = subprocess.run([sys.executable, ROOT / "scripts/check-paseo-release.py", tag])
    if result.returncode == 1:
        raise Drift("Paseo registry does not match the release")
    result.check_returncode()


def main():
    parser = argparse.ArgumentParser(description=__doc__)
    parser.add_argument("tag", help="Stable release tag, e.g. v0.3.17")
    parser.add_argument("--latest", action="store_true", help="Check the default upgrade target")
    args = parser.parse_args()
    tag = args.tag
    if not re.fullmatch(r"v[0-9]+\.[0-9]+\.[0-9]+", tag):
        parser.error("Expected a stable release tag")
    try:
        commit = git("rev-parse", "--verify", f"refs/tags/{tag}^{{commit}}")
        if commit != git("rev-parse", "HEAD") or git("diff", "--name-only", "HEAD"):
            parser.error("Check out the release tag with a clean worktree")
    except subprocess.CalledProcessError:
        parser.error("Fetch the release tag and full history")
    print(f"Checking {tag} at {commit}", flush=True)
    status = 0
    for name, check in (("GitHub", github), ("Orca", orca), ("Paseo", paseo)):
        try:
            if check is github:
                github(tag, commit, latest=args.latest)
            else:
                check(tag, commit)
        except Drift as error:
            print(f"FAIL {name} — {error}", flush=True)
            status = max(status, 1)
        except (OSError, HTTPException, ValueError, KeyError, IndexError, TypeError,
                AttributeError, subprocess.CalledProcessError) as error:
            print(f"BLOCKED {name} — {error}", flush=True)
            status = 2
        else:
            print(f"PASS {name}", flush=True)
    return status


if __name__ == "__main__":
    sys.exit(main())
