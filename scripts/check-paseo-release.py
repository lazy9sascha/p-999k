"""Check Paseo publication. Exit 0 for both public pins, 1 for drift, 2 for errors."""

import argparse
from functools import lru_cache
import json
from pathlib import Path
import re
import subprocess
import sys
from urllib.request import Request, urlopen

PLUGIN = "lazy9sascha/p-999k"
REPO = f"https://github.com/{PLUGIN}"
PATH = "plugins/paseo-p-999k"
REGISTRY = "https://plugins.paseo.sh"
API = "https://api.github.com/repos/getpaseo/plugins"
RAW = "https://raw.githubusercontent.com"


def fetch(url):
    request = Request(url, headers={"User-Agent": "p-999k-release-check"})
    with urlopen(request, timeout=15) as response:
        return json.load(response)


@lru_cache(maxsize=None)
def version(commit):
    if not re.fullmatch(r"[0-9a-f]{40}", commit):
        raise ValueError("Expected a full Git commit hash")
    package = fetch(f"{RAW}/{PLUGIN}/{commit}/{PATH}/package.json")
    if package["name"] != "paseo-p-999k" or package["repository"]["directory"] != PATH:
        raise ValueError("Unexpected Paseo package or directory")
    return package["version"]


def check_record(label, record, target):
    artifact = record["artifact"]
    if (record["id"] != PLUGIN or artifact["kind"] != "git"
            or artifact["remote"].removesuffix(".git") != REPO or artifact["pluginPath"] != PATH):
        print(f"{label} points to an unexpected plugin, repository or directory")
        return False
    commit = artifact["commit"]
    print(f"{label} {version(commit)} at {commit}")
    return commit == target


def review(issue, pr, target):
    submission = fetch(f"{API}/issues/{issue}")
    body = submission["body"].replace("\r\n", "\n")
    source = re.search(r"^### Source\s+(\S+)", body, re.MULTILINE)
    ref = source and re.fullmatch(
        rf"{re.escape(REPO)}/tree/([0-9a-f]{{40}})/{PATH}", source[1]
    )
    print(f"Issue #{issue} ({submission['state']})", end=" ")
    if ref:
        status = "matches" if ref[1] == target else "differs"
        print(f"{version(ref[1])} at {ref[1]} ({status})")
    else:
        print("missing or unexpected source pin")
    if not pr:
        return
    pull = fetch(f"{API}/pulls/{pr}")
    state = "merged" if pull["merged"] else pull["state"]
    print(f"Review PR #{pr} ({state})")
    if state == "open":
        head = pull["head"]["sha"]
        snapshot = fetch(f"{RAW}/getpaseo/plugins/{head}/submissions/{issue}.json")
        pin = snapshot["source"]
        if (snapshot["issue"] != issue or pin["kind"] != "git"
                or pin["source"].removesuffix(".git") != REPO or pin["pluginPath"] != PATH):
            raise ValueError("Unexpected PR submission source")
        commit = pin["ref"]
        print(f"PR intake snapshot {version(commit)} at {commit}")
        if commit != target:
            print("Snapshot differs. The reviewer reads the linked issue.")


def main():
    parser = argparse.ArgumentParser(description=__doc__)
    parser.add_argument("tag", help="Local release tag, e.g. v0.3.16")
    parser.add_argument("--issue", type=int)
    parser.add_argument("--pr", type=int)
    args = parser.parse_args()
    if not re.fullmatch(r"v[0-9]+\.[0-9]+\.[0-9]+", args.tag):
        parser.error("Expected a stable tag such as v0.3.16")
    if args.pr and not args.issue:
        parser.error("--pr requires --issue")
    target = subprocess.check_output(
        ["git", "rev-parse", "--verify", f"refs/tags/{args.tag}^{{commit}}"],
        cwd=Path(__file__).resolve().parents[1], text=True,
    ).strip()
    if args.tag != f"v{version(target)}":
        raise ValueError("Package version differs from the release tag")
    print(f"Target {args.tag} at {target}")
    listing = fetch(f"{REGISTRY}/index.json")["plugins"]
    records = [row for row in listing if row["id"] == PLUGIN]
    if len(records) != 1:
        raise ValueError(f"Expected one Paseo listing, found {len(records)}")
    listed = check_record("Listing", records[0], target)
    installed = check_record("Install record", fetch(f"{REGISTRY}/plugins/{PLUGIN}.json"), target)
    published = listed and installed
    print("Published" if published else "Public records do not match the release")
    if args.issue:
        review(args.issue, args.pr, target)
    return 0 if published else 1


if __name__ == "__main__":
    try:
        sys.exit(main())
    except (OSError, ValueError, KeyError, TypeError, subprocess.CalledProcessError) as error:
        print(f"Paseo check failed: {error}", file=sys.stderr)
        sys.exit(2)
