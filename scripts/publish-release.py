#!/usr/bin/env python3
"""Verify a merged release PR and its seven assets. Publish only with --publish."""

import argparse
import hashlib
import io
import json
import os
from pathlib import Path
import re
import subprocess
import sys
import tarfile
from tempfile import TemporaryDirectory
import tomllib

ROOT = Path(__file__).resolve().parents[1]
sys.dont_write_bytecode = True
sys.path.insert(0, str(ROOT / ".github/scripts"))
from review_gate import check
from version_scope import contents, new_catalog_entry

REPO = "lazy9sascha/p-999k"
REQUIRED = {
    "Review evidence": "Independent review",
    "paseo-plugin": "CI",
    "Format, clippy, build, test": "CI",
    "Version-only merge scope": "Version merge policy",
    "Release packages": "Release artifacts",
}


def output(*args):
    return subprocess.check_output(args, text=True).strip()


def gh(*args):
    return output("gh", *args, "--repo", REPO)


def require(condition, reason):
    if not condition:
        raise SystemExit(reason)


def inspect_plugin(path):
    cli = os.environ.get("ORCA_CLI_COMMAND") or "orca"
    result = json.loads(output(cli, "plugin", "inspect", str(path), "--json"))
    require(result["ok"] and result["result"]["valid"], "Orca plugin inspection failed.")
    return result["result"]["contentHash"]


def check_catalog(base, commit, version):
    catalog = contents(commit, "orca-catalog.json")
    # Squash and rebase can preserve the reviewed files but lose the pinned commit.
    require(new_catalog_entry(contents(base, "orca-catalog.json"),
                              catalog, commit, version),
            "The Orca catalog must pin an ancestor with the release plugin tree. "
            "Use a merge commit for the version PR.")
    entry = json.loads(catalog)["plugins"][0]["releases"][0]
    with TemporaryDirectory() as root:
        archive = subprocess.check_output(["git", "archive", entry["commit"], "plugins/p-999k"])
        with tarfile.open(fileobj=io.BytesIO(archive)) as files:
            files.extractall(root, filter="data")
        require(inspect_plugin(Path(root) / "plugins/p-999k") == entry["contentHash"],
                "Orca catalog contentHash does not match the pinned plugin.")


def check_pr(number, version):
    fields = "state,baseRefName,baseRefOid,headRefName,headRefOid,mergeCommit,body,statusCheckRollup"
    pr = json.loads(gh("pr", "view", number, "--json", fields))
    require(pr["state"] == "MERGED" and pr["baseRefName"] == "main"
            and pr["headRefName"] == f"release/{version}", "Expected the merged release PR.")
    head = pr["headRefOid"]
    commit = pr["mergeCommit"]["oid"]
    require(output("git", "rev-parse", "HEAD") == commit and
            output("git", "rev-parse", "HEAD^{tree}") == output("git", "rev-parse", head + "^{tree}"),
            "Check out the exact tested merge with full history.")
    require(not output("git", "status", "--porcelain"), "Use a clean release checkout.")
    check_catalog(pr["baseRefOid"], commit, version)
    check(pr["body"], pr["baseRefOid"], head)
    checks = pr["statusCheckRollup"]
    for name, workflow in REQUIRED.items():
        results = [c for c in checks if c.get("name") == name]
        require(passed(results, name, workflow), f"Expected one current success for {workflow} / {name}.")
    return commit


def passed(results, name, workflow):
    if not results or any(c.get("workflowName") != workflow for c in results):
        return False
    if len(results) == 1:
        return results[0].get("conclusion") == "SUCCESS"
    # Editing the PR description creates another run on the same commit.
    if name != "Review evidence" or any(c.get("status") != "COMPLETED" or
                                       not c.get("startedAt") or not c.get("completedAt")
                                       for c in results):
        return False
    *previous, current = sorted(results, key=lambda c: c["startedAt"])
    return current["conclusion"] == "SUCCESS" and all(
        old["completedAt"] < current["startedAt"] for old in previous
    )


def stable(tag):
    require(re.fullmatch(r"v[0-9]+\.[0-9]+\.[0-9]+", tag), "Expected a stable version.")
    return tuple(map(int, tag[1:].split(".")))


def check_target(tag):
    latest = json.loads(gh("release", "view", "--json", "tagName"))["tagName"]
    require(stable(tag) > stable(latest), f"Release must be newer than {latest}.")
    require(not output("git", "ls-remote", "https://github.com/" + REPO + ".git", "refs/tags/" + tag),
            "Tag already exists. Inspect the existing release.")


def verify_assets(stage, version):
    plugin = f"p-999k-{version}.tar.gz"
    targets = ("aarch64-apple-darwin", "aarch64-unknown-linux-gnu", "x86_64-unknown-linux-gnu")
    files = {"SHA256SUMS", "SHA256SUMS-orca", "install.sh", plugin}
    files.update(f"999k-{version}-{target}.tar.gz" for target in targets)
    require({p.name for p in stage.iterdir()} == files, "Expected the seven release assets.")
    require(all(p.is_file() and not p.is_symlink() for p in stage.iterdir()), "Use regular files.")
    digests = {name: hashlib.sha256((stage / name).read_bytes()).hexdigest() for name in files}
    require((stage / "SHA256SUMS-orca").read_text() == f"{digests[plugin]}  {plugin}\n",
            "Orca checksum mismatch.")
    subprocess.run([sys.executable, "-B", "packaging/pin_orca_installer.py", stage], check=True)
    subprocess.run([sys.executable, "scripts/smoke-orca.py", stage / plugin], check=True)
    with TemporaryDirectory() as scratch:
        binary_dir = Path(scratch) / "bin"
        env = dict(HOME=scratch, TMPDIR=scratch, PATH=os.environ["PATH"], RADIO999K_VERSION=version)
        subprocess.run(["sh", stage / "install.sh", "--bin-dir", binary_dir], env=env, check=True)
        subprocess.run(["scripts/smoke-release.sh", "--installed", binary_dir, version], env=env, check=True)
        subprocess.run([sys.executable, "scripts/smoke-paseo.py", binary_dir / "999k"], check=True)
    return {name: "sha256:" + digest for name, digest in digests.items()}


def main():
    parser = argparse.ArgumentParser(description=__doc__)
    parser.add_argument("pr", type=int)
    parser.add_argument("stage", type=Path)
    parser.add_argument("--publish", action="store_true", help="Publish after owner approval")
    args = parser.parse_args()
    stage = args.stage.resolve()
    os.chdir(ROOT)
    version = tomllib.loads(Path("Cargo.toml").read_text())["package"]["version"]
    commit = check_pr(str(args.pr), version)
    digests = verify_assets(stage, version)
    tag = f"v{version}"
    check_target(tag)
    print(f"PASS {tag} at {commit}")
    if not args.publish:
        return
    require(check_pr(str(args.pr), version) == commit, "The reviewed commit changed.")
    title, _, notes = Path("CHANGELOG.md").read_text().split("\n## ", 2)[1].partition("\n")
    require(title.startswith(version + " - ") and notes.strip(), "Check release notes.")
    result = subprocess.run(["gh", "release", "view", tag, "--repo", REPO],
                            capture_output=True)
    if result.returncode:
        gh("release", "create", tag, "--draft", "--target", commit,
           "--title", f"P-999K {version}", "--notes", notes, *[stage / name for name in sorted(digests)])
    draft = json.loads(gh("release", "view", tag, "--json", "assets,isDraft,targetCommitish"))
    require(draft["isDraft"] and draft["targetCommitish"] == commit and
            {a["name"]: a["digest"] for a in draft["assets"]} == digests,
            "Draft differs from reviewed files or commit. Inspect the draft.")
    check_target(tag)
    print(gh("release", "edit", tag, "--draft=false", "--latest"))


if __name__ == "__main__":
    main()
