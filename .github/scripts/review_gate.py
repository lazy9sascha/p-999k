"""Validate the review table against the current PR head. Python 3.11+."""

import argparse
import json
import os
from pathlib import Path
import re
import subprocess


def docs_only(paths):
    return bool(paths) and all(
        path.endswith(".md") and ("/" not in path or path.startswith("docs/"))
        for path in paths
    )


def assess(body, head, paths):
    body = re.sub(r"<!--.*?(?:-->|\Z)", "", body.replace("\r", ""), flags=re.S)
    body = re.sub(r"^ {0,3}(`{3,}|~{3,})[^\n]*\n.*?(?:^ {0,3}\1[ \t]*$|\Z)", "",
                  body, flags=re.M | re.S)
    commits = re.findall(r"^Reviewed commit:[ \t]*(.*)$", body, re.M)
    if commits != [head] or not re.fullmatch("[0-9a-f]{40}", head):
        return "pending", ["Set Reviewed commit to the current full PR head SHA."]

    required = "AF" if docs_only(paths) else "ABCDEF"
    seen = {}
    errors = []
    missing = []
    for line in body.splitlines():
        if not re.match(r"^\s*(?:\|\s*)?[A-F]\s*\|", line, re.I):
            continue
        cells = [s.strip() for s in line.strip().split("|")]
        if len(cells) != 6 or cells[0] or cells[-1] or not re.match(r"^ {0,3}\|", line):
            errors.append("Use four columns and a trailing pipe for each review.")
            continue
        _, role, reviewer, status, evidence, _ = cells
        role = role.upper()
        if role in seen:
            errors.append(f"Duplicate review {role}.")
        name = reviewer.casefold().lstrip("@")
        if name and name in seen.values():
            errors.append(f"Use a separate reviewer for {role}.")
        seen[role] = name
        if status in {"BLOCKED", "UNVERIFIED", ""}:
            missing.append(f"{role} is {status or 'unreported'}.")
            continue
        if status != "PASS":
            reason = "reported a failure" if status == "FAIL" else "has an invalid verdict"
            errors.append(f"{role} {reason}.")
        if (not re.fullmatch(r"@?[\w.-]+", reviewer) or not any(c.isalnum() for c in reviewer)
                or name in {"todo", "tbd", "pending", "reviewer", "unknown"}):
            errors.append(f"{role} needs a reviewer name.")
        words = re.findall(r"\w+", evidence.casefold())
        if (len(words) < 2 or words[0] in {"todo", "tbd", "pending", "unverified", "blocked"}
                or words in (["n", "a"], ["not", "applicable"])):
            errors.append(f"{role} needs a check and its observed outcome.")

    for role in required:
        if role not in seen:
            missing.append(f"Missing review {role}.")
    return ("failed" if errors else "pending" if missing else "passed"), errors + missing


def blockers(body, head, paths):
    return assess(body, head, paths)[1]


def review(body, base, head):
    diff = subprocess.check_output(
        ["git", "diff", "--no-renames", "--name-only", "-z", f"{base}...{head}"]
    )
    paths = [os.fsdecode(path) for path in diff.split(b"\0") if path]
    return assess(body or "", head, paths)


def classify(event, repository, api):
    # A manual rerun can carry an old body. Use the current report for this head.
    pull = api(f"repos/{repository}/pulls/{int(event['number'])}")
    head = event["head"]["sha"]
    if pull["head"]["sha"] != head or pull["base"]["sha"] != event["base"]["sha"]:
        return "failed", ["PR changed. Start a new review for the current head and base."]
    verdict, reasons = review(pull["body"], pull["base"]["sha"], head)
    if verdict == "pending":
        runs = api(f"repos/{repository}/commits/{head}/check-runs?check_name=Review%20evidence&filter=all")
        if runs["total_count"]:
            # A different job name cannot supersede an existing required result.
            return "failed", ["The current commit lost its review evidence.", *reasons]
    return verdict, reasons


def github(path):
    return json.loads(subprocess.check_output(["gh", "api", path]))


def check(body, base, head):
    _, errors = review(body, base, head)
    if errors:
        raise SystemExit("\n".join(errors))
    print(f"Review evidence complete for {head}.")


if __name__ == "__main__":
    parser = argparse.ArgumentParser(description=__doc__)
    parser.add_argument("--body", type=Path, help="Local PR description. CI reads the event file.")
    parser.add_argument("--base", default="origin/main")
    parser.add_argument("--classify", action="store_true", help="Emit the CI verdict for this PR.")
    parser.add_argument("--confirm", action="store_true", help="Require current live evidence on a rerun.")
    args = parser.parse_args()
    if args.classify or args.confirm:
        pr = json.loads(Path(os.environ["GITHUB_EVENT_PATH"]).read_text())["pull_request"]
        verdict, reasons = classify(pr, os.environ["GITHUB_REPOSITORY"], github)
        if args.confirm and verdict != "passed":
            raise SystemExit("\n".join(reasons))
        with open(os.environ["GITHUB_OUTPUT"], "a") as output:
            print(f"verdict={verdict}", file=output)
        with open(os.environ["GITHUB_STEP_SUMMARY"], "a") as summary:
            print(f"### Review evidence {verdict}", file=summary)
            for reason in reasons:
                print(f"- {reason}", file=summary)
                print(reason)
    elif args.body:
        sha = subprocess.check_output(["git", "rev-parse", "HEAD"], text=True).strip()
        check(args.body.read_text(), args.base, sha)
    else:
        pr = json.loads(Path(os.environ["GITHUB_EVENT_PATH"]).read_text())["pull_request"]
        check(pr["body"], pr["base"]["sha"], pr["head"]["sha"])
