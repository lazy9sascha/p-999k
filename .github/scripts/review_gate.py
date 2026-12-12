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


def blockers(body, head, paths):
    body = re.sub(r"<!--.*?(?:-->|\Z)", "", body.replace("\r", ""), flags=re.S)
    body = re.sub(r"^ {0,3}(`{3,}|~{3,})[^\n]*\n.*?(?:^ {0,3}\1[ \t]*$|\Z)", "",
                  body, flags=re.M | re.S)
    commits = re.findall(r"^Reviewed commit:[ \t]*(.*)$", body, re.M)
    if commits != [head] or not re.fullmatch("[0-9a-f]{40}", head):
        return ["Set Reviewed commit to the current full PR head SHA."]

    required = "AF" if docs_only(paths) else "ABCDEF"
    seen = {}
    errors = []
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
        if name in seen.values():
            errors.append(f"Use a separate reviewer for {role}.")
        seen[role] = name
        if status != "PASS":
            errors.append(f"{role} requires PASS.")
        if (not re.fullmatch(r"@?[\w.-]+", reviewer) or not any(c.isalnum() for c in reviewer)
                or name in {"todo", "tbd", "pending", "reviewer", "unknown"}):
            errors.append(f"{role} needs a reviewer name.")
        words = re.findall(r"\w+", evidence.casefold())
        if (len(words) < 2 or words[0] in {"todo", "tbd", "pending", "unverified", "blocked"}
                or words in (["n", "a"], ["not", "applicable"])):
            errors.append(f"{role} needs a check and its observed outcome.")

    for role in required:
        if role not in seen:
            errors.append(f"Missing review {role}.")
    return errors


def check(body, base, head):
    diff = subprocess.check_output(
        ["git", "diff", "--no-renames", "--name-only", "-z", f"{base}...{head}"]
    )
    paths = [os.fsdecode(path) for path in diff.split(b"\0") if path]
    errors = blockers(body or "", head, paths)
    if errors:
        raise SystemExit("\n".join(errors))
    print(f"Review evidence complete for {head}.")


if __name__ == "__main__":
    parser = argparse.ArgumentParser(description=__doc__)
    parser.add_argument("--body", type=Path, help="Local PR description. CI reads the event file.")
    parser.add_argument("--base", default="origin/main")
    args = parser.parse_args()
    if args.body:
        sha = subprocess.check_output(["git", "rev-parse", "HEAD"], text=True).strip()
        check(args.body.read_text(), args.base, sha)
    else:
        pr = json.loads(Path(os.environ["GITHUB_EVENT_PATH"]).read_text())["pull_request"]
        check(pr["body"], pr["base"]["sha"], pr["head"]["sha"])
