import json
import runpy
import unittest
from unittest.mock import patch
from pathlib import Path

from review_gate import blockers

HEAD = "f" * 40
RUNTIME = ["plugins/paseo-p-999k/index.server.ts"]


def report(roles="ABCDEF"):
    rows = [f"| {role} | reviewer-{role} | PASS | Ran scenario {role} and observed recovery |"
            for role in roles]
    return "\n".join([f"Reviewed commit: {HEAD}", *rows])


class ReviewTest(unittest.TestCase):
    def test_complete(self):
        self.assertEqual(blockers(report().replace("\n", "\r\n"), HEAD, RUNTIME), [])

    def test_missing_stale_duplicate_or_unfinished(self):
        template = Path(__file__).parents[1] / "PULL_REQUEST_TEMPLATE.md"
        for body in ("", template.read_text(), report("ABCDF"), report("ABCDEFAD"),
                     report().replace(HEAD, HEAD[:7]), report().replace(HEAD, "a" * 40),
                     report().replace("reviewer-F", "@REVIEWER-A"),
                     report().replace("reviewer-B", ""),
                     report().replace("reviewer-B", "reviewer-A"),
                     report().replace("Ran scenario A and observed recovery", "x"),
                     report().replace("Ran scenario A and observed recovery", "")):
            with self.subTest(body=body):
                self.assertTrue(blockers(body, HEAD, RUNTIME))
        for status in ("FAIL", "BLOCKED", "UNVERIFIED", "TIMEOUT", "pass", ""):
            self.assertTrue(blockers(report().replace("PASS", status, 1), HEAD, RUNTIME))

    def test_ignore_hidden_examples_and_reject_placeholders(self):
        self.assertEqual(blockers("<!-- instructions -->\n" + report(), HEAD, RUNTIME), [])
        for example in ("<!--\n" + report() + "\n-->", "```md\n" + report() + "\n```",
                        report().replace("| F |", "<!--\n| F |") + "\n-->",
                        report().replace("Ran scenario A and observed recovery", "TODO pending"),
                        report().replace("reviewer-A", "TBD")):
            with self.subTest(example=example):
                self.assertTrue(blockers(example, HEAD, RUNTIME))

    def test_indented_or_malformed_recheck_cannot_hide_a_failure(self):
        for prefix in ("", " ", "   ", "    ", "\t"):
            with self.subTest(prefix=prefix):
                failed = "E | recheck | FAIL | package check failed |"
                for start in ("| ", ""):
                    self.assertTrue(blockers(report() + "\n" + prefix + start + failed, HEAD, RUNTIME))
        self.assertTrue(blockers(report().replace("| A |", "    | A |"), HEAD, RUNTIME))

    def test_only_reader_docs_may_use_short_review(self):
        self.assertEqual(blockers(report("AF"), HEAD, ["README.md", "docs/orca.md"]), [])
        for changed in ([], ["docs/index.html"], ["docs/a.md", "Cargo.toml"], ["plugins/a/README.md"]):
            self.assertTrue(blockers(report("AF"), HEAD, changed))


class PublishTest(unittest.TestCase):
    script = Path(__file__).resolve().parents[2] / "scripts/publish-release.py"
    publish = runpy.run_path(str(script))

    def test_requires_one_current_success_per_workflow(self):
        checks = [{"name": name, "workflowName": workflow, "conclusion": "SUCCESS"}
                  for name, workflow in self.publish["REQUIRED"].items()]
        pr = dict(state="MERGED", baseRefName="main", headRefName="release/1.0.0",
                  baseRefOid="a" * 40, headRefOid=HEAD, mergeCommit={"oid": HEAD}, body=report())

        def verify(rows):
            pr["statusCheckRollup"] = rows
            fn = self.publish["check_pr"]
            with patch.dict(fn.__globals__, gh=lambda *args: json.dumps(pr),
                            output=lambda *args: "" if "status" in args else HEAD,
                            check=lambda body, base, head: self.assertFalse(blockers(body, head, RUNTIME))):
                return fn("123", "1.0.0")

        self.assertEqual(verify(checks), HEAD)
        for rows in (checks[:-1], checks + checks, checks + [dict(checks[-1], conclusion="FAILURE")],
                     checks[:-1] + [dict(checks[-1], conclusion=None)],
                     checks[:-1] + [dict(checks[-1], workflowName="Other")]):
            with self.subTest(rows=rows), self.assertRaises(SystemExit):
                verify(rows)

    def test_description_edit_supersedes_only_finished_evidence_runs(self):
        name = "Review evidence"
        workflow = self.publish["REQUIRED"][name]
        old = dict(workflowName=workflow, status="COMPLETED", conclusion="FAILURE",
                   startedAt="07:49:12", completedAt="07:49:16")
        current = dict(old, conclusion="SUCCESS", startedAt="07:49:40", completedAt="07:49:45")
        passed = self.publish["passed"]
        self.assertTrue(passed([current, old], name, workflow))
        for other in (dict(old, workflowName="Other"), dict(old, status="IN_PROGRESS"),
                      dict(old, completedAt="07:49:42"), dict(old, startedAt="07:50:00")):
            self.assertFalse(passed([current, other], name, workflow))
        self.assertFalse(passed([current, old], "Release packages", workflow))

    def test_never_replace_or_downgrade(self):
        fn = self.publish["check_target"]
        with patch.dict(fn.__globals__, gh=lambda *args: '{"tagName":"v0.3.9"}',
                        output=lambda *args: "published" if args[-1].endswith("v0.3.11") else ""):
            fn("v0.3.10")
            for tag in ("v0.3.9", "v0.3.8", "v0.3.11", "v0.4.0-rc"):
                with self.subTest(tag=tag), self.assertRaises(SystemExit):
                    fn(tag)


if __name__ == "__main__":
    unittest.main()
