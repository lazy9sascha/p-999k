import json
import runpy
import unittest
from contextlib import chdir
from tempfile import TemporaryDirectory
from unittest.mock import patch
from pathlib import Path

from review_gate import assess, blockers, classify

HEAD = "f" * 40
RUNTIME = ["plugins/paseo-p-999k/index.server.ts"]


def report(roles="ABCDEF"):
    rows = [f"| {role} | reviewer-{role} | PASS | Ran scenario {role} and observed recovery |"
            for role in roles]
    return "\n".join([f"Reviewed commit: {HEAD}", *rows])


class ReviewTest(unittest.TestCase):
    def test_complete(self):
        self.assertEqual(blockers(report().replace("\n", "\r\n"), HEAD, RUNTIME), [])

    def test_waiting_and_observed_failure_block_for_different_reasons(self):
        template = (Path(__file__).parents[1] / "PULL_REQUEST_TEMPLATE.md").read_text()
        for body in ("", template, template.replace("<40-character SHA>", HEAD),
                     report().replace(HEAD, "1" * 40), report("ABCDF"),
                     report().replace("PASS", "UNVERIFIED"), report().replace("PASS", "BLOCKED")):
            self.assertEqual(assess(body, HEAD, RUNTIME)[0], "pending")
            self.assertTrue(blockers(body, HEAD, RUNTIME))
        failure = report().replace("PASS", "FAIL", 1).replace("PASS", "BLOCKED", 1)
        self.assertEqual(assess(failure, HEAD, RUNTIME)[0], "failed")
        self.assertEqual(assess(report(), HEAD, RUNTIME), ("passed", []))

    @patch("review_gate.subprocess.check_output", return_value=b"src/main.rs")
    def test_description_edits_cannot_reuse_a_pass_or_replay_an_old_event(self, _):
        event = dict(number=5, head=dict(sha=HEAD), base=dict(sha="b" * 40), body=report())

        def trial(body, prior=0, head=HEAD):
            def api(path):
                if path == "repos/org/repo/pulls/5":
                    return dict(event, body=body, head=dict(sha=head))
                self.assertIn(f"/commits/{HEAD}/check-runs?check_name=Review%20evidence", path)
                return dict(total_count=prior)
            return classify(event, "org/repo", api)[0]

        self.assertEqual(trial(""), "pending")
        self.assertEqual(trial("", prior=1), "failed")
        self.assertEqual(trial(report().replace("PASS", "FAIL")), "failed")
        self.assertEqual(trial(report(), prior=1), "passed")
        self.assertEqual(trial(report(), head="a" * 40), "failed")

    def test_confirm_rerun_requires_a_current_pass_even_when_the_event_passed(self):
        script = str(Path(__file__).with_name("review_gate.py"))
        event = dict(number=5, head=dict(sha=HEAD), base=dict(sha="b" * 40), body=report())
        with TemporaryDirectory() as directory:
            root = Path(directory)
            (root / "event").write_text(json.dumps({"pull_request": event}))
            env = dict(GITHUB_EVENT_PATH=str(root / "event"), GITHUB_REPOSITORY="org/repo",
                       GITHUB_OUTPUT=str(root / "output"), GITHUB_STEP_SUMMARY=str(root / "summary"))

            def confirm(body, prior=0):
                def command(args):
                    if args == ["gh", "api", "repos/org/repo/pulls/5"]:
                        return json.dumps(dict(event, body=body)).encode()
                    if args[:2] == ["git", "diff"]:
                        return b"src/main.rs\0"
                    self.assertEqual(args[:2], ["gh", "api"])
                    self.assertIn(f"/commits/{HEAD}/check-runs?", args[2])
                    return json.dumps({"total_count": prior}).encode()

                with (patch.dict("os.environ", env), patch("sys.argv", [script, "--confirm"]),
                      patch("subprocess.check_output", side_effect=command)):
                    runpy.run_path(script, run_name="__main__")

            with self.assertRaisesRegex(SystemExit, "A reported a failure"):
                confirm(report().replace("PASS", "FAIL", 1))
            with self.assertRaisesRegex(SystemExit, "lost its review evidence"):
                confirm(None, prior=1)
            with self.assertRaisesRegex(SystemExit, "Missing review F"):
                confirm(report("ABCDE"))
            confirm(report())
            self.assertEqual((root / "output").read_text(), "verdict=passed\n")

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
                            check_catalog=lambda *args: None,
                            check=lambda body, base, head: self.assertFalse(blockers(body, head, RUNTIME))):
                return fn("123", "1.0.0")

        self.assertEqual(verify(checks), HEAD)
        for rows in (checks[:-1], checks + checks, checks + [dict(checks[-1], conclusion="FAILURE")],
                     checks[:-1] + [dict(checks[-1], conclusion=None)],
                     checks[:-1] + [dict(checks[-1], workflowName="Other")]):
            with self.subTest(rows=rows), self.assertRaises(SystemExit):
                verify(rows)

    def test_recovery_loop_catalog_checks_pin_tree_and_content(self):
        def git(*args):
            return self.publish["output"]("git", "-c", "user.name=Test", "-c",
                                          "user.email=test@example.test", *args)

        def commit(message, *parents):
            git("add", ".")
            return git("commit-tree", git("write-tree"), "-m", message,
                       *(arg for parent in parents for arg in ("-p", parent)))

        with TemporaryDirectory() as directory, chdir(directory):
            git("init", "--quiet")
            setup = Path("plugins/p-999k/setup.ts")
            setup.parent.mkdir(parents=True)
            catalog = Path("orca-catalog.json")
            catalog.write_text('{"plugins":[{"releases":[]}]}')
            base = commit("base")
            setup.write_text("new plugin")
            pin = commit("plugin", base)
            rebased = commit("rewritten plugin", base)
            entry = dict(commit=pin, version="1.0.0", contentHash="a" * 64)
            catalog.write_text(json.dumps({"plugins": [{"releases": [entry]}]}))
            head = commit("catalog", pin)
            checks = [dict(name=name, workflowName=workflow, conclusion="SUCCESS")
                      for name, workflow in self.publish["REQUIRED"].items()]
            fn = self.publish["check_pr"]

            def inspect(path):
                self.assertEqual((path / "setup.ts").read_text(), "new plugin")
                return "a" * 64

            def verify(merge, tested=head):
                git("update-ref", "HEAD", merge)
                pr = dict(state="MERGED", baseRefName="main", headRefName="release/1.0.0",
                          baseRefOid=base, headRefOid=tested, mergeCommit={"oid": merge},
                          body=report().replace(HEAD, tested), statusCheckRollup=checks)
                with patch.dict(fn.__globals__, gh=lambda *args: json.dumps(pr),
                                inspect_plugin=inspect):
                    return fn("123", "1.0.0")

            merge = commit("merge", base, head)
            self.assertEqual(verify(merge), merge)
            for value in ["0" * 64, "1" * 64]:
                bad = dict(entry, contentHash=value)
                catalog.write_text(json.dumps({"plugins": [{"releases": [bad]}]}))
                wrong = commit("wrong hash", pin)
                with self.assertRaisesRegex(SystemExit, "contentHash"):
                    verify(commit("merge", base, wrong), wrong)
            catalog.write_text(json.dumps({"plugins": [{"releases": [entry]}]}))
            git("add", "orca-catalog.json")
            self.assertEqual(verify(merge), merge)
            for method, parent in (("squash", base), ("rebase", rebased)):
                with self.subTest(method=method), self.assertRaisesRegex(SystemExit, "Orca catalog"):
                    verify(commit(method, parent))
            setup.write_text("changed after pin")
            changed = commit("changed", head)
            with self.assertRaisesRegex(SystemExit, "Orca catalog"):
                verify(commit("merge", base, changed), changed)
            print("Catalog recovery loop passed")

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
