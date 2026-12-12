import contextlib
import io
import unittest

from version_scope import check, only_installer_pin, only_version_edits


class VersionScopeTest(unittest.TestCase):
    def test_previous_release_with_stale_upgrade_target(self):
        with contextlib.redirect_stdout(io.StringIO()):
            self.assertFalse(check("v0.3.16", "v0.3.16", "feature"))

    def test_release_preparation(self):
        self.assertTrue(check("0347faa", "v0.3.10", "release/0.3.10"))

    def test_feature_in_version_bump_on_any_branch(self):
        output = io.StringIO()
        with contextlib.redirect_stdout(output):
            self.assertFalse(check("v0.3.9", "v0.3.10", "feature"))
        self.assertIn("src/cloud/hosted_enrollment.rs", output.getvalue())

    def test_release_branch_without_version_bump(self):
        with contextlib.redirect_stdout(io.StringIO()):
            self.assertFalse(check("v0.3.9", "0347faa", "release/0.3.10"))
            self.assertTrue(check("v0.3.9", "0347faa", "feature"))

    def test_installer_pin_only(self):
        old = "export const upgradeVersion = '1.0.0'\nconst installerSha256 = '" + 'a' * 64 + "'\n"
        new = old.replace("1.0.0", "1.0.1").replace('a' * 64, 'b' * 64)
        self.assertTrue(only_installer_pin(old, new, "1.0.0", "1.0.1"))
        for bad in (old, new + "run()\n", new.replace('b' * 64, 'b' * 63),
                    old.replace("1.0.0", "1.0.1"), new.replace("1.0.1", "1.0.2")):
            self.assertFalse(only_installer_pin(old, bad, "1.0.0", "1.0.1"))

    def test_prose_in_versioned_file(self):
        edits = {("0.3.9", "0.3.10")}
        self.assertTrue(only_version_edits("v0.3.9.tar.gz", "v0.3.10.tar.gz", edits))
        self.assertFalse(only_version_edits("v0.3.9 setup", "v0.3.10 optional setup", edits))


if __name__ == "__main__":
    unittest.main()
