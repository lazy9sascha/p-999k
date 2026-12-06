import contextlib
import io
import unittest

from version_scope import check, only_version_edits


class VersionScopeTest(unittest.TestCase):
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

    def test_prose_in_versioned_file(self):
        edits = {("0.3.9", "0.3.10")}
        self.assertTrue(only_version_edits("v0.3.9.tar.gz", "v0.3.10.tar.gz", edits))
        self.assertFalse(only_version_edits("v0.3.9 setup", "v0.3.10 optional setup", edits))


if __name__ == "__main__":
    unittest.main()
