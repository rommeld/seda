import json
import subprocess
import sys
import tempfile
import unittest
from pathlib import Path


class Draft(unittest.TestCase):
    def setUp(self):
        self.report = {
            "revision": "a" * 40,
            "packages": {
                "seda-macros": {"version": "0.1.1", "sha256": "a" * 64},
                "seda-web": {"version": "0.1.1", "sha256": "b" * 64}
            },
        }

    def generate(self):
        with tempfile.TemporaryDirectory() as tmp:
            report = Path(tmp) / "report.json"
            report.write_text(json.dumps(self.report))
            return subprocess.run(
                [sys.executable, Path(__file__).with_name("draft.py"), report],
                capture_output=True,
                text=True,
            )

    def assert_rejected(self):
        result = self.generate()
        self.assertNotEqual(result.returncode, 0)
        self.assertEqual(result.stdout, "")

    def test_invalid_revision(self):
        self.report["revision"] = "not-a-commit"
        self.assert_rejected()

    def test_missing_package(self):
        self.report["packages"].pop("seda-macros")
        self.assert_rejected()

    def test_missing_checksum(self):
        self.report["packages"]["seda-web"].pop("sha256")
        self.assert_rejected()

    def test_complete_draft(self):
        result = self.generate()
        self.assertEqual(result.returncode, 0, result.stderr)
        self.assertIn(self.report["revision"], result.stdout)
        self.assertIn("Staging checksums", result.stdout)
        for name, pkg in self.report["packages"].items():
            self.assertIn(f"`{name}` {pkg['version']}: `{pkg['sha256']}`", result.stdout)
