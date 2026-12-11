import json
import subprocess
import sys
import tempfile
import unittest
from pathlib import Path

ROOT = Path(__file__).resolve().parents[1]


class AcceptanceCliTest(unittest.TestCase):
    def test_quick_acceptance_writes_passing_report(self) -> None:
        with tempfile.TemporaryDirectory() as directory:
            output = Path(directory) / "report.json"
            completed = subprocess.run(
                [
                    sys.executable,
                    "-m",
                    "signalfd_delivery_owner_validator",
                    "acceptance",
                    "--quick",
                    "--output",
                    str(output),
                ],
                cwd=ROOT,
                text=True,
                capture_output=True,
                timeout=40,
            )
            self.assertEqual(completed.returncode, 0, completed.stderr + completed.stdout)
            report = json.loads(output.read_text())
            self.assertTrue(report["ok"])
            self.assertGreater(report["passed_check_count"], 40)


if __name__ == "__main__":
    unittest.main()
