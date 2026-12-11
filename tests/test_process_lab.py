import unittest

from signalfd_delivery_owner_validator.process_lab import run_process_handoff_lab


class ProcessLabTest(unittest.TestCase):
    def test_real_two_process_handoff_lab(self) -> None:
        report = run_process_handoff_lab(timeout_seconds=5.0)
        failed = [name for name, passed in report["checks"].items() if not passed]
        self.assertTrue(report["ok"], f"failed checks: {failed}\nmetrics={report.get('metrics')}")
        self.assertLessEqual(report["metrics"]["restart_switch_window_seconds"], 2.0)
        self.assertTrue(report["checks"]["new-process-receives-sighup-after-restart"])
        self.assertTrue(report["checks"]["peer-after-ping-29"])


if __name__ == "__main__":
    unittest.main()
