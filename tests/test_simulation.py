import unittest

from signalfd_delivery_owner_validator.simulation import DeterministicOwnershipBoard, run_naive_contrast


class SimulationTest(unittest.TestCase):
    def test_chaos_board_has_no_violations(self) -> None:
        report = DeterministicOwnershipBoard().run(seeds=4, steps_per_seed=10)
        self.assertTrue(report.ok, report.violations)
        self.assertGreater(report.handoffs, 0)
        self.assertGreater(report.stale_generation_events_rejected, 0)
        self.assertGreater(report.stale_descriptor_checks_rejected, 0)
        self.assertGreater(report.pid_reuse_attempts_blocked, 0)

    def test_naive_contrast_reproduces_prompt_failures(self) -> None:
        contrast = run_naive_contrast()
        self.assertFalse(contrast["ok"])
        self.assertEqual(contrast["violation_count"], 3)
        classes = {item["class"] for item in contrast["violations"]}
        self.assertIn("LATE_SIGNALFD_WRITE_CROSSES_GENERATION", classes)
        self.assertIn("SIGCHLD_PID_REUSE_MISATTRIBUTION", classes)
        self.assertIn("OLD_WORKER_CONSUMES_SIGHUP", classes)


if __name__ == "__main__":
    unittest.main()
