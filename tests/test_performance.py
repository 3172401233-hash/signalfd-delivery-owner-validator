import unittest

from signalfd_delivery_owner_validator.performance import percentile, run_paired_latency_benchmark, run_round


class PerformanceTest(unittest.TestCase):
    def test_percentile_bounds(self) -> None:
        values = list(range(1, 101))
        self.assertEqual(percentile(values, 0), 1)
        self.assertEqual(percentile(values, 50), 50)
        self.assertEqual(percentile(values, 100), 100)

    def test_small_round_produces_complete_metrics(self) -> None:
        result = run_round(
            "baseline",
            workers=2,
            requests_per_worker=20,
            iterations=32,
        )
        self.assertEqual(result.total_requests, 40)
        self.assertGreater(result.throughput_rps, 0)
        self.assertGreaterEqual(result.p99_ns, result.p50_ns)

    def test_paired_benchmark_returns_both_modes(self) -> None:
        report = run_paired_latency_benchmark(
            samples=100,
            workers=1,
            iterations=32,
        )
        self.assertEqual(report["samples_per_mode"], 100)
        self.assertIn("p99_ratio", report)
        self.assertGreater(report["baseline_p99_ns"], 0)
        self.assertGreater(report["guarded_p99_ns"], 0)


if __name__ == "__main__":
    unittest.main()
