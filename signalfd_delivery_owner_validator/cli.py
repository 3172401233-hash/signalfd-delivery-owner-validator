"""Command-line interface for checks, labs and benchmarks."""

from __future__ import annotations

import argparse
import json
import sys
from pathlib import Path
from typing import Sequence

from .acceptance import run_acceptance
from .performance import run_benchmark
from .process_lab import run_process_handoff_lab

DEFAULT_REPORT = "artifacts/signalfd-acceptance-report.json"
DEFAULT_BENCHMARK = "artifacts/signalfd-benchmark.json"
DEFAULT_LAB = "artifacts/signalfd-process-lab-report.json"


def _write_json(path: str, payload: object) -> Path:
    output = Path(path)
    output.parent.mkdir(parents=True, exist_ok=True)
    output.write_text(json.dumps(payload, ensure_ascii=False, indent=2))
    return output


def _print_checks(report: dict) -> None:
    print(f"acceptance ok={report.get('ok')} "
          f"checks={report.get('passed_check_count')}/{report.get('check_count')}")
    for name, passed in report.get("checks", {}).items():
        if not passed:
            print(f"FAIL {name}")
    for scenario in report.get("scenarios", []):
        print(f"- {scenario.get('name')}: ok={scenario.get('ok')}")


def build_parser() -> argparse.ArgumentParser:
    parser = argparse.ArgumentParser(
        prog="signalfd-delivery-owner-validator",
        description="Validate generation-fenced signalfd ownership and PID-safe child exits.",
    )
    subparsers = parser.add_subparsers(dest="command", required=True)

    acceptance = subparsers.add_parser("acceptance", help="run all acceptance scenarios")
    acceptance.add_argument("--quick", action="store_true", help="reduce chaos/benchmark size")
    acceptance.add_argument("--output", default=DEFAULT_REPORT, help="JSON report path")

    benchmark = subparsers.add_parser("benchmark", help="run paired performance benchmark")
    benchmark.add_argument("--quick", action="store_true")
    benchmark.add_argument("--output", default=DEFAULT_BENCHMARK)

    lab = subparsers.add_parser("lab", help="run the real two-process handoff lab")
    lab.add_argument("--output", default=DEFAULT_LAB)

    demo = subparsers.add_parser("demo", help="run a quick end-to-end demonstration")
    demo.add_argument("--output", default=None)
    return parser


def main(argv: Sequence[str] | None = None) -> int:
    parser = build_parser()
    args = parser.parse_args(argv)

    if args.command == "acceptance":
        report = run_acceptance(quick=args.quick, output=args.output)
        _print_checks(report)
        print(f"report written: {args.output}")
        return 0 if report["ok"] else 1

    if args.command == "benchmark":
        if args.quick:
            report = run_benchmark(rounds=1, workers=4, requests_per_worker=200, iterations=256)
        else:
            report = run_benchmark(rounds=3, workers=4, requests_per_worker=1000, iterations=256)
        payload = report.to_dict()
        path = _write_json(args.output, payload)
        print(
            "benchmark ok={ok} throughput_ratio={tp:.4f} p99_ratio={p99:.4f} "
            "paired_p99_ratio={paired:.4f} "
            "baseline_rps={base:.1f} guarded_rps={guarded:.1f}".format(
                ok=report.ok,
                tp=report.throughput_ratio,
                p99=report.p99_ratio,
                paired=float(report.paired.get("p99_ratio", 0.0)),
                base=report.baseline_throughput_median_rps,
                guarded=report.guarded_throughput_median_rps,
            )
        )
        print(f"report written: {path}")
        return 0 if report.ok else 1

    if args.command == "lab":
        report = run_process_handoff_lab(timeout_seconds=5.0)
        path = _write_json(args.output, report)
        print(f"lab ok={report['ok']} checks={sum(report['checks'].values())}/{len(report['checks'])}")
        for name, passed in report["checks"].items():
            if not passed:
                print(f"FAIL {name}")
        print(f"report written: {path}")
        return 0 if report["ok"] else 1

    if args.command == "demo":
        report = run_acceptance(quick=True, output=args.output)
        _print_checks(report)
        if args.output:
            print(f"report written: {args.output}")
        return 0 if report["ok"] else 1

    parser.error(f"unknown command {args.command}")
    return 2


if __name__ == "__main__":
    sys.exit(main())
