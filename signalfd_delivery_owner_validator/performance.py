"""Paired baseline/guarded throughput and P99 benchmark."""

from __future__ import annotations

import gc
import os
import resource
import statistics
import threading
import time
from dataclasses import asdict, dataclass, field
from typing import Any

from .limits import ResourceLimits
from .ownership import OwnershipRegistry
from .workload import OwnedWorkload, WorkRequest


@dataclass(slots=True)
class RoundResult:
    mode: str
    workers: int
    requests_per_worker: int
    total_requests: int
    elapsed_ns: int
    throughput_rps: float
    p50_ns: int
    p95_ns: int
    p99_ns: int
    max_ns: int

    def to_dict(self) -> dict[str, Any]:
        return asdict(self)


@dataclass(slots=True)
class BenchmarkReport:
    rounds: list[RoundResult] = field(default_factory=list)
    baseline_throughput_median_rps: float = 0.0
    guarded_throughput_median_rps: float = 0.0
    throughput_ratio: float = 0.0
    baseline_p99_median_ns: int = 0
    guarded_p99_median_ns: int = 0
    p99_ratio: float = 0.0
    throughput_floor: float = 0.85
    p99_ceiling: float = 1.10
    ok: bool = False
    environment: dict[str, Any] = field(default_factory=dict)
    paired: dict[str, Any] = field(default_factory=dict)

    def to_dict(self) -> dict[str, Any]:
        data = asdict(self)
        data["rounds"] = [round_.to_dict() for round_ in self.rounds]
        return data


def percentile(sorted_values: list[int], percent: float) -> int:
    if not sorted_values:
        return 0
    if percent <= 0:
        return sorted_values[0]
    if percent >= 100:
        return sorted_values[-1]
    index = max(0, min(len(sorted_values) - 1, int((percent / 100.0) * len(sorted_values) + 0.999999) - 1))
    return sorted_values[index]


def run_round(
    mode: str,
    *,
    workers: int,
    requests_per_worker: int,
    iterations: int,
    registry: OwnershipRegistry | None = None,
) -> RoundResult:
    service = OwnedWorkload(registry=registry if mode == "guarded" else None)
    latencies: list[list[int]] = [[] for _ in range(workers)]
    start_gate = threading.Event()
    threads: list[threading.Thread] = []

    def worker(worker_index: int) -> None:
        local: list[int] = []
        start_gate.wait()
        base_id = worker_index * requests_per_worker
        for offset in range(requests_per_worker):
            request = WorkRequest(
                request_id=base_id + offset,
                seed=base_id + offset + 0x9E3779B9,
                iterations=iterations,
            )
            started = time.perf_counter_ns()
            service.process(request)
            finished = time.perf_counter_ns()
            local.append(finished - started)
        latencies[worker_index] = local

    for worker_index in range(workers):
        thread = threading.Thread(
            target=worker,
            args=(worker_index,),
            name=f"bench-{mode}-{worker_index}",
            daemon=True,
        )
        thread.start()
        threads.append(thread)

    time.sleep(0.02)
    started_ns = time.perf_counter_ns()
    start_gate.set()
    for thread in threads:
        thread.join()
    elapsed_ns = time.perf_counter_ns() - started_ns

    all_latencies = sorted(value for local in latencies for value in local)
    total_requests = workers * requests_per_worker
    return RoundResult(
        mode=mode,
        workers=workers,
        requests_per_worker=requests_per_worker,
        total_requests=total_requests,
        elapsed_ns=elapsed_ns,
        throughput_rps=total_requests / (elapsed_ns / 1_000_000_000),
        p50_ns=percentile(all_latencies, 50),
        p95_ns=percentile(all_latencies, 95),
        p99_ns=percentile(all_latencies, 99),
        max_ns=all_latencies[-1],
    )


def run_paired_latency_benchmark(
    *,
    samples: int = 12000,
    workers: int = 1,
    iterations: int = 1024,
    limits: ResourceLimits | None = None,
    measure_cpu_clock: bool = False,
) -> dict[str, Any]:
    """Measure baseline/guarded calls in the same scheduling window.

    Each worker alternates the two implementations pair by pair and reverses
    order on every other pair.  This makes host preemption and CPU-frequency
    drift affect both sides instead of comparing two distant phase runs.
    """
    if samples <= 0 or workers <= 0 or iterations <= 0:
        raise ValueError("paired benchmark dimensions must be positive")
    registry = build_benchmark_registry(limits)
    baseline = OwnedWorkload(None, worker_id="paired-baseline")
    guarded = OwnedWorkload(registry, worker_id="paired-guarded")
    pairs_per_worker = max(1, samples // workers)
    now_ns = time.thread_time_ns if measure_cpu_clock else time.perf_counter_ns
    baseline_latencies: list[list[int]] = [[] for _ in range(workers)]
    guarded_latencies: list[list[int]] = [[] for _ in range(workers)]
    start_gate = threading.Event()
    threads: list[threading.Thread] = []

    def worker(worker_index: int) -> None:
        base_local: list[int] = []
        guarded_local: list[int] = []
        start_gate.wait()
        for pair_index in range(pairs_per_worker):
            seed = 0x51A7E + worker_index * 1_000_003 + pair_index
            baseline_request = WorkRequest(
                request_id=worker_index * pairs_per_worker * 2 + pair_index * 2,
                seed=seed,
                iterations=iterations,
            )
            guarded_request = WorkRequest(
                request_id=worker_index * pairs_per_worker * 2 + pair_index * 2 + 1,
                seed=seed,
                iterations=iterations,
            )
            if pair_index % 2 == 0:
                started = now_ns()
                baseline.process(baseline_request)
                base_local.append(now_ns() - started)
                started = now_ns()
                guarded.process(guarded_request)
                guarded_local.append(now_ns() - started)
            else:
                started = now_ns()
                guarded.process(guarded_request)
                guarded_local.append(now_ns() - started)
                started = now_ns()
                baseline.process(baseline_request)
                base_local.append(now_ns() - started)
        baseline_latencies[worker_index] = base_local
        guarded_latencies[worker_index] = guarded_local

    for worker_index in range(workers):
        thread = threading.Thread(
            target=worker,
            args=(worker_index,),
            name=f"paired-latency-{worker_index}",
            daemon=True,
        )
        thread.start()
        threads.append(thread)
    time.sleep(0.02)
    start_gate.set()
    for thread in threads:
        thread.join()

    baseline_values = sorted(value for local in baseline_latencies for value in local)
    guarded_values = sorted(value for local in guarded_latencies for value in local)
    baseline_p99 = percentile(baseline_values, 99)
    guarded_p99 = percentile(guarded_values, 99)
    return {
        "samples_per_mode": len(baseline_values),
        "workers": workers,
        "iterations": iterations,
        "baseline_p50_ns": percentile(baseline_values, 50),
        "guarded_p50_ns": percentile(guarded_values, 50),
        "baseline_p95_ns": percentile(baseline_values, 95),
        "guarded_p95_ns": percentile(guarded_values, 95),
        "baseline_p99_ns": baseline_p99,
        "guarded_p99_ns": guarded_p99,
        "p99_ratio": guarded_p99 / baseline_p99 if baseline_p99 else 0.0,
        "order_balanced": True,
        "clock": "thread_cpu_time_ns" if measure_cpu_clock else "wall_perf_counter_ns",
    }


def build_benchmark_registry(limits: ResourceLimits | None = None) -> OwnershipRegistry:
    registry = OwnershipRegistry(limits or ResourceLimits())
    lease = registry.register_owner(
        "benchmark-worker",
        (1, 15, 17),  # SIGHUP, SIGTERM, SIGCHLD numeric values for a fd-less gate
        fd=None,
        descriptor_kind="logical",
    )
    registry.activate(lease)
    registry.register_worker("benchmark-worker", lease.generation)
    return registry


def run_benchmark(
    *,
    rounds: int = 3,
    workers: int = 4,
    requests_per_worker: int = 1000,
    iterations: int = 256,
    limits: ResourceLimits | None = None,
) -> BenchmarkReport:
    if rounds <= 0 or workers <= 0 or requests_per_worker <= 0 or iterations <= 0:
        raise ValueError("benchmark dimensions must be positive")
    limits = limits or ResourceLimits()
    registry = build_benchmark_registry(limits)
    gc_was_enabled = gc.isenabled()
    gc.disable()

    # Warm up code paths and thread scheduling without counting the result.
    run_round(
        "baseline-warmup",
        workers=min(workers, 4),
        requests_per_worker=50,
        iterations=min(iterations, 128),
    )
    run_round(
        "guarded-warmup",
        workers=min(workers, 4),
        requests_per_worker=50,
        iterations=min(iterations, 128),
        registry=registry,
    )

    report = BenchmarkReport(
        throughput_floor=limits.throughput_ratio_floor,
        p99_ceiling=limits.p99_ratio_ceiling,
        environment={
            "python": os.sys.version.split()[0],
            "platform": os.uname().sysname if hasattr(os, "uname") else os.name,
            "cpu_count": os.cpu_count(),
            "ru_maxrss_kib": resource.getrusage(resource.RUSAGE_SELF).ru_maxrss,
            "rounds": rounds,
            "workers": workers,
            "requests_per_worker": requests_per_worker,
            "iterations": iterations,
        },
    )
    baseline_rounds: list[RoundResult] = []
    guarded_rounds: list[RoundResult] = []
    for round_index in range(rounds):
        if round_index % 2 == 0:
            baseline = run_round(
                "baseline",
                workers=workers,
                requests_per_worker=requests_per_worker,
                iterations=iterations,
            )
            guarded = run_round(
                "guarded",
                workers=workers,
                requests_per_worker=requests_per_worker,
                iterations=iterations,
                registry=registry,
            )
        else:
            guarded = run_round(
                "guarded",
                workers=workers,
                requests_per_worker=requests_per_worker,
                iterations=iterations,
                registry=registry,
            )
            baseline = run_round(
                "baseline",
                workers=workers,
                requests_per_worker=requests_per_worker,
                iterations=iterations,
            )
        baseline_rounds.append(baseline)
        guarded_rounds.append(guarded)
        report.rounds.extend([baseline, guarded])

    report.baseline_throughput_median_rps = statistics.median(
        round_.throughput_rps for round_ in baseline_rounds
    )
    report.guarded_throughput_median_rps = statistics.median(
        round_.throughput_rps for round_ in guarded_rounds
    )
    report.throughput_ratio = (
        report.guarded_throughput_median_rps / report.baseline_throughput_median_rps
        if report.baseline_throughput_median_rps
        else 0.0
    )
    report.baseline_p99_median_ns = statistics.median(round_.p99_ns for round_ in baseline_rounds)
    report.guarded_p99_median_ns = statistics.median(round_.p99_ns for round_ in guarded_rounds)
    report.p99_ratio = (
        report.guarded_p99_median_ns / report.baseline_p99_median_ns
        if report.baseline_p99_median_ns
        else 0.0
    )
    full_slo = rounds >= 3
    slo_repeat_count = 3 if full_slo else 1
    slo_runs = [
        run_paired_latency_benchmark(
            samples=4000 if full_slo else 2000,
            workers=1,
            iterations=1024 if full_slo else 512,
            limits=limits,
        )
        for _ in range(slo_repeat_count)
    ]
    slo_ratios = [float(run["p99_ratio"]) for run in slo_runs]
    cpu_paired = run_paired_latency_benchmark(
        samples=2000 if full_slo else 1000,
        workers=1,
        iterations=1024 if full_slo else 512,
        limits=limits,
        measure_cpu_clock=True,
    )
    paired = {
        "method": (
            "single-worker interleaved A/B requests; pair order alternates; "
            "P99 ratio is the median of repeated runs"
        ),
        "p99_ratio": statistics.median(slo_ratios),
        "wall_runs": slo_runs,
        "wall_ratios": slo_ratios,
        "cpu_clock": cpu_paired,
    }
    report.paired = paired
    report.ok = (
        report.throughput_ratio >= report.throughput_floor
        and float(paired["p99_ratio"]) <= report.p99_ceiling
    )
    if gc_was_enabled:
        gc.enable()
    return report
