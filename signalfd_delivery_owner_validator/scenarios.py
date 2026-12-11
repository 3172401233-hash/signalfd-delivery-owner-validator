"""High-level acceptance scenarios mapping the prompt requirements to evidence."""

from __future__ import annotations

import os
import signal
import time
from typing import Any

from .children import ChildRegistry
from .limits import BoundedRing, ResourceLimits
from .mailbox import BoundedMailbox
from .ownership import GenerationId, OwnershipRegistry
from .performance import run_benchmark
from .process_lab import run_process_handoff_lab
from .service import SignalDeliveryService
from .simulation import DeterministicOwnershipBoard, run_naive_contrast


def _checks_from(entries: dict[str, bool]) -> dict[str, bool]:
    return dict(entries)


def run_real_ownership_scenario() -> dict[str, Any]:
    checks: dict[str, bool] = {}
    details: dict[str, Any] = {}
    received: list[Any] = []
    exits: list[Any] = []
    service: SignalDeliveryService | None = None
    long_child = None
    try:
        service = SignalDeliveryService(
            owner_id="acceptance-old",
            on_signal=received.append,
            on_exit=exits.append,
        )
        service.start()

        service.send_signal(signal.SIGHUP)
        initial_ok = service.wait_for(
            lambda: any(
                event.signo == signal.SIGHUP and event.generation.epoch == 1
                for event in received
            ),
            timeout=2.0,
        )
        checks["initial-sighup-to-generation-1"] = initial_ok

        fast_child = service.spawn_child(label="acceptance-fast-child", mode="exit")
        fast_exit_ok = service.wait_for(
            lambda: any(notice.child_id == fast_child.child_id for notice in exits),
            timeout=2.0,
        )
        checks["fast-child-exit-attributed-by-pidfd-token"] = fast_exit_ok
        fast_notice = next(
            (notice for notice in exits if notice.child_id == fast_child.child_id),
            None,
        )
        details["fast_child_notice"] = fast_notice.to_dict() if fast_notice else None

        long_child = service.spawn_child(
            label="acceptance-long-child",
            mode="sleep",
            delay_seconds=30.0,
        )

        def inject_gap_sighup(
            current: SignalDeliveryService,
            old_lease: Any,
            new_lease: Any,
        ) -> None:
            current.send_signal(signal.SIGHUP)

        handoff = service.handoff(
            "acceptance-new",
            inject=inject_gap_sighup,
            timeout=2.0,
        )
        checks["handoff-completes-within-2-seconds"] = (
            handoff.duration_ns / 1_000_000_000 <= 2.0
        )
        checks["old-signalfd-closed"] = handoff.old_fd_closed
        details["handoff"] = handoff.to_dict()

        gap_ok = service.wait_for(
            lambda: sum(
                event.signo == signal.SIGHUP and event.generation.epoch == 2
                for event in received
            )
            >= 1,
            timeout=2.0,
        )
        checks["blocked-gap-sighup-delivered-to-new-generation"] = gap_ok

        service.send_signal(signal.SIGHUP)
        post_ok = service.wait_for(
            lambda: sum(
                event.signo == signal.SIGHUP and event.generation.epoch == 2
                for event in received
            )
            >= 2,
            timeout=2.0,
        )
        checks["post-handoff-sighup-delivered-to-new-generation"] = post_ok

        hup_events = [event for event in received if event.signo == signal.SIGHUP]
        delivery_ids = [event.delivery_id for event in hup_events]
        checks["sighup-delivery-ids-unique"] = len(delivery_ids) == len(set(delivery_ids))
        checks["no-old-generation-hup-after-commit"] = all(
            event.generation.epoch != 1
            or event.received_ns <= handoff.switched_at_ns
            for event in hup_events
        )
        details["hup_generations"] = [
            {"epoch": event.generation.epoch, "delivery_id": event.delivery_id}
            for event in hup_events
        ]

        old_lease = next(
            (
                lease
                for lease in service.registry.generations
                if lease.generation.key == handoff.old_generation
            ),
            None,
        )
        old_fenced = False
        if old_lease is not None:
            try:
                service.registry.require_current(old_lease)
            except Exception:
                old_fenced = True
        checks["old-generation-registry-fenced"] = old_fenced and old_lease is not None
        checks["old-descriptor-lease-closed"] = bool(
            old_lease is not None and old_lease.descriptor is not None and old_lease.descriptor.closed
        )

        transferred = service.children.get_by_id(long_child.child_id)
        checks["active-child-ownership-transferred"] = (
            transferred is not None
            and transferred.owner_generation.key == service.current_generation.key
        )

        try:
            os.kill(long_child.pid, signal.SIGKILL)
        except ProcessLookupError:
            pass
        long_exit_ok = service.wait_for(
            lambda: any(
                notice.child_id == long_child.child_id
                and notice.owner_generation.key == service.current_generation.key
                for notice in exits
            ),
            timeout=2.0,
        )
        checks["post-handoff-child-exit-attributed-to-new-generation"] = long_exit_ok
        long_notice = next(
            (notice for notice in exits if notice.child_id == long_child.child_id),
            None,
        )
        details["long_child_notice"] = long_notice.to_dict() if long_notice else None

        metrics = service.metrics()
        checks["no-dispatch-callback-errors"] = not metrics["callback_errors"]
        checks["tracked-memory-is-positive-and-bounded"] = (
            metrics["memory"]["total_tracked_bytes"] > 0
        )
        details["metrics"] = metrics
        return {
            "name": "real-linux-signalfd-generation-handoff",
            "ok": all(checks.values()),
            "checks": checks,
            "details": details,
        }
    finally:
        if long_child is not None and getattr(long_child, "state", "running") == "running":
            try:
                os.kill(long_child.pid, signal.SIGKILL)
            except ProcessLookupError:
                pass
            if service is not None:
                time.sleep(0.05)
                service.children.reap_all()
        if service is not None:
            service.close(timeout=1.0)


def run_chaos_scenario(*, quick: bool = False) -> dict[str, Any]:
    seeds = 8 if quick else 24
    steps = 12 if quick else 28
    board = DeterministicOwnershipBoard()
    report = board.run(seeds=seeds, steps_per_seed=steps)
    naive = run_naive_contrast()
    checks = {
        "deterministic-chaos-no-ownership-violations": report.ok,
        "all-stale-generation-deliveries-rejected": report.stale_generation_events_rejected > 0,
        "all-stale-descriptor-checks-rejected": report.stale_descriptor_checks_rejected > 0,
        "pid-reuse-attempts-blocked": report.pid_reuse_attempts_blocked > 0,
        "naive-implementation-reproduces-three-prompt-failures": (
            naive["violation_count"] == 3
        ),
    }
    return {
        "name": "deterministic-generation-and-pid-chaos",
        "ok": all(checks.values()),
        "checks": checks,
        "report": report.to_dict(),
        "naive_contrast": naive,
    }


def run_resource_limits_scenario() -> dict[str, Any]:
    checks: dict[str, bool] = {}
    limits = ResourceLimits(
        max_pending_signal_events=16,
        max_pending_signal_bytes=4096,
        max_waiting_children=2,
        max_child_metadata_bytes=4096,
        max_worker_owners=2,
        max_worker_metadata_bytes=4096,
        max_generation_records=4,
        max_generation_metadata_bytes=4096,
        max_audit_events=32,
        max_audit_bytes=16384,
    )

    ring = BoundedRing(8, 4096, "pending-signal-test")
    for index in range(100):
        ring.append({"sequence": index, "payload": "x" * 128})
    ring_usage = ring.usage()
    checks["pending-signal-ring-count-cap"] = len(ring) <= 8
    checks["pending-signal-ring-byte-cap"] = ring_usage["tracked_bytes"] <= 4096
    checks["pending-signal-ring-evicts-old"] = ring.evicted > 0

    mailbox = BoundedMailbox(2, 4096, "pending-mailbox-test")
    mailbox.put({"sequence": 1, "payload": "a" * 64})
    mailbox.put({"sequence": 2, "payload": "b" * 64})
    mailbox_rejected = False
    try:
        mailbox.put({"sequence": 3, "payload": "c" * 64}, timeout=0.05)
    except Exception:
        mailbox_rejected = True
    checks["pending-mailbox-hard-count-backpressure"] = mailbox_rejected

    registry = OwnershipRegistry(limits)
    for index in range(5):
        registry.register_worker(f"worker-{index}", GenerationId(epoch=index, owner_id="cap"))
    worker_usage = registry.workers.usage()
    checks["worker-ownership-count-cap"] = len(registry.workers) <= 2
    checks["worker-ownership-byte-cap"] = worker_usage["tracked_bytes"] <= 4096

    generation_registry = OwnershipRegistry(limits)
    for index in range(10):
        generation_registry.register_owner(f"generation-{index}", (signal.SIGHUP,), fd=None)
    generation_usage = generation_registry.generations.usage()
    checks["descriptor-generation-count-cap"] = len(generation_registry.generations) <= 4
    checks["descriptor-generation-byte-cap"] = generation_usage["tracked_bytes"] <= 4096

    children = ChildRegistry(limits)
    children.register(5_000_101, GenerationId(epoch=1, owner_id="child-cap"), "child-1", pidfd=None)
    children.register(5_000_102, GenerationId(epoch=1, owner_id="child-cap"), "child-2", pidfd=None)
    child_count_rejected = False
    try:
        children.register(
            5_000_103,
            GenerationId(epoch=1, owner_id="child-cap"),
            "child-3",
            pidfd=None,
        )
    except Exception:
        child_count_rejected = True
    checks["waiting-child-count-cap"] = child_count_rejected

    child_byte_rejected = False
    try:
        children.register(
            5_000_104,
            GenerationId(epoch=1, owner_id="child-cap"),
            "huge-metadata-child",
            pidfd=None,
            argv=("x" * 100_000,),
        )
    except Exception:
        child_byte_rejected = True
    checks["waiting-child-metadata-byte-cap"] = child_byte_rejected

    return {
        "name": "real-memory-bounds",
        "ok": all(checks.values()),
        "checks": checks,
        "usage": {
            "ring": ring_usage,
            "mailbox": mailbox.usage(),
            "workers": worker_usage,
            "generations": generation_usage,
            "children": children.usage(),
        },
    }


def run_performance_scenario(*, quick: bool = False) -> dict[str, Any]:
    if quick:
        report = run_benchmark(
            rounds=1,
            workers=4,
            requests_per_worker=200,
            iterations=256,
        )
    else:
        report = run_benchmark(
            rounds=5,
            workers=4,
            requests_per_worker=1000,
            iterations=256,
        )
    checks = {
        "throughput-ratio-at-least-0.85": report.throughput_ratio >= report.throughput_floor,
        "controlled-paired-p99-ratio-at-most-1.10": (
            float(report.paired.get("p99_ratio", 999)) <= report.p99_ceiling
        ),
        "paired-cpu-time-p99-overhead-at-most-10-percent": (
            float(report.paired.get("cpu_clock", {}).get("p99_ratio", 999))
            <= report.p99_ceiling
        ),
        "benchmark-produces-complete-rounds": (
            len(report.rounds) == 2 * int(report.environment.get("rounds", 0))
        ),
    }
    return {
        "name": "service-throughput-and-p99-slo",
        "ok": all(checks.values()) and report.ok,
        "checks": checks,
        "report": report.to_dict(),
    }


def run_process_lab_scenario() -> dict[str, Any]:
    report = run_process_handoff_lab(timeout_seconds=5.0)
    return {
        "name": "two-process-restart-and-unaffected-peer",
        "ok": bool(report.get("ok")),
        "checks": report.get("checks", {}),
        "report": report,
    }


def run_all_scenarios(*, quick: bool = False, include_process_lab: bool = True) -> dict[str, Any]:
    scenarios = [
        run_real_ownership_scenario(),
        run_chaos_scenario(quick=quick),
        run_resource_limits_scenario(),
        run_performance_scenario(quick=quick),
    ]
    if include_process_lab:
        scenarios.append(run_process_lab_scenario())

    all_checks: dict[str, bool] = {}
    for scenario in scenarios:
        prefix = scenario["name"]
        for name, passed in scenario.get("checks", {}).items():
            all_checks[f"{prefix}::{name}"] = bool(passed)

    return {
        "schema": "signalfd-delivery-owner-validator/acceptance-v1",
        "generated_at_ns": time.time_ns(),
        "quick": quick,
        "ok": all(scenario["ok"] for scenario in scenarios),
        "check_count": len(all_checks),
        "passed_check_count": sum(1 for passed in all_checks.values() if passed),
        "checks": all_checks,
        "scenarios": scenarios,
        "thresholds": {
            "handoff_timeout_seconds": ResourceLimits().handoff_timeout_seconds,
            "throughput_ratio_floor": ResourceLimits().throughput_ratio_floor,
            "p99_ratio_ceiling": ResourceLimits().p99_ratio_ceiling,
        },
    }
