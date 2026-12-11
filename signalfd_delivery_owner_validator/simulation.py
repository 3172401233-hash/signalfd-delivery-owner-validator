"""Deterministic chaos model for ownership and PID-reuse ordering.

The real Linux lab proves the OS path.  This module repeats the same handoff
interleavings thousands of times without relying on scheduler timing and also
contains a small naive router that reproduces the failure modes in the prompt.
"""

from __future__ import annotations

import os
import random
import signal
from dataclasses import asdict, dataclass, field
from typing import Any

from .children import ChildRegistry, ExitNotice
from .errors import ChildIdentityError, GenerationFenceError
from .identity import SignalEvent, monotonic_ns
from .limits import ResourceLimits
from .ownership import OwnerLease, OwnershipRegistry

MANAGED_SIGNALS = (signal.SIGHUP, signal.SIGTERM, signal.SIGCHLD)
SIMULATED_PID_BASE = 400_000


@dataclass(slots=True)
class ChaosReport:
    seeds: int
    steps_per_seed: int
    handoffs: int
    current_signals_delivered: int
    gap_signals_delivered_once: int
    stale_generation_events_rejected: int
    stale_descriptor_checks_rejected: int
    pid_reuse_attempts_blocked: int
    duplicate_child_notices: int
    violations: list[dict[str, Any]] = field(default_factory=list)
    resource_usage: dict[str, Any] = field(default_factory=dict)

    @property
    def ok(self) -> bool:
        return not self.violations and self.pid_reuse_attempts_blocked > 0

    def to_dict(self) -> dict[str, Any]:
        return asdict(self)


class DeterministicOwnershipBoard:
    def __init__(self, limits: ResourceLimits | None = None) -> None:
        self.limits = limits or ResourceLimits()
        self.registry = OwnershipRegistry(self.limits)
        self.children = ChildRegistry(self.limits)
        self.delivered: list[SignalEvent] = []
        self.rejected: list[dict[str, Any]] = []
        self.violations: list[dict[str, Any]] = []
        self._signal_sequence = 0
        self._pid_offset = 0

    def _pipe_descriptor(self, lease_owner: str, epoch: int) -> int:
        read_fd, write_fd = os.pipe()
        os.close(write_fd)
        return read_fd

    def start_generation(self, owner_id: str) -> OwnerLease:
        epoch = self.registry._epoch + 1  # noqa: SLF001 - model coordinates epochs
        fd = self._pipe_descriptor(owner_id, epoch)
        lease = self.registry.register_owner(owner_id, MANAGED_SIGNALS, fd=fd)
        self.registry.activate(lease)
        self.registry.register_worker(owner_id, lease.generation)
        return lease

    def make_signal(self, lease: OwnerLease, signo: int = signal.SIGHUP) -> SignalEvent:
        self._signal_sequence += 1
        return SignalEvent(
            sequence=self._signal_sequence,
            signo=signo,
            signame=signal.Signals(signo).name,
            generation=lease.generation,
            received_ns=monotonic_ns(),
            source_pid=os.getpid(),
            channel="deterministic-signalfd",
            delivery_id=f"{lease.key}:sim-{self._signal_sequence}",
        )

    def deliver(self, lease: OwnerLease, event: SignalEvent) -> bool:
        try:
            self.registry.require_current(lease, event.signo)
        except GenerationFenceError as exc:
            self.rejected.append(
                {
                    "delivery_id": event.delivery_id,
                    "generation": event.generation.key,
                    "reason": type(exc).__name__,
                    "message": str(exc),
                }
            )
            return False
        self.delivered.append(event)
        lease.mark_delivered()
        return True

    def handoff(
        self,
        old: OwnerLease,
        new_owner_id: str,
        *,
        gap_signals: int = 0,
        rng: random.Random | None = None,
    ) -> tuple[OwnerLease, list[SignalEvent]]:
        fd = self._pipe_descriptor(new_owner_id, old.generation.epoch + 1)
        new = self.registry.register_owner(new_owner_id, MANAGED_SIGNALS, fd=fd)
        self.registry.begin_drain(old)

        gap_events: list[SignalEvent] = []
        for index in range(gap_signals):
            signo = random.Random(rng.randrange(1 << 30) if rng else index).choice(
                [signal.SIGHUP, signal.SIGTERM]
            )
            gap_events.append(self.make_signal(new, signo))

        self.children.transfer_ownership(new.generation)
        self.registry.commit_handoff(old, new)
        self.registry.register_worker(new_owner_id, new.generation)
        for event in gap_events:
            if not self.deliver(new, event):
                self.violations.append(
                    {"type": "gap_signal_not_delivered_to_new", "event": event.to_dict()}
                )
        return new, gap_events

    def attempt_stale_old_delivery(self, old: OwnerLease) -> None:
        event = self.make_signal(old, signal.SIGTERM)
        accepted = self.deliver(old, event)
        if accepted:
            self.violations.append(
                {"type": "old_generation_consumed_after_handoff", "event": event.to_dict()}
            )

    def attempt_stale_descriptor(self, old: OwnerLease) -> None:
        try:
            self.registry.verify_descriptor(old.descriptor, old)  # type: ignore[arg-type]
        except Exception as exc:  # noqa: BLE001 - expected fence
            self.rejected.append(
                {
                    "descriptor": old.descriptor.to_dict() if old.descriptor else None,
                    "reason": type(exc).__name__,
                }
            )
            return
        self.violations.append({"type": "stale_descriptor_accepted", "generation": old.key})

    def simulate_pid_reuse(self, current: OwnerLease, rng: random.Random) -> bool:
        self._pid_offset += 1
        pid = SIMULATED_PID_BASE + self._pid_offset
        old_child = self.children.register(
            pid,
            current.generation,
            label="old-child",
            pidfd=None,
            start_ticks=1000 + self._pid_offset,
            argv=("old",),
        )
        old_notice = ExitNotice(
            child_id=old_child.child_id,
            pid=pid,
            born_generation=current.generation,
            owner_generation=current.generation,
            code=1,
            status=0,
            exited=True,
            exit_code=0,
            exit_signal=None,
            reaped_ns=monotonic_ns(),
            source="deterministic-late-notice",
        )
        route = self.children.route_external_notice(old_notice)
        if route.status != "accepted":
            self.violations.append({"type": "old_child_notice_not_accepted", "pid": pid})

        # The old lease is reaped/removed before the delayed notice reaches the
        # attribution layer; the PID number is then assigned to a new child.
        self.children.detach_for_simulation(old_child)
        new_child = self.children.register(
            pid,
            current.generation,
            label="reused-pid-new-child",
            pidfd=None,
            start_ticks=2000 + self._pid_offset,
            argv=("new",),
        )
        try:
            self.children.route_external_notice(old_notice)
        except ChildIdentityError:
            return True
        self.violations.append(
            {
                "type": "pid_reuse_misattribution",
                "pid": pid,
                "old_child_id": old_child.child_id,
                "new_child_id": new_child.child_id,
            }
        )
        return False

    def run(self, seeds: int = 16, steps_per_seed: int = 24) -> ChaosReport:
        handoffs = 0
        gap_total = 0
        pid_blocks = 0
        duplicate = 0
        for seed in range(seeds):
            rng = random.Random(0x5EED + seed)
            current = self.start_generation(f"worker-{seed}-0")
            for step in range(steps_per_seed):
                action = rng.randrange(8)
                if action < 3:
                    signo = rng.choice([signal.SIGHUP, signal.SIGHUP, signal.SIGTERM])
                    event = self.make_signal(current, signo)
                    if not self.deliver(current, event):
                        self.violations.append(
                            {"type": "current_signal_rejected", "event": event.to_dict()}
                        )
                elif action == 3:
                    old = current
                    current, gaps = self.handoff(
                        old,
                        f"worker-{seed}-h{handoffs + 1}",
                        gap_signals=rng.randrange(0, 4),
                        rng=rng,
                    )
                    handoffs += 1
                    gap_total += len(gaps)
                    self.attempt_stale_old_delivery(old)
                    self.attempt_stale_descriptor(old)
                elif action == 4:
                    pid_blocks += int(self.simulate_pid_reuse(current, rng))
                elif action == 5:
                    # A repeated delivery of an already-known exit token is
                    # idempotent rather than attached to a newer PID lease.
                    if self.children.exits:
                        old_notice = list(self.children.exits)[-1]
                        result = self.children.route_external_notice(old_notice)
                        if result.status == "duplicate":
                            duplicate += 1
                else:
                    event = self.make_signal(current, signal.SIGCHLD)
                    if not self.deliver(current, event):
                        self.violations.append(
                            {"type": "sigchld_route_rejected", "event": event.to_dict()}
                        )

        usage = {
            "registry": self.registry.usage(),
            "children": self.children.usage(),
            "delivered_events": len(self.delivered),
            "rejected_events": len(self.rejected),
        }
        return ChaosReport(
            seeds=seeds,
            steps_per_seed=steps_per_seed,
            handoffs=handoffs,
            current_signals_delivered=len(self.delivered) - gap_total,
            gap_signals_delivered_once=gap_total,
            stale_generation_events_rejected=sum(
                1 for item in self.rejected if item.get("delivery_id")
            ),
            stale_descriptor_checks_rejected=sum(
                1 for item in self.rejected if item.get("descriptor") is not None
            ),
            pid_reuse_attempts_blocked=pid_blocks,
            duplicate_child_notices=duplicate,
            violations=list(self.violations),
            resource_usage=usage,
        )


def run_naive_contrast() -> dict[str, Any]:
    """Reproduce the three failure classes from the task prompt."""
    violations: list[dict[str, Any]] = []

    # One fd number is reused after close; the naive router keys only by integer.
    old_fd = 7
    new_fd = 7
    late_termination = {
        "fd": old_fd,
        "descriptor_generation": "old-gen",
        "signal": "SIGTERM",
        "order": "late-write-before-new-drain",
    }
    routed_to = "new-gen" if new_fd == old_fd else "old-gen"
    if routed_to == "new-gen":
        violations.append(
            {
                "class": "LATE_SIGNALFD_WRITE_CROSSES_GENERATION",
                "event": late_termination,
                "routed_to": routed_to,
                "effect": "new generation cancels before old drain completes",
            }
        )

    # PID 12345 is reused while the old exit notification is still queued.
    pid = 12345
    child_map = {pid: {"child_token": "new-child-token", "generation": "new-gen"}}
    stale_exit = {"pid": pid, "child_token": "old-child-token", "status": 0}
    attributed = child_map.get(stale_exit["pid"])
    if attributed and attributed["child_token"] != stale_exit["child_token"]:
        violations.append(
            {
                "class": "SIGCHLD_PID_REUSE_MISATTRIBUTION",
                "stale_exit": stale_exit,
                "attributed_to": attributed,
            }
        )

    # Old worker keeps its SIGHUP subscription and consumes after handoff.
    old_worker_subscription_active = True
    new_worker_has_owner = True
    if old_worker_subscription_active and new_worker_has_owner:
        violations.append(
            {
                "class": "OLD_WORKER_CONSUMES_SIGHUP",
                "signal": "SIGHUP",
                "old_worker_still_reading": True,
                "new_worker_starved": True,
            }
        )

    return {
        "ok": False,
        "violation_count": len(violations),
        "violations": violations,
        "correct_counterpart": (
            "generation-token + descriptor incarnation + one reader barrier; "
            "pidfd/child token + waitid attribution"
        ),
    }
