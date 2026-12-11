"""Composable signal ownership service with real signalfd and child registry."""

from __future__ import annotations

import signal
import threading
from collections import deque
from dataclasses import dataclass
from typing import Callable, Sequence

from .children import ChildRegistry, ExitNotice
from .errors import HandoffTimeoutError, SignalOwnershipError
from .identity import GenerationId, SignalEvent, monotonic_ns
from .limits import BoundedRing, ResourceLimits
from .ownership import OwnerLease, OwnershipRegistry
from .pipeline import SignalPipeline
from .processes import fork_child
from .reader import SignalReader
from .signalfd_linux import block_thread_signals, create_signalfd, linux_available

SignalCallback = Callable[[SignalEvent], None]
ExitCallback = Callable[[ExitNotice], None]
HandoffInject = Callable[["SignalDeliveryService", OwnerLease, OwnerLease], None]

DEFAULT_SIGNALS: tuple[int, ...] = (
    signal.SIGHUP,
    signal.SIGTERM,
    signal.SIGCHLD,
)


@dataclass(frozen=True, slots=True)
class HandoffResult:
    old_generation: str
    new_generation: str
    duration_ns: int
    switched_at_ns: int
    old_fd_closed: bool
    pending_children_transferred: int

    def to_dict(self) -> dict[str, object]:
        return {
            "old_generation": self.old_generation,
            "new_generation": self.new_generation,
            "duration_ns": self.duration_ns,
            "duration_seconds": self.duration_ns / 1_000_000_000,
            "switched_at_ns": self.switched_at_ns,
            "old_fd_closed": self.old_fd_closed,
            "pending_children_transferred": self.pending_children_transferred,
        }


class SignalDeliveryService:
    """Owns one active signal generation at a time.

    The handoff order is deliberate: create the next descriptor, stop and join
    the old reader, close the old descriptor, atomically commit the registry,
    transfer child leases, then start the new reader.  Signals remain blocked
    in every service thread throughout, so kernel-pending records are never
    lost and no generation can read a record after its barrier.
    """

    def __init__(
        self,
        owner_id: str = "worker-1",
        signals: Sequence[int] = DEFAULT_SIGNALS,
        limits: ResourceLimits | None = None,
        *,
        on_signal: SignalCallback | None = None,
        on_exit: ExitCallback | None = None,
        registry: OwnershipRegistry | None = None,
        child_registry: ChildRegistry | None = None,
        auto_reap_children: bool = True,
    ) -> None:
        if not linux_available():
            raise RuntimeError("SignalDeliveryService requires Linux signalfd support")
        self.owner_id = owner_id
        self.signals = tuple(int(signo) for signo in signals)
        self.limits = limits or ResourceLimits()
        self.limits.validate()
        self.on_signal = on_signal
        self.on_exit = on_exit
        self.auto_reap_children = auto_reap_children
        self.registry = registry or OwnershipRegistry(self.limits)
        self.children = child_registry or ChildRegistry(self.limits)

        self.delivered = BoundedRing(
            self.limits.max_audit_events,
            self.limits.max_audit_bytes,
            "delivered_signals",
        )
        self.handoff_log = BoundedRing(
            self.limits.max_generation_records,
            self.limits.max_generation_metadata_bytes,
            "handoff_records",
        )
        self._callback_errors: deque[str] = deque(maxlen=128)
        self._counts_lock = threading.Lock()
        self._counts: dict[str, int] = {}
        self._handoff_lock = threading.RLock()
        self._start_lock = threading.Lock()
        self._started = False
        self._closed = False
        self._current_lease: OwnerLease | None = None
        self._current_reader: SignalReader | None = None
        self._current_pipeline: SignalPipeline | None = None

    @property
    def current_lease(self) -> OwnerLease:
        if self._current_lease is None:
            raise SignalOwnershipError("service is not started")
        return self._current_lease

    @property
    def current_generation(self) -> GenerationId:
        return self.current_lease.generation

    def start(self) -> OwnerLease:
        with self._start_lock:
            if self._started:
                return self.current_lease
            block_thread_signals(self.signals)
            fd = create_signalfd(self.signals)
            lease = self.registry.register_owner(
                self.owner_id,
                self.signals,
                fd=fd,
                descriptor_kind="signalfd",
            )
            self.registry.activate(lease)
            pipeline = SignalPipeline(lease.key, self._dispatch_event, self.limits)
            pipeline.start()
            reader = SignalReader(lease, self.registry, pipeline.submit)
            reader.start()
            self.registry.register_worker(self.owner_id, lease.generation)
            self._current_lease = lease
            self._current_reader = reader
            self._current_pipeline = pipeline
            self._started = True
            return lease

    def _increment(self, name: str) -> None:
        with self._counts_lock:
            self._counts[name] = self._counts.get(name, 0) + 1

    def counts(self) -> dict[str, int]:
        with self._counts_lock:
            return dict(self._counts)

    def _dispatch_event(self, event: SignalEvent) -> None:
        self.delivered.append(event)
        self._increment(event.signame)
        if event.signo == signal.SIGCHLD and self.auto_reap_children:
            try:
                notices = self.children.reap_all()
            except Exception as exc:  # noqa: BLE001 - reader must survive one bad reap
                self._callback_errors.append(f"reap:{type(exc).__name__}:{exc}")
                notices = []
            for notice in notices:
                self._increment("child_exit")
                if self.on_exit is not None:
                    try:
                        self.on_exit(notice)
                    except Exception as exc:  # noqa: BLE001
                        self._callback_errors.append(f"exit:{type(exc).__name__}:{exc}")

        if self.on_signal is not None:
            try:
                self.on_signal(event)
            except Exception as exc:  # noqa: BLE001
                self._callback_errors.append(f"signal:{type(exc).__name__}:{exc}")

    def send_signal(self, signo: int, pid: int | None = None) -> None:
        import os

        os.kill(os.getpid() if pid is None else pid, signo)

    def spawn_child(self, **kwargs: object) -> object:
        return fork_child(self.children, self.current_generation, **kwargs)  # type: ignore[arg-type]

    def handoff(
        self,
        new_owner_id: str,
        *,
        inject: HandoffInject | None = None,
        timeout: float | None = None,
        new_signals: Sequence[int] | None = None,
    ) -> HandoffResult:
        if not self._started or self._closed:
            raise SignalOwnershipError("cannot hand off a service that is not running")
        deadline_timeout = timeout or self.limits.handoff_timeout_seconds
        started_ns = monotonic_ns()

        with self._handoff_lock:
            old_lease = self.current_lease
            old_reader = self._current_reader
            if old_reader is None:
                raise SignalOwnershipError("current signal reader is missing")
            signals = tuple(new_signals or self.signals)
            new_fd = create_signalfd(signals)
            new_lease = self.registry.register_owner(
                new_owner_id,
                signals,
                fd=new_fd,
                descriptor_kind="signalfd",
            )
            new_pipeline = SignalPipeline(new_lease.key, self._dispatch_event, self.limits)
            new_reader = SignalReader(new_lease, self.registry, new_pipeline.submit)

            self.registry.begin_drain(old_lease)
            old_reader.request_stop()
            remaining = max(0.01, deadline_timeout - (monotonic_ns() - started_ns) / 1e9)
            quiesced = old_reader.shutdown(timeout=remaining)
            if not quiesced:
                raise HandoffTimeoutError(
                    f"old reader {old_lease.key} did not stop within {deadline_timeout:.3f}s"
                )
            old_pipeline = self._current_pipeline
            if old_pipeline is not None and not old_pipeline.shutdown(
                drain_timeout=remaining,
                stop_timeout=remaining,
            ):
                raise HandoffTimeoutError(
                    f"old pipeline {old_lease.key} did not drain within {deadline_timeout:.3f}s"
                )

            if inject is not None:
                inject(self, old_lease, new_lease)

            transferred = self.children.transfer_ownership(new_lease.generation)
            self.registry.commit_handoff(old_lease, new_lease)
            self.registry.register_worker(new_owner_id, new_lease.generation)
            new_pipeline.start()
            new_reader.start()

            self._current_lease = new_lease
            self._current_reader = new_reader
            self._current_pipeline = new_pipeline
            finished_ns = monotonic_ns()
            result = HandoffResult(
                old_generation=old_lease.key,
                new_generation=new_lease.key,
                duration_ns=finished_ns - started_ns,
                switched_at_ns=finished_ns,
                old_fd_closed=old_lease.descriptor.closed if old_lease.descriptor else True,
                pending_children_transferred=transferred,
            )
            self.handoff_log.append(result.to_dict())
            self.registry.audit(
                "service-handoff-complete",
                new_owner_id=new_owner_id,
                duration_seconds=result.duration_ns / 1e9,
            )
            return result

    def delivered_events(self) -> list[SignalEvent]:
        return self.delivered.snapshot()

    def wait_for(
        self,
        predicate: Callable[[], bool],
        timeout: float = 2.0,
        interval: float = 0.005,
    ) -> bool:
        import time

        deadline = time.monotonic() + timeout
        while time.monotonic() < deadline:
            if predicate():
                return True
            time.sleep(interval)
        return predicate()

    def close(self, timeout: float = 1.0) -> None:
        with self._handoff_lock:
            if self._closed:
                return
            reader = self._current_reader
            pipeline = self._current_pipeline
            lease = self._current_lease
            if reader is not None:
                reader.shutdown(timeout=timeout)
            if pipeline is not None:
                pipeline.shutdown(drain_timeout=timeout, stop_timeout=timeout)
            if lease is not None:
                self.registry.retire(lease)
            self._current_reader = None
            self._current_pipeline = None
            self._current_lease = None
            self._closed = True

    def memory_usage(self) -> dict[str, object]:
        reg = self.registry.usage()
        child = self.children.usage()
        delivered_usage = self.delivered.usage()
        handoff_usage = self.handoff_log.usage()
        categories = {
            "generation_and_descriptor_records": reg["generation_registry"]["tracked_bytes"],
            "worker_ownership": reg["worker_registry"]["tracked_bytes"],
            "ownership_audit": reg["audit_ring"]["tracked_bytes"],
            "delivered_signal_events": delivered_usage["tracked_bytes"],
            "handoff_records": handoff_usage["tracked_bytes"],
            "child_leases": child["metadata"]["bytes"],
            "child_exit_notices": child["exit_notice_ring"]["tracked_bytes"],
            "pending_signal_mailbox": (
                self._current_pipeline.mailbox.usage()["tracked_bytes"]
                if self._current_pipeline is not None
                else 0
            ),
        }
        return {
            "categories": categories,
            "total_tracked_bytes": sum(categories.values()),
            "limits": {
                "max_pending_signal_events": self.limits.max_pending_signal_events,
                "max_pending_signal_bytes": self.limits.max_pending_signal_bytes,
                "max_waiting_children": self.limits.max_waiting_children,
                "max_child_metadata_bytes": self.limits.max_child_metadata_bytes,
                "max_worker_owners": self.limits.max_worker_owners,
                "max_worker_metadata_bytes": self.limits.max_worker_metadata_bytes,
                "max_generation_records": self.limits.max_generation_records,
                "max_generation_metadata_bytes": self.limits.max_generation_metadata_bytes,
                "max_audit_events": self.limits.max_audit_events,
                "max_audit_bytes": self.limits.max_audit_bytes,
            },
            "registry": reg,
            "children": child,
            "delivered": delivered_usage,
            "handoffs": handoff_usage,
            "callback_errors": list(self._callback_errors),
        }

    def metrics(self) -> dict[str, object]:
        reader = self._current_reader
        return {
            "owner_id": self.owner_id,
            "started": self._started,
            "closed": self._closed,
            "current_generation": self.current_generation.key if self._current_lease else None,
            "counts": self.counts(),
            "handoff_count": len(self.handoff_log),
            "current_reader": reader.metrics() if reader else None,
            "current_pipeline": self._current_pipeline.metrics() if self._current_pipeline else None,
            "memory": self.memory_usage(),
            "callback_errors": list(self._callback_errors),
        }
