"""Atomic ownership state for signals, descriptors and worker generations."""

from __future__ import annotations

import threading
from dataclasses import dataclass, field
from collections.abc import Sequence
from typing import Any

from .errors import DescriptorGenerationError, GenerationFenceError
from .identity import DescriptorLease, GenerationId, monotonic_ns
from .limits import BoundedRing, BoundedTable, ResourceLimits

STATE_STANDBY = "standby"
STATE_ACTIVE = "active"
STATE_DRAINING = "draining"
STATE_CLOSED = "closed"


@dataclass(slots=True)
class WorkerLease:
    worker_id: str
    generation: GenerationId
    registered_ns: int = field(default_factory=monotonic_ns)
    last_heartbeat_ns: int = field(default_factory=monotonic_ns)
    requests_processed: int = 0
    state: str = "active"

    def heartbeat(self, requests: int = 0) -> None:
        self.last_heartbeat_ns = monotonic_ns()
        self.requests_processed += requests

    def to_dict(self) -> dict[str, Any]:
        return {
            "worker_id": self.worker_id,
            "generation": self.generation.key,
            "registered_ns": self.registered_ns,
            "last_heartbeat_ns": self.last_heartbeat_ns,
            "requests_processed": self.requests_processed,
            "state": self.state,
        }


@dataclass(slots=True)
class OwnerLease:
    generation: GenerationId
    signals: tuple[int, ...]
    descriptor: DescriptorLease | None = None
    state: str = STATE_STANDBY
    created_ns: int = field(default_factory=monotonic_ns)
    activated_ns: int | None = None
    drained_ns: int | None = None
    closed_ns: int | None = None
    delivered: int = 0

    @property
    def key(self) -> str:
        return self.generation.key

    def mark_delivered(self, count: int = 1) -> None:
        self.delivered += count

    def close_descriptor(self) -> None:
        if self.descriptor is not None:
            self.descriptor.close()

    def to_dict(self) -> dict[str, Any]:
        return {
            "generation": self.generation.to_dict(),
            "signals": list(self.signals),
            "descriptor": self.descriptor.to_dict() if self.descriptor else None,
            "state": self.state,
            "created_ns": self.created_ns,
            "activated_ns": self.activated_ns,
            "drained_ns": self.drained_ns,
            "closed_ns": self.closed_ns,
            "delivered": self.delivered,
        }


class OwnershipRegistry:
    """Single authority for the active owner of every managed signal."""

    def __init__(self, limits: ResourceLimits | None = None) -> None:
        self.limits = limits or ResourceLimits()
        self.limits.validate()
        self._lock = threading.RLock()
        self._epoch = 0
        self._descriptor_incarnation = 0
        self._current: OwnerLease | None = None
        self._signal_owners: dict[int, OwnerLease] = {}
        self.generations = BoundedRing(
            self.limits.max_generation_records,
            self.limits.max_generation_metadata_bytes,
            "descriptor_generations",
        )
        self.workers = BoundedTable(
            self.limits.max_worker_owners,
            self.limits.max_worker_metadata_bytes,
            "worker_ownership",
        )
        self.events = BoundedRing(
            self.limits.max_audit_events,
            self.limits.max_audit_bytes,
            "ownership_audit",
        )

    def audit(self, event_type: str, **details: Any) -> dict[str, Any]:
        event = {
            "ts_ns": monotonic_ns(),
            "type": event_type,
            **details,
        }
        with self._lock:
            self.events.append(event)
        return event

    def register_owner(
        self,
        owner_id: str,
        signals: Sequence[int] | tuple[int, ...] | list[int],
        *,
        fd: int | None = None,
        descriptor_kind: str = "signalfd",
        epoch: int | None = None,
    ) -> OwnerLease:
        with self._lock:
            self._epoch += 1
            generation_epoch = self._epoch if epoch is None else epoch
            generation = GenerationId(epoch=generation_epoch, owner_id=owner_id)
            descriptor = None
            if fd is not None:
                self._descriptor_incarnation += 1
                descriptor = DescriptorLease(
                    fd=fd,
                    kind=descriptor_kind,
                    generation=generation,
                    incarnation=self._descriptor_incarnation,
                )
            lease = OwnerLease(
                generation=generation,
                signals=tuple(int(signo) for signo in signals),
                descriptor=descriptor,
                state=STATE_STANDBY,
            )
            self.generations.append(lease)
            self.audit(
                "generation-registered",
                generation=generation.key,
                signals=list(lease.signals),
                fd=fd,
                descriptor_incarnation=descriptor.incarnation if descriptor else None,
            )
            return lease

    def current(self) -> OwnerLease | None:
        with self._lock:
            return self._current

    def current_fast(self) -> OwnerLease | None:
        """Read the published active pointer without taking the registry lock.

        Handoff publishes the new immutable lease before other state is visible
        to readers; Python attribute assignment is atomic under the GIL.  The
        locked ``current()``/``require_current()`` path remains for control
        plane and signal-reader checks.
        """
        return self._current

    def require_current(self, lease: OwnerLease, signo: int | None = None) -> None:
        with self._lock:
            if lease.state != STATE_ACTIVE or self._current is not lease:
                raise GenerationFenceError(
                    f"generation {lease.key} is not active (state={lease.state}, "
                    f"current={self._current.key if self._current else None})"
                )
            if signo is not None and self._signal_owners.get(signo) is not lease:
                owner = self._signal_owners.get(signo)
                raise GenerationFenceError(
                    f"signal {signo} is owned by {owner.key if owner else 'nobody'}, "
                    f"not {lease.key}"
                )

    def verify_descriptor(self, descriptor: DescriptorLease, lease: OwnerLease) -> None:
        with self._lock:
            if descriptor.generation.key != lease.generation.key:
                raise DescriptorGenerationError("descriptor belongs to another generation")
            if descriptor.closed or lease.descriptor is not descriptor:
                raise DescriptorGenerationError("descriptor lease is closed or stale")
            if lease.state != STATE_ACTIVE:
                raise GenerationFenceError(f"owner generation {lease.key} is {lease.state}")

    def activate(self, lease: OwnerLease) -> None:
        with self._lock:
            if lease.state == STATE_CLOSED:
                raise GenerationFenceError("cannot activate a closed generation")
            lease.state = STATE_ACTIVE
            lease.activated_ns = monotonic_ns()
            self._current = lease
            for signo in lease.signals:
                self._signal_owners[signo] = lease
            self.audit(
                "generation-activated",
                generation=lease.key,
                signals=list(lease.signals),
            )

    def begin_drain(self, lease: OwnerLease) -> None:
        with self._lock:
            lease.state = STATE_DRAINING
            lease.drained_ns = monotonic_ns()
            self.audit("generation-draining", generation=lease.key)

    def commit_handoff(self, old: OwnerLease, new: OwnerLease) -> None:
        """Atomically move every signal target to ``new``."""
        with self._lock:
            old.close_descriptor()
            old.state = STATE_CLOSED
            old.closed_ns = monotonic_ns()
            for signo in old.signals:
                if self._signal_owners.get(signo) is old:
                    self._signal_owners.pop(signo, None)

            new.state = STATE_ACTIVE
            new.activated_ns = monotonic_ns()
            self._current = new
            for signo in new.signals:
                self._signal_owners[signo] = new

            self.audit(
                "ownership-committed",
                old_generation=old.key,
                new_generation=new.key,
                signals=list(new.signals),
            )

    def retire(self, lease: OwnerLease) -> None:
        with self._lock:
            lease.close_descriptor()
            lease.state = STATE_CLOSED
            lease.closed_ns = monotonic_ns()
            for signo in lease.signals:
                if self._signal_owners.get(signo) is lease:
                    self._signal_owners.pop(signo, None)
            if self._current is lease:
                self._current = None
            self.audit("generation-retired", generation=lease.key)

    def register_worker(
        self, worker_id: str, generation: GenerationId, **metadata: Any
    ) -> WorkerLease:
        worker = WorkerLease(worker_id=worker_id, generation=generation, **metadata)
        with self._lock:
            self.workers.put(worker_id, worker)
            self.audit(
                "worker-registered",
                worker_id=worker_id,
                generation=generation.key,
            )
        return worker

    def heartbeat_worker(self, worker_id: str, requests: int = 0) -> WorkerLease | None:
        with self._lock:
            worker = self.workers.get(worker_id)
            if isinstance(worker, WorkerLease):
                worker.heartbeat(requests)
            return worker

    def revoke_worker(self, worker_id: str) -> WorkerLease | None:
        with self._lock:
            worker = self.workers.pop(worker_id)
            if isinstance(worker, WorkerLease):
                worker.state = "revoked"
            self.audit("worker-revoked", worker_id=worker_id)
            return worker if isinstance(worker, WorkerLease) else None

    def usage(self) -> dict[str, Any]:
        with self._lock:
            open_descriptors = sum(
                1
                for lease in self.generations
                if lease.descriptor is not None and not lease.descriptor.closed
            )
            return {
                "current_generation": self._current.key if self._current else None,
                "signal_owners": {str(signo): lease.key for signo, lease in self._signal_owners.items()},
                "open_descriptors": open_descriptors,
                "generation_registry": self.generations.usage(),
                "worker_registry": self.workers.usage(),
                "audit_ring": self.events.usage(),
            }


