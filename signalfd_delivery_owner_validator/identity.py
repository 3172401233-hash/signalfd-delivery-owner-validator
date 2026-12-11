"""Identity values that survive PID and descriptor-number reuse."""

from __future__ import annotations

import os
import time
import uuid
from dataclasses import dataclass, field
from typing import Any


def monotonic_ns() -> int:
    return time.monotonic_ns()


def signal_name(signo: int) -> str:
    try:
        import signal

        return signal.Signals(signo).name
    except (ValueError, AttributeError):
        return f"SIG{signo}"


@dataclass(frozen=True, slots=True)
class GenerationId:
    """A globally unique receiving generation.

    ``epoch`` is the per-service handoff counter.  ``nonce`` prevents two
    concurrently constructed owners with the same epoch from comparing equal.
    """

    epoch: int
    owner_id: str
    nonce: str = field(default_factory=lambda: uuid.uuid4().hex[:12])
    created_ns: int = field(default_factory=monotonic_ns)

    @property
    def key(self) -> str:
        return f"{self.owner_id}:gen={self.epoch}:{self.nonce}"

    def to_dict(self) -> dict[str, Any]:
        return {
            "epoch": self.epoch,
            "owner_id": self.owner_id,
            "nonce": self.nonce,
            "created_ns": self.created_ns,
            "key": self.key,
        }


@dataclass(slots=True)
class DescriptorLease:
    """Userspace incarnation of one signalfd descriptor.

    The integer ``fd`` is not an identity by itself: after close, the kernel may
    reuse the number.  Every read or close is therefore tied to this lease and
    to the registry generation that created it.
    """

    fd: int
    kind: str
    generation: GenerationId
    incarnation: int
    created_ns: int = field(default_factory=monotonic_ns)
    closed: bool = False
    close_ns: int | None = None

    def close(self) -> None:
        if self.closed:
            return
        try:
            os.close(self.fd)
        except OSError:
            pass
        self.closed = True
        self.close_ns = monotonic_ns()

    def to_dict(self) -> dict[str, Any]:
        return {
            "fd": self.fd,
            "kind": self.kind,
            "generation": self.generation.key,
            "incarnation": self.incarnation,
            "created_ns": self.created_ns,
            "closed": self.closed,
            "close_ns": self.close_ns,
        }


@dataclass(slots=True)
class ChildLease:
    """Exact process identity backed by a pidfd and a unique child token."""

    child_id: int
    pid: int
    born_generation: GenerationId
    owner_generation: GenerationId
    label: str
    pidfd: int | None = None
    argv: tuple[str, ...] = ()
    start_ticks: int | None = None
    started_ns: int = field(default_factory=monotonic_ns)
    state: str = "running"
    exit_code: int | None = None
    exit_signal: int | None = None
    reaped_ns: int | None = None

    @property
    def identity_key(self) -> tuple[int, int | None, int]:
        return self.pid, self.start_ticks, self.child_id

    def close_pidfd(self) -> None:
        if self.pidfd is not None:
            try:
                os.close(self.pidfd)
            except OSError:
                pass
            self.pidfd = None

    def to_dict(self) -> dict[str, Any]:
        return {
            "child_id": self.child_id,
            "pid": self.pid,
            "born_generation": self.born_generation.key,
            "owner_generation": self.owner_generation.key,
            "label": self.label,
            "pidfd": self.pidfd,
            "argv": list(self.argv),
            "start_ticks": self.start_ticks,
            "started_ns": self.started_ns,
            "state": self.state,
            "exit_code": self.exit_code,
            "exit_signal": self.exit_signal,
            "reaped_ns": self.reaped_ns,
        }


@dataclass(frozen=True, slots=True)
class ExitNotice:
    """The only permitted representation of a child termination."""

    child_id: int
    pid: int
    born_generation: GenerationId
    owner_generation: GenerationId
    code: int
    status: int
    exited: bool
    exit_code: int | None
    exit_signal: int | None
    reaped_ns: int
    source: str = "pidfd-waitid"

    def to_dict(self) -> dict[str, Any]:
        return {
            "child_id": self.child_id,
            "pid": self.pid,
            "born_generation": self.born_generation.key,
            "owner_generation": self.owner_generation.key,
            "code": self.code,
            "status": self.status,
            "exited": self.exited,
            "exit_code": self.exit_code,
            "exit_signal": self.exit_signal,
            "reaped_ns": self.reaped_ns,
            "source": self.source,
        }


@dataclass(frozen=True, slots=True)
class SignalEvent:
    """One consumed signalfd record or deterministic equivalent."""

    sequence: int
    signo: int
    signame: str
    generation: GenerationId
    received_ns: int
    source_pid: int = 0
    source_uid: int = 0
    code: int = 0
    status: int = 0
    tid: int = 0
    channel: str = "signalfd"
    record_bytes: int = 128
    child_id: int | None = None
    delivery_id: str = ""

    def to_dict(self) -> dict[str, Any]:
        return {
            "sequence": self.sequence,
            "signo": self.signo,
            "signame": self.signame,
            "generation": self.generation.key,
            "received_ns": self.received_ns,
            "source_pid": self.source_pid,
            "source_uid": self.source_uid,
            "code": self.code,
            "status": self.status,
            "tid": self.tid,
            "channel": self.channel,
            "record_bytes": self.record_bytes,
            "child_id": self.child_id,
            "delivery_id": self.delivery_id,
        }
