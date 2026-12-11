"""Bounded child-lease registry and PID-reuse-safe exit attribution."""

from __future__ import annotations

import os
import threading
from dataclasses import dataclass
from typing import Any

from .errors import ChildIdentityError, ResourceLimitError
from .identity import ChildLease, ExitNotice, GenerationId, monotonic_ns
from .limits import BoundedRing, MemoryLedger, ResourceLimits, object_bytes

CLD_EXITED = 1
CLD_KILLED = 2
CLD_DUMPED = 3
CLD_STOPPED = 5
CLD_CONTINUED = 6


def read_process_start_ticks(pid: int) -> int | None:
    """Read the ``starttime`` field from ``/proc/<pid>/stat``.

    This is a secondary identity check.  ``pidfd`` remains the primary exact
    handle because it stays bound to the same process even if the PID number is
    later reused.
    """
    try:
        with open(f"/proc/{pid}/stat", "rb") as handle:
            data = handle.read().decode("ascii", "replace")
    except OSError:
        return None
    closing = data.rfind(")")
    if closing < 0:
        return None
    fields = data[closing + 2 :].split()
    try:
        return int(fields[19])  # field 22: starttime, field 3 is index 0
    except (IndexError, ValueError):
        return None


@dataclass(slots=True)
class ChildRouteResult:
    status: str
    notice: ExitNotice | None = None
    lease: ChildLease | None = None
    detail: dict[str, Any] | None = None


class ChildRegistry:
    def __init__(self, limits: ResourceLimits | None = None) -> None:
        self.limits = limits or ResourceLimits()
        self.limits.validate()
        self._lock = threading.RLock()
        self._next_child_id = 1
        self._active_by_pid: dict[int, ChildLease] = {}
        self._active_by_id: dict[int, ChildLease] = {}
        self._ledger = MemoryLedger()
        self.exits = BoundedRing(
            self.limits.max_audit_events,
            self.limits.max_audit_bytes,
            "child_exit_notices",
        )
        self.misattributions = 0
        self.duplicate_notices = 0

    def register(
        self,
        pid: int,
        generation: GenerationId,
        label: str,
        *,
        pidfd: int | None = None,
        argv: tuple[str, ...] = (),
        start_ticks: int | None = None,
    ) -> ChildLease:
        with self._lock:
            if pid in self._active_by_pid:
                raise ChildIdentityError(f"pid {pid} already has an active child lease")
            if len(self._active_by_pid) >= self.limits.max_waiting_children:
                raise ResourceLimitError(
                    f"waiting child limit reached: {self.limits.max_waiting_children}"
                )
            child_id = self._next_child_id
            self._next_child_id += 1
            if pidfd is None:
                try:
                    pidfd = os.pidfd_open(pid, 0)
                except OSError:
                    pidfd = None
            if start_ticks is None:
                start_ticks = read_process_start_ticks(pid)
            lease = ChildLease(
                child_id=child_id,
                pid=pid,
                born_generation=generation,
                owner_generation=generation,
                label=label,
                pidfd=pidfd,
                argv=tuple(argv),
                start_ticks=start_ticks,
            )
            estimated = object_bytes(lease)
            if self._ledger.bytes + estimated > self.limits.max_child_metadata_bytes:
                if pidfd is not None:
                    os.close(pidfd)
                raise ResourceLimitError(
                    f"child metadata budget exceeded: {self._ledger.bytes + estimated} "
                    f"> {self.limits.max_child_metadata_bytes}"
                )
            self._active_by_pid[pid] = lease
            self._active_by_id[child_id] = lease
            self._ledger.add(lease)
            return lease

    def active(self) -> list[ChildLease]:
        with self._lock:
            return list(self._active_by_id.values())

    def get_by_pid(self, pid: int) -> ChildLease | None:
        with self._lock:
            return self._active_by_pid.get(pid)

    def get_by_id(self, child_id: int) -> ChildLease | None:
        with self._lock:
            return self._active_by_id.get(child_id)

    def transfer_ownership(self, new_generation: GenerationId) -> int:
        with self._lock:
            for lease in self._active_by_id.values():
                lease.owner_generation = new_generation
            return len(self._active_by_id)

    def detach_for_simulation(self, lease: ChildLease) -> None:
        """Remove a synthetic lease without recording an exit.

        Real callers always use :meth:`reap` through pidfd/waitpid.  This seam
        lets the deterministic PID-reuse chaos model reproduce the narrow
        ordering where an old exit notice is delayed until after the PID number
        has been assigned to a new child.
        """
        with self._lock:
            if self._active_by_id.get(lease.child_id) is lease:
                self._active_by_pid.pop(lease.pid, None)
                self._active_by_id.pop(lease.child_id, None)
                self._ledger.remove(lease)
                lease.close_pidfd()

    @staticmethod
    def _notice_from_wait(lease: ChildLease, result: Any) -> ExitNotice:
        code = int(getattr(result, "si_code", 0))
        status = int(getattr(result, "si_status", 0))
        exited = code == CLD_EXITED
        exit_code = status if exited else None
        exit_signal = status if code in (CLD_KILLED, CLD_DUMPED) else None
        return ExitNotice(
            child_id=lease.child_id,
            pid=lease.pid,
            born_generation=lease.born_generation,
            owner_generation=lease.owner_generation,
            code=code,
            status=status,
            exited=exited,
            exit_code=exit_code,
            exit_signal=exit_signal,
            reaped_ns=monotonic_ns(),
        )

    def reap(self, lease: ChildLease) -> ExitNotice | None:
        with self._lock:
            if lease.child_id not in self._active_by_id:
                return None
            result = None
            if lease.pidfd is not None:
                try:
                    result = os.waitid(
                        os.P_PIDFD,
                        lease.pidfd,
                        os.WNOHANG | os.WEXITED,
                    )
                except ChildProcessError:
                    result = None
            if result is None:
                try:
                    pid, wait_status = os.waitpid(lease.pid, os.WNOHANG)
                except ChildProcessError:
                    pid = 0
                    wait_status = 0
                if pid == lease.pid and os.WIFEXITED(wait_status):
                    code = CLD_EXITED
                    status = os.WEXITSTATUS(wait_status)
                elif pid == lease.pid and os.WIFSIGNALED(wait_status):
                    code = CLD_KILLED
                    status = os.WTERMSIG(wait_status)
                else:
                    return None
                synthetic = type(
                    "WaitResult",
                    (),
                    {"si_code": code, "si_status": status},
                )()
                notice = self._notice_from_wait(lease, synthetic)
            else:
                if int(result.si_pid) != lease.pid:
                    raise ChildIdentityError(
                        f"pidfd wait returned pid {result.si_pid}, lease pid {lease.pid}"
                    )
                notice = self._notice_from_wait(lease, result)

            lease.state = "reaped"
            lease.exit_code = notice.exit_code
            lease.exit_signal = notice.exit_signal
            lease.reaped_ns = notice.reaped_ns
            self._active_by_pid.pop(lease.pid, None)
            self._active_by_id.pop(lease.child_id, None)
            self._ledger.remove(lease)
            lease.close_pidfd()
            self.exits.append(notice)
            return notice

    def reap_all(self) -> list[ExitNotice]:
        notices: list[ExitNotice] = []
        for lease in self.active():
            notice = self.reap(lease)
            if notice is not None:
                notices.append(notice)
        return notices

    def route_external_notice(self, notice: ExitNotice) -> ChildRouteResult:
        """Validate an event produced by a deterministic source or stale reader."""
        with self._lock:
            lease = self._active_by_id.get(notice.child_id)
            if lease is not None:
                if lease.pid != notice.pid:
                    self.misattributions += 1
                    raise ChildIdentityError(
                        f"child {notice.child_id} pid mismatch: "
                        f"lease={lease.pid}, notice={notice.pid}"
                    )
                if lease.born_generation.key != notice.born_generation.key:
                    self.misattributions += 1
                    raise ChildIdentityError("child birth generation mismatch")
                return ChildRouteResult("accepted", notice=notice, lease=lease)

            for old_notice in self.exits:
                if old_notice.child_id == notice.child_id:
                    self.duplicate_notices += 1
                    return ChildRouteResult(
                        "duplicate",
                        notice=old_notice,
                        detail={"incoming_generation": notice.owner_generation.key},
                    )

            replacement = self._active_by_pid.get(notice.pid)
            if replacement is not None:
                self.misattributions += 1
                raise ChildIdentityError(
                    f"stale exit for pid {notice.pid} child {notice.child_id} "
                    f"would be attributed to reused child {replacement.child_id} "
                    f"(token generation {replacement.born_generation.key})"
                )
            self.misattributions += 1
            raise ChildIdentityError(
                f"exit notice for unknown child {notice.child_id} pid {notice.pid}"
            )

    def usage(self) -> dict[str, Any]:
        with self._lock:
            return {
                "active_children": len(self._active_by_id),
                "max_waiting_children": self.limits.max_waiting_children,
                "metadata": self._ledger.as_dict(),
                "max_child_metadata_bytes": self.limits.max_child_metadata_bytes,
                "exit_notice_ring": self.exits.usage(),
                "misattributions": self.misattributions,
                "duplicate_notices": self.duplicate_notices,
                "active_pids": sorted(self._active_by_pid),
            }
