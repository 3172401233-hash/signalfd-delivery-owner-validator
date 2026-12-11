"""Minimal fork-based child factory for real Linux child-exit labs."""

from __future__ import annotations

import os
import time
from typing import Literal

from .children import ChildRegistry
from .identity import ChildLease, GenerationId

ChildMode = Literal["exit", "sleep"]


def fork_child(
    registry: ChildRegistry,
    generation: GenerationId,
    *,
    label: str = "lab-child",
    mode: ChildMode = "exit",
    delay_seconds: float = 0.0,
    exit_code: int = 0,
    argv: tuple[str, ...] | None = None,
) -> ChildLease:
    """Fork a tiny child and immediately bind a pidfd/child token.

    The child only uses ``time.sleep`` and ``os._exit`` after fork.  The parent
    registers the process before it can be reused by another supervisor path;
    ``pidfd_open`` keeps the exact process identity even after the PID number is
    recycled.
    """
    if delay_seconds < 0:
        raise ValueError("delay_seconds must be non-negative")
    pid = os.fork()
    if pid == 0:
        try:
            if delay_seconds:
                time.sleep(delay_seconds)
            os._exit(int(exit_code) & 0xFF)
        except BaseException:  # pragma: no cover - defensive child path
            os._exit(127)

    return registry.register(
        pid,
        generation,
        label,
        argv=argv or ("signalfd-lab-child", mode, f"delay={delay_seconds}"),
    )


def terminate_lease(lease: ChildLease, signo: int = 15) -> None:
    if lease.state == "running":
        try:
            os.kill(lease.pid, signo)
        except ProcessLookupError:
            pass
