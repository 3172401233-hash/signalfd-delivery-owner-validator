"""Small deterministic request workload used by performance measurements."""

from __future__ import annotations

from dataclasses import dataclass
from typing import Any

from .errors import SignalOwnershipError
from .ownership import STATE_ACTIVE, OwnershipRegistry


@dataclass(frozen=True, slots=True)
class WorkRequest:
    request_id: int
    seed: int
    iterations: int = 512


@dataclass(frozen=True, slots=True)
class WorkResult:
    request_id: int
    digest: int
    generation: str | None


class OwnedWorkload:
    """CPU-bound request handler with a current-generation ownership gate."""

    def __init__(
        self,
        registry: OwnershipRegistry | None = None,
        worker_id: str = "bench-worker",
    ) -> None:
        self.registry = registry
        self.worker_id = worker_id
        self._requests = 0

    def process(self, request: WorkRequest) -> WorkResult:
        generation_key: str | None = None
        if self.registry is not None:
            lease = self.registry.current_fast()
            if lease is None:
                raise SignalOwnershipError("workload has no active signal owner")
            if lease.state != STATE_ACTIVE:
                raise SignalOwnershipError(f"workload owner generation is {lease.state}")
            generation_key = lease.key

        value = request.seed & 0xFFFFFFFF
        for index in range(request.iterations):
            value = (
                value * 1103515245
                + index * 2654435761
                + request.seed * 2246822519
            ) & 0xFFFFFFFF
        self._requests += 1
        return WorkResult(
            request_id=request.request_id,
            digest=value,
            generation=generation_key,
        )

    @property
    def requests_processed(self) -> int:
        return self._requests


def deterministic_digest(seed: int, iterations: int = 512) -> int:
    return OwnedWorkload().process(WorkRequest(0, seed, iterations)).digest


def workload_fingerprint() -> dict[str, Any]:
    return {
        "algorithm": "deterministic-lcg-mix",
        "sample_digests": [deterministic_digest(seed, 256) for seed in (1, 2, 3)],
    }
