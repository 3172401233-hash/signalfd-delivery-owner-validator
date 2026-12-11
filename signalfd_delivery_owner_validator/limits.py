"""Hard resource budgets and conservative in-memory accounting."""

from __future__ import annotations

import sys
from collections import deque
from dataclasses import dataclass, field
from typing import Any, Deque, Iterable

from .errors import ResourceLimitError


def object_bytes(value: Any, seen: set[int] | None = None) -> int:
    """Return a conservative recursive size estimate for Python objects.

    ``sys.getsizeof`` alone undercounts strings, lists, dictionaries and other
    containers because their payload is stored separately.  This helper walks
    those payloads and counts each encountered object once.
    """
    if seen is None:
        seen = set()
    marker = id(value)
    if marker in seen:
        return 0
    seen.add(marker)

    size = sys.getsizeof(value)
    if isinstance(value, (str, bytes, bytearray, memoryview)):
        return size
    if isinstance(value, dict):
        for key, item in value.items():
            size += object_bytes(key, seen) + object_bytes(item, seen)
        return size
    if isinstance(value, (list, tuple, set, frozenset)):
        for item in value:
            size += object_bytes(item, seen)
        return size
    if hasattr(value, "__dict__"):
        try:
            size += object_bytes(vars(value), seen)
        except TypeError:
            pass
    return size


@dataclass(frozen=True)
class ResourceLimits:
    """All state that can grow with traffic or handoff count has a cap."""

    max_pending_signal_events: int = 1024
    max_pending_signal_bytes: int = 1 << 20
    max_waiting_children: int = 256
    max_child_metadata_bytes: int = 1 << 20
    max_worker_owners: int = 64
    max_worker_metadata_bytes: int = 1 << 20
    max_generation_records: int = 256
    max_generation_metadata_bytes: int = 1 << 20
    max_audit_events: int = 4096
    max_audit_bytes: int = 8 << 20
    max_chaos_steps: int = 4096
    handoff_timeout_seconds: float = 2.0
    throughput_ratio_floor: float = 0.85
    p99_ratio_ceiling: float = 1.10
    process_lab_timeout_seconds: float = 5.0

    def validate(self) -> None:
        positive_int = {
            "max_pending_signal_events": self.max_pending_signal_events,
            "max_pending_signal_bytes": self.max_pending_signal_bytes,
            "max_waiting_children": self.max_waiting_children,
            "max_child_metadata_bytes": self.max_child_metadata_bytes,
            "max_worker_owners": self.max_worker_owners,
            "max_worker_metadata_bytes": self.max_worker_metadata_bytes,
            "max_generation_records": self.max_generation_records,
            "max_generation_metadata_bytes": self.max_generation_metadata_bytes,
            "max_audit_events": self.max_audit_events,
            "max_audit_bytes": self.max_audit_bytes,
            "max_chaos_steps": self.max_chaos_steps,
        }
        for name, value in positive_int.items():
            if not isinstance(value, int) or value <= 0:
                raise ValueError(f"{name} must be a positive integer")
        if not 0 < self.handoff_timeout_seconds <= 30:
            raise ValueError("handoff_timeout_seconds must be in (0, 30]")
        if not 0 < self.throughput_ratio_floor <= 1:
            raise ValueError("throughput_ratio_floor must be in (0, 1]")
        if self.p99_ratio_ceiling < 1:
            raise ValueError("p99_ratio_ceiling must be >= 1")


@dataclass
class MemoryLedger:
    count: int = 0
    bytes: int = 0

    def add(self, item: Any) -> None:
        self.count += 1
        self.bytes += object_bytes(item)

    def remove(self, item: Any) -> None:
        self.count = max(0, self.count - 1)
        self.bytes = max(0, self.bytes - object_bytes(item))

    def reset(self) -> None:
        self.count = 0
        self.bytes = 0

    def as_dict(self) -> dict[str, int]:
        return {"count": self.count, "bytes": self.bytes}


class BoundedRing:
    """A FIFO audit ring with both item-count and recursive-byte caps."""

    def __init__(self, max_items: int, max_bytes: int, name: str = "ring") -> None:
        if max_items <= 0 or max_bytes <= 0:
            raise ValueError("bounds must be positive")
        self.max_items = max_items
        self.max_bytes = max_bytes
        self.name = name
        self._items: Deque[Any] = deque()
        self._ledger = MemoryLedger()
        self.evicted = 0
        self.rejected = 0

    def append(self, item: Any) -> bool:
        item_bytes = object_bytes(item)
        if item_bytes > self.max_bytes:
            self.rejected += 1
            raise ResourceLimitError(
                f"{self.name}: single item is {item_bytes} bytes, cap is {self.max_bytes}"
            )

        while self._items and (
            len(self._items) >= self.max_items
            or self._ledger.bytes + item_bytes > self.max_bytes
        ):
            old = self._items.popleft()
            self._ledger.remove(old)
            self.evicted += 1

        self._items.append(item)
        self._ledger.add(item)
        return True

    def extend(self, items: Iterable[Any]) -> None:
        for item in items:
            self.append(item)

    def __iter__(self):
        return iter(list(self._items))

    def __len__(self) -> int:
        return len(self._items)

    def snapshot(self) -> list[Any]:
        return list(self._items)

    def usage(self) -> dict[str, Any]:
        return {
            "name": self.name,
            "items": len(self._items),
            "max_items": self.max_items,
            "tracked_bytes": self._ledger.bytes,
            "max_bytes": self.max_bytes,
            "evicted": self.evicted,
            "rejected": self.rejected,
        }


class BoundedTable:
    """Keyed bounded registry whose values contribute real object bytes."""

    def __init__(self, max_items: int, max_bytes: int, name: str) -> None:
        self.max_items = max_items
        self.max_bytes = max_bytes
        self.name = name
        self._values: dict[Any, Any] = {}
        self._ledger = MemoryLedger()
        self.evicted = 0
        self.rejected = 0

    def put(self, key: Any, value: Any) -> None:
        value_bytes = object_bytes(value)
        if value_bytes > self.max_bytes:
            self.rejected += 1
            raise ResourceLimitError(
                f"{self.name}: value for {key!r} is {value_bytes} bytes, cap {self.max_bytes}"
            )
        if key in self._values:
            old = self._values[key]
            self._ledger.remove(old)
        while self._values and (
            len(self._values) >= self.max_items
            or self._ledger.bytes + value_bytes > self.max_bytes
        ):
            oldest_key = next(iter(self._values))
            old = self._values.pop(oldest_key)
            self._ledger.remove(old)
            self.evicted += 1

        self._values[key] = value
        self._ledger.add(value)

    def get(self, key: Any, default: Any = None) -> Any:
        return self._values.get(key, default)

    def pop(self, key: Any, default: Any = None) -> Any:
        value = self._values.pop(key, None)
        if value is not None:
            self._ledger.remove(value)
        return value if value is not None else default

    def __contains__(self, key: Any) -> bool:
        return key in self._values

    def __len__(self) -> int:
        return len(self._values)

    def keys(self):
        return self._values.keys()

    def values(self):
        return self._values.values()

    def items(self):
        return self._values.items()

    def usage(self) -> dict[str, Any]:
        return {
            "name": self.name,
            "items": len(self._values),
            "max_items": self.max_items,
            "tracked_bytes": self._ledger.bytes,
            "max_bytes": self.max_bytes,
            "evicted": self.evicted,
            "rejected": self.rejected,
        }
