"""Bounded pending-signal mailbox with count and recursive byte caps."""

from __future__ import annotations

import threading
import time
from collections import deque
from queue import Empty
from typing import Any, Deque

from .errors import ResourceLimitError
from .limits import MemoryLedger, object_bytes


class BoundedMailbox:
    def __init__(self, max_items: int, max_bytes: int, name: str = "pending-signals") -> None:
        if max_items <= 0 or max_bytes <= 0:
            raise ValueError("mailbox bounds must be positive")
        self.max_items = max_items
        self.max_bytes = max_bytes
        self.name = name
        self._items: Deque[Any] = deque()
        self._ledger = MemoryLedger()
        self._condition = threading.Condition(threading.Lock())
        self.rejected = 0
        self.put_count = 0
        self.get_count = 0

    def put(self, item: Any, timeout: float | None = None) -> None:
        item_bytes = object_bytes(item)
        if item_bytes > self.max_bytes:
            self.rejected += 1
            raise ResourceLimitError(
                f"{self.name}: item is {item_bytes} bytes, byte cap is {self.max_bytes}"
            )
        with self._condition:
            if timeout is not None:
                end = time.monotonic() + timeout
            while len(self._items) >= self.max_items or self._ledger.bytes + item_bytes > self.max_bytes:
                if timeout is None:
                    self._condition.wait()
                    continue
                remaining = end - time.monotonic()
                if remaining <= 0:
                    self.rejected += 1
                    raise ResourceLimitError(f"{self.name}: mailbox full after {timeout:.3f}s")
                self._condition.wait(remaining)
            self._items.append(item)
            self._ledger.add(item)
            self.put_count += 1
            self._condition.notify_all()

    def get(self, timeout: float | None = None) -> Any:
        with self._condition:
            if timeout is not None:
                self._condition.wait_for(lambda: bool(self._items), timeout=timeout)
            else:
                while not self._items:
                    self._condition.wait()
            if not self._items:
                raise Empty(self.name)
            item = self._items.popleft()
            self._ledger.remove(item)
            self.get_count += 1
            self._condition.notify_all()
            return item

    def qsize(self) -> int:
        with self._condition:
            return len(self._items)

    def usage(self) -> dict[str, Any]:
        with self._condition:
            return {
                "name": self.name,
                "pending_items": len(self._items),
                "max_items": self.max_items,
                "tracked_bytes": self._ledger.bytes,
                "max_bytes": self.max_bytes,
                "put_count": self.put_count,
                "get_count": self.get_count,
                "rejected": self.rejected,
            }
