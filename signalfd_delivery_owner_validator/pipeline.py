"""Reader-to-handler pipeline with bounded pending queue and drain barrier."""

from __future__ import annotations

import threading
from collections import deque
from queue import Empty
from typing import Any, Callable

from .identity import SignalEvent
from .limits import ResourceLimits
from .mailbox import BoundedMailbox

_STOP = object()


class SignalPipeline:
    def __init__(
        self,
        generation_key: str,
        handler: Callable[[SignalEvent], None],
        limits: ResourceLimits,
    ) -> None:
        self.generation_key = generation_key
        self.handler = handler
        self.limits = limits
        self.mailbox = BoundedMailbox(
            limits.max_pending_signal_events,
            limits.max_pending_signal_bytes,
            name=f"pending-signals:{generation_key}",
        )
        self._stop_event = threading.Event()
        self._in_flight = 0
        self._in_flight_condition = threading.Condition(threading.Lock())
        self._thread = threading.Thread(
            target=self._run,
            name=f"signal-dispatch-{generation_key.split(':')[0]}-{generation_key.split(':')[1]}",
            daemon=True,
        )
        self.errors: deque[str] = deque(maxlen=128)
        self.dispatched = 0

    def start(self) -> None:
        self._thread.start()

    def submit(self, event: SignalEvent, record: object | None = None) -> None:
        self.mailbox.put(event, timeout=1.0)

    def _run(self) -> None:
        while not self._stop_event.is_set():
            try:
                event = self.mailbox.get(timeout=0.05)
            except Empty:
                continue
            if event is _STOP:
                break
            with self._in_flight_condition:
                self._in_flight += 1
            try:
                self.handler(event)
                self.dispatched += 1
            except Exception as exc:  # noqa: BLE001 - dispatcher must stay alive
                self.errors.append(f"{type(exc).__name__}: {exc}")
            finally:
                with self._in_flight_condition:
                    self._in_flight -= 1
                    self._in_flight_condition.notify_all()

    def wait_drained(self, timeout: float) -> bool:
        import time

        end = time.monotonic() + timeout
        with self._in_flight_condition:
            while self.mailbox.qsize() > 0 or self._in_flight > 0:
                remaining = end - time.monotonic()
                if remaining <= 0:
                    return False
                self._in_flight_condition.wait(min(0.05, remaining))
        return True

    def stop(self, timeout: float = 1.0) -> bool:
        self._stop_event.set()
        try:
            self.mailbox.put(_STOP, timeout=timeout)
        except Exception:  # noqa: BLE001 - mailbox may be shutting down
            pass
        self._thread.join(timeout=timeout)
        return not self._thread.is_alive()

    def shutdown(self, drain_timeout: float = 1.0, stop_timeout: float = 1.0) -> bool:
        drained = self.wait_drained(drain_timeout)
        stopped = self.stop(stop_timeout)
        return drained and stopped

    def metrics(self) -> dict[str, Any]:
        return {
            "generation": self.generation_key,
            "thread_alive": self._thread.is_alive(),
            "dispatched": self.dispatched,
            "in_flight": self._in_flight,
            "mailbox": self.mailbox.usage(),
            "errors": list(self.errors),
        }
