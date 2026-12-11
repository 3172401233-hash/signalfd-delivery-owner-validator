"""Dedicated signalfd reader thread for one receiving generation."""

from __future__ import annotations

import os
import selectors
import threading
from collections.abc import Callable, Sequence
from typing import Any

from .identity import SignalEvent, monotonic_ns
from .ownership import OwnerLease, OwnershipRegistry
from .signalfd_linux import SignalfdRecord, block_thread_signals, drain_signalfd

RecordCallback = Callable[[SignalEvent, SignalfdRecord], None]


class SignalReader:
    def __init__(
        self,
        lease: OwnerLease,
        registry: OwnershipRegistry,
        on_record: RecordCallback,
        *,
        poll_timeout_seconds: float = 0.02,
    ) -> None:
        if lease.descriptor is None:
            raise ValueError("OwnerLease requires a descriptor lease for SignalReader")
        self.lease = lease
        self.registry = registry
        self.on_record = on_record
        self.poll_timeout_seconds = poll_timeout_seconds
        self._stop = threading.Event()
        self._wake_read, self._wake_write = os.pipe()
        os.set_blocking(self._wake_read, False)
        os.set_blocking(self._wake_write, False)
        self._selector = selectors.DefaultSelector()
        self._thread: threading.Thread | None = None
        self._sequence = 0
        self.records_read = 0
        self.rejected_by_generation = 0
        self.errors: list[str] = []

    @property
    def thread(self) -> threading.Thread | None:
        return self._thread

    def start(self) -> None:
        if self._thread is not None:
            raise RuntimeError("SignalReader already started")
        self._selector.register(
            self.lease.descriptor.fd,
            selectors.EVENT_READ,
            data="signalfd",
        )
        self._selector.register(self._wake_read, selectors.EVENT_READ, data="wake")
        self._thread = threading.Thread(
            target=self._run,
            name=f"signalfd-reader-{self.lease.generation.epoch}-{self.lease.generation.owner_id}",
            daemon=True,
        )
        self._thread.start()

    def _drain_wake(self) -> None:
        try:
            while os.read(self._wake_read, 4096):
                pass
        except BlockingIOError:
            pass
        except OSError:
            pass

    def _dispatch(self, record: SignalfdRecord) -> None:
        self._sequence += 1
        event = SignalEvent(
            sequence=self._sequence,
            signo=record.signo,
            signame=record.signame,
            generation=self.lease.generation,
            received_ns=monotonic_ns(),
            source_pid=record.pid,
            source_uid=record.uid,
            code=record.code,
            status=record.status,
            tid=record.tid,
            channel="linux-signalfd",
            record_bytes=128,
            delivery_id=f"{self.lease.generation.key}:{self._sequence}",
        )
        try:
            self.registry.require_current(self.lease, record.signo)
        except Exception:
            self.rejected_by_generation += 1
            return
        self.lease.mark_delivered()
        self.records_read += 1
        self.on_record(event, record)

    def _run(self) -> None:
        try:
            block_thread_signals(self.lease.signals)
        except (OSError, ValueError):
            # The creating thread normally already blocked the set; inheriting
            # the mask is the fallback.  Do not let mask setup kill the reader.
            pass

        while not self._stop.is_set():
            try:
                ready = self._selector.select(timeout=self.poll_timeout_seconds)
            except InterruptedError:
                continue
            except OSError as exc:
                self.errors.append(repr(exc))
                if self._stop.is_set():
                    break
                continue

            for key, _events in ready:
                if key.data == "wake":
                    self._drain_wake()
                    continue
                if key.data != "signalfd":
                    continue
                try:
                    records = drain_signalfd(self.lease.descriptor.fd)
                except OSError as exc:
                    self.errors.append(repr(exc))
                    continue
                for record in records:
                    if self._stop.is_set():
                        # The handoff barrier has been requested.  Records already
                        # removed from the kernel are processed by the current
                        # generation before join; no new batch is started after
                        # the loop condition is observed.
                        self._dispatch(record)
                    else:
                        self._dispatch(record)

    def request_stop(self) -> None:
        self._stop.set()
        try:
            os.write(self._wake_write, b"x")
        except OSError:
            pass

    def join(self, timeout: float) -> bool:
        if self._thread is None:
            return True
        self._thread.join(timeout=timeout)
        return not self._thread.is_alive()

    def shutdown(self, timeout: float = 1.0) -> bool:
        self.request_stop()
        alive = self.join(timeout)
        try:
            self._selector.close()
        except (OSError, KeyError):
            pass
        for fd in (self._wake_read, self._wake_write):
            try:
                os.close(fd)
            except OSError:
                pass
        return alive

    def metrics(self) -> dict[str, Any]:
        return {
            "generation": self.lease.key,
            "thread_alive": self._thread.is_alive() if self._thread else False,
            "records_read": self.records_read,
            "rejected_by_generation": self.rejected_by_generation,
            "errors": list(self.errors[-10:]),
        }
