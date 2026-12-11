"""Standalone worker process used by the real cross-process handoff lab."""

from __future__ import annotations

import argparse
import json
import os
import signal
import sys
import threading
from typing import Any

from .service import SignalDeliveryService


def emit(event: dict[str, Any]) -> None:
    sys.stdout.write(json.dumps(event, ensure_ascii=False, separators=(",", ":")) + "\n")
    sys.stdout.flush()


class SignalLabWorker:
    def __init__(self, worker_id: str) -> None:
        self.worker_id = worker_id
        self.stop_event = threading.Event()
        self.service = SignalDeliveryService(
            owner_id=worker_id,
            on_signal=self._on_signal,
            on_exit=self._on_exit,
        )
        self.service.start()

    def _on_signal(self, event: Any) -> None:
        payload = event.to_dict()
        payload["kind"] = "signal"
        emit(payload)
        if event.signo == signal.SIGTERM:
            self.stop_event.set()

    def _on_exit(self, notice: Any) -> None:
        payload = notice.to_dict()
        payload["kind"] = "child_exit"
        emit(payload)

    def spawn_child(self, command: dict[str, Any]) -> None:
        mode = command.get("mode", "exit-fast")
        delay = float(command.get("delay_seconds", 0.0))
        if mode == "delayed-exit":
            lease = self.service.spawn_child(
                label="lab-delayed-child",
                mode="sleep",
                delay_seconds=max(0.0, delay or 0.15),
                exit_code=int(command.get("exit_code", 0)),
            )
        elif mode == "sleep":
            lease = self.service.spawn_child(
                label="lab-sleep-child",
                mode="sleep",
                delay_seconds=max(1.0, delay or 30.0),
            )
        else:
            lease = self.service.spawn_child(
                label="lab-exit-child",
                mode="exit",
                exit_code=int(command.get("exit_code", 0)),
            )
        emit({"kind": "child_spawned", **lease.to_dict()})

    def handle_command(self, command: dict[str, Any]) -> None:
        operation = command.get("op")
        sequence = command.get("seq")
        if operation == "ping":
            emit(
                {
                    "kind": "pong",
                    "worker_id": self.worker_id,
                    "seq": sequence,
                    "pid": os.getpid(),
                }
            )
        elif operation == "spawn-child":
            self.spawn_child(command)
        elif operation == "handoff":
            new_owner_id = str(command.get("new_owner_id") or f"{self.worker_id}-next")
            result = self.service.handoff(new_owner_id, timeout=float(command.get("timeout", 2.0)))
            emit({"kind": "handoff", **result.to_dict()})
        elif operation in ("drain-exit", "shutdown"):
            emit({"kind": "draining", "worker_id": self.worker_id, "op": operation})
            self.service.close(timeout=1.0)
            emit({"kind": "worker-exiting", "worker_id": self.worker_id, "pid": os.getpid()})
            self.stop_event.set()
        else:
            emit({"kind": "error", "worker_id": self.worker_id, "error": f"unknown op {operation!r}"})

    def _read_stdin(self) -> None:
        for line in sys.stdin:
            line = line.strip()
            if not line:
                continue
            try:
                command = json.loads(line)
            except json.JSONDecodeError as exc:
                emit({"kind": "error", "error": f"invalid JSON: {exc}"})
                continue
            try:
                self.handle_command(command)
            except Exception as exc:  # noqa: BLE001 - report to orchestrator
                emit({"kind": "error", "error": f"{type(exc).__name__}: {exc}"})

    def run(self) -> int:
        emit(
            {
                "kind": "ready",
                "worker_id": self.worker_id,
                "pid": os.getpid(),
                "generation": self.service.current_generation.key,
                "signals": list(self.service.signals),
            }
        )
        reader_thread = threading.Thread(target=self._read_stdin, name="lab-stdin", daemon=True)
        reader_thread.start()
        while not self.stop_event.wait(0.05):
            pass
        try:
            self.service.close(timeout=0.5)
        except Exception:  # noqa: BLE001
            pass
        return 0


class PeerWorker:
    """A process outside the signal ownership switch."""

    def __init__(self, worker_id: str) -> None:
        self.worker_id = worker_id
        self.stop_event = threading.Event()

    def run(self) -> int:
        emit({"kind": "ready", "worker_id": self.worker_id, "pid": os.getpid(), "peer": True})
        for line in sys.stdin:
            line = line.strip()
            if not line:
                continue
            try:
                command = json.loads(line)
            except json.JSONDecodeError:
                continue
            if command.get("op") == "ping":
                emit(
                    {
                        "kind": "pong",
                        "worker_id": self.worker_id,
                        "seq": command.get("seq"),
                        "pid": os.getpid(),
                        "peer": True,
                    }
                )
            elif command.get("op") in ("shutdown", "drain-exit"):
                emit({"kind": "worker-exiting", "worker_id": self.worker_id})
                break
        return 0


def main(argv: list[str] | None = None) -> int:
    parser = argparse.ArgumentParser(description="Signalfd ownership lab worker")
    parser.add_argument("--worker-id", default="lab-worker")
    parser.add_argument("--peer", action="store_true", help="run an unaffected ping peer")
    args = parser.parse_args(argv)
    if args.peer:
        return PeerWorker(args.worker_id).run()
    return SignalLabWorker(args.worker_id).run()


if __name__ == "__main__":
    raise SystemExit(main())
