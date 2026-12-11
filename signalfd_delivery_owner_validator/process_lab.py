"""Real two-process rolling-restart and unaffected-peer laboratory."""

from __future__ import annotations

import json
import os
import signal
import subprocess
import sys
import threading
import time
from pathlib import Path
from typing import Any

ROOT = Path(__file__).resolve().parent.parent


class JsonLineReader(threading.Thread):
    def __init__(self, process: subprocess.Popen[str]) -> None:
        super().__init__(name="lab-json-reader", daemon=True)
        self.process = process
        self._condition = threading.Condition()
        self.events: list[dict[str, Any]] = []
        self.eof = False

    def run(self) -> None:
        assert self.process.stdout is not None
        for line in self.process.stdout:
            line = line.strip()
            if not line:
                continue
            try:
                event = json.loads(line)
            except json.JSONDecodeError:
                event = {"kind": "raw", "line": line}
            with self._condition:
                self.events.append(event)
                self._condition.notify_all()
        with self._condition:
            self.eof = True
            self._condition.notify_all()

    def wait_for(
        self,
        predicate: Any,
        timeout: float,
    ) -> dict[str, Any] | None:
        deadline = time.monotonic() + timeout
        with self._condition:
            while True:
                for event in self.events:
                    try:
                        if predicate(event):
                            return event
                    except Exception:  # noqa: BLE001 - predicates are local
                        continue
                remaining = deadline - time.monotonic()
                if remaining <= 0 or self.eof:
                    return None
                self._condition.wait(min(0.1, remaining))

    def snapshot(self) -> list[dict[str, Any]]:
        with self._condition:
            return list(self.events)


class StderrReader(threading.Thread):
    def __init__(self, process: subprocess.Popen[str]) -> None:
        super().__init__(name="lab-stderr-reader", daemon=True)
        self.process = process
        self.lines: list[str] = []
        self._lock = threading.Lock()

    def run(self) -> None:
        assert self.process.stderr is not None
        for line in self.process.stderr:
            with self._lock:
                self.lines.append(line.rstrip())

    def text(self) -> str:
        with self._lock:
            return "\n".join(self.lines)


class LabHandle:
    def __init__(self, worker_id: str, process: subprocess.Popen[str]) -> None:
        self.worker_id = worker_id
        self.process = process
        self.reader = JsonLineReader(process)
        self.stderr_reader = StderrReader(process)
        self.reader.start()
        self.stderr_reader.start()

    def send(self, command: dict[str, Any]) -> None:
        assert self.process.stdin is not None
        self.process.stdin.write(json.dumps(command, ensure_ascii=False) + "\n")
        self.process.stdin.flush()

    def stop(self) -> None:
        try:
            self.send({"op": "shutdown"})
            try:
                self.process.wait(timeout=1.0)
            except subprocess.TimeoutExpired:
                self.process.terminate()
                try:
                    self.process.wait(timeout=1.0)
                except subprocess.TimeoutExpired:
                    self.process.kill()
                    self.process.wait(timeout=1.0)
        except (BrokenPipeError, OSError):
            if self.process.poll() is None:
                self.process.terminate()
        finally:
            self.reader.join(timeout=1.0)
            self.stderr_reader.join(timeout=1.0)
            for stream in (
                self.process.stdin,
                self.process.stdout,
                self.process.stderr,
            ):
                if stream is not None:
                    try:
                        stream.close()
                    except OSError:
                        pass


def start_lab_process(worker_id: str, *, peer: bool = False, timeout: float = 5.0) -> LabHandle:
    env = os.environ.copy()
    existing_pythonpath = env.get("PYTHONPATH", "")
    env["PYTHONPATH"] = str(ROOT) + (os.pathsep + existing_pythonpath if existing_pythonpath else "")
    command = [
        sys.executable,
        "-m",
        "signalfd_delivery_owner_validator.worker_lab",
        "--worker-id",
        worker_id,
    ]
    if peer:
        command.append("--peer")
    process = subprocess.Popen(
        command,
        cwd=str(ROOT),
        env=env,
        stdin=subprocess.PIPE,
        stdout=subprocess.PIPE,
        stderr=subprocess.PIPE,
        text=True,
        bufsize=1,
    )
    handle = LabHandle(worker_id, process)
    ready = handle.reader.wait_for(
        lambda event: event.get("kind") == "ready" and event.get("worker_id") == worker_id,
        timeout,
    )
    if ready is None:
        stderr = handle.stderr_reader.text()
        handle.stop()
        raise RuntimeError(f"lab worker {worker_id} did not become ready: {stderr[-2000:]}")
    return handle


def _ping(handle: LabHandle, sequence: int, timeout: float = 2.0) -> tuple[dict[str, Any] | None, float]:
    started = time.perf_counter()
    handle.send({"op": "ping", "seq": sequence})
    event = handle.reader.wait_for(
        lambda event: event.get("kind") == "pong" and event.get("seq") == sequence,
        timeout,
    )
    return event, time.perf_counter() - started


def run_process_handoff_lab(*, quick: bool = False, timeout_seconds: float = 5.0) -> dict[str, Any]:
    checks: dict[str, bool] = {}
    metrics: dict[str, Any] = {}
    old: LabHandle | None = None
    new: LabHandle | None = None
    peer: LabHandle | None = None

    try:
        old = start_lab_process("signal-old", timeout=timeout_seconds)
        peer = start_lab_process("unaffected-peer", peer=True, timeout=timeout_seconds)

        peer_baseline: list[float] = []
        for sequence in range(5):
            event, latency = _ping(peer, sequence)
            peer_baseline.append(latency)
            checks[f"peer-baseline-ping-{sequence}"] = event is not None
        metrics["peer_baseline_ping_seconds"] = peer_baseline

        old.send({"op": "spawn-child", "mode": "exit-fast"})
        child_exit = old.reader.wait_for(lambda event: event.get("kind") == "child_exit", 2.0)
        checks["real-sigchld-child-exit-attributed"] = bool(
            child_exit and child_exit.get("child_id") is not None and child_exit.get("pid")
        )
        metrics["child_exit"] = child_exit

        os.kill(old.process.pid, signal.SIGHUP)
        hup_old_1 = old.reader.wait_for(
            lambda event: (
                event.get("kind") == "signal"
                and event.get("signo") == 1
                and "signal-old:gen=1" in str(event.get("generation"))
            ),
            2.0,
        )
        checks["old-generation-1-receives-sighup"] = hup_old_1 is not None
        metrics["old_hup_generation_1"] = hup_old_1

        old.send({"op": "handoff", "new_owner_id": "signal-old-gen2", "timeout": 2.0})
        handoff = old.reader.wait_for(
            lambda event: (
                event.get("kind") == "handoff"
                and "signal-old-gen2" in str(event.get("new_generation"))
            ),
            2.5,
        )
        checks["in-process-handoff-under-2-seconds"] = bool(
            handoff and float(handoff.get("duration_seconds", 999)) <= 2.0
        )
        checks["old-signalfd-closed-before-new-reader"] = bool(
            handoff and handoff.get("old_fd_closed") is True
        )
        metrics["old_internal_handoff"] = handoff

        os.kill(old.process.pid, signal.SIGHUP)
        hup_old_2 = old.reader.wait_for(
            lambda event: (
                event.get("kind") == "signal"
                and event.get("signo") == 1
                and "signal-old-gen2:gen=2" in str(event.get("generation"))
            ),
            2.0,
        )
        checks["old-process-new-generation-receives-sighup"] = hup_old_2 is not None
        metrics["old_hup_generation_2"] = hup_old_2

        new = start_lab_process("signal-new", timeout=timeout_seconds)

        switch_started = time.perf_counter()
        old.send({"op": "drain-exit"})
        try:
            old.process.wait(timeout=2.0)
            old_exited = True
        except subprocess.TimeoutExpired:
            old_exited = False
        drain_seconds = time.perf_counter() - switch_started
        checks["old-worker-drains-and-exits-within-2-seconds"] = (
            old_exited and drain_seconds <= 2.0
        )
        metrics["old_drain_exit_seconds"] = drain_seconds

        os.kill(new.process.pid, signal.SIGHUP)
        hup_new = new.reader.wait_for(
            lambda event: (
                event.get("kind") == "signal"
                and event.get("signo") == 1
                and "signal-new:gen=1" in str(event.get("generation"))
            ),
            2.0,
        )
        switch_seconds = time.perf_counter() - switch_started
        checks["new-process-receives-sighup-after-restart"] = hup_new is not None
        checks["restart-switch-window-under-2-seconds"] = bool(hup_new and switch_seconds <= 2.0)
        metrics["restart_switch_window_seconds"] = switch_seconds
        metrics["new_hup"] = hup_new

        peer_after: list[float] = []
        for sequence in range(20, 30):
            event, latency = _ping(peer, sequence)
            peer_after.append(latency)
            checks[f"peer-after-ping-{sequence}"] = event is not None
        metrics["peer_after_ping_seconds"] = peer_after
        if peer_after:
            metrics["peer_p99_latency_seconds_estimate"] = sorted(peer_after)[
                min(len(peer_after) - 1, int(0.99 * len(peer_after)))
            ]

        old_stderr = old.stderr_reader.text()
        new_stderr = new.stderr_reader.text()
        peer_stderr = peer.stderr_reader.text()
        metrics["stderr"] = {
            "signal_old": old_stderr[-4000:],
            "signal_new": new_stderr[-4000:],
            "peer": peer_stderr[-2000:],
        }
        checks["no-worker-traceback"] = not any(
            "Traceback (most recent call last)" in text
            for text in (old_stderr, new_stderr, peer_stderr)
        )
        checks["old-process-returncode-zero"] = old.process.returncode == 0
        if new.process.poll() is None:
            new.send({"op": "ping", "seq": 999})
            new.reader.wait_for(
                lambda event: event.get("kind") == "pong" and event.get("seq") == 999,
                1.0,
            )

        ok = all(checks.values())
        return {
            "ok": ok,
            "checks": checks,
            "metrics": metrics,
            "old_events": old.reader.snapshot()[-30:],
            "new_events": new.reader.snapshot()[-20:],
            "peer_events": peer.reader.snapshot()[-20:],
        }
    finally:
        if new is not None:
            new.stop()
        if peer is not None:
            peer.stop()
        if old is not None:
            old.stop()
