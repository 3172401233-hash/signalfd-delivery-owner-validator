"""Small Linux ``signalfd`` binding and record decoder.

Python 3.14 in this environment does not expose ``os.signalfd``.  The ABI used
here is the stable Linux x86-64 ABI; the package only runs its real-FD lab on
Linux and falls back to the deterministic model elsewhere.
"""

from __future__ import annotations

import ctypes
import errno
import os
import signal
import struct
from collections.abc import Iterable, Sequence
from dataclasses import dataclass

from .identity import signal_name

SFD_NONBLOCK = 0o00004000
SFD_CLOEXEC = 0o02000000
SIGNALFD_SIGINFO_SIZE = 128

# The first 48 bytes contain every field needed for routing and child notice
# attribution.  Native alignment is irrelevant because "<" uses packed sizes.
_HEADER = struct.Struct("<IiiIIiIIIIii")
_HEADER_FIELDS = (
    "signo",
    "errno",
    "code",
    "pid",
    "uid",
    "fd",
    "tid",
    "band",
    "overrun",
    "trapno",
    "status",
    "int",
)

SigSet = ctypes.c_uint64 * 16
_libc = ctypes.CDLL(None, use_errno=True)
_libc.sigemptyset.argtypes = [ctypes.POINTER(SigSet)]
_libc.sigemptyset.restype = ctypes.c_int
_libc.sigaddset.argtypes = [ctypes.POINTER(SigSet), ctypes.c_int]
_libc.sigaddset.restype = ctypes.c_int
_libc.signalfd.argtypes = [ctypes.c_int, ctypes.POINTER(SigSet), ctypes.c_int]
_libc.signalfd.restype = ctypes.c_int


@dataclass(frozen=True, slots=True)
class SignalfdRecord:
    signo: int
    signame: str
    errno: int
    code: int
    pid: int
    uid: int
    fd: int
    tid: int
    band: int
    overrun: int
    trapno: int
    status: int
    int_value: int

    def to_dict(self) -> dict[str, int | str]:
        return {
            "signo": self.signo,
            "signame": self.signame,
            "errno": self.errno,
            "code": self.code,
            "pid": self.pid,
            "uid": self.uid,
            "fd": self.fd,
            "tid": self.tid,
            "band": self.band,
            "overrun": self.overrun,
            "trapno": self.trapno,
            "status": self.status,
            "int": self.int_value,
        }


def make_sigset(signals: Iterable[int]) -> SigSet:
    mask = SigSet()
    if _libc.sigemptyset(ctypes.byref(mask)) != 0:
        raise OSError(ctypes.get_errno(), "sigemptyset failed")
    for signo in signals:
        if _libc.sigaddset(ctypes.byref(mask), int(signo)) != 0:
            raise OSError(ctypes.get_errno(), f"sigaddset({signo}) failed")
    return mask


def create_signalfd(
    signals: Sequence[int],
    *,
    nonblocking: bool = True,
    cloexec: bool = True,
) -> int:
    """Create a signalfd descriptor for ``signals``."""
    mask = make_sigset(signals)
    flags = 0
    if nonblocking:
        flags |= SFD_NONBLOCK
    if cloexec:
        flags |= SFD_CLOEXEC
    fd = _libc.signalfd(-1, mask, flags)
    if fd < 0:
        error = ctypes.get_errno()
        raise OSError(error, os.strerror(error), "signalfd")
    if not nonblocking:
        os.set_blocking(fd, False)
    return fd


def block_thread_signals(signals: Iterable[int]) -> set[int]:
    """Block signals in the calling thread.

    New threads inherit the creating thread's mask.  Every long-lived worker
    thread also calls this directly so thread creation order cannot leave a
    target signal catchable by Python's default machinery.
    """
    return set(signal.pthread_sigmask(signal.SIG_BLOCK, list(signals)))


def parse_signalfd_chunk(chunk: bytes) -> list[SignalfdRecord]:
    records: list[SignalfdRecord] = []
    usable = len(chunk) // SIGNALFD_SIGINFO_SIZE * SIGNALFD_SIGINFO_SIZE
    for offset in range(0, usable, SIGNALFD_SIGINFO_SIZE):
        values = _HEADER.unpack_from(chunk, offset)
        fields = dict(zip(_HEADER_FIELDS, values, strict=True))
        signo = int(fields["signo"])
        fields["int_value"] = fields.pop("int")
        records.append(
            SignalfdRecord(
                signo=signo,
                signame=signal_name(signo),
                **{key: int(value) for key, value in fields.items() if key != "signo"},
            )
        )
    return records


def drain_signalfd(fd: int, max_records: int = 256) -> list[SignalfdRecord]:
    """Drain all currently available records from a nonblocking signalfd."""
    records: list[SignalfdRecord] = []
    chunk_size = SIGNALFD_SIGINFO_SIZE * 32
    while len(records) < max_records:
        try:
            chunk = os.read(fd, chunk_size)
        except BlockingIOError:
            break
        except InterruptedError:
            continue
        except OSError as exc:
            if exc.errno in (errno.EAGAIN, errno.EWOULDBLOCK):
                break
            raise
        if not chunk:
            break
        parsed = parse_signalfd_chunk(chunk)
        if not parsed:
            break
        records.extend(parsed)
        if len(chunk) < chunk_size:
            break
    return records[:max_records]


def send_signal(pid: int, signo: int) -> None:
    os.kill(pid, signo)


def linux_available() -> bool:
    return os.name == "posix" and hasattr(os, "uname") and os.uname().sysname == "Linux"
