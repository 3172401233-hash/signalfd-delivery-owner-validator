"""Generation-fenced signalfd delivery and child-exit ownership validator.

The package is intentionally standard-library only.  The Linux-specific path
uses ctypes for ``signalfd`` because Python 3.14 does not expose that syscall
as ``os.signalfd`` in this environment.
"""

from .errors import (
    ChildIdentityError,
    DescriptorGenerationError,
    GenerationFenceError,
    HandoffTimeoutError,
    ResourceLimitError,
    SignalOwnershipError,
)
from .identity import ChildLease, ExitNotice, GenerationId, SignalEvent
from .limits import ResourceLimits, object_bytes
from .ownership import OwnerLease, OwnershipRegistry
from .service import SignalDeliveryService

__all__ = [
    "ChildIdentityError",
    "ChildLease",
    "DescriptorGenerationError",
    "ExitNotice",
    "GenerationFenceError",
    "GenerationId",
    "HandoffTimeoutError",
    "OwnerLease",
    "OwnershipRegistry",
    "ResourceLimitError",
    "ResourceLimits",
    "SignalDeliveryService",
    "SignalEvent",
    "SignalOwnershipError",
    "object_bytes",
]

__version__ = "1.0.0"
