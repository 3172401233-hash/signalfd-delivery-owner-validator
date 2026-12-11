"""Exception types used by the ownership protocol."""


class SignalOwnershipError(RuntimeError):
    """Base class for signal ownership violations."""


class GenerationFenceError(SignalOwnershipError):
    """An event or operation refers to a generation that is not active."""


class DescriptorGenerationError(SignalOwnershipError):
    """A stale descriptor incarnation attempted an I/O or registration."""


class ChildIdentityError(SignalOwnershipError):
    """A child exit cannot be attributed to its unique lease."""


class ResourceLimitError(SignalOwnershipError):
    """A bounded registry or ledger exceeded its count or byte budget."""


class HandoffTimeoutError(SignalOwnershipError):
    """The old owner did not quiesce and close within the handoff deadline."""
