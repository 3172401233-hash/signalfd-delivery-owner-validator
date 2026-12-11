import os
import unittest

from signalfd_delivery_owner_validator.errors import GenerationFenceError
from signalfd_delivery_owner_validator.identity import GenerationId
from signalfd_delivery_owner_validator.limits import ResourceLimits
from signalfd_delivery_owner_validator.ownership import STATE_ACTIVE, OwnershipRegistry


class OwnershipRegistryTest(unittest.TestCase):
    def test_one_active_owner_per_signal(self) -> None:
        registry = OwnershipRegistry()
        old = registry.register_owner("old", (1, 17))
        registry.activate(old)
        new = registry.register_owner("new", (1, 17))
        registry.activate(new)

        self.assertIs(registry.current(), new)
        registry.require_current(new, 1)
        with self.assertRaises(GenerationFenceError):
            registry.require_current(old, 1)

    def test_commit_handoff_atomically_moves_signal_targets(self) -> None:
        registry = OwnershipRegistry()
        old = registry.register_owner("old", (1, 15, 17))
        registry.activate(old)
        new = registry.register_owner("new", (1, 15, 17))
        registry.begin_drain(old)
        registry.commit_handoff(old, new)

        self.assertEqual(old.state, "closed")
        self.assertEqual(new.state, STATE_ACTIVE)
        self.assertEqual(registry.usage()["signal_owners"]["1"], new.key)
        self.assertEqual(registry.usage()["signal_owners"]["17"], new.key)
        self.assertTrue(all(owner == new.key for owner in registry.usage()["signal_owners"].values()))

    def test_worker_ownership_is_bounded(self) -> None:
        limits = ResourceLimits(max_worker_owners=2, max_worker_metadata_bytes=1_000_000)
        registry = OwnershipRegistry(limits)
        generation = GenerationId(epoch=1, owner_id="worker")
        for index in range(5):
            registry.register_worker(f"worker-{index}", generation)
        self.assertLessEqual(len(registry.workers), 2)
        self.assertEqual(registry.heartbeat_worker("worker-4").requests_processed, 0)

    def test_descriptor_lease_close_is_idempotent(self) -> None:
        read_fd, write_fd = os.pipe()
        os.close(write_fd)
        registry = OwnershipRegistry()
        lease = registry.register_owner("fd-owner", (1,), fd=read_fd)
        self.assertFalse(lease.descriptor.closed)
        lease.close_descriptor()
        lease.close_descriptor()
        self.assertTrue(lease.descriptor.closed)


if __name__ == "__main__":
    unittest.main()
