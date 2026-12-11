import os
import signal
import time
import unittest

from signalfd_delivery_owner_validator.children import ChildRegistry, ExitNotice
from signalfd_delivery_owner_validator.errors import ChildIdentityError, ResourceLimitError
from signalfd_delivery_owner_validator.identity import GenerationId
from signalfd_delivery_owner_validator.limits import ResourceLimits
from signalfd_delivery_owner_validator.service import SignalDeliveryService


class ChildIdentityTest(unittest.TestCase):
    def test_real_child_exit_uses_pidfd_token(self) -> None:
        exits = []
        service = SignalDeliveryService(owner_id="child-test", on_exit=exits.append)
        service.start()
        self.addCleanup(service.close, 1.0)
        child = service.spawn_child(label="exit-test", mode="exit")
        deadline = time.monotonic() + 2.0
        while time.monotonic() < deadline and not any(
            notice.child_id == child.child_id for notice in exits
        ):
            time.sleep(0.005)
        self.assertEqual(len(exits), 1)
        notice = exits[0]
        self.assertEqual(notice.child_id, child.child_id)
        self.assertEqual(notice.pid, child.pid)
        self.assertEqual(notice.exit_code, 0)
        self.assertEqual(notice.source, "pidfd-waitid")
        self.assertEqual(service.children.usage()["active_children"], 0)

    def test_active_child_transfers_and_reaps_to_new_generation(self) -> None:
        exits = []
        service = SignalDeliveryService(owner_id="child-old", on_exit=exits.append)
        service.start()
        self.addCleanup(service.close, 1.0)
        child = service.spawn_child(label="transfer-child", mode="sleep", delay_seconds=30)
        service.handoff("child-new", timeout=2.0)
        transferred = service.children.get_by_id(child.child_id)
        self.assertIsNotNone(transferred)
        self.assertEqual(transferred.owner_generation.key, service.current_generation.key)

        os.kill(child.pid, signal.SIGKILL)
        deadline = time.monotonic() + 2.0
        while time.monotonic() < deadline and not any(
            notice.child_id == child.child_id
            and notice.owner_generation.key == service.current_generation.key
            for notice in exits
        ):
            time.sleep(0.005)
        matching = [notice for notice in exits if notice.child_id == child.child_id]
        self.assertEqual(len(matching), 1)
        self.assertEqual(matching[0].exit_signal, signal.SIGKILL)

    def test_stale_notice_for_reused_pid_is_rejected(self) -> None:
        registry = ChildRegistry()
        generation = GenerationId(epoch=1, owner_id="pid-reuse")
        pid = 600_101
        old_child = registry.register(pid, generation, "old", pidfd=None, start_ticks=100)
        stale_notice = ExitNotice(
            child_id=old_child.child_id,
            pid=pid,
            born_generation=generation,
            owner_generation=generation,
            code=1,
            status=0,
            exited=True,
            exit_code=0,
            exit_signal=None,
            reaped_ns=time.time_ns(),
        )
        self.assertEqual(registry.route_external_notice(stale_notice).status, "accepted")
        registry.detach_for_simulation(old_child)
        new_generation = GenerationId(epoch=2, owner_id="pid-reuse")
        new_child = registry.register(pid, new_generation, "reused", pidfd=None, start_ticks=200)
        self.assertNotEqual(old_child.child_id, new_child.child_id)
        with self.assertRaises(ChildIdentityError):
            registry.route_external_notice(stale_notice)

    def test_waiting_child_count_limit(self) -> None:
        registry = ChildRegistry(ResourceLimits(max_waiting_children=1))
        generation = GenerationId(epoch=1, owner_id="limit")
        registry.register(600_201, generation, "one", pidfd=None)
        with self.assertRaises(ResourceLimitError):
            registry.register(600_202, generation, "two", pidfd=None)

    def test_duplicate_exit_notice_is_idempotent(self) -> None:
        registry = ChildRegistry()
        generation = GenerationId(epoch=1, owner_id="duplicate")
        child = registry.register(600_301, generation, "dup", pidfd=None)
        notice = ExitNotice(
            child_id=child.child_id,
            pid=child.pid,
            born_generation=generation,
            owner_generation=generation,
            code=1,
            status=0,
            exited=True,
            exit_code=0,
            exit_signal=None,
            reaped_ns=time.time_ns(),
        )
        registry.exits.append(notice)
        registry.detach_for_simulation(child)
        result = registry.route_external_notice(notice)
        self.assertEqual(result.status, "duplicate")
        self.assertEqual(registry.duplicate_notices, 1)


if __name__ == "__main__":
    unittest.main()
