import signal
import time
import unittest

from signalfd_delivery_owner_validator.errors import GenerationFenceError
from signalfd_delivery_owner_validator.service import SignalDeliveryService


class RealSignalfdHandoffTest(unittest.TestCase):
    def setUp(self) -> None:
        self.events = []
        self.service = SignalDeliveryService(
            owner_id="unittest-old",
            on_signal=self.events.append,
        )
        self.service.start()
        self.addCleanup(self.service.close, 1.0)

    def wait_for(self, predicate, timeout: float = 2.0) -> bool:
        deadline = time.monotonic() + timeout
        while time.monotonic() < deadline:
            if predicate():
                return True
            time.sleep(0.005)
        return predicate()

    def test_sighup_reaches_initial_generation(self) -> None:
        self.service.send_signal(signal.SIGHUP)
        ok = self.wait_for(
            lambda: any(event.signo == signal.SIGHUP and event.generation.epoch == 1 for event in self.events)
        )
        self.assertTrue(ok, [(event.signo, event.generation.key) for event in self.events])

    def test_handoff_gap_and_post_signals_are_delivered_once(self) -> None:
        self.service.send_signal(signal.SIGHUP)
        self.assertTrue(
            self.wait_for(
                lambda: any(
                    event.signo == signal.SIGHUP and event.generation.epoch == 1
                    for event in self.events
                )
            )
        )

        result = self.service.handoff(
            "unittest-new",
            inject=lambda service, old, new: service.send_signal(signal.SIGHUP),
            timeout=2.0,
        )
        self.assertLess(result.duration_ns, 2_000_000_000)
        self.assertTrue(result.old_fd_closed)

        self.assertTrue(
            self.wait_for(
                lambda: sum(
                    event.signo == signal.SIGHUP and event.generation.epoch == 2
                    for event in self.events
                )
                >= 1
            ),
            [(event.signo, event.generation.epoch) for event in self.events],
        )
        self.service.send_signal(signal.SIGHUP)
        self.assertTrue(
            self.wait_for(
                lambda: sum(
                    event.signo == signal.SIGHUP and event.generation.epoch == 2
                    for event in self.events
                )
                >= 2,
            ),
            [(event.signo, event.generation.epoch) for event in self.events],
        )

        hup_ids = [event.delivery_id for event in self.events if event.signo == signal.SIGHUP]
        self.assertEqual(len(hup_ids), len(set(hup_ids)))

        old_lease = next(
            lease
            for lease in self.service.registry.generations
            if lease.generation.key == result.old_generation
        )
        with self.assertRaises(GenerationFenceError):
            self.service.registry.require_current(old_lease)
        self.assertTrue(old_lease.descriptor.closed)

    def test_sigterm_is_routed_to_current_generation(self) -> None:
        self.service.send_signal(signal.SIGTERM)
        ok = self.wait_for(
            lambda: any(event.signo == signal.SIGTERM and event.generation.epoch == 1 for event in self.events)
        )
        self.assertTrue(ok)


if __name__ == "__main__":
    unittest.main()
