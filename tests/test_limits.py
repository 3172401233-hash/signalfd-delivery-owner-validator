import unittest

from signalfd_delivery_owner_validator.limits import BoundedRing, BoundedTable, ResourceLimits, object_bytes
from signalfd_delivery_owner_validator.mailbox import BoundedMailbox


class LimitsTest(unittest.TestCase):
    def test_object_bytes_counts_string_payload(self) -> None:
        small = object_bytes({"value": "x"})
        large = object_bytes({"value": "x" * 10_000})
        self.assertGreater(large - small, 9_000)

    def test_ring_enforces_count_and_bytes(self) -> None:
        ring = BoundedRing(max_items=8, max_bytes=4096, name="test-ring")
        for index in range(100):
            ring.append({"index": index, "payload": "y" * 128})
        self.assertLessEqual(len(ring), 8)
        self.assertLessEqual(ring.usage()["tracked_bytes"], 4096)
        self.assertGreater(ring.evicted, 0)

    def test_table_evicts_oldest_under_count(self) -> None:
        table = BoundedTable(max_items=3, max_bytes=10_000_000, name="test-table")
        for index in range(10):
            table.put(index, {"value": index})
        self.assertEqual(len(table), 3)
        self.assertIn(9, table)
        self.assertNotIn(0, table)
        self.assertGreater(table.evicted, 0)

    def test_mailbox_applies_backpressure(self) -> None:
        mailbox = BoundedMailbox(max_items=2, max_bytes=4096, name="test-mailbox")
        mailbox.put({"index": 0})
        mailbox.put({"index": 1})
        with self.assertRaises(Exception):
            mailbox.put({"index": 2}, timeout=0.02)
        self.assertEqual(mailbox.get(timeout=0.1)["index"], 0)
        mailbox.put({"index": 3}, timeout=0.1)
        self.assertEqual(mailbox.qsize(), 2)

    def test_invalid_limits_rejected(self) -> None:
        with self.assertRaises(ValueError):
            ResourceLimits(max_waiting_children=0).validate()


if __name__ == "__main__":
    unittest.main()
