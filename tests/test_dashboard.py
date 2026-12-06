"""Kiểm thử đơn vị cho DemoRing, bộ lọc nhật ký và RingView trong token_ring_dashboard."""

import tkinter as tk
import unittest

from token_ring_dashboard import (
    DEVICES,
    MEMBERS,
    DemoRing,
    RingView,
    matches_log_filter,
)


class DemoRingTests(unittest.TestCase):
    def test_normal_borrow_and_return(self):
        demo = DemoRing()
        device = next(iter(DEVICES))

        borrow_future = demo.submit("M2", device, True)
        for _ in range(len(MEMBERS)):
            demo.step()
        self.assertTrue(borrow_future.result(timeout=1))
        self.assertEqual(demo.state[device], {"status": "BORROWED", "by": "M2"})

        # Máy khác không thể mượn hoặc trả thiết bị đang được M2 mượn
        conflict_future = demo.submit("M3", device, True)
        wrong_return = demo.submit("M3", device, False)
        for _ in range(2 * len(MEMBERS)):
            demo.step()
        self.assertFalse(conflict_future.result(timeout=1))
        self.assertFalse(wrong_return.result(timeout=1))

        return_future = demo.submit("M2", device, False)
        for _ in range(len(MEMBERS)):
            demo.step()
        self.assertTrue(return_future.result(timeout=1))
        self.assertEqual(demo.state[device], {"status": "AVAILABLE", "by": None})

    def test_unsafe_borrow_race_th3(self):
        demo = DemoRing()
        device = next(iter(DEVICES))

        results = demo.unsafe_borrow_race(device)
        self.assertEqual(results, {node: True for node in MEMBERS})
        self.assertEqual(demo.state[device]["status"], "BORROWED")
        self.assertEqual(demo.state[device]["by"], MEMBERS[-1])


class LogFilterTests(unittest.TestCase):
    def test_all_filter_matches_everything(self):
        for event_type in ("", "TOKEN", "TOKEN_ACK", "ELECTION", "COORDINATOR", "JOIN_REQUEST", "STATE_SYNC"):
            self.assertTrue(matches_log_filter("Tất cả", event_type))

    def test_election_filter_matches_election_and_coordinator(self):
        self.assertTrue(matches_log_filter("ELECTION", "ELECTION"))
        self.assertTrue(matches_log_filter("ELECTION", "COORDINATOR"))
        self.assertFalse(matches_log_filter("ELECTION", "TOKEN"))
        self.assertFalse(matches_log_filter("ELECTION", "JOIN_REQUEST"))

    def test_join_filter_matches_join_and_state_sync(self):
        self.assertTrue(matches_log_filter("JOIN", "JOIN_REQUEST"))
        self.assertTrue(matches_log_filter("JOIN", "STATE_SYNC"))
        self.assertTrue(matches_log_filter("JOIN", "JOIN"))
        self.assertFalse(matches_log_filter("JOIN", "TOKEN"))
        self.assertFalse(matches_log_filter("JOIN", "ELECTION"))

    def test_token_filter_matches_token_variants(self):
        self.assertTrue(matches_log_filter("TOKEN", "TOKEN"))
        self.assertTrue(matches_log_filter("TOKEN", "TOKEN_ACK"))
        self.assertTrue(matches_log_filter("TOKEN", "TOKEN_LOST"))
        self.assertFalse(matches_log_filter("TOKEN", "ELECTION"))
        self.assertFalse(matches_log_filter("TOKEN", "STATE_SYNC"))


class RingViewSnapshotTests(unittest.TestCase):
    def test_update_snapshot_empty_does_not_raise_key_error(self):
        try:
            root = tk.Tk()
        except tk.TclError as exc:
            self.skipTest(f"Không có màn hình Tk khả dụng: {exc}")
        try:
            root.withdraw()
            demo = DemoRing()
            view = RingView(root, MEMBERS, demo.submit, local_id="M1", observer=True)
            view.update_snapshot({})
            self.assertFalse(view.can_write)
            for node in MEMBERS:
                self.assertEqual(view.connection_states[node], "Không thấy")
        finally:
            root.destroy()


if __name__ == "__main__":
    unittest.main()
