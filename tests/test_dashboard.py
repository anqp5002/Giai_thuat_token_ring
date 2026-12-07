"""Kiểm thử đơn vị cho DemoRing, bộ lọc nhật ký và RingView trong token_ring_dashboard."""

import tkinter as tk
import unittest

from token_ring_dashboard import (
    DEVICES,
    MEMBERS,
    DemoRing,
    RingView,
    compute_active_ring_links,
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

    def test_demo_fault_scenarios_th4_to_th14(self):
        demo = DemoRing()
        # TH4: drop_token -> recovers at epoch 2 after 3 steps
        demo.drop_token()
        self.assertTrue(demo.token_lost)
        for _ in range(3):
            demo.step()
        self.assertFalse(demo.token_lost)
        self.assertEqual(demo.epoch, 2)

        # TH8: kill Monitor M4 -> elects M3, still has quorum (3/4)
        demo.kill_node("M4")
        self.assertEqual(demo.monitor, "M3")
        self.assertTrue(demo.can_write())

        # TH9: kill M2 -> 2/4 loses quorum, submit rejected immediately
        demo.kill_node("M2")
        self.assertFalse(demo.can_write())
        fut = demo.submit("M1", "DEV-01", True)
        self.assertFalse(fut.result(timeout=1))

        # TH10: revive M2 -> restores quorum 3/4
        demo.revive_node("M2")
        self.assertTrue(demo.can_write())

        # TH11: freeze M2 for 2 steps -> auto-revives after 2 steps
        demo.freeze_node("M2", steps=2)
        self.assertNotIn("M2", demo.alive)
        demo.step()
        demo.step()
        self.assertIn("M2", demo.alive)

        # TH12 & TH13: partition 2-2 locks write, heal restores write
        demo.reset_all()
        demo.partition_2_2()
        self.assertFalse(demo.can_write())
        demo.heal_partition()
        self.assertTrue(demo.can_write())

        # TH14: drop_next_ack keeps same seq
        seq_before = demo.seq
        demo.drop_next_ack_once()
        demo.step()
        self.assertEqual(demo.seq, seq_before)

        # TH7: crash_on_next_token kills target when token arrives
        demo.reset_all()
        demo.holder = "M1"
        demo.crash_on_next_token("M2")
        demo.step()
        self.assertNotIn("M2", demo.alive)
        self.assertTrue(demo.token_lost)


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

    def test_active_ring_links_bypass_dead_nodes(self):
        self.assertEqual(
            compute_active_ring_links(MEMBERS, {"M1", "M2", "M3", "M4"}),
            [("M1", "M2"), ("M2", "M3"), ("M3", "M4"), ("M4", "M1")],
        )
        # TH6: M2 chết -> nối tắt M1 -> M3
        self.assertEqual(
            compute_active_ring_links(MEMBERS, {"M1", "M3", "M4"}),
            [("M1", "M3"), ("M3", "M4"), ("M4", "M1")],
        )
        # TH9: M2, M3 chết -> còn M1 <-> M4
        self.assertEqual(
            compute_active_ring_links(MEMBERS, {"M1", "M4"}),
            [("M1", "M4"), ("M4", "M1")],
        )
        self.assertEqual(compute_active_ring_links(MEMBERS, {"M1"}), [])

    def test_update_snapshot_renders_badges_and_animation_cleanly(self):
        try:
            root = tk.Tk()
        except tk.TclError as exc:
            self.skipTest(f"Không có màn hình Tk khả dụng: {exc}")
        try:
            root.withdraw()
            demo = DemoRing()
            view = RingView(root, MEMBERS, demo.submit, local_id="M1", observer=True)
            view.update_snapshot({
                "node_id": "M1",
                "status": "ACTIVE",
                "monitor": "M4",
                "epoch": 2,
                "holder": "M1",
                "members_alive": ["M1", "M3", "M4"],
                "isolated": [],
                "can_write": True,
                "max_seq_seen": 7,
                "state": {d: {"status": "AVAILABLE", "borrowed_by": None} for d in DEVICES},
            })
            self.assertIn("M4", view._badge_monitor.cget("text"))
            self.assertIn("Epoch: 2", view._badge_epoch.cget("text"))
            self.assertIn("3/4", view._badge_quorum.cget("text"))
            self.assertIn("ĐƯỢC PHÉP", view._badge_write.cget("text"))
            # Chuyển holder sang M3 để kích hoạt animation nối tắt qua M2
            view.update_snapshot({
                "node_id": "M1",
                "status": "ACTIVE",
                "monitor": "M4",
                "epoch": 2,
                "holder": "M3",
                "members_alive": ["M1", "M3", "M4"],
                "isolated": [],
                "can_write": True,
                "max_seq_seen": 8,
                "state": {d: {"status": "AVAILABLE", "borrowed_by": None} for d in DEVICES},
            })
            self.assertEqual(view._last_target, "M3")
        finally:
            root.destroy()


if __name__ == "__main__":
    unittest.main()
