"""Sprint 2: giao diện Tk, adapter RingNode và nhật ký. Không cần mở cổng cố định."""
from types import SimpleNamespace
import unittest
from unittest.mock import Mock, call, patch

from token_ring import RingNode

try:
    import tkinter as tk
except ImportError:
    tk = None
else:
    import token_ring_dashboard as ui


@unittest.skipIf(tk is None, "Thiếu tkinter")
class Dashboard(unittest.TestCase):
    def test_th3_and_returns(self):
        ring = ui.DemoRing()
        batch = {n: ring.submit(n, "DEV-01", True) for n in ui.MEMBERS}
        for _ in ui.MEMBERS:
            ring.step()
        winners = [n for n, f in batch.items() if f.result(timeout=0)]
        self.assertEqual(len(winners), 1)
        owner = winners[0]
        other = next(n for n in batch if n != owner)
        denied = ring.submit(other, "DEV-01", False)
        accepted = ring.submit(owner, "DEV-01", False)
        for _ in ui.MEMBERS:
            ring.step()
        self.assertFalse(denied.result(timeout=0))
        self.assertTrue(accepted.result(timeout=0))
        self.assertEqual(ring.state["DEV-01"]["status"], "AVAILABLE")

    def test_compact_is_not_a_copy_of_inventory(self):
        event = {"type": "TOKEN", "seq": 5, "state": {"DEV-01": "private"}}
        self.assertEqual(ui.compact_event("MESSAGE_SENT", event), {"type": "TOKEN", "seq": 5, "reason": None})
        for payload in (None, [], 3, "bad", {"type": []}):
            self.assertIsNone(ui.compact_event("MESSAGE_DROPPED", {"message": payload}))

    def test_log_groups(self):
        view = SimpleNamespace(log_filter=Mock())
        for group, included, excluded in [
            ("ELECTION", ["ELECTION", "COORDINATOR"], "JOIN_REQUEST"),
            ("JOIN", ["JOIN_REQUEST", "STATE_SYNC"], "TOKEN"),
            ("TOKEN", ["TOKEN", "TOKEN_ACK", "TOKEN_LOST"], "ELECTION"),
        ]:
            view.log_filter.get.return_value = group
            for tag in included:
                self.assertTrue(ui.RingView._matches_filter(view, tag))
            self.assertFalse(ui.RingView._matches_filter(view, excluded))

    def test_empty_snapshot_disables_submit(self):
        view = Mock()
        ui.RingView.update_snapshot(view, {})
        self.assertFalse(view.can_write)
        view._update_request_buttons.assert_called_once()

    def test_loop_feeds_metrics_after_delayed_first_snapshot(self):
        root, view = Mock(), Mock()
        cfg = {"nodes": [dict(id="M1", num=1, host="127.0.0.1", port=5001)]}
        with (patch("token_ring.RingNode", autospec=True) as make_node,
              patch.object(ui, "RingView", return_value=view),
              patch.object(ui, "ObserverFeed", side_effect=OSError("UDP unavailable")),
              patch.object(ui.ttk, "Button")):
            node = make_node.return_value
            node.snapshot.side_effect = [{}, {"members_alive": ["M1"], "epoch": 1}]
            ui.run_network(root, "M1", cfg, True)
            view.update_snapshot.assert_called_once_with({})
            emit = make_node.call_args.args[2]
            key = {"node_id": "M1", "epoch": 1, "request_id": "req-1"}
            emit("REQUEST_QUEUED", dict(key, max_seq_seen=4, monotonic_time=10))
            emit("MESSAGE_SENT", {"type": "TOKEN_ACK"})
            emit("MESSAGE_DROPPED", {"message": ["bad"]})
            emit("REQUEST_ENTER_CS", dict(key, seq=6, monotonic_time=11.5))
            for t in (12, 15):
                emit("TOKEN", dict(key, action="received", monitor="M1", monotonic_time=t))
            tick = root.after.call_args.args[1]
            tick()
            report = view.show_metrics.call_args.args[0]
            self.assertEqual(report["wait_seconds"], [1.5])
            self.assertEqual(report["hops"]["samples"], [2])
            self.assertEqual(report["messages_per_cs"], [1])
            self.assertEqual(report["token_round_seconds"], [3])
            close = root.protocol.call_args.args[1]
            close()
            root.after_cancel.assert_called_once_with(root.after.return_value)
            node.stop.assert_called_once()

    def test_chaos_panel_dispatches_six_ringnode_hooks(self):
        # Gọi trực tiếp callback để kiểm tra từng nút, không cần màn hình.
        commands = {}

        def button(_, text, command):
            commands[text] = command
            return Mock()

        view = SimpleNamespace(local_id="M1", members=ui.MEMBERS, local_crashed=False)
        node = Mock(spec=RingNode)
        with (patch.object(tk, "Toplevel"), patch.object(tk, "Listbox") as peers,
              patch.object(tk, "StringVar"), patch.object(ui.ttk, "Frame"),
              patch.object(ui.ttk, "Label"), patch.object(ui.ttk, "Button", button)):
            peers.return_value.curselection.return_value = (0,)
            peers.return_value.get.return_value = "M2"
            ui.open_chaos_panel(view, node)
            for label in ("Hủy token", "Gửi lại token cũ (Fake Lag)", "Tự dừng khi nhận token",
                          "Hủy tự dừng", "Đóng băng 4 giây", "Bỏ gói TOKEN kế tiếp (TH14)",
                          "Bỏ gói ACK kế tiếp (TH14)", "Cô lập các máy đã chọn", "Bỏ cô lập"):
                commands[label]()
        self.assertEqual(node.method_calls, [
            call.drop_token(), call.resend_old_token(), call.crash_on_next_token(True),
            call.crash_on_next_token(False), call.freeze(4), call.drop_next("TOKEN"),
            call.drop_next("TOKEN_ACK"), call.isolate(["M2"]), call.isolate([]),
        ])
