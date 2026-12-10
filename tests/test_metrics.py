import unittest

from metrics import Metrics


class MetricsTests(unittest.TestCase):
    def test_wait_hops_distribution_and_initial_sequence(self):
        metrics = Metrics(member_count=4)
        metrics.submit("a", epoch=1, max_seq_seen=3)
        metrics.enter_cs("a", epoch=1, seq=5)
        metrics.submit("b", epoch=1, max_seq_seen=-1)
        metrics.enter_cs("b", epoch=1, seq=0)
        self.assertEqual(metrics.report()["hops"], {
            "samples": [2, 1], "mean": 1.5,
            "distribution": {1: 1, 2: 1}, "theoretical_n_over_2": 2,
        })

    def test_epoch_change_discards_hop_but_keeps_message_sample(self):
        metrics = Metrics()
        metrics.submit("a", epoch=3, max_seq_seen=50)
        metrics.message_sent({"type": "TOKEN"})
        metrics.enter_cs("a", epoch=4, seq=0)
        report = metrics.report()
        self.assertEqual(report["hops"]["samples"], [])
        self.assertIsNone(report["hops"]["mean"])
        self.assertEqual(report["messages_per_cs"], [1])

    def test_message_counts_include_retries_and_separate_heartbeat(self):
        metrics = Metrics()
        metrics.message_sent({"type": "TOKEN"})  # before submit
        metrics.submit("first", 1, 1)
        metrics.message_sent({"type": "TOKEN"})
        metrics.submit("second", 1, 1)
        metrics.message_sent({"type": "TOKEN"})  # retry
        metrics.message_sent({"type": "TOKEN_ACK"})
        metrics.message_sent({"type": "HEARTBEAT"})
        metrics.message_sent({"type": "ELECTION"})
        metrics.enter_cs("first", 1, 2)
        metrics.message_sent({"type": "HEARTBEAT"})
        metrics.enter_cs("second", 1, 3)
        report = metrics.report()
        self.assertEqual(report["messages_per_cs"], [3, 2])
        self.assertEqual(report["heartbeats_per_cs"], [1, 2])

    def test_round_intervals_never_cross_monitor_or_epoch(self):
        metrics = Metrics()
        for node, epoch, when in [
            ("M1", 1, 10), ("M1", 1, 12), ("M1", 2, 15),
            ("M1", 2, 18), ("M2", 2, 4), ("M2", 2, 8),
        ]:
            metrics.monitor_token_received(node, epoch, when)
        self.assertEqual(metrics.report()["token_round_seconds"], [2, 3, 4])

    def test_cancellation_without_submit_and_unmatched_cs_entry(self):
        metrics = Metrics()
        metrics.cancel("no-quorum")
        metrics.submit("cancelled", 1, 1)
        metrics.cancel("cancelled")
        metrics.cancel("cancelled")

        with self.assertRaisesRegex(ValueError, "CS entry without a pending submit.*cancelled"):
            metrics.enter_cs("cancelled", 1, 2)
        self.assertEqual(metrics.report()["messages_per_cs"], [])

    def test_invalid_or_cancelled_measurements(self):
        metrics = Metrics()
        metrics.submit("a", 1, 4)
        with self.assertRaises(ValueError):
            metrics.enter_cs("a", 1, 3)
        metrics.cancel("a")
        self.assertEqual(metrics.report()["messages_per_cs"], [])
        metrics.monitor_token_received("M1", 1, 10)
        with self.assertRaises(ValueError):
            metrics.monitor_token_received("M1", 1, 9)
        metrics.monitor_token_received("M1", 1, 12)
        self.assertEqual(metrics.report()["token_round_seconds"], [2])


if __name__ == "__main__":
    unittest.main()
