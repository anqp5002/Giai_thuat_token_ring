import unittest

from metrics import MetricsCollector, merge_cluster_metrics


class FakeClock:
    def __init__(self, initial=0.0):
        self.now = initial

    def __call__(self):
        return self.now

    def advance(self, delta):
        self.now += delta
        return self.now


class MetricsCollectorTests(unittest.TestCase):
    def test_hops_wait_time_and_messages_per_cs(self):
        clock = FakeClock(10.0)
        m = MetricsCollector("M1", n_nodes=4, clock=clock)

        m.on_submit("req-1", epoch=1, max_seq_seen=4, now=10.0)
        m.on_event("MESSAGE_SENT", {"type": "TOKEN"}, now=10.2)
        m.on_event("MESSAGE_SENT", {"type": "HEARTBEAT"}, now=10.5)
        m.on_event("MESSAGE_SENT", {"type": "TOKEN_ACK"}, now=10.7)
        clock.advance(1.0)
        m.on_cs_enter("req-1", epoch=1, token_seq=6, now=11.0)

        s = m.summary()
        self.assertEqual(s["theoretical_avg_hops"], 2.0)
        self.assertEqual(s["cs_count"], 1)
        self.assertEqual(s["hops_count"], 1)
        self.assertAlmostEqual(s["avg_hops"], 2.0)
        self.assertEqual(s["hops_distribution"], {2: 1})
        self.assertAlmostEqual(s["avg_wait_s"], 1.0)
        self.assertAlmostEqual(s["avg_messages_per_cs"], 2.0)
        self.assertEqual(s["heartbeat_messages"], 1)

    def test_epoch_change_drops_hop_sample_only(self):
        clock = FakeClock(0.0)
        m = MetricsCollector("M2", n_nodes=4, clock=clock)
        m.on_submit("req-2", epoch=1, max_seq_seen=10, now=0.0)
        m.on_event("MESSAGE_SENT", {"type": "TOKEN"}, now=0.5)
        m.on_cs_enter("req-2", epoch=2, token_seq=1, now=2.0)

        s = m.summary()
        self.assertEqual(s["cs_count"], 1)
        self.assertEqual(s["hops_count"], 0)
        self.assertIsNone(s["avg_hops"])
        self.assertAlmostEqual(s["avg_wait_s"], 2.0)
        self.assertAlmostEqual(s["avg_messages_per_cs"], 1.0)

    def test_monitor_round_trip_ignores_epoch_change(self):
        clock = FakeClock(0.0)
        m = MetricsCollector("M4", n_nodes=4, clock=clock)

        m.on_event("TOKEN", {"action": "received", "monitor": "M4", "epoch": 1}, now=1.0)
        m.on_event("TOKEN", {"action": "received", "monitor": "M4", "epoch": 1}, now=3.0)
        m.on_event("TOKEN", {"action": "received", "monitor": "M4", "epoch": 2}, now=10.0)
        m.on_event("TOKEN", {"action": "received", "monitor": "M4", "epoch": 2}, now=12.5)

        s = m.summary()
        self.assertEqual(s["round_trip_count"], 2)
        self.assertAlmostEqual(s["avg_round_trip_s"], 2.25)
        self.assertAlmostEqual(s["min_round_trip_s"], 2.0)
        self.assertAlmostEqual(s["max_round_trip_s"], 2.5)

    def test_on_cancel_drops_pending_without_incrementing_counts(self):
        clock = FakeClock(5.0)
        m = MetricsCollector("M1", n_nodes=4, clock=clock)

        m.on_submit("req-cancel", epoch=1, max_seq_seen=3, now=5.0)
        m.on_event("MESSAGE_SENT", {"type": "TOKEN"}, now=5.2)
        m.on_cancel("req-cancel")
        # Subsequent CS enter for a cancelled request should be ignored.
        m.on_cs_enter("req-cancel", epoch=1, token_seq=4, now=6.0)

        s = m.summary()
        self.assertEqual(s["cs_count"], 0)
        self.assertEqual(s["hops_count"], 0)
        self.assertIsNone(s["avg_hops"])
        self.assertIsNone(s["avg_wait_s"])
        self.assertIsNone(s["avg_messages_per_cs"])
        self.assertEqual(s["total_token_messages"], 1)

    def test_negative_start_seq_drops_hop_sample_but_records_wait_and_msgs(self):
        clock = FakeClock(0.0)
        m = MetricsCollector("M2", n_nodes=4, clock=clock)

        m.on_submit("req-init", epoch=1, max_seq_seen=-1, now=0.0)
        m.on_event("MESSAGE_SENT", {"type": "TOKEN"}, now=0.4)
        m.on_event("MESSAGE_SENT", {"type": "TOKEN_ACK"}, now=0.5)
        m.on_cs_enter("req-init", epoch=1, token_seq=0, now=1.5)

        s = m.summary()
        self.assertEqual(s["cs_count"], 1)
        self.assertEqual(s["hops_count"], 0)
        self.assertIsNone(s["avg_hops"])
        self.assertIsNone(s["min_hops"])
        self.assertIsNone(s["max_hops"])
        self.assertAlmostEqual(s["avg_wait_s"], 1.5)
        self.assertAlmostEqual(s["avg_messages_per_cs"], 2.0)

    def test_duplicate_on_submit_ignored_keeps_original_start(self):
        clock = FakeClock(10.0)
        m = MetricsCollector("M3", n_nodes=4, clock=clock)

        m.on_submit("req-dup", epoch=1, max_seq_seen=2, now=10.0)
        m.on_event("MESSAGE_SENT", {"type": "TOKEN"}, now=10.5)
        # Duplicate submit with later timestamp and seq must be ignored.
        m.on_submit("req-dup", epoch=1, max_seq_seen=4, now=11.0)
        m.on_cs_enter("req-dup", epoch=1, token_seq=5, now=12.0)

        s = m.summary()
        self.assertEqual(s["cs_count"], 1)
        self.assertEqual(s["hops_count"], 1)
        self.assertAlmostEqual(s["avg_hops"], 3.0)
        self.assertAlmostEqual(s["avg_wait_s"], 2.0)
        self.assertAlmostEqual(s["avg_messages_per_cs"], 1.0)

    def test_multiple_concurrent_pending_requests(self):
        clock = FakeClock(0.0)
        m = MetricsCollector("M1", n_nodes=4, clock=clock)

        m.on_submit("req-a", epoch=1, max_seq_seen=1, now=0.0)
        m.on_event("MESSAGE_SENT", {"type": "TOKEN"}, now=0.5)
        m.on_submit("req-b", epoch=1, max_seq_seen=2, now=1.0)
        m.on_event("MESSAGE_SENT", {"type": "TOKEN_ACK"}, now=1.5)

        m.on_cs_enter("req-a", epoch=1, token_seq=4, now=2.0)
        m.on_event("MESSAGE_SENT", {"type": "TOKEN"}, now=2.5)
        m.on_cs_enter("req-b", epoch=1, token_seq=6, now=4.0)

        s = m.summary()
        self.assertEqual(s["cs_count"], 2)
        self.assertEqual(s["hops_count"], 2)
        self.assertAlmostEqual(s["avg_hops"], 3.5)  # (3 + 4) / 2
        self.assertEqual(s["min_hops"], 3)
        self.assertEqual(s["max_hops"], 4)
        self.assertEqual(s["hops_distribution"], {3: 1, 4: 1})
        self.assertAlmostEqual(s["avg_wait_s"], 2.5)  # (2.0 + 3.0) / 2
        self.assertAlmostEqual(s["avg_messages_per_cs"], 2.0)  # (2 + 2) / 2
        self.assertEqual(s["total_token_messages"], 3)

    def test_merge_cluster_metrics(self):
        empty = merge_cluster_metrics([])
        self.assertEqual(empty["node_id"], "CLUSTER")
        self.assertEqual(empty["cs_count"], 0)
        self.assertIsNone(empty["avg_hops"])

        m1 = MetricsCollector("M1", n_nodes=4)
        m1.on_submit("r1", epoch=1, max_seq_seen=1, now=0.0)
        m1.on_event("MESSAGE_SENT", {"type": "TOKEN"}, now=0.2)
        m1.on_event("MESSAGE_SENT", {"type": "HEARTBEAT"}, now=0.3)
        m1.on_cs_enter("r1", epoch=1, token_seq=3, now=1.0)  # hops=2, wait=1.0, msgs=1

        m2 = MetricsCollector("M2", n_nodes=4)
        m2.on_submit("r2", epoch=1, max_seq_seen=4, now=0.0)
        m2.on_event("MESSAGE_SENT", {"type": "TOKEN"}, now=0.5)
        m2.on_event("MESSAGE_SENT", {"type": "TOKEN_ACK"}, now=0.6)
        m2.on_cs_enter("r2", epoch=1, token_seq=8, now=3.0)  # hops=4, wait=3.0, msgs=2
        m2.on_submit("r3", epoch=1, max_seq_seen=8, now=3.0)
        m2.on_cs_enter("r3", epoch=1, token_seq=8, now=4.0)  # hops=0, wait=1.0, msgs=0

        m4 = MetricsCollector("M4", n_nodes=4)
        m4.on_event("TOKEN", {"action": "received", "monitor": "M4", "epoch": 1}, now=1.0)
        m4.on_event("TOKEN", {"action": "received", "monitor": "M4", "epoch": 1}, now=3.0)

        merged = merge_cluster_metrics([m1.summary(), m2.summary(), None, {}, m4.summary()])
        self.assertEqual(merged["node_id"], "CLUSTER")
        self.assertEqual(merged["n_nodes"], 4)
        self.assertAlmostEqual(merged["theoretical_avg_hops"], 2.0)
        self.assertEqual(merged["cs_count"], 3)
        self.assertEqual(merged["hops_count"], 3)
        self.assertAlmostEqual(merged["avg_hops"], 2.0)  # (2 + 4 + 0) / 3
        self.assertEqual(merged["min_hops"], 0)
        self.assertEqual(merged["max_hops"], 4)
        self.assertEqual(merged["hops_distribution"], {0: 1, 2: 1, 4: 1})
        self.assertAlmostEqual(merged["avg_wait_s"], 5.0 / 3.0)
        self.assertEqual(merged["round_trip_count"], 1)
        self.assertAlmostEqual(merged["avg_round_trip_s"], 2.0)
        self.assertAlmostEqual(merged["avg_messages_per_cs"], 1.0)  # (1 + 2 + 0) / 3
        self.assertEqual(merged["total_token_messages"], 3)
        self.assertEqual(merged["heartbeat_messages"], 1)


if __name__ == "__main__":
    unittest.main()

