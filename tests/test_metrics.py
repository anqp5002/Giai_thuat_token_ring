import unittest

from metrics import MetricsCollector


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


if __name__ == "__main__":
    unittest.main()

