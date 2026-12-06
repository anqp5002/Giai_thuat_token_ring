import copy
import unittest

from fault import (
    EPOCH_EXEMPT,
    FaultHost,
    FaultManager,
    MESSAGE_TYPES,
    Membership,
    STATUS_ACTIVE,
    STATUS_REJOINING,
    STATUS_SYNCING,
    make_message,
    merge_recent_requests,
    pick_latest_state,
    quorum_size,
    ring_order,
)

VALID_EVENT_KINDS = frozenset({
    "MESSAGE_SENT",
    "MESSAGE_RECEIVED",
    "MESSAGE_DROPPED",
    "TOKEN",
    "STATE_CHANGED",
    "ROLE_CHANGED",
    "QUORUM_CHANGED",
    "REQUEST_DONE",
})


def make_test_config():
    return {
        "cluster_id": "lab-demo-01",
        "nodes": [
            {"id": "M1", "num": 1, "host": "127.0.0.1", "port": 5001},
            {"id": "M2", "num": 2, "host": "127.0.0.1", "port": 5002},
            {"id": "M3", "num": 3, "host": "127.0.0.1", "port": 5003},
            {"id": "M4", "num": 4, "host": "127.0.0.1", "port": 5004},
        ],
        "timeouts": {
            "HEARTBEAT_INTERVAL": 1.0,
            "NODE_DEAD": 3.0,
            "TOKEN_PASS_DELAY": 0.5,
            "ACK_TIMEOUT": 1.0,
            "ACK_RETRIES": 2,
            "TOKEN_TIMEOUT": 6.0,
            "VOTE_TIMEOUT": 2.0,
            "ELECTION_TIMEOUT": 3.0,
        },
    }


def empty_state():
    return {
        "DEV-01": {"status": "AVAILABLE", "borrowed_by": None, "loan_id": None},
        "DEV-02": {"status": "AVAILABLE", "borrowed_by": None, "loan_id": None},
        "DEV-03": {"status": "AVAILABLE", "borrowed_by": None, "loan_id": None},
    }


class FakeClock:
    def __init__(self, initial=0.0):
        self.now = float(initial)

    def __call__(self):
        return self.now

    def advance(self, seconds):
        self.now += float(seconds)
        return self.now


class FakeHost(FaultHost):
    def __init__(self, node_id, network=None):
        self.node_id = node_id
        self.network = network
        self.lamport = 0
        self.sent = []
        self.events = []
        self.call_log = []
        self.persisted = []
        self.state_version = 0
        self.state = empty_state()
        self.recent_requests = []
        self.max_seq_seen = -1
        self.tokens_installed = []
        self.token_discarded_count = 0
        self.token_monitor = None
        self.rejoining_count = 0
        self.rejoined_calls = []

    def next_lamport(self):
        self.lamport += 1
        return self.lamport

    def send(self, msg):
        self.sent.append(msg)
        self.call_log.append(("send", msg["type"], msg["to"]))
        if self.network is not None:
            self.network.enqueue(msg)

    def emit(self, kind, data):
        if kind not in VALID_EVENT_KINDS:
            raise AssertionError(f"invalid event kind outside PROTOCOL §12: {kind}")
        self.events.append((kind, data))

    def persist_protocol(self, promised_epoch, monitor):
        self.persisted.append((promised_epoch, monitor))
        self.call_log.append(("persist_protocol", promised_epoch, monitor))

    def local_replica(self):
        return {
            "state_version": self.state_version,
            "state": copy.deepcopy(self.state),
            "recent_requests": copy.deepcopy(self.recent_requests),
        }

    def discard_token(self):
        self.token_discarded_count += 1
        self.call_log.append(("discard_token",))

    def reset_max_seq(self, value):
        self.max_seq_seen = value
        self.call_log.append(("reset_max_seq", value))

    def install_token(self, epoch, seq, holder, monitor, state_version, state, recent_requests):
        self.state_version = state_version
        self.state = copy.deepcopy(state)
        self.recent_requests = copy.deepcopy(recent_requests)
        self.tokens_installed.append({
            "epoch": epoch,
            "seq": seq,
            "holder": holder,
            "monitor": monitor,
            "state_version": state_version,
            "state": copy.deepcopy(state),
            "recent_requests": copy.deepcopy(recent_requests),
        })
        self.call_log.append(("install_token", epoch, seq))

    def apply_state_sync(self, state_version, state, recent_requests):
        self.state_version = state_version
        self.state = copy.deepcopy(state)
        self.recent_requests = copy.deepcopy(recent_requests)
        self.call_log.append(("apply_state_sync", state_version))

    def set_token_monitor(self, monitor):
        self.token_monitor = monitor

    def on_rejoining(self):
        self.rejoining_count += 1
        self.call_log.append(("on_rejoining",))

    def on_rejoined(self, recent_requests):
        self.rejoined_calls.append(copy.deepcopy(recent_requests))
        self.call_log.append(("on_rejoined",))


class SimNetwork:
    """In-memory deterministic network for 4 FaultManager instances."""

    def __init__(self, config=None, clock=None):
        self.config = config or make_test_config()
        self.clock = clock or FakeClock()
        self.hosts = {}
        self.nodes = {}
        self.queue = []
        self.dead = set()
        self.frozen_until = {}
        self.isolated = {}  # node_id -> set(blocked_peer_ids)

        for n in self.config["nodes"]:
            nid = n["id"]
            host = FakeHost(nid, self)
            mgr = FaultManager(nid, self.config, host, clock=self.clock)
            self.hosts[nid] = host
            self.nodes[nid] = mgr

    def enqueue(self, msg):
        self.queue.append(msg)

    def kill(self, node_id):
        self.dead.add(node_id)

    def revive(self, node_id):
        self.dead.discard(node_id)

    def freeze(self, node_id, seconds):
        self.frozen_until[node_id] = self.clock() + seconds

    def isolate(self, node_id, peer_ids):
        if not peer_ids:
            self.isolated.pop(node_id, None)
        else:
            self.isolated[node_id] = set(peer_ids)

    def is_frozen(self, node_id):
        until = self.frozen_until.get(node_id)
        if until is None:
            return False
        if self.clock() < until:
            return True
        del self.frozen_until[node_id]
        self.nodes[node_id].on_unfreeze(self.clock())
        return False

    def is_blocked(self, src, dst):
        if src in self.dead or dst in self.dead:
            return True
        if self.is_frozen(src) or self.is_frozen(dst):
            return True
        if dst in self.isolated.get(src, ()) or src in self.isolated.get(dst, ()):
            return True
        return False

    def deliver_all(self, max_rounds=50):
        rounds = 0
        while self.queue and rounds < max_rounds:
            rounds += 1
            batch = self.queue[:]
            self.queue.clear()
            for msg in batch:
                src, dst = msg["from"], msg["to"]
                if self.is_blocked(src, dst):
                    continue
                self.nodes[dst].handle_message(msg, self.clock())

    def start_all(self):
        for nid in self.nodes:
            if nid not in self.dead:
                self.nodes[nid].start()
        self.deliver_all()

    def step(self, seconds=1.0, steps=1):
        for _ in range(steps):
            self.clock.advance(seconds)
            for nid, mgr in self.nodes.items():
                if nid in self.dead or self.is_frozen(nid):
                    continue
                mgr.tick(self.clock())
            self.deliver_all()


def bootstrap_active_cluster(net):
    """Cold-start all 4 nodes and advance until all 4 are ACTIVE with M4 as Monitor."""
    net.start_all()
    net.step(1.0, steps=4)
    return net


class FaultProtocolUnitTests(unittest.TestCase):
    def test_quorum_and_ring_order(self):
        self.assertEqual(quorum_size(4), 3)
        self.assertEqual(quorum_size(3), 2)
        self.assertEqual(quorum_size(5), 3)
        cfg = make_test_config()
        cfg["nodes"] = list(reversed(cfg["nodes"]))
        self.assertEqual(ring_order(cfg), ["M1", "M2", "M3", "M4"])

    def test_message_headers_and_fields(self):
        self.assertEqual(len(MESSAGE_TYPES), 10)
        self.assertEqual(EPOCH_EXEMPT, {"EPOCH_PROPOSE", "EPOCH_VOTE", "JOIN_REQUEST", "STATE_SYNC"})

        samples = [
            make_message("HEARTBEAT", "M1", "M2", 3, 10, monitor="M4", state_version=5, status="ACTIVE"),
            make_message("EPOCH_PROPOSE", "M4", "M1", 4, 11, new_epoch=4),
            make_message("EPOCH_VOTE", "M1", "M4", 4, 12, new_epoch=4, accept=True, state_version=5, state={}, recent_requests=[]),
            make_message("EPOCH_VOTE", "M2", "M4", 6, 13, new_epoch=4, accept=False, promised_epoch=6),
            make_message("ELECTION", "M2", "M3", 3, 14, initiator="M2", ids=["M2"]),
            make_message("COORDINATOR", "M2", "M3", 3, 15, monitor="M3", members=["M1", "M2", "M3"]),
            make_message("JOIN_REQUEST", "M3", "M4", 2, 16),
            make_message("STATE_SYNC", "M4", "M3", 4, 17, monitor="M4", members=["M1", "M2", "M3", "M4"], state_version=5, state={}, recent_requests=[]),
            make_message("TOKEN_LOST", "M1", "M4", 3, 18, seq=21, skipped="M2"),
        ]
        required_header = {"type", "from", "to", "epoch", "lamport", "msg_id"}
        for msg in samples:
            self.assertTrue(required_header.issubset(msg.keys()))
            self.assertIsInstance(msg["msg_id"], str)
            self.assertTrue(len(msg["msg_id"]) > 0)

    def test_node_dead_threshold_and_syncing_not_alive(self):
        cfg = make_test_config()
        m = Membership("M1", cfg)
        m.record_heartbeat("M2", STATUS_ACTIVE, "M4", 1, 0, now=0.0)
        m.record_heartbeat("M3", STATUS_SYNCING, None, 0, 0, now=0.0)
        m.record_heartbeat("M4", STATUS_REJOINING, "M4", 1, 0, now=0.0)

        self.assertEqual(m.members_alive(2.9), ["M1", "M2"])
        self.assertEqual(m.members_alive(3.0), ["M1", "M2"])
        self.assertEqual(m.members_alive(3.01), ["M1"])
        self.assertEqual(m.dead_since_last_check(3.01), ["M2", "M3", "M4"])
        self.assertEqual(m.dead_since_last_check(3.5), [])

    def test_next_alive_successor_th6_th9_and_wrap(self):
        cfg = make_test_config()
        m1 = Membership("M1", cfg)
        m1.record_heartbeat("M2", STATUS_ACTIVE, "M4", 1, 0, now=0.0)
        m1.record_heartbeat("M3", STATUS_ACTIVE, "M4", 1, 0, now=0.0)
        m1.record_heartbeat("M4", STATUS_ACTIVE, "M4", 1, 0, now=0.0)

        # TH6: M3 dead -> M2's successor is M4
        m2 = Membership("M2", cfg)
        m2.record_heartbeat("M1", STATUS_ACTIVE, "M4", 1, 0, now=0.0)
        m2.record_heartbeat("M4", STATUS_ACTIVE, "M4", 1, 0, now=0.0)
        self.assertEqual(m2.next_alive_successor("M2", 1.0), "M4")

        # TH9: M2, M3 dead -> M1's successor is M4
        m1_th9 = Membership("M1", cfg)
        m1_th9.record_heartbeat("M4", STATUS_ACTIVE, "M4", 1, 0, now=0.0)
        self.assertEqual(m1_th9.next_alive_successor("M1", 1.0), "M4")

        # Wrap M4 -> M1
        m4 = Membership("M4", cfg)
        m4.record_heartbeat("M1", STATUS_ACTIVE, "M4", 1, 0, now=0.0)
        self.assertEqual(m4.next_alive_successor("M4", 1.0), "M1")

        # Only self alive -> None
        m_alone = Membership("M1", cfg)
        self.assertIsNone(m_alone.next_alive_successor("M1", 1.0))

    def test_merge_recent_requests_dedup_and_limit_50(self):
        list_a = [{"request_id": f"r-{i}", "node_id": "M1", "device_id": "DEV-01", "action": "BORROW", "result": "SUCCESS", "loan_id": f"r-{i}"} for i in range(40)]
        list_b = [{"request_id": f"r-{i}", "node_id": "M2", "device_id": "DEV-01", "action": "BORROW", "result": "SUCCESS", "loan_id": f"r-{i}"} for i in range(30, 60)]
        merged = merge_recent_requests([list_a, list_b], limit=50)
        self.assertEqual(len(merged), 50)
        ids = [r["request_id"] for r in merged]
        self.assertEqual(len(ids), len(set(ids)))
        self.assertEqual(ids[0], "r-10")
        self.assertEqual(ids[-1], "r-59")

    def test_pick_latest_state(self):
        s1 = empty_state()
        s2 = empty_state()
        s2["DEV-01"] = {"status": "BORROWED", "borrowed_by": "M2", "loan_id": "req-2"}
        ver, chosen = pick_latest_state([
            {"accept": True, "state_version": 3, "state": s1},
            {"accept": True, "state_version": 7, "state": s2},
            {"accept": False, "state_version": 99, "state": s1},
        ])
        self.assertEqual(ver, 7)
        self.assertEqual(chosen["DEV-01"]["borrowed_by"], "M2")


class FaultSimulationTests(unittest.TestCase):
    def test_cold_start_4_nodes_elects_m4_and_activates_all(self):
        net = SimNetwork()
        bootstrap_active_cluster(net)

        for nid in ("M1", "M2", "M3", "M4"):
            mgr = net.nodes[nid]
            self.assertEqual(mgr.status, STATUS_ACTIVE)
            self.assertEqual(mgr.monitor, "M4")
            self.assertEqual(mgr.promised_epoch, 1)
            self.assertTrue(mgr.can_write())

        self.assertEqual(len(net.hosts["M4"].tokens_installed), 1)
        tok = net.hosts["M4"].tokens_installed[0]
        self.assertEqual((tok["epoch"], tok["seq"], tok["holder"], tok["monitor"]), (1, 0, "M4", "M4"))

    def test_cold_start_2_nodes_stays_syncing_and_resends_join(self):
        net = SimNetwork()
        net.kill("M3")
        net.kill("M4")
        net.start_all()
        net.step(1.0, steps=7)

        for nid in ("M1", "M2"):
            self.assertEqual(net.nodes[nid].status, STATUS_SYNCING)
            self.assertIsNone(net.nodes[nid].monitor)
            self.assertEqual(net.nodes[nid].check_submit(), "NO_QUORUM")
            join_msgs = [m for m in net.hosts[nid].sent if m["type"] == "JOIN_REQUEST"]
            self.assertGreaterEqual(len(join_msgs), 2)

    def test_can_write_quorum_changed_and_no_quorum_th9(self):
        net = bootstrap_active_cluster(SimNetwork())
        self.assertTrue(net.nodes["M1"].can_write())
        self.assertIsNone(net.nodes["M1"].check_submit())

        # Kill M2 (3/4 alive -> still can_write)
        net.kill("M2")
        net.step(1.0, steps=4)
        self.assertTrue(net.nodes["M1"].can_write())

        # Kill M3 (2/4 alive -> TH9: NO_QUORUM + QUORUM_CHANGED)
        net.kill("M3")
        net.step(1.0, steps=4)
        self.assertFalse(net.nodes["M1"].can_write())
        self.assertEqual(net.nodes["M1"].check_submit(), "NO_QUORUM")
        qc_events = [e for e in net.hosts["M1"].events if e[0] == "QUORUM_CHANGED"]
        self.assertTrue(any(e[1]["can_write"] is False for e in qc_events))

        # Revive M3 -> JOIN -> STATE_SYNC -> ACTIVE -> can_write restored
        net.revive("M3")
        net.nodes["M3"].start(promised_epoch=0, monitor=None)
        net.deliver_all()
        net.step(1.0, steps=1)
        self.assertEqual(net.nodes["M3"].status, STATUS_ACTIVE)
        self.assertTrue(net.nodes["M1"].can_write())

    def test_th4_token_timeout_recovery_and_persist_before_vote(self):
        net = bootstrap_active_cluster(SimNetwork())
        # Give M2 a higher state_version than M4
        s2 = empty_state()
        s2["DEV-01"] = {"status": "BORROWED", "borrowed_by": "M2", "loan_id": "req-99"}
        net.hosts["M2"].state_version = 12
        net.hosts["M2"].state = s2
        net.hosts["M2"].recent_requests = [
            {"request_id": "req-99", "node_id": "M2", "device_id": "DEV-01", "action": "BORROW", "result": "SUCCESS", "loan_id": "req-99"}
        ]
        net.hosts["M4"].tokens_installed.clear()
        net.hosts["M2"].call_log.clear()

        # Advance past TOKEN_TIMEOUT (6s) without calling on_token_received
        net.step(1.0, steps=7)

        self.assertEqual(len(net.hosts["M4"].tokens_installed), 1)
        tok = net.hosts["M4"].tokens_installed[0]
        self.assertEqual(tok["epoch"], 2)
        self.assertEqual(tok["seq"], 0)
        self.assertEqual(tok["state_version"], 12)
        self.assertEqual(tok["state"]["DEV-01"]["loan_id"], "req-99")
        self.assertEqual(tok["recent_requests"][0]["request_id"], "req-99")

        # Verify persist_protocol happened BEFORE sending EPOCH_VOTE on M2
        log = net.hosts["M2"].call_log
        persist_idx = next(i for i, c in enumerate(log) if c[0] == "persist_protocol" and c[1] == 2)
        vote_idx = next(i for i, c in enumerate(log) if c[:2] == ("send", "EPOCH_VOTE"))
        self.assertLess(persist_idx, vote_idx)

    def test_epoch_vote_reject_retries_immediately_with_max_plus_1(self):
        net = bootstrap_active_cluster(SimNetwork())
        net.hosts["M4"].tokens_installed.clear()
        # M2 and M3 already promised epoch 5
        net.nodes["M2"].promised_epoch = 5
        net.nodes["M3"].promised_epoch = 5

        net.nodes["M4"].start_epoch_change("TOKEN_TIMEOUT", net.clock())
        net.deliver_all()

        self.assertEqual(len(net.hosts["M4"].tokens_installed), 1)
        self.assertEqual(net.hosts["M4"].tokens_installed[0]["epoch"], 6)

    def test_epoch_vote_only_2_accepts_creates_no_token(self):
        net = bootstrap_active_cluster(SimNetwork())
        net.hosts["M4"].tokens_installed.clear()
        net.kill("M1")
        net.kill("M2")

        net.nodes["M4"].start_epoch_change("TOKEN_TIMEOUT", net.clock())
        net.deliver_all()
        net.step(1.0, steps=3)

        self.assertEqual(net.hosts["M4"].tokens_installed, [])

    def test_token_lost_valid_stale_busy_and_skipped_monitor(self):
        net = bootstrap_active_cluster(SimNetwork())
        net.hosts["M4"].tokens_installed.clear()

        # Stale TOKEN_LOST -> MESSAGE_DROPPED
        stale = make_message("TOKEN_LOST", "M1", "M4", 0, 99, seq=5, skipped="M2")
        self.assertFalse(net.nodes["M4"].handle_message(stale, net.clock()))
        self.assertTrue(any(k == "MESSAGE_DROPPED" and d["reason"] == "stale_epoch" for k, d in net.hosts["M4"].events))

        # Valid TOKEN_LOST from M1 (skipped=M2) -> M4 recovers immediately without waiting 6s
        net.kill("M2")
        net.nodes["M1"].report_token_lost(seq=5, skipped="M2", now=net.clock())
        net.deliver_all()
        self.assertEqual(len(net.hosts["M4"].tokens_installed), 1)
        self.assertEqual(net.hosts["M4"].tokens_installed[0]["epoch"], 2)

        # Busy §7 proposal ignores duplicate TOKEN_LOST
        net.nodes["M4"]._epoch_proposal = {"new_epoch": 99}
        self.assertFalse(net.nodes["M4"].handle_message(
            make_message("TOKEN_LOST", "M1", "M4", 2, 100, seq=6, skipped="M2"),
            net.clock(),
        ))
        net.nodes["M4"]._epoch_proposal = None

        # skipped == Monitor (M4 dies while M1, M2, M3 are alive) -> election first -> M3 wins -> M3 runs §7
        net2 = bootstrap_active_cluster(SimNetwork())
        net2.hosts["M3"].tokens_installed.clear()
        net2.kill("M4")
        net2.step(1.0, steps=3)
        net2.clock.advance(0.1)  # M1..M3 heartbeats are 0.1s old; M4 is 3.1s (> NODE_DEAD)
        net2.nodes["M1"].report_token_lost(seq=7, skipped="M4", now=net2.clock())
        net2.deliver_all()
        self.assertEqual(net2.nodes["M1"].monitor, "M3")
        self.assertEqual(len(net2.hosts["M3"].tokens_installed), 1)
        self.assertEqual(net2.hosts["M3"].tokens_installed[0]["epoch"], 2)

    def test_th7_holder_crashes_after_ack_recovered_by_token_timeout(self):
        net = bootstrap_active_cluster(SimNetwork())
        net.hosts["M4"].tokens_installed.clear()
        # M2 holds token after ACK, then crashes
        net.kill("M2")
        net.step(1.0, steps=7)

        self.assertEqual(len(net.hosts["M4"].tokens_installed), 1)
        self.assertEqual(net.hosts["M4"].tokens_installed[0]["epoch"], 2)

    def test_th8_monitor_crash_elects_m3_and_concurrent_initiators(self):
        net = bootstrap_active_cluster(SimNetwork())
        net.kill("M4")
        net.step(1.0, steps=4)

        for nid in ("M1", "M2", "M3"):
            self.assertEqual(net.nodes[nid].monitor, "M3")
            self.assertEqual(net.nodes[nid].status, STATUS_ACTIVE)

        # Two concurrent initiators produce same Monitor M3
        net.nodes["M1"]._start_election(net.clock())
        net.nodes["M2"]._start_election(net.clock())
        net.deliver_all()
        for nid in ("M1", "M2", "M3"):
            self.assertEqual(net.nodes[nid].monitor, "M3")

    def test_th8_election_under_quorum_no_coordinator_and_retries(self):
        net = bootstrap_active_cluster(SimNetwork())
        prev_coords = {nid: len([m for m in net.hosts[nid].sent if m["type"] == "COORDINATOR"]) for nid in ("M1", "M2")}
        net.kill("M3")
        net.kill("M4")
        net.step(1.0, steps=4)

        # 2/4 alive -> no Monitor elected, no new COORDINATOR sent
        for nid in ("M1", "M2"):
            self.assertIsNone(net.nodes[nid].monitor)
            coords = [m for m in net.hosts[nid].sent if m["type"] == "COORDINATOR"]
            self.assertEqual(len(coords), prev_coords[nid])

        # Advance another ELECTION_TIMEOUT -> retries ELECTION
        before_count = len([m for m in net.hosts["M1"].sent if m["type"] == "ELECTION"])
        net.step(1.0, steps=4)
        after_count = len([m for m in net.hosts["M1"].sent if m["type"] == "ELECTION"])
        self.assertGreater(after_count, before_count)

    def test_th10_rejoin_syncs_and_reenters_successor_ring(self):
        net = bootstrap_active_cluster(SimNetwork())
        net.kill("M2")
        net.step(1.0, steps=4)
        self.assertEqual(net.nodes["M1"].membership.next_alive_successor("M1", net.clock()), "M3")

        # M2 restarts in SYNCING
        net.revive("M2")
        net.nodes["M2"].start(promised_epoch=0, monitor=None)
        net.deliver_all()

        self.assertEqual(net.nodes["M2"].status, STATUS_ACTIVE)
        self.assertEqual(net.nodes["M2"].monitor, "M4")
        self.assertEqual(net.nodes["M2"].promised_epoch, 1)
        self.assertEqual(net.nodes["M1"].membership.next_alive_successor("M1", net.clock()), "M2")

    def test_th11_freeze_4s_transitions_to_rejoining_then_active(self):
        net = bootstrap_active_cluster(SimNetwork())
        net.freeze("M2", 4.0)
        net.step(1.0, steps=5)  # Advances to t=9, M2 unfreezes and sees >3s tick gap

        self.assertGreaterEqual(net.hosts["M2"].rejoining_count, 1)
        self.assertGreaterEqual(len(net.hosts["M2"].rejoined_calls), 1)
        self.assertEqual(net.nodes["M2"].status, STATUS_ACTIVE)

    def test_higher_epoch_rule_active_vs_exempt_and_syncing(self):
        net = bootstrap_active_cluster(SimNetwork())

        # Exempt messages with higher epoch do NOT trigger REJOINING on ACTIVE node
        self.assertTrue(net.nodes["M2"].check_epoch(make_message("EPOCH_PROPOSE", "M4", "M2", 9, 1, new_epoch=9)))
        self.assertEqual(net.nodes["M2"].status, STATUS_ACTIVE)

        # Non-exempt message with higher epoch triggers REJOINING on ACTIVE node
        self.assertFalse(net.nodes["M2"].check_epoch(make_message("TOKEN", "M1", "M2", 9, 2)))
        self.assertEqual(net.nodes["M2"].status, STATUS_REJOINING)

        # SYNCING node is NOT affected by check_epoch
        net.nodes["M3"].status = STATUS_SYNCING
        self.assertTrue(net.nodes["M3"].check_epoch(make_message("TOKEN", "M1", "M3", 99, 3)))
        self.assertEqual(net.nodes["M3"].status, STATUS_SYNCING)

    def test_th12_partition_3_1_and_2_2(self):
        # 3-1 partition: isolate M4 from {M1, M2, M3}
        net = bootstrap_active_cluster(SimNetwork())
        net.hosts["M3"].tokens_installed.clear()
        net.hosts["M4"].tokens_installed.clear()
        net.isolate("M4", ["M1", "M2", "M3"])

        net.step(1.0, steps=10)
        # Majority {M1, M2, M3} elects M3 and mints token
        self.assertEqual(net.nodes["M3"].monitor, "M3")
        self.assertTrue(net.nodes["M3"].can_write())
        self.assertGreaterEqual(len(net.hosts["M3"].tokens_installed), 1)
        # Isolated M4 cannot write
        self.assertFalse(net.nodes["M4"].can_write())
        self.assertEqual(net.nodes["M4"].check_submit(), "NO_QUORUM")
        self.assertEqual(net.hosts["M4"].tokens_installed, [])

        # 2-2 partition: {M1, M2} vs {M3, M4}
        net2 = bootstrap_active_cluster(SimNetwork())
        net2.hosts["M3"].tokens_installed.clear()
        net2.hosts["M4"].tokens_installed.clear()
        net2.isolate("M1", ["M3", "M4"])
        net2.isolate("M2", ["M3", "M4"])
        net2.step(1.0, steps=10)

        for nid in ("M1", "M2", "M3", "M4"):
            self.assertFalse(net2.nodes[nid].can_write())
            self.assertEqual(net2.nodes[nid].check_submit(), "NO_QUORUM")
        self.assertEqual(net2.hosts["M3"].tokens_installed, [])
        self.assertEqual(net2.hosts["M4"].tokens_installed, [])

    def test_snapshot_fields_and_event_kinds_only_protocol(self):
        net = bootstrap_active_cluster(SimNetwork())
        snap = net.nodes["M2"].snapshot_fields()
        self.assertEqual(set(snap.keys()), {"status", "monitor", "epoch", "members_alive", "can_write", "ring"})
        self.assertEqual(snap["ring"], ["M1", "M2", "M3", "M4"])


class ElectionWithSyncingNodeTests(unittest.TestCase):
    def test_th9_reopen_one_node_restores_quorum(self):
        """TH9: còn 2 máy ACTIVE, mở lại M3 (SYNCING) thì phải bầu được Monitor và ghi lại."""
        net = bootstrap_active_cluster(SimNetwork())
        net.kill("M3")
        net.kill("M4")
        net.step(1.0, steps=5)
        self.assertFalse(net.nodes["M1"].can_write())
        net.revive("M3")
        net.nodes["M3"].start(promised_epoch=net.nodes["M3"].promised_epoch, monitor=None)
        net.step(1.0, steps=6)
        for nid in ("M1", "M2", "M3"):
            self.assertEqual(net.nodes[nid].status, STATUS_ACTIVE)
            self.assertEqual(net.nodes[nid].monitor, "M3")
        self.assertTrue(net.nodes["M1"].can_write())
        self.assertEqual(net.queue, [])

    def test_election_dropped_when_initiator_is_gone(self):
        """ELECTION quay lại node đã có trong ids (initiator đã chết) thì bị bỏ, không chạy vòng mãi."""
        net = bootstrap_active_cluster(SimNetwork())
        m1 = net.nodes["M1"]
        msg = make_message("ELECTION", "M3", "M1", m1.promised_epoch, 99,
                           initiator="M4", ids=["M4", "M1", "M2", "M3"])
        before = len(net.hosts["M1"].sent)
        self.assertFalse(m1.handle_message(msg, net.clock()))
        self.assertEqual(len(net.hosts["M1"].sent), before)


if __name__ == "__main__":
    unittest.main()
