"""Test tích hợp RingNode: 4 node thật nói chuyện qua TCP trên 127.0.0.1.

Timeout rút ngắn 5 lần so với config.json để test chạy nhanh; tỉ lệ giữa các
timeout giữ nguyên (freeze > NODE_DEAD, TOKEN_TIMEOUT > thời gian một vòng...).
"""
import json
import os
import shutil
import socket
import sqlite3
import tempfile
import threading
import time
import unittest
from unittest.mock import patch

from metrics import Metrics
from storage import InvalidStorageInput, Storage, state_hash
from token_ring import RingNode

FAST = {
    "HEARTBEAT_INTERVAL": 0.2,
    "NODE_DEAD": 0.6,
    "TOKEN_PASS_DELAY": 0.1,
    "ACK_TIMEOUT": 0.2,
    "ACK_RETRIES": 2,
    "TOKEN_TIMEOUT": 1.2,
    "VOTE_TIMEOUT": 0.4,
    "ELECTION_TIMEOUT": 0.6,
}
WAIT = 10.0


def free_port():
    s = socket.socket()
    s.bind(("127.0.0.1", 0))
    port = s.getsockname()[1]
    s.close()
    return port


class Cluster:
    def __init__(self, n=4):
        self.dir = tempfile.mkdtemp(prefix="ringtest-")
        self.config = {
            "cluster_id": "test-cluster",
            "nodes": [{"id": f"M{i}", "num": i, "host": "127.0.0.1", "port": free_port()}
                      for i in range(1, n + 1)],
            "timeouts": dict(FAST),
        }
        self.events = []
        self.lock = threading.Lock()
        self.nodes = {}
        self.observer = None

    def on_event(self, node_id):
        def handler(kind, data):
            with self.lock:
                self.events.append((node_id, kind, data))
                if self.observer is not None:
                    self.observer(kind, data)
        return handler

    def db(self, nid):
        return os.path.join(self.dir, f"{nid}.db")

    def start(self, nid):
        node = RingNode(nid, self.config, self.on_event(nid), db_path=self.db(nid))
        node.start()
        self.nodes[nid] = node
        return node

    def start_all(self):
        for n in self.config["nodes"]:
            self.start(n["id"])

    def stop(self, nid):
        node = self.nodes.pop(nid)
        node.stop()

    def close(self):
        for node in list(self.nodes.values()):
            node.stop()
        self.nodes.clear()
        shutil.rmtree(self.dir, ignore_errors=True)

    def snaps(self):
        return {nid: node.snapshot() for nid, node in self.nodes.items()}

    def wait(self, cond, timeout=WAIT, msg="hết thời gian chờ"):
        end = time.monotonic() + timeout
        while time.monotonic() < end:
            if cond(self.snaps()):
                return
            time.sleep(0.05)
        raise AssertionError(f"{msg}: {self.snaps()}")

    def wait_ready(self, ids=None, writable=True, *, timeout=WAIT):
        ids = ids or list(self.nodes)

        def ok(s):
            return all(s[i]["status"] == "ACTIVE" and (s[i]["can_write"] or not writable)
                       and s[i]["monitor"] is not None for i in ids) \
                and len({s[i]["monitor"] for i in ids}) == 1
        self.wait(ok, timeout=timeout, msg="vòng chưa sẵn sàng")

    def wait_converged(self, ids=None):
        ids = ids or list(self.nodes)
        self.wait(lambda s: len({(s[i]["state_version"], str(sorted(s[i]["state"].items()))) for i in ids}) == 1,
                  msg="bản sao chưa khớp")

    def submit(self, nid, device, action, request_id=None):
        return self.nodes[nid].submit(device, action, request_id).result(timeout=WAIT)

    def dropped(self, reason, nid=None):
        with self.lock:
            return [d for (n, k, d) in self.events
                    if k == "MESSAGE_DROPPED" and d["reason"] == reason and (nid is None or n == nid)]


class RingNodeTests(unittest.TestCase):
    def setUp(self):
        self.c = Cluster()

    def tearDown(self):
        self.c.close()

    def start_ring(self):
        self.c.start_all()
        self.c.wait_ready()

    # --- Hồi 1: vận hành bình thường -----------------------------------

    def test_th1_cold_start_and_token_circulates(self):
        self.start_ring()
        s = self.c.snaps()
        self.assertEqual({x["monitor"] for x in s.values()}, {"M4"})   # bầu cử vòng: num lớn nhất
        self.assertEqual({x["epoch"] for x in s.values()}, {1})
        seq0 = {nid: x["max_seq_seen"] for nid, x in s.items()}
        self.c.wait(lambda s: all(s[n]["max_seq_seen"] >= seq0[n] + 4 for n in s), msg="token không chạy vòng")
        holders = sum(1 for x in self.c.snaps().values() if x["has_token"])
        self.assertLessEqual(holders, 1)   # không bao giờ 2 node cùng giữ token

    def test_th2_borrow_return_and_replicas_match(self):
        self.start_ring()
        r = self.c.submit("M2", "DEV-01", "BORROW")
        self.assertEqual(r["result"], "SUCCESS")
        self.assertTrue(r["request_id"])
        self.c.wait_converged()
        for x in self.c.snaps().values():
            self.assertEqual(x["state"]["DEV-01"],
                             {"status": "BORROWED", "borrowed_by": "M2", "loan_id": r["request_id"]})
        self.assertEqual(self.c.submit("M3", "DEV-01", "RETURN")["result"], "NOT_BORROWER")
        self.assertEqual(self.c.submit("M3", "DEV-09", "BORROW")["result"], "NOT_FOUND")
        self.assertEqual(self.c.submit("M2", "DEV-01", "RETURN")["result"], "SUCCESS")
        self.c.wait_converged()
        s = self.c.snaps()
        self.assertEqual(s["M1"]["state"]["DEV-01"]["status"], "AVAILABLE")
        self.assertEqual(s["M1"]["state_version"], 2)

    def test_th2_sqlite_replicas_have_same_hash(self):
        self.start_ring()
        self.assertEqual(self.c.submit("M1", "DEV-02", "BORROW")["result"], "SUCCESS")
        self.c.wait_converged()
        self.c.close_nodes = list(self.c.nodes)
        for nid in list(self.c.nodes):
            self.c.stop(nid)
        hashes = set()
        for nid in ("M1", "M2", "M3", "M4"):
            with Storage(self.c.db(nid), "test-cluster") as st:
                data = st.load()
                self.assertEqual(data["state"]["DEV-02"]["borrowed_by"], "M1")
                self.assertGreaterEqual(data["promised_epoch"], 1)
                hashes.add(state_hash(data["state"]))
        self.assertEqual(len(hashes), 1)

    def test_th3_concurrent_borrow_only_one_wins(self):
        self.start_ring()
        futs = [self.c.nodes[f"M{i}"].submit("DEV-01", "BORROW") for i in range(1, 5)]
        results = sorted(f.result(timeout=WAIT)["result"] for f in futs)
        self.assertEqual(results, ["ALREADY_BORROWED"] * 3 + ["SUCCESS"])
        self.c.wait_converged()

    def test_same_request_id_is_written_once(self):
        self.start_ring()
        f1 = self.c.nodes["M1"].submit("DEV-03", "BORROW", "req-fixed01")
        f2 = self.c.nodes["M1"].submit("DEV-03", "BORROW", "req-fixed01")
        self.assertEqual(f1.result(timeout=WAIT), f2.result(timeout=WAIT))
        self.assertEqual(f1.result()["result"], "SUCCESS")
        again = self.c.submit("M1", "DEV-03", "BORROW", "req-fixed01")   # gửi lại sau khi đã xong
        self.assertEqual(again["result"], "SUCCESS")
        self.c.wait_converged()
        self.assertEqual(self.c.snaps()["M2"]["state_version"], 1)

    # --- Hồi 2: sự cố ----------------------------------------------------

    def test_th4_drop_token_monitor_regenerates(self):
        self.start_ring()
        self.c.nodes["M2"].drop_token()
        self.c.wait(lambda s: all(x["epoch"] >= 2 for x in s.values()), msg="không đổi epoch")
        self.c.wait_ready()
        self.assertTrue(self.c.dropped("drop_token", "M2"))
        self.assertEqual(self.c.submit("M3", "DEV-01", "BORROW")["result"], "SUCCESS")

    def test_th5_old_token_is_discarded_after_epoch_change(self):
        self.start_ring()
        self.c.wait(lambda s: s["M1"]["max_seq_seen"] >= 2, msg="M1 chưa giữ token")
        self.c.nodes["M3"].drop_token()
        self.c.wait(lambda s: all(x["epoch"] >= 2 for x in s.values()), msg="không đổi epoch")
        self.c.wait_ready()
        self.c.nodes["M1"].resend_old_token()   # token epoch 1 trễ mạng
        self.c.wait(lambda s: bool(self.c.dropped("stale_epoch", "M2")), msg="token cũ không bị hủy")
        self.assertEqual(self.c.submit("M2", "DEV-01", "BORROW")["result"], "SUCCESS")

    def test_th6_idle_node_down_ring_bypasses_it(self):
        self.start_ring()
        self.c.stop("M2")
        self.c.wait(lambda s: all("M2" not in x["members_alive"] for x in s.values()))
        self.assertEqual(self.c.submit("M3", "DEV-01", "BORROW")["result"], "SUCCESS")
        self.assertEqual(self.c.submit("M1", "DEV-02", "BORROW")["result"], "SUCCESS")
        self.c.wait_converged()

    def test_th7_holder_crashes_token_recovered(self):
        self.start_ring()
        self.c.nodes["M2"].crash_on_next_token(True)
        self.c.wait(lambda s: s["M2"]["status"] == "CRASHED", msg="M2 không sập")
        self.c.wait(lambda s: all(s[n]["epoch"] >= 2 for n in ("M1", "M3", "M4")), msg="không tạo lại token")
        self.c.wait_ready(["M1", "M3", "M4"])
        self.assertEqual(self.c.submit("M4", "DEV-01", "BORROW")["result"], "SUCCESS")

    def test_th7_resubmit_after_restart_without_ack_does_not_write_again(self):
        self.start_ring()
        request_id = "req-th7-replay"
        receiver = self.c.nodes["M3"]
        durable_on_receiver = threading.Event()
        release_receiver = threading.Event()
        send_ack = receiver._send_ack

        def lose_ack(token):
            if token["from"] == "M2" and any(
                request["request_id"] == request_id for request in token["recent_requests"]
            ):
                durable_on_receiver.set()
                release_receiver.wait(WAIT)
                return
            send_ack(token)

        with patch.object(receiver, "_send_ack", side_effect=lose_ack):
            pending = self.c.nodes["M2"].submit("DEV-01", "BORROW", request_id)
            try:
                self.assertTrue(durable_on_receiver.wait(WAIT), "M3 chưa lưu token chứa yêu cầu")
                with Storage(self.c.db("M3"), "test-cluster") as storage:
                    saved = storage.load()
                self.assertEqual(saved["state_version"], 1)
                self.assertEqual([r["request_id"] for r in saved["request_results"]], [request_id])
                self.assertFalse(pending.done())
                self.c.stop("M2")
                self.assertTrue(pending.cancelled())
            finally:
                release_receiver.set()

        self.c.wait(lambda s: all(x["state_version"] == 1 for x in s.values()))
        self.c.start("M2")
        self.c.wait_ready()
        self.assertEqual(self.c.submit("M2", "DEV-01", "BORROW", request_id),
                         {"request_id": request_id, "result": "SUCCESS"})
        self.c.wait_converged()
        for nid in self.c.nodes:
            with Storage(self.c.db(nid), "test-cluster") as storage:
                saved = storage.load()
            self.assertEqual(saved["state_version"], 1)
            self.assertEqual([r["request_id"] for r in saved["request_results"]], [request_id])

    def test_th7_resubmit_reapplies_a_write_that_never_reached_a_peer(self):
        self.start_ring()
        origin = self.c.nodes["M2"]
        request_id = "req-th7-local-only"
        attempted_send = threading.Event()
        send = origin.send

        def lose_written_token(message):
            if message["type"] == "TOKEN" and any(
                request["request_id"] == request_id for request in message["recent_requests"]
            ):
                attempted_send.set()
                return
            send(message)

        with patch.object(origin, "send", side_effect=lose_written_token):
            pending = origin.submit("DEV-01", "BORROW", request_id)
            self.assertTrue(attempted_send.wait(WAIT))
            self.c.stop("M2")
            self.assertTrue(pending.cancelled())
        with Storage(self.c.db("M2"), "test-cluster") as storage:
            saved = storage.load()
        self.assertEqual(saved["state_version"], 1)
        self.assertEqual([r["request_id"] for r in saved["request_results"]], [request_id])

        self.c.wait(lambda s: all(x["epoch"] >= 2 and x["max_seq_seen"] >= 0 for x in s.values()))
        self.c.wait_ready()
        self.assertEqual({x["state_version"] for x in self.c.snaps().values()}, {0})
        self.c.start("M2")
        self.c.wait_ready()
        self.c.wait_converged()
        with Storage(self.c.db("M2"), "test-cluster") as storage:
            saved = storage.load()
        self.assertEqual((saved["state_version"], saved["request_results"]), (0, []))

        self.assertEqual(self.c.submit("M2", "DEV-01", "BORROW", request_id)["result"], "SUCCESS")
        self.c.wait_converged()
        self.assertEqual({x["state_version"] for x in self.c.snaps().values()}, {1})
        with Storage(self.c.db("M2"), "test-cluster") as storage:
            saved = storage.load()
        self.assertEqual(saved["state"]["DEV-01"]["loan_id"], request_id)
        self.assertEqual([r["request_id"] for r in saved["request_results"]], [request_id])

    def test_local_state_validation_failure_stops_node_cleanly(self):
        self.start_ring()
        origin = self.c.nodes["M2"]
        request_id = "req-local-state-error"
        save_state = origin.storage.save_state

        def reject_local_write(state, version, epoch, monitor, seq, *, recent_requests=None):
            if any(row["request_id"] == request_id for row in recent_requests or ()):
                raise InvalidStorageInput("test: snapshot cục bộ bị từ chối")
            return save_state(state, version, epoch, monitor, seq, recent_requests=recent_requests)

        with patch.object(origin.storage, "save_state", side_effect=reject_local_write):
            pending = origin.submit("DEV-01", "BORROW", request_id)
            self.c.wait(lambda s: s["M2"]["status"] == "CRASHED", msg="M2 chưa báo lỗi state")
            origin.worker.join(WAIT)

        self.assertFalse(origin.worker.is_alive())
        self.assertFalse(origin.running)
        self.assertTrue(pending.cancelled())
        snap = origin.snapshot()
        self.assertFalse(snap["can_write"])
        self.assertFalse(snap["has_token"])
        with self.c.lock:
            self.assertTrue(any(
                node_id == "M2" and kind == "ROLE_CHANGED" and event.get("reason") == "local_state_error"
                for node_id, kind, event in self.c.events
            ))
        with Storage(self.c.db("M2"), "test-cluster") as storage:
            saved = storage.load()
        self.assertEqual((saved["state_version"], saved["request_results"]), (0, []))
        self.assertEqual(saved["state"]["DEV-01"]["status"], "AVAILABLE")

    def test_storage_failure_cancels_submission_waiting_in_inbox(self):
        self.start_ring()
        origin = self.c.nodes["M2"]
        writing = threading.Event()
        release_write = threading.Event()
        save_state = origin.storage.save_state

        def fail_local_write(*args, recent_requests=None):
            if any(row["request_id"] == "req-write-fails" for row in recent_requests or ()):
                writing.set()
                release_write.wait(WAIT)
                raise sqlite3.OperationalError("test: local storage unavailable")
            return save_state(*args, recent_requests=recent_requests)

        with patch.object(origin.storage, "save_state", side_effect=fail_local_write):
            pending = origin.submit("DEV-01", "BORROW", "req-write-fails")
            try:
                self.assertTrue(writing.wait(WAIT), "M2 chưa bắt đầu ghi yêu cầu đầu tiên")
                waiting = origin.submit("DEV-02", "BORROW", "req-waiting-in-inbox")
                self.assertFalse(waiting.done())
            finally:
                release_write.set()
            origin.worker.join(WAIT)

        self.assertFalse(origin.worker.is_alive())
        self.assertEqual(origin.snapshot()["status"], "CRASHED")
        self.assertTrue(pending.cancelled())
        self.assertTrue(waiting.cancelled())

    def test_storage_failure_rejects_submit_in_crash_callback_and_after_stop(self):
        self.start_ring()
        origin = self.c.nodes["M2"]
        callback_futures = []

        def submit_during_crash(kind, event):
            if kind == "ROLE_CHANGED" and event["node_id"] == "M2" and event["status"] == "CRASHED":
                callback_futures.append(origin.submit("DEV-01", "BORROW", "req-during-crash"))

        self.c.observer = submit_during_crash
        with patch.object(origin.storage, "save_state", side_effect=sqlite3.OperationalError("test: storage unavailable")):
            self.c.wait(lambda s: s["M2"]["status"] == "CRASHED", msg="M2 chưa báo lỗi SQLite")
            origin.worker.join(WAIT)

        self.assertFalse(origin.worker.is_alive())
        self.assertEqual(len(callback_futures), 1)
        after_stop = origin.submit("DEV-01", "BORROW", "req-after-stop")
        for request_id, future in (("req-during-crash", callback_futures[0]), ("req-after-stop", after_stop)):
            with self.subTest(request_id=request_id):
                self.assertTrue(future.done())
                self.assertEqual(future.result(), {"request_id": request_id, "result": "NO_QUORUM"})

    def test_token_write_failure_stops_receiver_without_acknowledging(self):
        self.start_ring()
        receiver = self.c.nodes["M3"]
        request_id = "req-token-write-error"
        save_state = receiver.storage.save_state

        def reject_received_token(state, version, epoch, monitor, seq, *, recent_requests=None):
            if any(row["request_id"] == request_id for row in recent_requests or ()):
                raise ValueError("test: không lưu được snapshot từ token")
            return save_state(state, version, epoch, monitor, seq, recent_requests=recent_requests)

        with (patch.object(receiver.storage, "save_state", side_effect=reject_received_token),
              patch.object(receiver, "_send_ack", wraps=receiver._send_ack) as send_ack):
            self.c.nodes["M2"].submit("DEV-01", "BORROW", request_id)
            self.c.wait(lambda s: s["M3"]["status"] == "CRASHED", msg="M3 chưa báo lỗi ghi token")
            receiver.worker.join(WAIT)

        self.assertFalse(receiver.worker.is_alive())
        self.assertFalse(receiver.snapshot()["can_write"])
        for ack in send_ack.call_args_list:
            self.assertNotIn(request_id, [row["request_id"] for row in ack.args[0]["recent_requests"]])
        with self.c.lock:
            self.assertTrue(any(
                node_id == "M3" and kind == "ROLE_CHANGED" and event.get("reason") == "storage_error"
                for node_id, kind, event in self.c.events
            ))
        with Storage(self.c.db("M3"), "test-cluster") as storage:
            saved = storage.load()
        self.assertEqual((saved["state_version"], saved["request_results"]), (0, []))

    def test_th14_lost_ack_resends_same_seq(self):
        self.start_ring()
        self.c.nodes["M3"].drop_next("TOKEN_ACK")
        self.c.wait(lambda s: bool(self.c.dropped("duplicate_seq", "M3")), msg="không gửi lại token")
        self.assertEqual(self.c.snaps()["M3"]["epoch"], 1)   # không phải đổi epoch
        self.assertEqual(self.c.submit("M3", "DEV-01", "BORROW")["result"], "SUCCESS")

    # --- Hồi 3: hồi phục và phân mảnh ------------------------------------

    def test_th8_monitor_down_ring_election(self):
        self.start_ring()
        self.c.stop("M4")
        self.c.wait(lambda s: all(x["monitor"] == "M3" for x in s.values()), msg="không bầu M3")
        self.c.wait_ready()
        self.assertEqual(self.c.submit("M1", "DEV-01", "BORROW")["result"], "SUCCESS")

    def test_th9_two_nodes_down_no_quorum(self):
        self.start_ring()
        self.c.stop("M3")
        self.c.stop("M4")
        survivors = {"M1", "M2"}
        self.c.wait(lambda s: all(
            set(s[n]["members_alive"]) == survivors and not s[n]["can_write"] for n in survivors
        ), msg="hai node còn lại chưa cùng xác nhận mất quorum")
        self.assertEqual(self.c.submit("M1", "DEV-01", "BORROW")["result"], "NO_QUORUM")
        self.c.start("M3")   # mở lại 1 máy thì ghi trở lại
        self.c.wait_ready(timeout=2 * WAIT)
        self.assertEqual(self.c.submit("M1", "DEV-01", "BORROW")["result"], "SUCCESS")
        self.c.wait(lambda s: all(x["state_version"] == 1 for x in s.values()),
                    msg="bản sao chưa nhận lần mượn sau khi khôi phục quorum")

    def test_th10_restarted_node_rejoins_with_latest_state(self):
        self.start_ring()
        self.c.stop("M2")
        self.c.wait(lambda s: all("M2" not in x["members_alive"] for x in s.values()))
        self.assertEqual(self.c.submit("M1", "DEV-01", "BORROW")["result"], "SUCCESS")
        self.c.start("M2")
        self.c.wait_ready()
        self.c.wait_converged()
        self.assertEqual(self.c.snaps()["M2"]["state"]["DEV-01"]["borrowed_by"], "M1")
        self.c.wait(lambda s: s["M2"]["max_seq_seen"] >= 1, msg="M2 không nhận lại token")

    def test_th10_state_sync_is_durable_before_restarted_node_becomes_active(self):
        self.start_ring()
        self.c.stop("M2")
        self.c.wait(lambda s: all("M2" not in x["members_alive"] for x in s.values()))
        result = self.c.submit("M1", "DEV-01", "BORROW")
        self.assertEqual(result["result"], "SUCCESS")
        self.c.wait_converged()
        with Storage(self.c.db("M2"), "test-cluster") as storage:
            self.assertEqual(storage.load()["state_version"], 0)

        saved_on_active = []

        def observer(kind, data):
            if kind == "ROLE_CHANGED" and data["node_id"] == "M2" and data["status"] == "ACTIVE":
                with Storage(self.c.db("M2"), "test-cluster") as storage:
                    saved_on_active.append(storage.load())

        self.c.observer = observer
        self.c.start("M2")
        self.c.wait_ready()
        self.c.wait_converged()
        self.assertTrue(saved_on_active)
        synced = saved_on_active[0]
        self.assertEqual(synced["last_seq"], -1)
        self.assertEqual(synced["state_version"], 1)
        self.assertEqual(synced["state"], self.c.snaps()["M1"]["state"])
        self.assertEqual([r["request_id"] for r in synced["request_results"]], [result["request_id"]])

    def test_observer_exports_metrics_from_four_real_nodes(self):
        metrics = Metrics(member_count=4)
        self.c.observer = metrics.on_event
        self.start_ring()
        self.c.wait(lambda _: bool(metrics.report()["token_round_seconds"]))
        request = self.c.submit("M2", "DEV-01", "BORROW")
        self.assertEqual(request["result"], "SUCCESS")
        self.assertEqual(self.c.submit("M2", "DEV-01", "BORROW", request["request_id"]), request)
        report = json.loads(json.dumps(metrics.report()))
        self.assertEqual(report["hops"]["theoretical_n_over_2"], 2)
        self.assertEqual(len(report["hops"]["samples"]), 1)
        self.assertEqual(len(report["wait_seconds"]), 1)
        self.assertGreaterEqual(report["wait_seconds"][0], 0)
        self.assertGreater(report["token_round_seconds"][0], 0)
        self.assertEqual(len(report["messages_per_cs"]), 1)
        self.assertEqual(len(report["heartbeats_per_cs"]), 1)
        with self.c.lock:
            events = list(self.c.events)
        after_submit = False
        token_messages = heartbeat_messages = 0
        for _, kind, data in events:
            if kind == "REQUEST_QUEUED" and data["request_id"] == request["request_id"]:
                after_submit = True
            elif kind == "REQUEST_ENTER_CS" and data["request_id"] == request["request_id"]:
                break
            elif after_submit and kind == "MESSAGE_SENT":
                token_messages += data["type"] in ("TOKEN", "TOKEN_ACK")
                heartbeat_messages += data["type"] == "HEARTBEAT"
        self.assertEqual(report["messages_per_cs"], [token_messages])
        self.assertEqual(report["heartbeats_per_cs"], [heartbeat_messages])

    def test_th11_frozen_node_rejoins(self):
        self.start_ring()
        self.c.nodes["M2"].freeze(1.0)   # > NODE_DEAD 0.6
        self.c.wait(lambda s: s["M2"]["frozen"])
        self.c.wait(lambda s: not s["M2"]["frozen"])
        self.c.wait_ready()
        self.assertEqual(self.c.submit("M2", "DEV-01", "BORROW")["result"], "SUCCESS")

    def test_th12_partition_2_2_blocks_both_sides(self):
        self.start_ring()
        for a, b in (("M1", ["M3", "M4"]), ("M2", ["M3", "M4"]), ("M3", ["M1", "M2"]), ("M4", ["M1", "M2"])):
            self.c.nodes[a].isolate(b)
        self.c.wait(lambda s: not any(x["can_write"] for x in s.values()), msg="vẫn còn bên ghi được")
        self.assertEqual(self.c.submit("M1", "DEV-01", "BORROW")["result"], "NO_QUORUM")
        self.assertEqual(self.c.submit("M4", "DEV-01", "BORROW")["result"], "NO_QUORUM")

    def test_th12_partition_3_1_majority_keeps_writing(self):
        self.start_ring()
        self.c.nodes["M1"].isolate(["M2", "M3", "M4"])
        for n in ("M2", "M3", "M4"):
            self.c.nodes[n].isolate(["M1"])
        self.c.wait(lambda s: not s["M1"]["can_write"])
        # Đợi nhóm đa số ổn định (có thể đang đổi epoch/bầu Monitor) rồi mới ghi; tránh flaky.
        self.c.wait_ready(["M2", "M3", "M4"])
        self.assertEqual(self.c.submit("M1", "DEV-01", "BORROW")["result"], "NO_QUORUM")
        self.assertEqual(self.c.submit("M2", "DEV-01", "BORROW")["result"], "SUCCESS")
        # TH13: bỏ cô lập, M1 vào lại vòng và nhận state mới
        for n in self.c.nodes.values():
            n.isolate([])
        self.c.wait_ready()
        self.c.wait_converged()
        self.assertEqual(self.c.snaps()["M1"]["state"]["DEV-01"]["borrowed_by"], "M2")


class ChaosHookTests(unittest.TestCase):
    """Sprint 2: TH5, TH14 và 6 chaos hook của PROTOCOL mục 11, chạy qua TCP thật."""

    def setUp(self):
        self.c = Cluster()
        self.c.start_all()
        self.c.wait_ready()

    def tearDown(self):
        self.c.close()

    def sent(self, msg_type, nid=None):
        with self.c.lock:
            return [d for (n, k, d) in self.c.events
                    if k == "MESSAGE_SENT" and d["type"] == msg_type and (nid is None or n == nid)]

    def tokens_dropped(self, reason, nid, seq):
        return [d for d in self.c.dropped(reason, nid) if d["message"].get("seq") == seq]

    def stale_token_scenario(self):
        """M1 giữ token epoch 1, M3 hủy token để đổi epoch; trả về (state_version, epoch) sau khi vòng ổn định."""
        self.c.wait(lambda s: s["M1"]["max_seq_seen"] >= 2, msg="M1 chưa giữ token")
        self.c.nodes["M3"].drop_token()
        self.c.wait(lambda s: all(x["epoch"] >= 2 for x in s.values()), msg="không đổi epoch")
        self.c.wait_ready()

    # --- TH5 ---------------------------------------------------------------

    def test_th5_stale_token_dropped_and_state_unchanged(self):
        self.assertEqual(self.c.submit("M2", "DEV-01", "BORROW")["result"], "SUCCESS")
        self.c.wait_converged()
        self.stale_token_scenario()
        self.c.wait_converged()
        before = {n: (s["state_version"], s["state"], s["epoch"]) for n, s in self.c.snaps().items()}
        self.c.nodes["M1"].resend_old_token()
        self.c.wait(lambda s: bool(self.c.dropped("stale_epoch", "M2")), msg="token cũ không bị hủy")
        drop = self.c.dropped("stale_epoch", "M2")[0]
        self.assertEqual(drop["message"]["type"], "TOKEN")
        self.assertLess(drop["message"]["epoch"], before["M2"][2])
        time.sleep(0.5)
        self.c.wait_converged()
        after = {n: (s["state_version"], s["state"], s["epoch"]) for n, s in self.c.snaps().items()}
        self.assertEqual({n: v[:2] for n, v in before.items()}, {n: v[:2] for n, v in after.items()})
        self.assertEqual({v[2] for v in after.values()}, {before["M1"][2]})   # epoch không bị kéo lùi

    # --- TH14 --------------------------------------------------------------

    def test_th14_lost_ack_duplicate_dropped_but_acked_and_written_once(self):
        self.c.nodes["M3"].drop_next("TOKEN_ACK")
        self.c.wait(lambda s: bool(self.c.dropped("duplicate_seq", "M3")), msg="không gửi lại token")
        dup = self.c.dropped("duplicate_seq", "M3")[0]["message"]
        # ACK đầu bị bỏ (không có MESSAGE_SENT); token trùng vẫn được ACK lại cùng seq
        lost_ack = self.c.dropped("drop_next", "M3")[0]["message"]
        self.assertEqual((lost_ack["type"], lost_ack["seq"]), ("TOKEN_ACK", dup["seq"]))
        self.c.wait(lambda s: any(a["seq"] == dup["seq"] for a in self.sent("TOKEN_ACK", "M3")),
                    msg="token trùng không được ACK lại")
        self.assertFalse(self.sent("TOKEN_LOST"), "node còn heartbeat không được phát TOKEN_LOST")
        self.assertEqual({s["epoch"] for s in self.c.snaps().values()}, {1})
        # một request_id chỉ ghi một lần dù token đi vòng nhiều lần
        rid = "req-th14-once"
        self.assertEqual(self.c.submit("M3", "DEV-02", "BORROW", rid)["result"], "SUCCESS")
        self.assertEqual(self.c.submit("M3", "DEV-02", "BORROW", rid)["result"], "SUCCESS")
        self.c.wait_converged()
        self.assertEqual({s["state_version"] for s in self.c.snaps().values()}, {1})

    def test_th14_lost_token_resends_same_seq_without_token_lost(self):
        self.c.nodes["M3"].drop_next("TOKEN")
        self.c.wait(lambda s: bool(self.c.dropped("drop_next", "M3")), msg="M3 chưa bỏ TOKEN")
        lost = self.c.dropped("drop_next", "M3")[0]["message"]
        self.assertEqual(lost["type"], "TOKEN")
        # token cùng seq được gửi lại và tới M4 đúng một lần (không phải duplicate_seq)
        self.c.wait(lambda s: len([t for t in self.sent("TOKEN", "M3") if t["seq"] == lost["seq"]]) >= 1,
                    msg="không gửi lại cùng seq")
        self.c.wait(lambda s: s["M4"]["max_seq_seen"] >= lost["seq"], msg="M4 không nhận token gửi lại")
        self.assertFalse(self.tokens_dropped("duplicate_seq", "M4", lost["seq"]))
        self.assertFalse(self.sent("TOKEN_LOST"), "node nhận còn heartbeat không được phát TOKEN_LOST")
        self.assertEqual({s["epoch"] for s in self.c.snaps().values()}, {1})
        self.assertEqual(self.c.submit("M2", "DEV-01", "BORROW")["result"], "SUCCESS")

    # --- 6 hook mục 11: tác dụng + MESSAGE_DROPPED với đúng lý do -----------

    def test_hook_drop_token_when_not_holding_drops_next_token(self):
        self.c.nodes["M2"].drop_token()
        self.c.wait(lambda s: bool(self.c.dropped("drop_token", "M2")), msg="không hủy token")
        self.assertEqual(self.c.dropped("drop_token", "M2")[0]["message"]["type"], "TOKEN")
        self.c.wait(lambda s: all(x["epoch"] >= 2 for x in s.values()), msg="Monitor không tạo lại token")

    def test_hook_drop_token_when_holding_drops_immediately(self):
        """Gọi hook lúc M2 vừa giữ token (hoặc ngay sau đó): token bị hủy, có MESSAGE_DROPPED drop_token."""
        n = self.c.nodes["M2"]
        self.c.wait(lambda s: s["M2"]["has_token"], msg="M2 chưa giữ token")
        n.drop_token()
        self.c.wait(lambda s: bool(self.c.dropped("drop_token", "M2")), msg="không hủy token")
        self.assertEqual(self.c.dropped("drop_token", "M2")[0]["message"]["type"], "TOKEN")

    def test_hook_resend_old_token_is_dropped_as_stale(self):
        self.stale_token_scenario()
        self.c.nodes["M1"].resend_old_token()
        self.c.wait(lambda s: bool(self.c.dropped("stale_epoch")), msg="token cũ không bị hủy")
        self.assertEqual(self.c.dropped("stale_epoch")[0]["message"]["type"], "TOKEN")

    def test_hook_resend_old_token_without_copy_reports_no_old_token(self):
        fresh = Cluster()
        try:
            node = RingNode("M1", fresh.config, fresh.on_event("M1"), db_path=fresh.db("M1"))
            node.start()
            fresh.nodes["M1"] = node
            node.resend_old_token()
            fresh.wait(lambda s: bool(fresh.dropped("no_old_token", "M1")), msg="thiếu MESSAGE_DROPPED no_old_token")
        finally:
            fresh.close()

    def test_hook_crash_on_next_token_stops_node(self):
        self.c.nodes["M2"].crash_on_next_token(True)
        self.c.wait(lambda s: s["M2"]["status"] == "CRASHED", msg="M2 không sập")
        self.assertTrue(self.c.dropped("crashed", "M2"))
        self.assertEqual(self.c.dropped("crashed", "M2")[0]["message"]["type"], "TOKEN")
        with self.c.lock:
            crashed_events = [d for (n, k, d) in self.c.events
                              if n == "M2" and k == "ROLE_CHANGED" and d.get("status") == "CRASHED"]
        self.assertTrue(crashed_events, "thiếu ROLE_CHANGED CRASHED")

    def test_hook_crash_on_next_token_false_turns_mode_off(self):
        n = self.c.nodes["M2"]
        n.crash_on_next_token(True)
        n.crash_on_next_token(False)
        time.sleep(1.0)   # > một vòng token
        self.assertNotEqual(self.c.snaps()["M2"]["status"], "CRASHED")
        self.assertFalse(self.c.dropped("crashed", "M2"))

    def test_hook_freeze_drops_incoming_as_frozen(self):
        self.c.nodes["M2"].freeze(1.0)
        self.c.wait(lambda s: s["M2"]["frozen"])
        self.c.wait(lambda s: bool(self.c.dropped("frozen", "M2")), msg="không có MESSAGE_DROPPED frozen")
        self.assertTrue(self.c.dropped("frozen", "M2"))
        self.c.wait(lambda s: not s["M2"]["frozen"])
        self.c.wait_ready()

    def test_hook_isolate_drops_both_directions_and_clears(self):
        self.c.nodes["M1"].isolate(["M2"])
        self.c.wait(lambda s: bool(self.c.dropped("isolated", "M1")), msg="không có MESSAGE_DROPPED isolated")
        dropped = self.c.dropped("isolated", "M1")
        self.assertTrue(all("M2" in (d["message"].get("from"), d["message"].get("to")) for d in dropped))
        self.assertEqual(self.c.snaps()["M1"]["isolated"], ["M2"])
        self.c.nodes["M1"].isolate([])
        self.c.wait(lambda s: s["M1"]["isolated"] == [], msg="không bỏ cô lập")

    def test_hook_drop_next_rejects_other_types_and_drops_one_message(self):
        with self.assertRaises(ValueError):
            self.c.nodes["M1"].drop_next("HEARTBEAT")
        self.c.nodes["M4"].drop_next("TOKEN_ACK")
        self.c.wait(lambda s: bool(self.c.dropped("drop_next", "M4")), msg="không bỏ TOKEN_ACK")
        time.sleep(0.8)
        self.assertEqual(len(self.c.dropped("drop_next", "M4")), 1, "drop_next chỉ bỏ đúng một message")


if __name__ == "__main__":
    unittest.main()
