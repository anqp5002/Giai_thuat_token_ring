"""Test tích hợp RingNode: 4 node thật nói chuyện qua TCP trên 127.0.0.1.

Timeout rút ngắn 5 lần so với config.json để test chạy nhanh; tỉ lệ giữa các
timeout giữ nguyên (freeze > NODE_DEAD, TOKEN_TIMEOUT > thời gian một vòng...).
"""
import os
import shutil
import socket
import tempfile
import threading
import time
import unittest

from storage import Storage, state_hash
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

    def on_event(self, node_id):
        def handler(kind, data):
            with self.lock:
                self.events.append((node_id, kind, data))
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

    def wait_ready(self, ids=None, writable=True):
        ids = ids or list(self.nodes)

        def ok(s):
            return all(s[i]["status"] == "ACTIVE" and (s[i]["can_write"] or not writable)
                       and s[i]["monitor"] is not None for i in ids) \
                and len({s[i]["monitor"] for i in ids}) == 1
        self.wait(ok, msg="vòng chưa sẵn sàng")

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
        self.c.wait(lambda s: not s["M1"]["can_write"] and not s["M2"]["can_write"])
        self.assertEqual(self.c.submit("M1", "DEV-01", "BORROW")["result"], "NO_QUORUM")
        self.c.start("M3")   # mở lại 1 máy thì ghi trở lại
        self.c.wait_ready()
        self.assertEqual(self.c.submit("M1", "DEV-01", "BORROW")["result"], "SUCCESS")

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
        self.assertEqual(self.c.submit("M1", "DEV-01", "BORROW")["result"], "NO_QUORUM")
        self.assertEqual(self.c.submit("M2", "DEV-01", "BORROW")["result"], "SUCCESS")
        # TH13: bỏ cô lập, M1 vào lại vòng và nhận state mới
        for n in self.c.nodes.values():
            n.isolate([])
        self.c.wait_ready()
        self.c.wait_converged()
        self.assertEqual(self.c.snaps()["M1"]["state"]["DEV-01"]["borrowed_by"], "M2")

    def test_th13_heal_partition_old_monitor_rejoins_and_syncs(self):
        self.start_ring()
        # Cô lập M4 (Monitor hiện tại) thành phân mảnh 3-1
        self.c.nodes["M4"].isolate(["M1", "M2", "M3"])
        for n in ("M1", "M2", "M3"):
            self.c.nodes[n].isolate(["M4"])
        self.c.wait(
            lambda s: not s["M4"]["can_write"]
            and all(s[n]["monitor"] == "M3" and s[n]["can_write"] for n in ("M1", "M2", "M3")),
            msg="nhóm M1-M3 không bầu được M3 hoặc M4 chưa khóa ghi",
        )
        self.assertEqual(self.c.submit("M4", "DEV-01", "BORROW")["result"], "NO_QUORUM")
        self.assertEqual(self.c.submit("M2", "DEV-01", "BORROW")["result"], "SUCCESS")

        # Hợp nhất mạng: M4 (Monitor cũ) phải hạ vai trò, đồng bộ state và gia nhập dưới M3
        for node in self.c.nodes.values():
            node.isolate([])
        self.c.wait_ready()
        self.c.wait_converged()
        snaps = self.c.snaps()
        self.assertEqual(len({s["monitor"] for s in snaps.values()}), 1)
        self.assertEqual(snaps["M4"]["state"]["DEV-01"]["borrowed_by"], "M2")
        self.assertTrue(snaps["M4"]["can_write"])


if __name__ == "__main__":
    unittest.main()
