"""Lõi giao thức Token Ring Lab: RingNode (docs/PROTOCOL.md mục 3, 5, 6, 11, 12).

Phân chia với các phần khác:
- fault.py (FaultManager): heartbeat, quorum, đổi epoch (mục 7), bầu cử vòng (mục 8),
  gia nhập (mục 9). RingNode cài interface FaultHost để FaultManager gọi ngược lại.
- storage.py (Storage): bản sao SQLite của từng node.
- RingNode (file này): TCP, chuyền TOKEN/TOKEN_ACK, seq, kiểm epoch, quy tắc ghi,
  hàng đợi mượn/trả, chaos hooks, snapshot cho UI.

Mô hình luồng: mỗi node có MỘT luồng xử lý (worker) giữ toàn bộ trạng thái giao thức
và kết nối SQLite. Luồng nhận TCP chỉ đọc dòng JSON rồi đẩy vào hàng đợi của worker;
mỗi peer có một luồng gửi riêng để kết nối tới máy chết không làm treo worker.
Các hàm public (submit, chaos hooks) chỉ đẩy lệnh vào hàng đợi nên gọi được từ luồng UI.
"""
import argparse
import concurrent.futures
import copy
import json
import os
import queue
import socket
import sqlite3
import sys
import threading
import time
import uuid

from fault import (
    DEFAULT_TIMEOUTS,
    MESSAGE_TYPES,
    RECENT_REQUESTS_LIMIT,
    STATUS_ACTIVE,
    FaultHost,
    FaultManager,
)
from storage import InvalidStorageInput, Storage

ACTIONS = ("BORROW", "RETURN")
RECENT_KEYS = ("request_id", "node_id", "device_id", "action", "result", "loan_id")
LOOP_INTERVAL = 0.02
CONNECT_TIMEOUT = 0.5
SEND_QUEUE_LIMIT = 200


class _StorageWriteError(RuntimeError):
    """An accepted replica could not be persisted by this node."""


def load_config(path):
    with open(path, encoding="utf-8") as f:
        return json.load(f)


def new_request_id():
    return "req-" + uuid.uuid4().hex[:8]


def encode_message(msg):
    return (json.dumps(msg, ensure_ascii=False, separators=(",", ":")) + "\n").encode("utf-8")


def protocol_recent(items):
    """Giữ đúng 6 trường của recent_requests (mục 4), bỏ trường riêng của Storage."""
    return [{k: item.get(k) for k in RECENT_KEYS} for item in items or []]


# ---------------------------------------------------------------------------
# Tầng mạng
# ---------------------------------------------------------------------------

class _PeerSender:
    """Luồng gửi tới một peer, giữ một kết nối TCP và tự nối lại khi đứt."""

    def __init__(self, owner_id, peer_id, host, port):
        self.owner_id = owner_id
        self.peer_id = peer_id
        self.addr = (host, port)
        self.q = queue.Queue()
        self.sock = None
        self.running = True
        self.thread = threading.Thread(
            target=self._run, name=f"{owner_id}->{peer_id}", daemon=True)
        self.thread.start()

    def send(self, data):
        if self.q.qsize() >= SEND_QUEUE_LIMIT:
            try:
                self.q.get_nowait()  # bỏ message cũ nhất khi peer chết lâu
            except queue.Empty:
                pass
        self.q.put(data)

    def close(self):
        self.running = False
        self.q.put(None)

    def _close_sock(self):
        if self.sock is not None:
            try:
                self.sock.close()
            except OSError:
                pass
            self.sock = None

    def _run(self):
        while self.running:
            data = self.q.get()
            if data is None:
                break
            try:
                if self.sock is None:
                    self.sock = socket.create_connection(self.addr, timeout=CONNECT_TIMEOUT)
                    self.sock.setsockopt(socket.IPPROTO_TCP, socket.TCP_NODELAY, 1)
                self.sock.sendall(data)
            except OSError:
                # Kết nối đứt thì coi như message mất (mục 3); ACK/heartbeat lo phần còn lại.
                self._close_sock()
        self._close_sock()


class _Server:
    """Nhận kết nối TCP, mỗi dòng là một message JSON, đẩy vào hàng đợi của node."""

    def __init__(self, node_id, bind_host, port, on_line):
        self.node_id = node_id
        self.on_line = on_line
        self.running = True
        self.sock = socket.socket(socket.AF_INET, socket.SOCK_STREAM)
        if hasattr(socket, "SO_EXCLUSIVEADDRUSE"):  # Windows: không cho tiến trình khác chiếm cổng
            self.sock.setsockopt(socket.SOL_SOCKET, socket.SO_EXCLUSIVEADDRUSE, 1)
        else:
            self.sock.setsockopt(socket.SOL_SOCKET, socket.SO_REUSEADDR, 1)
        self.sock.bind((bind_host, port))
        self.sock.listen(16)
        self.sock.settimeout(0.2)
        self.conns = set()
        self.lock = threading.Lock()
        self.thread = threading.Thread(target=self._accept_loop, name=f"{node_id}-server", daemon=True)
        self.thread.start()

    def _accept_loop(self):
        while self.running:
            try:
                conn, _ = self.sock.accept()
            except socket.timeout:
                continue
            except OSError:
                break
            conn.settimeout(None)
            with self.lock:
                self.conns.add(conn)
            threading.Thread(target=self._read_loop, args=(conn,), daemon=True).start()

    def _read_loop(self, conn):
        buf = b""
        try:
            while self.running:
                chunk = conn.recv(65536)
                if not chunk:
                    break
                buf += chunk
                while b"\n" in buf:
                    line, buf = buf.split(b"\n", 1)
                    if line.strip():
                        self.on_line(line)
        except OSError:
            pass
        finally:
            with self.lock:
                self.conns.discard(conn)
            try:
                conn.close()
            except OSError:
                pass

    def close(self):
        self.running = False
        try:
            self.sock.close()
        except OSError:
            pass
        with self.lock:
            conns = list(self.conns)
        for conn in conns:
            try:
                conn.shutdown(socket.SHUT_RDWR)
            except OSError:
                pass
            try:
                conn.close()
            except OSError:
                pass


# ---------------------------------------------------------------------------
# RingNode
# ---------------------------------------------------------------------------

class _Request:
    """Một yêu cầu mượn/trả của chính node này, giữ tới khi có kết quả (mục 6)."""

    def __init__(self, request_id, device_id, action):
        self.request_id = request_id
        self.device_id = device_id
        self.action = action
        self.futures = []
        self.phase = "queued"   # queued: chưa ghi; written: đã ghi vào token, chờ (a) hoặc (b)
        self.epoch = None       # epoch của token lúc ghi
        self.seq = None         # seq của lần chuyển token mang state mới
        self.result = None


class RingNode(FaultHost):
    """Một node trong vòng. API theo docs/PROTOCOL.md mục 12."""

    def __init__(self, node_id, config, on_event=None, db_path=None, clock=time.monotonic):
        self.node_id = node_id
        self.config = config
        self.on_event = on_event
        self.clock = clock
        nodes = {n["id"]: n for n in config["nodes"]}
        if node_id not in nodes:
            raise ValueError(f"node_id {node_id!r} không có trong config")
        self.me = nodes[node_id]
        self.peers_cfg = {nid: n for nid, n in nodes.items() if nid != node_id}
        t = {**DEFAULT_TIMEOUTS, **config.get("timeouts", {})}
        self.pass_delay = float(t["TOKEN_PASS_DELAY"])
        self.ack_timeout = float(t["ACK_TIMEOUT"])
        self.ack_retries = int(t["ACK_RETRIES"])
        self.db_path = db_path if db_path is not None else f"inventory_{node_id}.db"

        self.fault = FaultManager(node_id, config, self, clock=clock)

        # Trạng thái giao thức: chỉ luồng worker được đụng tới.
        self.lamport = 0
        self.max_seq_seen = -1
        self.state = {}
        self.state_version = 0
        self.recent_requests = []
        self.token = None            # token đang giữ (dict message TOKEN), None nếu không giữ
        self.pass_at = None
        self.pending_ack = None      # {"msg", "to", "sent_at", "retries"} token đã gửi chưa có ACK
        self.last_token = None       # bản sao token cuối cùng đã giữ (cho resend_old_token)
        self.holder = None
        self.requests = {}           # request_id -> _Request (chỉ yêu cầu của node này)
        self.storage = None

        # Chaos
        self.crashed = False
        self.crash_on_token = False
        self.drop_next_token_in = False
        self.frozen_until = None
        self.isolated = set()
        self.drop_next_types = set()

        self.inbox = queue.Queue()
        self._submit_lock = threading.Lock()
        self.running = False
        self.worker = None
        self.server = None
        self.senders = {}
        self._snap_lock = threading.Lock()
        self._snapshot = {}
        self._ready = threading.Event()
        self._start_error = None

    # ----- API public -----------------------------------------------------

    def start(self):
        """Mở cổng TCP, nạp Storage, chạy ở trạng thái SYNCING."""
        if self.running:
            return
        bind_host = self.me.get("bind_host") or ("127.0.0.1" if self.me["host"] in ("127.0.0.1", "localhost") else "0.0.0.0")
        self.server = _Server(self.node_id, bind_host, int(self.me["port"]), self._on_line)
        for nid, n in self.peers_cfg.items():
            self.senders[nid] = _PeerSender(self.node_id, nid, n["host"], int(n["port"]))
        self.worker = threading.Thread(target=self._run, name=f"{self.node_id}-worker", daemon=True)
        with self._submit_lock:
            self.running = True
            self.worker.start()
        self._ready.wait(5)
        if self._start_error is not None:
            self.stop()
            raise self._start_error

    def stop(self):
        """Dừng sạch node (đóng cổng, dừng luồng, đóng SQLite)."""
        self._close_submissions()
        if self.server is not None:
            self.server.close()
        for s in self.senders.values():
            s.close()
        if self.worker is not None and self.worker is not threading.current_thread():
            self.worker.join(3)

    def submit(self, device_id, action, request_id=None):
        """Gửi yêu cầu BORROW/RETURN. Trả Future[dict] {"request_id", "result"}."""
        if action not in ACTIONS:
            raise ValueError(f"action phải là BORROW hoặc RETURN, không phải {action!r}")
        if not isinstance(device_id, str) or not device_id.strip():
            raise ValueError("device_id phải là chuỗi có nội dung")
        if request_id is not None and (not isinstance(request_id, str) or not request_id.strip()):
            raise ValueError("request_id phải là chuỗi có nội dung")
        fut = concurrent.futures.Future()
        rid = request_id or new_request_id()
        with self._submit_lock:
            if self.running:
                self.inbox.put(("submit", (rid, device_id, action, fut)))
                return fut
        # The worker is unavailable. Resolve here without reentering on_event.
        self._resolve(fut, rid, "NO_QUORUM", emit=False)
        return fut

    def snapshot(self):
        """Ảnh chụp trạng thái để UI vẽ (mục 12), cập nhật sau mỗi vòng xử lý."""
        with self._snap_lock:
            return copy.deepcopy(self._snapshot)

    # Chaos hooks (mục 11)
    def drop_token(self):
        self.inbox.put(("cmd", self._do_drop_token))

    def resend_old_token(self):
        self.inbox.put(("cmd", self._do_resend_old_token))

    def crash_on_next_token(self, enabled=True):
        self.inbox.put(("cmd", lambda: setattr(self, "crash_on_token", bool(enabled))))

    def freeze(self, seconds):
        self.inbox.put(("cmd", lambda: self._do_freeze(float(seconds))))

    def isolate(self, peer_ids):
        self.inbox.put(("cmd", lambda: setattr(self, "isolated", set(peer_ids or ()))))

    def drop_next(self, msg_type):
        if msg_type not in ("TOKEN", "TOKEN_ACK"):
            raise ValueError("drop_next chỉ nhận TOKEN hoặc TOKEN_ACK")
        self.inbox.put(("cmd", lambda: self.drop_next_types.add(msg_type)))

    # ----- FaultHost (FaultManager gọi, luôn trên luồng worker) ----------

    def next_lamport(self):
        self.lamport += 1
        return self.lamport

    def send(self, msg):
        if self.crashed:
            return
        if self._is_frozen():
            self._dropped("frozen", msg)
            return
        if msg["to"] in self.isolated:
            self._dropped("isolated", msg)
            return
        if msg["type"] in self.drop_next_types:
            self.drop_next_types.discard(msg["type"])
            self._dropped("drop_next", msg)
            return
        sender = self.senders.get(msg["to"])
        if sender is None:
            self._dropped("unknown_peer", msg)
            return
        self.emit("MESSAGE_SENT", msg)
        sender.send(encode_message(msg))

    def emit(self, kind, data):
        if self.on_event is None:
            return
        try:
            self.on_event(kind, data)
        except Exception as exc:  # lỗi của UI không được làm chết node
            print(f"[{self.node_id}] on_event lỗi: {exc!r}", file=sys.stderr)

    def persist_protocol(self, promised_epoch, monitor):
        self._write_state(self.state, self.state_version, promised_epoch, monitor, -1)

    def local_replica(self):
        return {
            "state_version": self.state_version,
            "state": copy.deepcopy(self.state),
            "recent_requests": copy.deepcopy(self.recent_requests),
        }

    def discard_token(self):
        if self.token is not None:
            self.emit("TOKEN", self._token_event("discarded", self.token))
        self.token = None
        self.pass_at = None
        self.pending_ack = None

    def reset_max_seq(self, value):
        self.max_seq_seen = value

    def install_token(self, epoch, seq, holder, monitor, state_version, state, recent_requests):
        """Monitor sinh token mới sau khi đủ phiếu (mục 7)."""
        token = {
            "type": "TOKEN", "from": self.node_id, "to": self.node_id, "epoch": epoch,
            "lamport": self.lamport, "msg_id": str(uuid.uuid4()),
            "seq": seq, "holder": holder, "monitor": monitor,
            "state_version": state_version, "state": copy.deepcopy(state),
            "recent_requests": protocol_recent(recent_requests),
        }
        self._adopt_token_state(token, seq=seq)
        self.token = token
        self.pending_ack = None
        self.holder = self.node_id
        self.pass_at = self.clock() + self.pass_delay
        self.emit("TOKEN", self._token_event("created", self.token))

    def apply_state_sync(self, state_version, state, recent_requests):
        self._persist_replica(state_version, state, recent_requests, seq=-1)

    def set_token_monitor(self, monitor):
        if self.token is not None:
            self.token["monitor"] = monitor

    def on_rejoining(self):
        # Mục 9: yêu cầu chưa ghi trả NO_QUORUM; yêu cầu đã ghi chờ STATE_SYNC.
        for req in list(self.requests.values()):
            if req.phase == "queued":
                self._finish(req, "NO_QUORUM")

    def on_rejoined(self, recent_requests):
        done = {r["request_id"]: r for r in recent_requests or []}
        for req in list(self.requests.values()):
            if req.phase != "written":
                continue
            if req.request_id in done:
                self._finish(req, done[req.request_id]["result"])
            else:
                req.phase = "queued"

    # ----- Vòng xử lý của worker --------------------------------------------

    def _run(self):
        try:
            try:
                self.storage = Storage(self.db_path, self.config.get("cluster_id", "lab-demo-01"))
                data = self.storage.load()
                self.state = data["state"]
                self.state_version = data["state_version"]
                self.recent_requests = protocol_recent(data["request_results"])[-RECENT_REQUESTS_LIMIT:]
                # monitor đã lưu có thể đã cũ; node khởi động ở SYNCING và học monitor qua STATE_SYNC
                # hoặc bầu cử. Truyền None để điều kiện khởi động lạnh (mục 9) hoạt động.
                self.fault.start(promised_epoch=data["promised_epoch"], monitor=None)
                self._update_snapshot()
            except Exception as exc:
                self._start_error = exc
                return
            finally:
                self._ready.set()

            while self.running:
                try:
                    item = self.inbox.get(timeout=LOOP_INTERVAL)
                except queue.Empty:
                    item = None
                while item is not None:
                    self._dispatch(item)
                    try:
                        item = self.inbox.get_nowait()
                    except queue.Empty:
                        item = None
                if not self.running:
                    break
                try:
                    self._on_timer(self.clock())
                except ValueError as exc:
                    # Lỗi kiểm tra state do chính node tạo cần dừng node an toàn.
                    self._stop_on_worker_error("local_state_error", exc)
                    break
                self._update_snapshot()
        except (sqlite3.Error, _StorageWriteError) as exc:
            self._stop_on_worker_error("storage_error", exc)
        finally:
            self._close_submissions()
            self._cancel_pending_requests()
            if self.storage is not None:
                self.storage.close()

    def _close_submissions(self):
        with self._submit_lock:
            self.running = False

    def _cancel_pending_requests(self):
        for req in self.requests.values():
            self.emit("REQUEST_CANCELLED", {"node_id": self.node_id, "request_id": req.request_id})
            for fut in req.futures:
                fut.cancel()
        self.requests.clear()

        # Jobs still in the inbox have not been registered in self.requests.
        while True:
            try:
                kind, payload = self.inbox.get_nowait()
            except queue.Empty:
                return
            if kind == "submit":
                _, _, _, fut = payload
                fut.cancel()

    def _stop_on_worker_error(self, reason, exc):
        self._close_submissions()
        self.crashed = True
        self.discard_token()
        self._update_snapshot()
        self.emit("ROLE_CHANGED", {"node_id": self.node_id, "status": "CRASHED",
                                   "monitor": self.fault.monitor, "reason": reason})
        print(f"[{self.node_id}] {reason}: {exc}", file=sys.stderr)
        self.stop()

    def _dispatch(self, item):
        kind, payload = item
        if kind == "line":
            self._on_raw(payload)
        elif kind == "submit":
            self._do_submit(*payload)
        elif kind == "cmd":
            if not self.crashed:
                payload()

    def _on_line(self, line):
        self.inbox.put(("line", line))

    def _on_raw(self, line):
        if self.crashed:
            return
        try:
            msg = json.loads(line.decode("utf-8"))
        except (UnicodeDecodeError, json.JSONDecodeError):
            self._dropped("invalid_json", {"raw": line[:200].decode("utf-8", "replace")})
            return
        if (not isinstance(msg, dict) or msg.get("type") not in MESSAGE_TYPES
                or not isinstance(msg.get("from"), str) or not isinstance(msg.get("epoch"), int)):
            self._dropped("invalid_message", msg)
            return
        if msg.get("to") != self.node_id:
            self._dropped("wrong_destination", msg)
            return
        if self._is_frozen():
            self._dropped("frozen", msg)
            return
        if msg["from"] in self.isolated:
            self._dropped("isolated", msg)
            return
        if isinstance(msg.get("lamport"), int):
            self.lamport = max(self.lamport, msg["lamport"]) + 1
        self.emit("MESSAGE_RECEIVED", msg)
        now = self.clock()
        try:
            if msg["type"] == "TOKEN":
                self._on_token(msg, now)
            elif msg["type"] == "TOKEN_ACK":
                self._on_token_ack(msg, now)
            else:
                self.fault.handle_message(msg, now)
        except (KeyError, TypeError, ValueError) as exc:
            self._dropped(f"bad_fields:{exc!r}", msg)

    def _on_timer(self, now):
        if self.crashed:
            return
        if self.frozen_until is not None:
            if now < self.frozen_until:
                return
            self.frozen_until = None
            self.fault.on_unfreeze(now)
        self.fault.tick(now)

        # Mất quorum: yêu cầu chưa ghi trả NO_QUORUM ngay, không chờ token (mục 6).
        if not self.fault.can_write(now):
            for req in list(self.requests.values()):
                if req.phase == "queued":
                    self._finish(req, "NO_QUORUM")

        if self.token is not None and self.pass_at is not None and now >= self.pass_at:
            self._pass_token(now)

        p = self.pending_ack
        if p is not None:
            if not self.fault.membership.is_alive(p["to"], now):
                # Mục 5 bước 6: node kế tiếp chết khi token chưa ACK -> không tự chuyển tiếp.
                self.pending_ack = None
                self.fault.report_token_lost(p["msg"]["seq"], p["to"], now)
            elif now - p["sent_at"] >= self.ack_timeout and p["retries"] < self.ack_retries:
                p["retries"] += 1
                p["sent_at"] = now
                self._send_token_copy(p["msg"])
            # Hết lượt gửi lại mà node kia còn heartbeat thì tiếp tục chờ (bước 4).

    # ----- Token ------------------------------------------------------------

    def _on_token(self, msg, now):
        if self.crash_on_token:
            # TH7: dừng như bị sập ngay khi nhận token.
            self.crashed = True
            self.token = None
            self.pending_ack = None
            self._dropped("crashed", msg)
            self.emit("ROLE_CHANGED", {"node_id": self.node_id, "status": "CRASHED", "monitor": self.fault.monitor})
            return
        if not self.fault.check_epoch(msg):
            self._dropped("higher_epoch_rejoining", msg)
            return
        if self.fault.status != STATUS_ACTIVE:
            self._dropped("not_active", msg)
            return
        epoch, seq = msg["epoch"], msg["seq"]
        if epoch < self.fault.promised_epoch:
            self._dropped("stale_epoch", msg)          # TH5
            return
        if seq <= self.max_seq_seen:
            self._dropped("duplicate_seq", msg)        # TH14: bỏ nhưng vẫn ACK
            self._send_ack(msg)
            return
        if self.token is not None:
            self._dropped("already_holding", msg)
            return
        token = copy.deepcopy(msg)
        token["recent_requests"] = protocol_recent(msg.get("recent_requests"))
        self._adopt_token_state(token, seq=seq)  # Commit SQLite before accepting or acknowledging.
        self.max_seq_seen = seq
        if self.drop_next_token_in:
            # TH4: nhận rồi hủy. Phải ACK để bên gửi không gửi lại -> token mất thật,
            # Monitor phát hiện bằng TOKEN_TIMEOUT.
            # Chủ ý (PROTOCOL mục 11): token này đã được lưu bản sao ở _adopt_token_state
            # phía trên rồi mới ACK; hook chỉ mô phỏng "token biến mất lặng lẽ", bên gửi
            # không biết để gửi lại hay báo TOKEN_LOST. Không đổi thứ tự lưu-rồi-ACK.
            self.drop_next_token_in = False
            self._send_ack(msg)
            self._dropped("drop_token", msg)
            return
        self.token = token
        self.holder = self.node_id
        self._send_ack(msg)
        self.fault.on_token_received(epoch, seq, now)
        self.pass_at = now + self.pass_delay
        event = self._token_event("received", self.token)
        event["monotonic_time"] = now
        event["monitor"] = self.fault.monitor
        self.emit("TOKEN", event)

    def _on_token_ack(self, msg, now):
        if not self.fault.check_epoch(msg):
            return
        p = self.pending_ack
        if p is None or msg["from"] != p["to"] or msg.get("seq") != p["msg"]["seq"] \
                or msg["epoch"] != p["msg"]["epoch"]:
            return
        self.pending_ack = None
        # (a): token mang state mới đã nằm trên máy nhận -> báo kết quả.
        for req in list(self.requests.values()):
            if req.phase == "written" and req.seq == msg["seq"] and req.epoch == msg["epoch"]:
                self._finish(req, req.result)

    def _adopt_token_state(self, token, seq):
        """Nhận state trong token làm bản sao cục bộ, lưu SQLite, giải quyết yêu cầu theo (b)."""
        self._persist_replica(token["state_version"], token["state"], token["recent_requests"], seq)
        done = {r["request_id"]: r for r in token["recent_requests"]}
        for req in list(self.requests.values()):
            if req.phase != "written":
                continue
            if req.request_id in done:
                self._finish(req, done[req.request_id]["result"])
            elif req.epoch is not None and req.epoch < token["epoch"]:
                req.phase = "queued"   # bản ghi đã mất khi đổi epoch -> ghi lại với cùng request_id

    def _pass_token(self, now):
        token = self.token
        self._process_queue(token, now)
        succ = self.fault.membership.next_alive_successor(self.node_id, now)
        if succ is None:
            self.pass_at = now + self.pass_delay  # chỉ còn mình, giữ token chờ
            return
        msg = copy.deepcopy(token)
        msg.update({
            "from": self.node_id, "to": succ, "lamport": self.next_lamport(),
            "msg_id": str(uuid.uuid4()), "seq": token["seq"] + 1, "holder": succ,
            "monitor": self.fault.monitor,
        })
        for req in self.requests.values():
            if req.phase == "written" and req.seq is None:
                req.seq = msg["seq"]
        self.last_token = copy.deepcopy(msg)
        self.token = None                     # gửi xong thì mất quyền ghi (bước 5)
        self.pass_at = None
        self.holder = succ
        self.pending_ack = {"msg": msg, "to": succ, "sent_at": now, "retries": 0}
        self.send(msg)
        self.emit("TOKEN", self._token_event("passed", msg))

    def _process_queue(self, token, now):
        queued = [r for r in self.requests.values() if r.phase == "queued"]
        if not queued:
            return
        can_write = self.fault.can_write(now) and token["epoch"] == self.fault.promised_epoch
        if not can_write:
            for req in queued:
                self._finish(req, "NO_QUORUM")
            return
        state = copy.deepcopy(token["state"])
        version = token["state_version"]
        recent = protocol_recent(token["recent_requests"])
        known = {row["request_id"]: row for row in recent}
        written = []
        for req in queued:
            old = known.get(req.request_id)
            if old is not None:
                self._finish(req, old["result"])          # (b): không ghi lại
                continue
            self.emit("REQUEST_ENTER_CS", {
                "node_id": self.node_id, "request_id": req.request_id,
                "epoch": token["epoch"], "seq": token["seq"], "monotonic_time": self.clock(),
            })
            result, loan_id = self._apply(state, req)
            if result == "SUCCESS":
                version += 1
            recent.append({
                "request_id": req.request_id, "node_id": self.node_id, "device_id": req.device_id,
                "action": req.action, "result": result, "loan_id": loan_id,
                "state_version": version,
                "request_payload": {"device_id": req.device_id, "action": req.action},
            })
            del recent[:-RECENT_REQUESTS_LIMIT]
            written.append((req, result))
        if not written:
            return
        self._persist_replica(version, state, recent, seq=token["seq"])
        token.update(state=state, state_version=version, recent_requests=protocol_recent(recent))
        for req, result in written:
            req.phase, req.result, req.epoch, req.seq = "written", result, token["epoch"], None

    def _apply(self, state, req):
        dev = state.get(req.device_id)
        if dev is None:
            return "NOT_FOUND", None
        if req.action == "BORROW":
            if dev["status"] != "AVAILABLE":
                return "ALREADY_BORROWED", None
            dev.update(status="BORROWED", borrowed_by=self.node_id, loan_id=req.request_id)
            return "SUCCESS", req.request_id
        if dev["status"] == "BORROWED" and dev["borrowed_by"] == self.node_id:
            loan_id = dev["loan_id"]
            dev.update(status="AVAILABLE", borrowed_by=None, loan_id=None)
            return "SUCCESS", loan_id
        return "NOT_BORROWER", None

    def _send_ack(self, token_msg):
        ack = {
            "type": "TOKEN_ACK", "from": self.node_id, "to": token_msg["from"],
            "epoch": token_msg["epoch"], "lamport": self.next_lamport(),
            "msg_id": str(uuid.uuid4()), "seq": token_msg["seq"],
        }
        self.send(ack)

    def _send_token_copy(self, msg):
        again = dict(msg)
        again["lamport"] = self.next_lamport()
        again["msg_id"] = str(uuid.uuid4())
        self.send(again)

    # ----- Submit -----------------------------------------------------------

    def _do_submit(self, rid, device_id, action, fut):
        existing = self.requests.get(rid)
        if existing is not None:
            existing.futures.append(fut)   # cùng request_id đang chờ -> cùng kết quả
            return
        now = self.clock()
        if self.crashed or not self.fault.can_write(now):
            self._resolve(fut, rid, "NO_QUORUM")       # trả ngay khi bấm, không vào hàng đợi
            return
        req = _Request(rid, device_id, action)
        req.futures.append(fut)
        self.requests[rid] = req
        # Check retries against the held token, not against a possibly outdated local replica.
        self.emit("REQUEST_QUEUED", {
            "node_id": self.node_id, "request_id": rid,
            "epoch": self.fault.promised_epoch, "max_seq_seen": self.max_seq_seen,
            "monotonic_time": now,
        })

    def _finish(self, req, result):
        self.requests.pop(req.request_id, None)
        for fut in req.futures:
            self._resolve(fut, req.request_id, result, emit=False)
        self.emit("REQUEST_DONE", {"request_id": req.request_id, "result": result,
                                   "device_id": req.device_id, "action": req.action,
                                   "node_id": self.node_id})

    def _resolve(self, fut, rid, result, emit=True):
        if not fut.done():
            fut.set_result({"request_id": rid, "result": result})
        if emit:
            self.emit("REQUEST_DONE", {"request_id": rid, "result": result, "node_id": self.node_id})

    # ----- Chaos ------------------------------------------------------------

    def _do_drop_token(self):
        if self.token is not None:
            self._dropped("drop_token", self.token)
            self.token = None
            self.pass_at = None
        else:
            self.drop_next_token_in = True

    def _do_resend_old_token(self):
        if self.last_token is None:
            self._dropped("no_old_token", {"type": "TOKEN", "from": self.node_id})
            return
        self._send_token_copy(self.last_token)

    def _do_freeze(self, seconds):
        self.frozen_until = self.clock() + seconds
        self.emit("ROLE_CHANGED", {"node_id": self.node_id, "status": self.fault.status,
                                   "monitor": self.fault.monitor, "frozen": seconds})

    def _is_frozen(self):
        return self.frozen_until is not None and self.clock() < self.frozen_until

    # ----- Tiện ích ---------------------------------------------------------

    def _dropped(self, reason, msg):
        self.emit("MESSAGE_DROPPED", {"reason": reason, "message": msg})

    def _token_event(self, action, token):
        return {"action": action, "node_id": self.node_id, "epoch": token["epoch"],
                "seq": token["seq"], "from": token.get("from"), "to": token.get("to"),
                "holder": token.get("holder"), "monitor": token.get("monitor"),
                "state_version": token["state_version"]}

    def _write_state(self, state, version, epoch, monitor, seq, *, recent_requests=None):
        try:
            self.storage.save_state(state, version, epoch, monitor, seq, recent_requests=recent_requests)
        except InvalidStorageInput:
            raise
        except ValueError as exc:
            # Allow a persistence conflict to reach the worker's controlled shutdown.
            raise _StorageWriteError(str(exc)) from exc

    def _persist_replica(self, version, state, recent, seq):
        self._write_state(
            state, version, self.fault.promised_epoch, self.fault.monitor, seq,
            recent_requests=recent,
        )
        changed = version != self.state_version or state != self.state
        self.state = copy.deepcopy(state)
        self.state_version = version
        self.recent_requests = protocol_recent(recent)[-RECENT_REQUESTS_LIMIT:]
        if changed:
            self.emit("STATE_CHANGED", {"node_id": self.node_id, "state_version": version,
                                        "state": copy.deepcopy(self.state)})

    def _update_snapshot(self):
        now = self.clock()
        snap = self.fault.snapshot_fields(now)
        if self.crashed:
            snap["status"] = "CRASHED"
            snap["can_write"] = False
        snap.update({
            "node_id": self.node_id,
            "holder": self.holder,
            "state": copy.deepcopy(self.state),
            "state_version": self.state_version,
            # Trường thêm cho UI và metrics:
            "has_token": self.token is not None,
            "token": None if self.token is None else {
                k: self.token[k] for k in ("epoch", "seq", "holder", "monitor", "state_version")},
            "max_seq_seen": self.max_seq_seen,
            "lamport": self.lamport,
            "pending_requests": [
                {"request_id": r.request_id, "device_id": r.device_id, "action": r.action, "phase": r.phase}
                for r in self.requests.values()],
            "frozen": self._is_frozen(),
            "isolated": sorted(self.isolated),
        })
        with self._snap_lock:
            self._snapshot = snap


# ---------------------------------------------------------------------------
# Chạy từ dòng lệnh
# ---------------------------------------------------------------------------

QUIET_KINDS = {"MESSAGE_SENT", "MESSAGE_RECEIVED"}


def _print_event(kind, data):
    if kind in QUIET_KINDS:
        return
    if kind == "MESSAGE_DROPPED" and data.get("message", {}).get("type") == "HEARTBEAT":
        return
    print(f"{kind}: {json.dumps(data, ensure_ascii=False, default=str)}", flush=True)


HELP = """Lệnh:
  [Mx] borrow DEV-01     mượn thiết bị (Mx: chọn node khi chạy --local)
  [Mx] return DEV-01     trả thiết bị
  [Mx] snap              xem snapshot
  [Mx] drop_token | resend_old_token | crash_on_next_token | freeze 4 | isolate M1 M2 | isolate | drop_next TOKEN
  quit"""


def _run_command(node, words):
    cmd, args = words[0].lower(), words[1:]
    if cmd in ("borrow", "return") and args:
        fut = node.submit(args[0], cmd.upper(), args[1] if len(args) > 1 else None)
        fut.add_done_callback(lambda f: print(f"[{node.node_id}] KẾT QUẢ: {f.result()}", flush=True))
    elif cmd == "snap":
        print(json.dumps(node.snapshot(), ensure_ascii=False, indent=2))
    elif cmd == "drop_token":
        node.drop_token()
    elif cmd == "resend_old_token":
        node.resend_old_token()
    elif cmd == "crash_on_next_token":
        node.crash_on_next_token(not args or args[0] != "off")
    elif cmd == "freeze":
        node.freeze(float(args[0]) if args else 4.0)
    elif cmd == "isolate":
        node.isolate(args)
    elif cmd == "drop_next" and args:
        node.drop_next(args[0].upper())
    else:
        print(HELP)


def main(argv=None):
    for stream in (sys.stdout, sys.stderr):  # console Windows mặc định cp1252, không in được tiếng Việt
        if hasattr(stream, "reconfigure"):
            stream.reconfigure(encoding="utf-8", errors="replace")
    parser = argparse.ArgumentParser(description="Chạy node Token Ring Lab")
    parser.add_argument("node_id", nargs="?", help="id node, ví dụ M1 (bỏ trống khi dùng --local)")
    parser.add_argument("--config", default="config.json")
    parser.add_argument("--db", default=None, help="file SQLite (mặc định inventory_<node>.db)")
    parser.add_argument("--local", action="store_true", help="chạy mọi node trong config trên 1 máy")
    args = parser.parse_args(argv)
    config = load_config(args.config)
    if args.local:
        ids = [n["id"] for n in config["nodes"]]
    elif args.node_id:
        ids = [args.node_id]
    else:
        parser.error("cần node_id hoặc --local")
    nodes = {}
    for nid in ids:
        db = args.db if (args.db and len(ids) == 1) else os.path.join("data", f"inventory_{nid}.db")
        os.makedirs(os.path.dirname(db) or ".", exist_ok=True)
        nodes[nid] = RingNode(nid, config, _print_event, db_path=db)
        nodes[nid].start()
    print(f"Đã chạy {', '.join(ids)}. Gõ 'help' để xem lệnh.", flush=True)
    try:
        for line in sys.stdin:
            words = line.split()
            if not words:
                continue
            if words[0] == "quit":
                break
            target = nodes[ids[0]]
            if words[0] in nodes:
                target, words = nodes[words[0]], words[1:]
                if not words:
                    continue
            _run_command(target, words)
    except KeyboardInterrupt:
        pass
    finally:
        for n in nodes.values():
            n.stop()


if __name__ == "__main__":
    main()
