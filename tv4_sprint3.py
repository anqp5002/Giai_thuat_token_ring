"""Kịch bản tập Sprint 3 trên bốn nút TCP localhost có kho riêng."""

from collections import deque
from concurrent.futures import Future
from contextlib import ExitStack
from copy import deepcopy
from pathlib import Path
from queue import Empty, SimpleQueue
import socket
from tempfile import TemporaryDirectory
from threading import Event, Lock, Thread
from time import monotonic
import tkinter as tk
from tkinter import ttk
from uuid import uuid4


MEMBERS = ("M1", "M2", "M3", "M4")
DEVICE = "DEV-01"

ACTS = (
    ("Hồi 1 · Vận hành bình thường", (
        ("TH1", "Token chạy qua bốn nút", "circulation"),
        ("TH2", "Một nút mượn rồi trả", "borrow_return"),
        ("TH3", "Bốn nút tranh một thiết bị", "contention"),
    )),
    ("Hồi 2 · Sự cố", (
        ("TH4", "Hủy token và chờ phục hồi", "lose_token"),
        ("TH5", "Gửi lại token của đời trước", "stale_token"),
        ("TH6", "Dừng một nút thường", "stop_idle_node"),
        ("TH7", "Nút tự dừng lúc nhận token", "crash_holder"),
        ("TH9", "Hai nút dừng, cụm mất quorum", "lose_quorum"),
    )),
    ("Hồi 3 · Bầu cử, gia nhập lại và phân mảnh", (
        ("TH8", "Dừng Monitor và bầu Monitor mới", "stop_monitor"),
        ("TH10", "Mở lại nút và đồng bộ kho", "rejoin"),
        ("TH11", "Đóng băng nút 4 giây", "freeze"),
        ("TH12", "Chia mạng 3–1 rồi 2–2", "partition"),
        ("TH13", "Bỏ cô lập và đồng bộ lại", "heal_partition"),
        ("TH14", "Mất TOKEN hoặc ACK khi chuyển", "retry_handoff"),
    )),
)


class RehearsalStopped(Exception):
    pass


class CaseMismatch(Exception):
    """Một ca có kết quả sai nhưng cụm đã sẵn sàng chạy tiếp."""


class Rehearsal:
    """Điều phối bản tập riêng bằng API RingNode và quan sát sự kiện thật."""

    def __init__(self, updates, stopped, resume, *, timeouts=None, compact_event=None):
        self.updates, self.stopped, self.resume = updates, stopped, resume
        self.timeouts = timeouts or {}
        self.compact_event = compact_event
        self.nodes = {}
        self.trace = deque(maxlen=1500)
        self.trace_lock = Lock()

    def run(self):
        try:
            from metrics import Metrics
            from token_ring import RingNode
            from unsafe_ring import UnsafeRing

            self.metrics = Metrics(member_count=len(MEMBERS))
            self.ring_node = RingNode
            self.unsafe_ring = UnsafeRing
            with TemporaryDirectory(prefix="token-ring-tv4-") as folder:
                self.directory = Path(folder)
                with ExitStack() as listeners:
                    endpoints = []
                    for number, member in enumerate(MEMBERS, 1):
                        sock = listeners.enter_context(socket.socket())
                        sock.bind(("127.0.0.1", 0))
                        endpoints.append({"id": member, "num": number, "host": "127.0.0.1",
                                          "port": sock.getsockname()[1]})
                self.config = {"nodes": endpoints, "cluster_id": f"tv4-{uuid4()}",
                               "timeouts": self.timeouts}
                passed = attempted = 0
                try:
                    for member in MEMBERS:
                        self.start(member)
                    self.wait_ready()
                    for index, (act, cases) in enumerate(ACTS):
                        self.updates.put(("act", act))
                        for case, title, method in cases:
                            self.wait_interval(0)
                            self.updates.put(("case", case, title))
                            attempted += 1
                            try:
                                result = getattr(self, method)()
                            except RehearsalStopped:
                                raise
                            except CaseMismatch as error:
                                self.updates.put(("result", case, False, str(error)))
                            except Exception as error:
                                self.updates.put(("result", case, False, str(error)))
                                raise
                            else:
                                passed += 1
                                self.updates.put(("result", case, True, result))
                            self.updates.put(("metrics", self.metrics.report()))
                            self.wait_interval(0.35)
                        if index < len(ACTS) - 1:
                            self.resume.clear()
                            self.updates.put(("pause", ACTS[index + 1][0]))
                            while not self.resume.wait(0.12):
                                self.wait_interval(0)
                finally:
                    for member in tuple(self.nodes):
                        self.stop(member)
            self.updates.put(("finished", f"Đã chạy xong ba hồi · {passed}/{attempted} ca đạt."))
        except RehearsalStopped:
            self.updates.put(("finished", "Đã dừng bản tập và đóng các nút thử."))
        except Exception as error:
            self.updates.put(("finished", f"Bản tập dừng vì lỗi: {error}"))

    def observe(self, member, kind, data):
        with self.trace_lock:
            self.trace.append((member, kind, data))
            self.metrics.on_event(kind, data)
            if self.compact_event is not None:
                compact = self.compact_event(kind, data)
                if compact is not None:
                    self.updates.put(("event", member, kind, compact))

    def events(self):
        with self.trace_lock:
            return tuple(self.trace)

    def start(self, member):
        node = self.ring_node(member, self.config,
                              lambda kind, data: self.observe(member, kind, data),
                              db_path=self.directory / f"{member}.db")
        self.nodes[member] = node
        node.start()

    def stop(self, member):
        self.nodes.pop(member).stop()

    def snapshots(self):
        return {member: node.snapshot() for member, node in self.nodes.items()}

    def display_state(self, snapshots):
        active = [member for member, snap in snapshots.items() if snap.get("status") == "ACTIVE"]
        monitors = {snap.get("monitor") for snap in snapshots.values()
                    if snap.get("status") == "ACTIVE" and snap.get("monitor")}
        holders = [member for member, snap in snapshots.items() if snap.get("has_token")]
        hop = next(((data.get("from"), member, data.get("seq"), data.get("epoch"))
                    for member, kind, data in reversed(self.events())
                    if kind == "TOKEN" and data.get("action") == "received"), None)
        self.updates.put(("state", active, sorted(monitors), holders, hop))

    def wait_interval(self, seconds):
        if self.stopped.wait(seconds):
            raise RehearsalStopped

    def wait(self, predicate, message):
        deadline = monotonic() + 20
        while monotonic() < deadline:
            self.wait_interval(0)
            snapshots = self.snapshots()
            self.display_state(snapshots)
            if predicate(snapshots):
                return snapshots
            self.wait_interval(0.1)
        raise RuntimeError(message)

    def wait_ready(self):
        return self.wait(lambda s: (
            all(s[m].get("status") == "ACTIVE" and s[m].get("can_write")
                and set(s[m].get("members_alive", ())) == set(s) for m in s)
            and len({snap.get("monitor") for snap in s.values()}) == 1
            and any(snap.get("has_token") for snap in s.values())
        ), "Cụm chưa thống nhất Monitor hoặc chưa có token.")

    def take_result(self, future):
        self.wait(lambda _s: future.done(), "Yêu cầu chưa có kết quả.")
        return future.result()["result"]

    def require_result(self, member, action, expected="SUCCESS"):
        actual = self.take_result(self.nodes[member].submit(DEVICE, action))
        if actual != expected:
            raise RuntimeError(f"{member} · {action} trả {actual}, cần {expected}.")

    def circulation(self):
        self.wait(lambda _s: {
            member for member, kind, data in self.events()
            if kind == "TOKEN" and data.get("action") == "received"
        } == set(MEMBERS), "Chưa quan sát đủ bốn nút nhận token.")
        return "Đã thấy bốn nút nhận token trên TCP."

    def borrow_return(self):
        self.require_result("M2", "BORROW")
        self.require_result("M2", "RETURN")
        return "M2 nhận SUCCESS cho cả lượt mượn và lượt trả."

    def contention(self):
        requests = {member: node.submit(DEVICE, "BORROW") for member, node in self.nodes.items()}
        self.wait(lambda _s: all(future.done() for future in requests.values()),
                  "Bốn yêu cầu tranh chấp chưa hoàn tất.")
        outcomes = {member: future.result()["result"] for member, future in requests.items()}
        winners = [member for member, result in outcomes.items() if result == "SUCCESS"]
        if len(winners) != 1 or list(outcomes.values()).count("ALREADY_BORROWED") != 3:
            raise RuntimeError(f"Kết quả bật Token Ring: {outcomes}")
        self.require_result(winners[0], "RETURN")
        unsafe = self.unsafe_ring(MEMBERS, [DEVICE])
        requests = [unsafe.submit(member, DEVICE, "BORROW") for member in MEMBERS]
        self.wait(lambda _s: all(future.done() for future in requests),
                  "Bản mô phỏng tắt Token Ring chưa hoàn tất.")
        count = sum(future.result()["result"] == "SUCCESS" for future in requests)
        if count != 4:
            raise RuntimeError(f"Bản tắt Token Ring có {count}/4 yêu cầu thành công.")
        return f"Bật: 1/4 ({winners[0]}). Tắt trong mô phỏng: 4/4."

    def lose_token(self):
        # Lấy bản sao đã gửi trên chính worker để có gói thật cho TH5.
        source = self.nodes["M1"]
        saved = Future()
        self.wait(lambda s: s["M1"]["max_seq_seen"] >= 1, "M1 chưa thấy token.")
        source.inbox.put(("cmd", lambda: saved.set_result(deepcopy(source.last_token))))
        self.wait(lambda _s: saved.done(), "Chưa lấy được bản sao token.")
        self.old_token = saved.result()
        if self.old_token is None:
            self.wait(lambda _s: any(member == "M1" and kind == "TOKEN" and data.get("action") == "passed"
                                     for member, kind, data in self.events()), "M1 chưa chuyển token.")
            saved = Future()
            source.inbox.put(("cmd", lambda: saved.set_result(deepcopy(source.last_token))))
            self.wait(lambda _s: saved.done(), "Chưa lấy được bản sao token.")
            self.old_token = saved.result()
        if self.old_token is None:
            raise RuntimeError("M1 chưa có bản sao token để chạy TH5.")
        epoch = self.snapshots()["M1"]["epoch"]
        self.nodes["M3"].drop_token()
        self.wait(lambda s: all(snap["epoch"] > epoch for snap in s.values()),
                  "Hủy token chưa làm đổi đời.")
        self.wait_ready()
        return "Đời token tăng và vòng có token chạy lại."

    def stale_token(self):
        source = self.nodes["M1"]
        msg_id = self.old_token["msg_id"]
        source.inbox.put(("cmd", lambda: source._send_token_copy(self.old_token)))
        self.wait(lambda _s: any(
            kind == "MESSAGE_DROPPED" and data.get("reason") == "stale_epoch"
            and data.get("message", {}).get("from") == "M1"
            and data.get("message", {}).get("epoch") == self.old_token["epoch"]
            and data.get("message", {}).get("msg_id") != msg_id
            for _member, kind, data in self.events()
        ), "Chưa thấy nút nhận loại bản sao token bằng stale_epoch.")
        return "Nút nhận bỏ token cũ với lý do stale_epoch."

    def stop_idle_node(self):
        self.stop("M2")
        self.wait_ready()
        self.require_result("M1", "BORROW")
        self.require_result("M1", "RETURN")
        self.start("M2")
        self.wait_ready()
        return "Ba nút chuyền token tiếp, bỏ qua M2, và vẫn ghi được. M2 đã được mở lại."

    def crash_holder(self):
        epoch = self.snapshots()["M4"]["epoch"]
        self.nodes["M2"].crash_on_next_token(True)
        self.wait(lambda s: s["M2"]["status"] == "CRASHED", "M2 chưa tự dừng.")
        self.stop("M2")
        self.wait(lambda s: all(snap["epoch"] > epoch for snap in s.values()),
                  "Ba nút chưa tạo lại token sau khi M2 dừng.")
        self.wait_ready()
        self.require_result("M1", "BORROW")
        self.require_result("M1", "RETURN")
        self.start("M2")
        self.wait_ready()
        return "M2 dừng khi nhận token. Ba nút còn lại phục hồi, mượn/trả được."

    def lose_quorum(self):
        for member in ("M2", "M3"):
            self.stop(member)
        self.wait(lambda s: all(not snap["can_write"] for snap in s.values()),
                  "Hai nút còn lại chưa chuyển chỉ xem.")
        self.require_result("M1", "BORROW", "NO_QUORUM")
        self.start("M2")
        self.wait_ready()
        self.require_result("M1", "BORROW")
        self.require_result("M1", "RETURN")
        self.start("M3")
        self.wait_ready()
        return "Hai nút trả NO_QUORUM. Mở lại M2 đủ 3/4, M1 mượn và trả được."

    def stop_monitor(self):
        before = self.wait_ready()
        self.stopped_monitor = before["M1"]["monitor"]
        self.stop(self.stopped_monitor)
        self.new_monitor = self.wait_ready()[next(iter(self.nodes))]["monitor"]
        if self.new_monitor == self.stopped_monitor:
            raise RuntimeError("Các nút vẫn báo Monitor đã dừng.")
        return f"Tắt {self.stopped_monitor}. Các nút còn lại thống nhất Monitor {self.new_monitor}."

    def rejoin(self):
        borrower = next(iter(self.nodes))
        self.require_result(borrower, "BORROW")
        self.start(self.stopped_monitor)
        self.wait(lambda s: s[self.stopped_monitor]["status"] == "ACTIVE"
                  and s[self.stopped_monitor]["state"][DEVICE]["borrowed_by"] == borrower,
                  "Nút mở lại chưa đồng bộ đúng người mượn.")
        snapshots = self.wait_ready()
        monitor = snapshots[borrower]["monitor"]
        self.require_result(borrower, "RETURN")
        if monitor != self.new_monitor:
            raise CaseMismatch(f"Kho đã đồng bộ. Monitor đổi từ {self.new_monitor} sang {monitor} khi nút cũ quay lại.")
        return f"{self.stopped_monitor} đồng bộ kho. {self.new_monitor} vẫn là Monitor."

    def freeze(self):
        member = next(node for node, snap in self.snapshots().items() if node != snap["monitor"])
        self.nodes[member].freeze(4)
        self.wait(lambda s: s[member].get("frozen"), f"{member} chưa đóng băng.")
        self.wait(lambda s: any(member not in snap["members_alive"]
                               for node, snap in s.items() if node != member),
                  f"Các nút còn lại chưa phát hiện mất liên lạc với {member}.")
        self.wait(lambda s: not s[member].get("frozen"), f"{member} chưa hết đóng băng.")
        self.wait_ready()
        return f"{member} tạm mất liên lạc và đã vào lại vòng."

    def partition(self):
        for group, other in ((("M1",), ("M2", "M3", "M4")), (("M2", "M3", "M4"), ("M1",))):
            for member in group:
                self.nodes[member].isolate(other)
        self.wait(lambda s: not s["M1"]["can_write"] and all(
            s[m]["can_write"] and set(s[m]["members_alive"]) == {"M2", "M3", "M4"}
            for m in ("M2", "M3", "M4")
        ), "Kịch bản 3–1 chưa ổn định.")
        self.require_result("M1", "BORROW", "NO_QUORUM")
        self.require_result("M2", "BORROW")
        self.wait(lambda s: all(s[m]["state"][DEVICE]["borrowed_by"] == "M2"
                               for m in ("M2", "M3", "M4"))
                  and s["M1"]["state"][DEVICE]["borrowed_by"] is None,
                  "Chưa thấy dữ liệu khác nhau giữa nhóm ba nút và M1 bị cô lập.")
        for group, other in ((("M1", "M2"), ("M3", "M4")), (("M3", "M4"), ("M1", "M2"))):
            for member in group:
                self.nodes[member].isolate(other)
        self.wait(lambda s: all(not snap["can_write"] for snap in s.values()),
                  "Hai nhóm con chưa cùng chuyển chỉ xem.")
        for member in ("M1", "M4"):
            self.require_result(member, "BORROW", "NO_QUORUM")
        return "3–1: nhóm ba ghi được. 2–2: cả hai nhóm trả NO_QUORUM."

    def heal_partition(self):
        for node in self.nodes.values():
            node.isolate([])
        self.wait_ready()
        self.wait(lambda s: len({snap["epoch"] for snap in s.values()}) == 1
                  and len({snap["state_version"] for snap in s.values()}) == 1
                  and all(snap["state"][DEVICE]["borrowed_by"] == "M2"
                          for snap in s.values()),
                  "Bốn nút chưa thống nhất đời token hoặc bản kho sau khi nối lại.")
        self.require_result("M2", "RETURN")
        return "Bốn nút cùng đời token và bản kho. M1 thấy M2 mượn DEV-01. M2 trả được."

    def retry_handoff(self):
        self.wait_ready()
        epoch = self.snapshots()["M3"]["epoch"]

        for dropped_type in ("TOKEN", "TOKEN_ACK"):
            self.nodes["M3"].drop_next(dropped_type)
            self.wait(lambda _s: self.handoff_recovered(dropped_type, epoch),
                      f"Chưa xác nhận gửi lại cùng seq sau khi làm mất {dropped_type}.")

        if any(snap["epoch"] != epoch for snap in self.wait_ready().values()):
            raise CaseMismatch("Đã thấy gửi lại cùng seq, nhưng vòng đổi đời token.")
        return "Mất TOKEN: gửi lại cùng seq. Mất ACK: loại TOKEN trùng và xác nhận lại."

    def handoff_recovered(self, dropped_type, epoch):
        events = self.events()
        for index, (member, kind, data) in enumerate(events):
            if member != "M3" or kind != "MESSAGE_DROPPED" or data.get("reason") != "drop_next":
                continue
            lost = data["message"]
            if lost["type"] != dropped_type or lost["epoch"] != epoch:
                continue
            peer = lost["to"]
            sender, receiver = ("M3", peer) if dropped_type == "TOKEN" else (peer, "M3")
            token_received = duplicate = False
            for member, kind, data in events[index + 1:]:
                message = data.get("message", data) if kind == "MESSAGE_DROPPED" else data
                if message.get("epoch") != epoch or message.get("seq") != lost["seq"]:
                    continue
                route = message.get("from"), message.get("to")
                if message.get("type") == "TOKEN" and route == (sender, receiver):
                    if kind == "MESSAGE_RECEIVED" and member == receiver:
                        token_received = message.get("msg_id") != lost["msg_id"]
                    elif kind == "MESSAGE_DROPPED" and member == receiver:
                        duplicate = data.get("reason") == "duplicate_seq"
                if (kind == "MESSAGE_RECEIVED" and member == sender
                        and message.get("type") == "TOKEN_ACK" and route == (receiver, sender)):
                    if token_received and (dropped_type == "TOKEN" or duplicate):
                        return True
        return False


def open_rehearsal(owner, *, compact_event=None, on_updates=None):
    """Mở màn hình chạy kịch bản và xử lý sự kiện từ worker trên luồng Tk."""
    current = getattr(owner, "rehearsal_window", None)
    if current is not None and current.winfo_exists():
        current.deiconify()
        current.lift()
        return
    window = tk.Toplevel(owner)
    owner.rehearsal_window = window
    window.title("Token Ring Lab · Tập trình diễn Sprint 3")
    window.geometry("820x620")
    panel = ttk.Frame(window, padding=18)
    panel.pack(fill="both", expand=True)
    ttk.Label(panel, text="Chạy kịch bản tự động", font=("Segoe UI", 19, "bold")).pack(anchor="w")
    ttk.Label(panel, text="Bốn nút TCP localhost · Kho thử riêng",
              font=("Segoe UI", 11)).pack(anchor="w")
    act_label = tk.StringVar(value="Đang khởi động các nút…")
    step_label = tk.StringVar()
    ring_label = tk.StringVar()
    for value in (act_label, step_label, ring_label):
        ttk.Label(panel, textvariable=value, wraplength=740).pack(anchor="w", pady=(7, 0))
    table_frame = ttk.Frame(panel)
    table_frame.pack(fill="both", expand=True, pady=12)
    table = ttk.Treeview(table_frame, columns=("case", "title", "result"), show="headings", height=12)
    scrollbar = ttk.Scrollbar(table_frame, orient="vertical", command=table.yview)
    table.configure(yscrollcommand=scrollbar.set)
    scrollbar.pack(side="right", fill="y")
    for key, title, size in (("case", "Ca", 65), ("title", "Tình huống", 260),
                             ("result", "Kết quả", 410)):
        table.heading(key, text=title)
        table.column(key, width=size)
    for _, cases in ACTS:
        for case, title, _ in cases:
            table.insert("", "end", iid=case, values=(case, title, "Chờ"))
    table.pack(side="left", fill="both", expand=True)
    controls = ttk.Frame(panel)
    controls.pack(fill="x")
    updates = SimpleQueue()
    stopped, resume = Event(), Event()
    continuation = ttk.Button(controls, text="Tiếp tục hồi sau", command=resume.set)
    continuation.state(("disabled",))
    continuation.pack(side="left")
    stop_button = ttk.Button(controls, text="Dừng bản tập", command=stopped.set)
    stop_button.pack(side="left", padx=8)

    poll_timer = None

    def poll(again):
        nonlocal poll_timer
        poll_timer = None
        batch = []
        finished = False
        for _ in range(100):
            try:
                update = updates.get_nowait()
            except Empty:
                break
            batch.append(update)
            kind, *data = update
            if kind == "act":
                continuation.state(("disabled",))
                act_label.set(data[0])
            elif kind == "case":
                case, title = data
                step_label.set(f"Đang chạy {case} · {title}")
                table.set(case, "result", "Đang chạy")
                table.see(case)
            elif kind == "result":
                case, passed, detail = data
                table.set(case, "result", ("Đạt · " if passed else "Chưa đạt · ") + detail)
                step_label.set(f"{case} · {detail}")
            elif kind == "state":
                active, monitors, holders, hop = data
                last = f" · {hop[0]} → {hop[1]} · seq {hop[2]} · đời {hop[3]}" if hop else ""
                ring_label.set(f"Đang chạy: {', '.join(active) or '—'} · "
                               f"Monitor: {' / '.join(monitors) or '—'} · "
                               f"Giữ token: {' / '.join(holders) or '—'}{last}")
            elif kind == "pause":
                step_label.set(f"Tạm nghỉ. Bấm Tiếp tục để chạy {data[0]}.")
                continuation.state(("!disabled",))
            elif kind == "finished":
                step_label.set(data[0])
                continuation.state(("disabled",))
                stop_button.configure(text="Đóng", command=window.destroy)
                finished = True
                break
        if on_updates is not None and batch:
            on_updates(batch)
        if not finished:
            poll_timer = window.after(100, again, again)

    def close():
        stopped.set()
        resume.set()
        if poll_timer is not None:
            window.after_cancel(poll_timer)
        if on_updates is not None and stop_button["text"] != "Đóng":
            on_updates([("finished", "Đã đóng cửa sổ bản tập.")])
        window.destroy()

    window.protocol("WM_DELETE_WINDOW", close)
    if on_updates is not None:
        on_updates([("start",)])
    runner = Rehearsal(updates, stopped, resume, compact_event=compact_event)
    Thread(target=runner.run, name="tv4-rehearsal", daemon=True).start()
    poll(poll)
