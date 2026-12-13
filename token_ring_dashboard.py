"""Bảng điều khiển Token Ring và chế độ mô phỏng trên một máy."""

from collections import deque
from concurrent.futures import Future
from copy import deepcopy
from dataclasses import dataclass, field
import argparse
from datetime import datetime
import json
from pathlib import Path
from queue import Empty, SimpleQueue
import socket
from time import monotonic
import tkinter as tk
from tkinter import ttk
from typing import Callable
from uuid import uuid4

MEMBERS = ("M1", "M2", "M3", "M4")
DEVICES = {
    "DEV-01": "Máy chiếu Sony",
    "DEV-02": "Kit Arduino #02",
    "DEV-03": "Kit Arduino #03",
}
PAGE = "#eef3f8"
CARD = "#ffffff"
INK = "#14233c"
MUTED = "#526480"
LOG_LIMIT = 2000
CRASH_NOTICE = "Nút đã dừng do giả lập. Đóng rồi mở lại cửa sổ để gia nhập vòng."


class DemoRing:
    """Mô phỏng tầng gửi bằng hàng đợi, mỗi bước giao đúng một gói."""

    def __init__(self):
        self.state = {
            device: {"status": "AVAILABLE", "by": None} for device in DEVICES
        }
        self.pending = {node: deque() for node in MEMBERS}
        self.seq = 0

    def submit(self, node: str, device: str, borrow: bool) -> Future[bool]:
        future = Future()
        self.pending[node].append((device, borrow, future))
        return future

    def step(self):
        sender = MEMBERS[self.seq % len(MEMBERS)]
        self.seq += 1
        target = MEMBERS[self.seq % len(MEMBERS)]
        if self.pending[target]:
            device, borrow, future = self.pending[target].popleft()
            entry = self.state[device]
            accepted = entry["status"] == "AVAILABLE" if borrow else entry["by"] == target
            if accepted:
                entry.update(status="BORROWED" if borrow else "AVAILABLE",
                             by=target if borrow else None)
            future.set_result(accepted)
        return sender, target, {"seq": self.seq}


REQUEST_EVENTS = {"UI_REQUEST", "REQUEST_QUEUED", "REQUEST_ENTER_CS", "REQUEST_DONE", "REQUEST_CANCELLED"}
CONTROL_MESSAGES = {"ELECTION", "COORDINATOR", "JOIN_REQUEST", "STATE_SYNC", "EPOCH_PROPOSE",
                    "EPOCH_VOTE", "TOKEN_LOST"}


def compact_event(kind, data):
    """Chỉ lấy các trường cần cho nhật ký, không chuyển bản sao kho qua UDP."""
    if kind in REQUEST_EVENTS | {"TOKEN", "ROLE_CHANGED", "QUORUM_CHANGED"}:
        fields = ("request_id", "device_id", "action", "result", "status", "monitor",
                  "frozen", "can_write", "epoch", "seq", "from", "to")
        return {key: data[key] for key in fields if key in data}
    if kind in ("MESSAGE_SENT", "MESSAGE_RECEIVED", "MESSAGE_DROPPED"):
        message = data.get("message", data)
        message_type = message.get("type")
        if message_type in CONTROL_MESSAGES | {"TOKEN", "TOKEN_ACK"}:
            return {**{key: message[key] for key in ("type", "from", "to", "epoch", "seq",
                                                     "new_epoch") if key in message},
                    "reason": data.get("reason")}
    return None


@dataclass
class JournalEntry:
    title: str
    detail: list[str] = field(default_factory=list)
    request_id: str = ""
    node: str = ""
    operation: str = "yêu cầu"
    device: str = ""
    result: str = ""
    entered: tuple | None = None
    handoff: tuple | None = None
    steps_only: bool = False
    order: int = 0

    def lines(self):
        title = self.title
        if self.request_id:
            title = f"{self.node} gửi yêu cầu {self.operation} {self.device}".rstrip()
        parts = [title, *("    ↳ " + line for line in self.detail)]
        if self.result:
            parts.append(f"    {self.node} · {self.result} · {self.operation} {self.device}".rstrip())
        return parts


class ObserverJournal:
    """Gom sự kiện có cùng request_id và cập nhật một dòng cho đoạn token rảnh."""

    def __init__(self, capacity=240):
        self.capacity = capacity
        self.entries = deque()
        self.raw_steps = deque(maxlen=capacity)
        self.order = 0
        self.requests = {}
        self.idle = None
        self.last_receipt = None
        self.active = None
        self.epoch = None
        self.changed = False

    def _append(self, entry):
        self.order += 1
        entry.order = self.order
        if entry.steps_only:
            self.raw_steps.append(entry)
            self.changed = True
            return
        if len(self.entries) == self.capacity:
            expired = self.entries.popleft()
            if self.idle and self.idle[0] is expired:
                self.idle = None
            if expired.request_id:
                self.requests.pop(expired.request_id, None)
        self.entries.append(entry)
        self.changed = True

    def note(self, title):
        self.idle = None
        self._append(JournalEntry(title))

    def topology(self, members, epoch):
        active = set(members)
        if self.active is not None:
            for node in sorted(self.active - active):
                self.note(f"{node} · mất liên lạc")
            for node in sorted(active - self.active):
                self.note(f"{node} · hoạt động trở lại")
        if self.epoch is not None and epoch is not None and epoch != self.epoch:
            self.note(f"Đổi đời token: {self.epoch} → {epoch}")
        self.active, self.epoch = active, epoch

    def _request(self, node, kind, data):
        request_id = data.get("request_id")
        if not isinstance(request_id, str) or not request_id:
            return
        entry = self.requests.get(request_id)
        if entry is None:
            entry = JournalEntry("", request_id=request_id, node=node)
            self._append(entry)
            self.requests[request_id] = entry
        self.idle = None
        if data.get("action") in ("BORROW", "RETURN"):
            entry.operation = "MƯỢN" if data["action"] == "BORROW" else "TRẢ"
        entry.device = data.get("device_id") or entry.device
        if kind == "REQUEST_QUEUED" and not entry.detail and not entry.result:
            entry.detail.append("Đang chờ token")
        elif kind == "REQUEST_ENTER_CS" and not entry.result:
            received = (data.get("epoch"), data.get("seq"))
            if received != entry.entered:
                entry.entered = received
                entry.handoff = None
                entry.detail.append(f"Token tới {node} (seq {received[1]}) · bắt đầu xử lý")
        elif kind in ("REQUEST_DONE", "REQUEST_CANCELLED"):
            entry.result = data.get("result") or "Đã hủy"
        self.changed = True

    def _receipt(self, data, active_count):
        epoch, seq = data.get("epoch"), data.get("seq")
        if type(epoch) is not int or type(seq) is not int:
            return
        previous = self.last_receipt
        if previous is not None and (epoch, seq) <= previous:
            return
        self.last_receipt = (epoch, seq)
        if (active_count < 2 or data.get("action") != "received"
                or any(not request.result and (self.active is None or request.node in self.active)
                       for request in self.requests.values())
                or any(request.entered == (epoch, seq) for request in self.requests.values())):
            self.idle = None
            return
        if self.idle is None or previous != (epoch, seq - 1) or self.idle[1] != active_count:
            entry = JournalEntry("")
            self._append(entry)
            self.idle = (entry, active_count, seq - 1)
        entry, members, start = self.idle
        rounds, remainder = divmod(seq - start, members)
        count = f"{rounds} vòng rảnh" if rounds else f"{remainder} chặng rảnh"
        if rounds and remainder:
            count += f" + {remainder} chặng"
        entry.title = f"🔄 Token đi {count} (seq {start}→{seq})"
        self.changed = True

    def consume(self, node, kind, data, active_count):
        if kind in REQUEST_EVENTS:
            self._request(node, kind, data)
            return
        action, epoch, seq = data.get("action"), data.get("epoch"), data.get("seq")
        message, sender, target = data.get("type"), data.get("from"), data.get("to")
        if kind == "TOKEN" and action in ("created", "received"):
            self._receipt(data, active_count)
            if action == "created":
                self.note(f"{node} tạo token mới · đời {epoch} · seq {seq}")
        if kind == "TOKEN" and action == "passed" and type(seq) is int:
            for entry in self.requests.values():
                if entry.node == node and not entry.result and entry.entered == (epoch, seq - 1):
                    handoff = (epoch, seq, target)
                    if entry.handoff != handoff:
                        entry.handoff = handoff
                        entry.detail.append(f"{node} xử lý yêu cầu, chuyển token cho {target} (seq {seq})")
                        self.changed = True
        if kind == "MESSAGE_RECEIVED" and message == "TOKEN_ACK":
            for entry in self.requests.values():
                confirmation = f"{sender} xác nhận đã nhận token (seq {seq})"
                if entry.node == node and entry.handoff == (epoch, seq, sender) and confirmation not in entry.detail:
                    entry.detail.append(confirmation)
                    self.changed = True
        if message in ("TOKEN", "TOKEN_ACK") and kind in ("MESSAGE_SENT", "MESSAGE_RECEIVED"):
            direction = "Gửi" if kind == "MESSAGE_SENT" else "Nhận"
            self._append(JournalEntry(f"{direction} {message} · {sender} → {target} · seq {seq}",
                                      steps_only=True))
        elif kind == "MESSAGE_DROPPED":
            self.note(f"{node} bỏ {message} · {data.get('reason')} · seq {seq if seq is not None else '—'}")
        elif kind == "MESSAGE_SENT" and message in CONTROL_MESSAGES:
            next_epoch = data.get("new_epoch")
            self.note(f"{message} · {sender} → {target}" +
                      (f" · đời {next_epoch}" if next_epoch is not None else ""))
        elif kind == "ROLE_CHANGED":
            status = f"Đóng băng {data['frozen']:g} giây" if isinstance(data.get("frozen"), (int, float)) else data.get("status")
            if status == "CRASHED":
                for entry in self.requests.values():
                    if entry.node == node and not entry.result:
                        entry.result = "Chưa nhận kết quả · máy đã dừng"
            self.note(f"{node} · {status or 'Đổi trạng thái'} · Monitor {data.get('monitor') or '—'}")
        elif kind == "QUORUM_CHANGED":
            self.note(f"{node} · {'Cho phép mượn/trả' if data.get('can_write') else 'Chỉ xem'}")


class ObserverFeed:
    """Chia sẻ lượt nhận token và trạng thái quan sát, độc lập với vòng TCP."""

    def __init__(self, node_id, config):
        self.node_id = node_id
        self.cluster = config.get("cluster_id", "lab-demo-01")
        self.endpoints = {
            entry["id"]: (socket.gethostbyname(entry["host"]), entry["port"])
            for entry in config["nodes"]
        }
        timeouts = config.get("timeouts", {})
        self.peer_timeout = float(timeouts.get("NODE_DEAD", 3))
        self.token_timeout = float(timeouts.get("TOKEN_TIMEOUT", 6))
        self.next_report = 0
        self.peer_reports = {}
        self.last_token = None
        self.socket = socket.socket(socket.AF_INET, socket.SOCK_DGRAM)
        try:
            self.socket.bind(("0.0.0.0", self.endpoints[node_id][1]))
            self.socket.setblocking(False)
        except OSError:
            self.socket.close()
            raise

    def _send(self, kind, data, excluded):
        packet = json.dumps({"cluster": self.cluster, "node": self.node_id,
                             "kind": kind, "data": data}).encode("utf-8")
        for peer, address in self.endpoints.items():
            if peer != self.node_id and peer not in excluded:
                try:
                    self.socket.sendto(packet, address)
                except OSError:
                    continue

    def received_token(self, data, excluded, now):
        token = {key: data[key] for key in ("epoch", "seq", "from", "action")}
        self._record_token(self.node_id, token, now)
        self._send("token", token, excluded)

    def _record_token(self, node, data, now):
        epoch, seq, source = data.get("epoch"), data.get("seq"), data.get("from")
        if (type(epoch) is not int or type(seq) is not int or min(epoch, seq) < 0
                or not isinstance(source, str) or source not in self.endpoints):
            return
        order = (epoch, seq)
        if self.last_token is None or order > self.last_token[0]:
            self.last_token = (order, source, node, now)

    def publish_status(self, snapshot, excluded, now):
        if snapshot.get("status") != "ACTIVE" or now < self.next_report:
            return
        self.next_report = now + 0.7
        fields = {name: snapshot[name] for name in ("epoch", "monitor", "members_alive")}
        self._send("status", fields, excluded)

    def receive(self, excluded, now):
        for _ in range(100):
            try:
                packet, address = self.socket.recvfrom(4096)
            except ConnectionResetError:
                continue
            except OSError:
                break
            try:
                report = json.loads(packet)
            except (ValueError, UnicodeError):
                continue
            if not isinstance(report, dict) or report.get("cluster") != self.cluster:
                continue
            node, data = report.get("node"), report.get("data")
            if (not isinstance(node, str) or node == self.node_id or node in excluded
                    or node not in self.endpoints or address[0] != self.endpoints[node][0]
                    or not isinstance(data, dict)):
                continue
            if report.get("kind") == "token":
                self._record_token(node, data, now)
                yield node, "TOKEN", data
            elif report.get("kind") == "event":
                kind = data.get("kind")
                payload = data.get("payload")
                if isinstance(kind, str) and isinstance(payload, dict):
                    yield node, kind, payload
            elif report.get("kind") == "status":
                epoch, monitor, active = data.get("epoch"), data.get("monitor"), data.get("members_alive")
                if (type(epoch) is int and epoch >= 0 and
                        (monitor is None or isinstance(monitor, str) and monitor in self.endpoints)
                        and isinstance(active, list)
                        and all(isinstance(member, str) and member in self.endpoints for member in active)):
                    previous = self.peer_reports.get(node)
                    if previous is None or now - previous[0] > self.peer_timeout or epoch >= previous[1]["epoch"]:
                        self.peer_reports[node] = (now, data)

    def ring_status(self, local, excluded, now):
        reports = [
            (peer, seen, data)
            for peer, (seen, data) in self.peer_reports.items()
            if peer not in excluded and now - seen <= self.peer_timeout
        ]
        if local.get("status") == "CRASHED":
            # Cửa sổ còn mở sau khi lõi cục bộ dừng vẫn có thể theo dõi các peer.
            if not reports:
                return {"epoch": local.get("epoch"), "monitor": None, "members_alive": []}
            _, _, latest = max(reports, key=lambda report: (
                report[2]["epoch"], report[0] == report[2]["monitor"], report[1]
            ))
            status = {**latest, "members_alive": [
                member for member in latest["members_alive"] if member != self.node_id
            ]}
        else:
            status = local
        active = set(status["members_alive"])
        candidates = {data["monitor"] for peer, _, data in reports
                      if peer in active and data["epoch"] == status.get("epoch")
                      and data["monitor"] in active}
        if status.get("monitor") in active:
            candidates.add(status["monitor"])
        return {**status, "monitor_candidates": [node for node in self.endpoints if node in candidates]}

    def latest_hop(self, status, now):
        if self.last_token is None:
            return None
        (epoch, seq), source, target, seen = self.last_token
        if (epoch == status.get("epoch") and target in status["members_alive"]
                and now - seen <= self.token_timeout):
            return source, target, seq
        return None


class RingView(ttk.Frame):
    """Giao diện nhận thao tác qua callback và nhận trạng thái qua update_token."""

    def __init__(
        self,
        parent,
        members: tuple[str, ...],
        submit: Callable[[str, str, bool], Future[bool]],
        *,
        local_id: str | None = None,
        observer: bool = False,
        address: str = "127.0.0.1",
        addresses: dict[str, str] | None = None,
    ):
        local_id = local_id or members[0]
        if local_id not in members:
            raise ValueError("Máy cục bộ phải thuộc danh sách thành viên.")
        super().__init__(parent, padding=20, style="Page.TFrame")
        style = ttk.Style(self)
        style.theme_use("clam")
        self._dark = False
        self.projecting = False
        self._last_target = None
        self._last_sender = None
        self._token_caption = "Màu xanh đậm: máy vừa xử lý token"
        self.members = members
        self.active_members = set(members)
        self.monitor_id = None
        self.monitor_candidates = ()
        self.local_id = local_id
        self.observer = observer
        self.addresses = addresses or {}
        self.connection_states = {node: "Chưa có thông tin" for node in members}
        self.submit = submit
        self.can_write = True
        self.local_crashed = False
        self.pending_request = None
        self.device = tk.StringVar(value=next(iter(DEVICES)))
        self.status = {node: tk.StringVar(value="Sẵn sàng") for node in members}
        self.controls = {}
        self.logs = []
        self.system_events = deque(maxlen=LOG_LIMIT)
        self.journal = ObserverJournal() if observer else None
        self.rehearsal_journal = None
        self.showing_rehearsal = False
        self.ring_canvas = None
        self.connections = None

        header = tk.Frame(self, bg=CARD, padx=16, pady=12)
        header.pack(fill="x", pady=(0, 10))
        self.theme_button = ttk.Button(
            header, style="Theme.TButton", width=2, command=self.toggle_theme
        )
        self.theme_button.pack(side="right", anchor="n")
        heading = tk.Frame(header, bg=CARD)
        heading.pack(side="left")
        self._label(heading, "Token Ring Lab", size=20, bold=True).pack(anchor="w")
        self._label(heading, "Mượn trả thiết bị phòng lab", color=MUTED).pack(anchor="w")

        identity = tk.Frame(self, bg=CARD, padx=16, pady=12)
        identity.pack(fill="x", pady=(0, 12))
        self._label(identity, "Máy hiện tại:").pack(side="left")
        self._label(identity, f"   Máy {local_id}   ", size=12, bold=True).pack(side="left")
        self._label(identity, f"Địa chỉ IP:  {address}", color=MUTED).pack(side="right")

        local_panel = tk.Frame(self, bg=PAGE)
        if observer:
            navigation = tk.Frame(self, bg=PAGE)
            navigation.pack(fill="x", pady=(0, 10))
            self.tab_buttons = []
            for label in (f"Thao tác máy {local_id}", "Giám sát"):
                index = len(self.tab_buttons)
                button = ttk.Button(
                    navigation, text=label, width=16, takefocus=True,
                    command=lambda index=index: self.tabs.select(index),
                )
                button.pack(side="left", padx=(0, 6))
                self.tab_buttons.append(button)
            style.layout("Dashboard.TNotebook.Tab", [])
            self.tabs = ttk.Notebook(self, style="Dashboard.TNotebook")
            self.tabs.bind("<<NotebookTabChanged>>", self._update_tab_buttons)
            self.tabs.pack(fill="both", expand=True)
            local_panel = tk.Frame(self.tabs, bg=PAGE)
            self.tabs.add(local_panel, text=f"Thao tác máy {local_id}")
        else:
            local_panel.pack(fill="both", expand=True)

        inventory = tk.Frame(local_panel, bg=CARD, padx=16, pady=14)
        inventory.pack(fill="x", pady=(0, 10))
        self._label(inventory, "Kho thiết bị", size=14,
                    bold=True).pack(anchor="w", pady=(0, 12))
        self.table = ttk.Treeview(
            inventory, columns=("id", "name", "status", "owner"), show="headings", height=3
        )
        for column, label, width in (
            ("id", "Mã", 90), ("name", "Thiết bị", 210),
            ("status", "Trạng thái", 130), ("owner", "Máy đang mượn", 140),
        ):
            self.table.heading(column, text=label)
            self.table.column(column, width=width)
        for device, name in DEVICES.items():
            self.table.insert("", "end", iid=device, values=(device, name, "—", "—"))
        self.table.pack(fill="x")
        self.table.selection_set(self.device.get())
        self.table.bind("<<TreeviewSelect>>", self._select_device)

        panel = tk.Frame(local_panel, bg=PAGE)
        panel.pack(fill="x", pady=(8, 12))
        for node in (local_id,):
            card = tk.Frame(panel, bg=CARD)
            card.pack(fill="x")
            tk.Frame(card, height=4, bg="#2563eb").pack(fill="x")
            body = tk.Frame(card, bg=CARD, padx=12, pady=10)
            body.pack(fill="both", expand=True)
            self._label(body, f"Máy {node}", size=14, bold=True).pack(anchor="w", pady=(0, 6))
            buttons = []
            for label, borrow, button_style in (
                ("Mượn", True, "Borrow.TButton"), ("Trả", False, "Return.TButton")
            ):
                button = ttk.Button(
                    body, text=label, style=button_style,
                    command=lambda node=node, borrow=borrow: self.request(
                        node, self.device.get(), borrow
                    ),
                )
                button.pack(fill="x", pady=(5, 0))
                buttons.append(button)
            self.controls[node] = buttons
            self._label(body, variable=self.status[node], color=MUTED,
                        wraplength=550).pack(anchor="w", pady=(10, 0))

        journal = tk.Frame(local_panel, bg=CARD, padx=16, pady=12)
        journal.pack(fill="both", expand=True)
        self._label(journal, f"Nhật ký máy {local_id}", size=14, bold=True).pack(anchor="w")
        self.log = self._make_log(journal)
        if observer:
            self._build_observer()
        self._theme_widgets = list(self._collect_theme_widgets(self))
        self._apply_theme()

    def _make_log(self, parent):
        content = tk.Frame(parent, bg=CARD)
        content.pack(fill="both", expand=True, pady=(8, 0))
        log = tk.Text(content, height=7, state="disabled", wrap="word",
                      bg="#f6f8fc", fg=INK, relief="flat", padx=8, pady=6,
                      font=("Consolas", 10))
        scrollbar = ttk.Scrollbar(content, orient="vertical", command=log.yview)
        scrollbar.pack(side="right", fill="y")
        log.configure(yscrollcommand=scrollbar.set)
        log.pack(side="left", fill="both", expand=True)
        self.logs.append(log)
        return log

    def _update_tab_buttons(self, _event=None):
        selected = self.tabs.index(self.tabs.select())
        for index, button in enumerate(self.tab_buttons):
            button.configure(
                style="ActiveTab.TButton" if index == selected else "PageTab.TButton"
            )

    def _build_observer(self):
        monitor = tk.Frame(self.tabs, bg=PAGE)
        self.tabs.add(monitor, text="Giám sát")
        overview = tk.Frame(monitor, bg=CARD, padx=16, pady=12)
        overview.pack(fill="x", pady=(0, 10))
        heading = tk.Frame(overview, bg=CARD)
        heading.pack(fill="x")
        self._label(heading, "Vòng token", size=14, bold=True).pack(side="left")
        self.projector = ttk.Button(heading, text="Trình chiếu", command=self.toggle_projector)
        self.projector.pack(side="right")
        ttk.Button(heading, text="Chạy kịch bản tự động", command=self.open_sprint3).pack(
            side="right", padx=(0, 8)
        )
        self.winfo_toplevel().bind("<Escape>", self.exit_projector, add="+")
        self.summary = tk.StringVar(value="Đang chờ trạng thái vòng")
        self._label(overview, variable=self.summary, color=MUTED).pack(anchor="w")
        self.ring_canvas = tk.Canvas(overview, height=120, highlightthickness=0)
        self.ring_canvas.pack(fill="x", pady=(8, 0))
        self.ring_canvas.bind("<Configure>", lambda event: self._highlight_token())
        machines = tk.Frame(monitor, bg=CARD, padx=16, pady=12)
        machines.pack(fill="x", pady=(0, 10))
        self._label(machines, "Máy tham gia kết nối", size=14, bold=True).pack(anchor="w")
        self.connections = ttk.Treeview(
            machines, columns=("id", "address", "status", "role"), show="headings",
            height=min(len(self.members), 6),
        )
        for column, label, width in (("id", "ID máy", 80),
                                    ("address", "Địa chỉ", 160),
                                    ("status", "Trạng thái", 190),
                                    ("role", "Vai trò", 100)):
            self.connections.heading(column, text=label)
            self.connections.column(column, width=width)
        self.connections.pack(fill="x", pady=(10, 0))
        for node in self.members:
            self.connections.insert(
                "", "end", iid=node,
                values=(node, self.addresses.get(node, "—"), self.connection_states[node], "—"),
            )
        journal = tk.Frame(monitor, bg=CARD, padx=16, pady=12)
        journal.pack(fill="both", expand=True)
        self._label(journal, "Nhật ký toàn hệ thống", size=14, bold=True).pack(anchor="w")
        filters = ("Tất cả", "TOKEN", "ELECTION", "JOIN")
        self.log_filter = tk.StringVar(value=filters[0])
        toolbar = tk.Frame(journal, bg=CARD)
        toolbar.pack(fill="x", pady=(6, 0))
        selector = ttk.Combobox(toolbar, values=filters, textvariable=self.log_filter,
                                state="readonly", width=14)
        selector.pack(side="left")
        self.summary_tab = ttk.Button(toolbar, text="Tóm tắt", command=lambda: self.show_summary(True))
        self.summary_tab.pack(side="left", padx=(8, 0))
        self.raw_tab = ttk.Button(toolbar, text="Nhật ký gốc", command=lambda: self.show_summary(False))
        self.raw_tab.pack(side="left", padx=(5, 0))
        self.detail_steps = tk.BooleanVar(value=False)
        self.step_checkbox = ttk.Checkbutton(toolbar, text="Hiện từng bước token",
                                             variable=self.detail_steps, command=self.render_journal,
                                             style="Journal.TCheckbutton")
        selector.bind("<<ComboboxSelected>>", lambda _event: self.show_summary(False))
        self.token_status = tk.StringVar(value="Token: đang chờ")
        self.rehearsal_status = tk.StringVar()
        self.rehearsal_metrics = tk.StringVar()
        self.journal_status_section = ttk.Frame(journal, style="Card.TFrame")
        self.journal_status_row = ttk.Frame(self.journal_status_section, style="Card.TFrame")
        self.journal_status_row.pack(fill="x")
        self.journal_status = self._label(self.journal_status_row, variable=self.token_status, color=MUTED)
        self.journal_status.pack(side="left")
        self.journal_source_button = ttk.Button(
            self.journal_status_row, style="PageTab.TButton",
            command=lambda: self.select_journal_source(not self.showing_rehearsal))
        self.system_log = self._make_log(journal)
        self.rehearsal_metrics_label = self._label(
            self.journal_status_section, variable=self.rehearsal_metrics, color=MUTED)
        self.summary_log = self._make_log(journal)
        self.summary_rows = []
        self.summary_content = ""
        self.show_summary(True)
        self.tabs.select(monitor)

    def open_sprint3(self):
        from tv4_sprint3 import open_rehearsal

        open_rehearsal(self, compact_event=compact_event, on_updates=self.update_rehearsal_journal)

    def select_journal_source(self, rehearsal):
        self.showing_rehearsal = rehearsal
        self.journal_status.configure(textvariable=self.rehearsal_status if rehearsal else self.token_status)
        self.journal_source_button.configure(text="Xem nhật ký chính" if rehearsal else "Xem bản tập Sprint 3")
        self.summary_rows = []
        self.summary_content = None
        self.show_summary(True)
        self.summary_log.see("end")

    def update_rehearsal_journal(self, updates):
        for kind, *data in updates:
            if kind == "start":
                self.rehearsal_journal = ObserverJournal(capacity=800)
                self.rehearsal_active_count = len(self.members)
                self.rehearsal_status.set("Bản tập Sprint 3 · Đang khởi động")
                self.rehearsal_metrics.set("Số liệu TCP localhost · Đang chờ mẫu")
                self.journal_source_button.pack(side="right", padx=(8, 0))
                self.select_journal_source(True)
            journal = self.rehearsal_journal
            if kind == "act":
                journal.note(data[0])
            elif kind == "case":
                case, title = data
                journal.note(f"{case} · Bắt đầu: {title}")
            elif kind == "result":
                case, passed, detail = data
                journal.note(f"{case} · {'Đạt' if passed else 'Chưa đạt'} · {detail}")
            elif kind == "pause":
                journal.note(f"Tạm nghỉ · Bấm Tiếp tục hồi sau để chạy {data[0]}")
            elif kind == "metrics":
                self.show_rehearsal_metrics(data[0])
            elif kind == "finished":
                journal.note(data[0])
                self.rehearsal_status.set("Bản tập Sprint 3 · Đã kết thúc")
            elif kind == "state":
                active = data[0]
                self.rehearsal_active_count = len(active)
                journal.topology(active, None)
            elif kind == "event":
                node, event, payload = data
                previous = journal.last_receipt
                journal.consume(node, event, payload, self.rehearsal_active_count)
                if journal.last_receipt != previous:
                    epoch, seq = journal.last_receipt
                    self.rehearsal_status.set(f"Bản tập Sprint 3 · Token: {node} · seq {seq} · đời {epoch}")
        if self.showing_rehearsal and self.summary_visible and self.rehearsal_journal.changed:
            self.render_journal()

    def show_rehearsal_metrics(self, report):
        def average(samples, unit, precision):
            if not samples:
                return "—"
            return f"{sum(samples) / len(samples):.{precision}f} {unit}"

        hops = report["hops"]["samples"]
        waits = report["wait_seconds"]
        counts = report["messages_per_cs"]
        rounds = report["token_round_seconds"]
        self.rehearsal_metrics.set(
            f"Trung bình · Chờ vào vùng găng {average(waits, 's', 2)}"
            f" · {average(hops, 'chặng', 1)}\n"
            f"TOKEN + ACK khi chờ {average(counts, 'gói', 1)}"
            f" · Một vòng {average(rounds, 's', 2)} · {len(counts)} mẫu yêu cầu"
        )

    def toggle_projector(self):
        window = self.winfo_toplevel()
        self._set_projector(not window.attributes("-fullscreen"))

    def exit_projector(self, _event=None):
        if self.projecting:
            self._set_projector(False)

    def _set_projector(self, enabled):
        self.projecting = enabled
        self.winfo_toplevel().attributes("-fullscreen", enabled)
        self.projector.configure(text="Thoát trình chiếu (Esc)" if enabled else "Trình chiếu")
        self.connections.configure(style="Projector.Treeview" if enabled else "Treeview")
        self._highlight_token()

    def show_summary(self, enabled):
        self.summary_visible = enabled
        self.summary_tab.configure(style="ActiveTab.TButton" if enabled else "PageTab.TButton")
        self.raw_tab.configure(style="PageTab.TButton" if enabled else "ActiveTab.TButton")
        self.rehearsal_metrics_label.pack_forget()
        if enabled:
            self.system_log.master.pack_forget()
            self.step_checkbox.pack(side="left", padx=(10, 0))
            self.journal_status_section.pack(fill="x", pady=(6, 0))
            if self.showing_rehearsal:
                self.rehearsal_metrics_label.pack(anchor="w", pady=(4, 0))
            self.summary_log.master.pack(fill="both", expand=True, pady=(8, 0))
            self.render_journal()
        else:
            self.summary_log.master.pack_forget()
            self.step_checkbox.pack_forget()
            self.journal_status_section.pack_forget()
            self.system_log.master.pack(fill="both", expand=True, pady=(8, 0))
            self._refresh_system_log()

    def render_journal(self):
        journal = self.rehearsal_journal if self.showing_rehearsal else self.journal
        journal.changed = False
        entries = journal.entries
        if self.detail_steps.get():
            entries = sorted([*entries, *journal.raw_steps], key=lambda entry: entry.order)
        lines = [(entry.order, index, line) for entry in entries
                 for index, line in enumerate(entry.lines())]
        content = "".join(line + "\n" for _, _, line in lines)
        if content == self.summary_content:
            return
        log = self.summary_log
        following = log.yview()[1] >= 1.0
        read_row = int(log.index("@0,0").split(".")[0]) - 1
        anchor = self.summary_rows[read_row] if read_row < len(self.summary_rows) else None
        self.summary_rows = [(order, index) for order, index, _ in lines]
        self.summary_content = content
        log.configure(state="normal")
        log.delete("1.0", "end")
        log.insert("end", content)
        if following:
            log.see("end")
        elif anchor is not None:
            next_row = next((index for index, key in enumerate(self.summary_rows, start=1)
                             if key >= anchor), len(lines) or 1)
            log.yview(f"{next_row}.0")
        log.configure(state="disabled")

    def update_connection(self, node, status):
        """Tầng kết nối gọi trên luồng Tk để báo trạng thái thực."""
        self.connection_states[node] = status
        if self.connections is not None:
            if node in self.monitor_candidates:
                role = "Chưa thống nhất"
            else:
                role = "Monitor" if node == self.monitor_id else "—"
            self.connections.item(
                node, values=(node, self.addresses.get(node, "—"), status,
                              role),
                tags=("offline",) if node not in self.active_members else (),
            )

    def _collect_theme_widgets(self, parent):
        for widget in parent.winfo_children():
            if isinstance(widget, tk.Frame) and widget["bg"] in (PAGE, CARD):
                yield widget, widget["bg"], None
            elif isinstance(widget, tk.Label):
                yield widget, CARD, widget["fg"]
            yield from self._collect_theme_widgets(widget)

    def toggle_theme(self):
        self._dark = not self._dark
        self._apply_theme()

    def _apply_theme(self):
        colors = {
            PAGE: "#0f172a", CARD: "#1e293b", INK: "#f1f5f9", MUTED: "#cbd5e1"
        } if self._dark else {}
        page, ink, muted = (colors.get(color, color) for color in (PAGE, INK, MUTED))
        field = "#111c30" if self._dark else "#f6f8fc"
        header = "#283952" if self._dark else "#e8eef7"
        selected = "#24477a" if self._dark else "#dbeafe"
        style = ttk.Style(self)
        style.configure("Page.TFrame", background=page)
        style.configure("Card.TFrame", background=colors.get(CARD, CARD))
        style.configure("Journal.TCheckbutton", background=colors.get(CARD, CARD), foreground=ink)
        style.configure("Dashboard.TNotebook", background=page, borderwidth=0)
        style.configure("TNotebook", background=page, borderwidth=0)
        style.configure("TNotebook.Tab", background=header, foreground=ink,
                        padding=(18, 9))
        style.map("TNotebook.Tab", background=[("selected", "#7c3aed")],
                  foreground=[("selected", "white")])
        for name, background, foreground in (
            ("PageTab", header, ink), ("ActiveTab", "#7c3aed", "white")
        ):
            style.configure(f"{name}.TButton", background=background,
                            foreground=foreground, padding=(8, 5),
                            font=("Segoe UI", 10), borderwidth=0,
                            focusthickness=0)
            style.map(f"{name}.TButton", background=[("active", "#6540b5")],
                      foreground=[("active", "white")])
        if self.observer:
            self._update_tab_buttons()
        style.configure("Treeview", background=field, fieldbackground=field,
                        foreground=ink, rowheight=26, borderwidth=0)
        style.configure("Treeview.Heading", background=header, foreground=ink)
        style.configure("Projector.Treeview", rowheight=34, font=("Segoe UI", 12))
        style.map("Treeview", background=[("selected", selected)],
                  foreground=[("selected", ink)])
        if self.connections is not None:
            self.connections.tag_configure("offline", foreground="#93a4ba" if self._dark else "#77879b")
        for name, color in (("Borrow", "#2563eb"), ("Return", "#a65808"),
                            ("Batch", "#7c3aed"), ("Theme", header)):
            foreground = ink if name == "Theme" else "white"
            style.configure(f"{name}.TButton", background=color, foreground=foreground,
                            borderwidth=0, padding=(4, 2) if name == "Theme" else (10, 6))
            style.map(f"{name}.TButton",
                      background=[("disabled", header), ("active", "#344b6e")],
                      foreground=[("disabled", muted), ("active", "white")])
        for widget, background, foreground in self._theme_widgets:
            widget.configure(bg=colors.get(background, background))
            if foreground is not None:
                widget.configure(fg=colors.get(foreground, foreground))
        for log in self.logs:
            log.configure(bg=field, fg=ink, selectbackground=selected, selectforeground=ink)
        self.theme_button.configure(text="☀" if self._dark else "☾")
        self._highlight_token()

    def _highlight_token(self):
        if self.ring_canvas is None:
            return
        idle_bg, idle_fg = ("#293a50", "#e2e8f0") if self._dark else ("#e8eeeb", "#192b24")
        offline_bg, offline_fg = ("#243041", "#8b9cb2") if self._dark else ("#f3f5f7", "#8797a8")
        link_color = "#8cabc7" if self._dark else "#617a90"
        token_color = "#62d5ad" if self._dark else "#127452"
        canvas = self.ring_canvas
        canvas.configure(bg="#1e293b" if self._dark else CARD)
        canvas.delete("all")
        width = canvas.winfo_width()
        if width <= 1:
            width = 600
        spacing = width / len(self.members)
        half_width = min(40, spacing * 0.34)
        centers = {node: spacing * (index + 0.5) for index, node in enumerate(self.members)}
        running = [node for node in self.members if node in self.active_members]
        if len(running) > 1:
            for sender, target in zip(running, running[1:] + running[:1]):
                start, end = centers[sender], centers[target]
                if 0 < end - start <= spacing * 1.1:
                    points = (start + half_width + 3, 28, end - half_width - 3, 28)
                else:
                    turn_y = 62 if end > start else 84
                    points = (start, 46, start, turn_y, end, turn_y, end, 46)
                latest = (sender, target) == (self._last_sender, self._last_target)
                canvas.create_line(*points, arrow="last", fill=token_color if latest else link_color,
                                   width=3 if latest else 1.5, tags=(f"edge:{sender}:{target}",))
        for node, x in centers.items():
            offline = node not in self.active_members
            holding = not offline and node == self._last_target
            background = offline_bg if offline else "#175c48" if holding else idle_bg
            foreground = offline_fg if offline else "white" if holding else idle_fg
            canvas.create_rectangle(x - half_width, 10, x + half_width, 46, outline="",
                                    fill=background, tags=(f"node:{node}",))
            canvas.create_text(x, 28, text=node, fill=foreground,
                               font=("Segoe UI", 15 if self.projecting else 11, "bold"))
        caption = canvas.create_text(
            width / 2, 94, text=self._token_caption,
            anchor="n", justify="center", width=max(width - 24, 1),
            fill=idle_fg, font=("Segoe UI", 12 if self.projecting else 9),
        )
        caption_bounds = canvas.bbox(caption)
        height = max(120, caption_bounds[3] + 12)
        canvas.configure(height=height, scrollregion=(0, 0, width, height))

    @staticmethod
    def _label(parent, text="", *, variable=None, color=INK, size=10, bold=False,
               wraplength=0):
        return tk.Label(parent, text=text, textvariable=variable, bg=CARD, fg=color,
                        font=("Segoe UI", size, "bold" if bold else "normal"),
                        justify="left", wraplength=wraplength)

    def _select_device(self, _event):
        selected = self.table.selection()
        if selected:
            self.device.set(selected[0])

    def update_token(self, sender, target, token, state):
        """Gọi trên luồng Tk sau khi nút đích xử lý gói token."""
        self._last_target = target
        self._last_sender = sender
        self._highlight_token()
        self.update_inventory(state)
        if self.observer:
            self.summary.set(f"Mô phỏng · Lượt {token['seq']} · Máy vừa xử lý {target}")
            self.token_status.set(f"Token: {target} vừa nhận · seq {token['seq']} · đời 0")
        self.write_log(f"TOKEN #{token['seq']} đến {target} từ {sender}",
                       node=target, event_type="TOKEN")

    def update_inventory(self, state):
        for device, name in DEVICES.items():
            entry = state.get(device)
            if entry is None:
                self.table.item(device, values=(device, name, "—", "—"))
                continue
            label = "Sẵn sàng" if entry["status"] == "AVAILABLE" else "Đang mượn"
            owner = entry.get("borrowed_by", entry.get("by"))
            self.table.item(device, values=(device, name, label, owner or "—"))

    def update_snapshot(self, snapshot, *, ring_status=None, hop=None):
        self.update_inventory(snapshot["state"])
        topology = snapshot if ring_status is None else ring_status
        alive = set(topology["members_alive"])
        monitor = topology.get("monitor")
        candidates = tuple(topology.get("monitor_candidates", ()))
        self.monitor_candidates = candidates if len(candidates) > 1 else ()
        self.monitor_id = monitor if monitor in alive and not self.monitor_candidates else None
        if hop:
            sender, target, seq = hop
            caption = (f"Token mới tại {target} · Lượt {seq}" if sender == target
                       else f"Lượt nhận token gần nhất: {sender} → {target} · Lượt {seq}")
        elif ring_status is None:
            sender, target = None, snapshot.get("holder")
            caption = f"Vị trí token gần nhất mà {self.local_id} biết: {target or 'chưa rõ'}"
        else:
            sender, target = None, None
            caption = "Đang chờ sự kiện nhận token từ các máy trong vòng"
        if (sender, target, caption, alive) != (
                self._last_sender, self._last_target, self._token_caption, self.active_members):
            self._last_sender, self._last_target = sender, target
            self._token_caption, self.active_members = caption, alive
            self._highlight_token()
        for node in self.members:
            self.update_connection(node, "Đang hoạt động" if node in alive else "Không thấy")
        crashed = snapshot.get("status") == "CRASHED"
        if crashed and not self.local_crashed:
            waiting = self.pending_request is not None and not self.pending_request.done()
            if waiting:
                self.pending_request = None
            notice = f"Chưa nhận được kết quả mượn/trả. {CRASH_NOTICE}" if waiting else CRASH_NOTICE
            self.status[self.local_id].set(notice)
        self.local_crashed = crashed
        self.can_write = snapshot["can_write"] and not crashed
        if self.observer:
            access = ("Chỉ xem · Mở lại nút để gia nhập" if crashed else
                      "Cho phép mượn/trả" if self.can_write else "Chỉ xem")
            monitor_label = (f"Monitor chưa thống nhất ({' / '.join(self.monitor_candidates)})"
                             if self.monitor_candidates else f"Monitor {self.monitor_id or '—'}")
            self.summary.set(
                f"{snapshot.get('status', '—')} · {monitor_label}"
                f" · Epoch {topology.get('epoch', '—')} · {access}"
            )
            self.token_status.set(
                f"Token: {target} vừa nhận · seq {seq} · đời {topology.get('epoch', '—')}"
                if hop else (f"Token: vị trí gần nhất {target}" if target else "Token: đang chờ sự kiện nhận")
            )
        self._update_request_buttons()

    def _update_request_buttons(self):
        enabled = self.can_write and self.pending_request is None
        for button in self.controls[self.local_id]:
            button.state(("!disabled" if enabled else "disabled",))

    def request(self, node, device, borrow):
        if node != self.local_id:
            raise ValueError("Chỉ gửi yêu cầu cho máy cục bộ.")
        if self.controls[node][0].instate(("disabled",)):
            return
        label = "Mượn" if borrow else "Trả"
        self.status[node].set(f"Đang chờ token · {label} {device}")
        for button in self.controls[node]:
            button.state(("disabled",))
        self.write_log(f"{node} gửi yêu cầu {label.lower()} {device}", node=node)
        try:
            result = self.submit(node, device, borrow)
        except Exception:
            result = Future()
            result.set_exception(RuntimeError("Không gửi được yêu cầu."))
        self.pending_request = result
        self.after_idle(self._show_result, node, label, device, result)

    def _show_result(self, node, label, device, future):
        if future is not self.pending_request:
            return
        if not future.done():
            self.after(40, self._show_result, node, label, device, future)
            return
        try:
            result = future.result()
            if isinstance(result, dict):
                code = result["result"]
                outcome = {
                    "SUCCESS": "Thành công",
                    "ALREADY_BORROWED": "Thiết bị đang được mượn",
                    "NOT_BORROWER": "Máy này không mượn thiết bị",
                    "NOT_FOUND": "Không tìm thấy thiết bị",
                    "NO_QUORUM": "Không đủ nút để ghi",
                }.get(code, code)
            else:
                outcome = "Thành công" if result else "Bị từ chối"
        except Exception:
            outcome = "Không xử lý được yêu cầu"
        result_text = f"{outcome} · {label} {device}"
        self.status[node].set(f"{result_text}\n{CRASH_NOTICE}" if self.local_crashed else result_text)
        self.write_log(f"{node} · {outcome} · {label} {device}", node=node)
        self.pending_request = None
        self._update_request_buttons()

    def write_log(self, message, *, node=None, event_type=""):
        """node chỉ định máy phát sự kiện, None dùng cho thông báo cục bộ."""
        line = f"[{datetime.now():%H:%M:%S}] {message}\n"
        if node is None or node == self.local_id:
            self._append_log(self.log, line)
        if self.observer:
            self.system_events.append((event_type, line))
            if self._matches_filter(event_type):
                self._append_log(self.system_log, line)

    def _matches_filter(self, event_type):
        selected = self.log_filter.get()
        return selected == "Tất cả" or selected in event_type

    def _refresh_system_log(self, _event=None):
        self.system_log.configure(state="normal")
        self.system_log.delete("1.0", "end")
        lines = (line for kind, line in self.system_events if self._matches_filter(kind))
        self.system_log.insert("end", "".join(lines))
        self.system_log.see("end")
        self.system_log.configure(state="disabled")

    @staticmethod
    def _append_log(log, line):
        following = log.yview()[1] >= 1.0
        log.configure(state="normal")
        if not following:
            log.mark_set("reading_position", "@0,0")
            log.mark_gravity("reading_position", "left")
        log.insert("end", line)
        if int(log.index("end-1c").split(".")[0]) > LOG_LIMIT + 1:
            log.delete("1.0", "2.0")
        if following:
            log.see("end")
        else:
            log.yview("reading_position")
            log.mark_unset("reading_position")
        log.configure(state="disabled")


def open_chaos_panel(view, node):
    existing = getattr(view, "chaos_window", None)
    if existing is not None and existing.winfo_exists():
        existing.deiconify()
        existing.lift()
        existing.focus_set()
        return

    window = tk.Toplevel(view)
    view.chaos_window = window
    window.title(f"Giả lập sự cố · {view.local_id}")
    panel = ttk.Frame(window, padding=16)
    panel.pack(fill="both", expand=True)
    status = tk.StringVar()
    ttk.Label(panel, textvariable=status, wraplength=320).pack(anchor="w")
    peers = tk.Listbox(panel, selectmode="extended", exportselection=False,
                       height=min(len(view.members) - 1, 5))
    for member in view.members:
        if member != view.local_id:
            peers.insert("end", member)

    def invoke(hook, *arguments):
        if getattr(view, "local_crashed", False):
            status.set(CRASH_NOTICE)
            return
        try:
            getattr(node, hook)(*arguments)
        except Exception as error:
            status.set(f"Không thực hiện được: {error}")
        else:
            status.set("Đã gửi lệnh giả lập.")

    actions = (
        ("Hủy token", "drop_token", ()),
        ("Gửi lại token cũ (Fake Lag)", "resend_old_token", ()),
        ("Tự dừng khi nhận token", "crash_on_next_token", (True,)),
        ("Hủy tự dừng", "crash_on_next_token", (False,)),
        ("Đóng băng 4 giây", "freeze", (4,)),
        ("Bỏ gói TOKEN kế tiếp (TH14)", "drop_next", ("TOKEN",)),
        ("Bỏ gói ACK kế tiếp (TH14)", "drop_next", ("TOKEN_ACK",)),
        ("Bỏ cô lập", "isolate", ([],)),
    )
    for label, hook, args in actions:
        button = ttk.Button(panel, text=label,
                            command=lambda hook=hook, args=args: invoke(hook, *args))
        if not callable(getattr(node, hook, None)):
            button.state(("disabled",))
        button.pack(fill="x", pady=3)
    ttk.Label(panel, text="Chọn các máy cần cô lập khỏi máy này").pack(anchor="w")
    peers.pack(fill="x")

    def isolate():
        selection = [peers.get(index) for index in peers.curselection()]
        if selection:
            invoke("isolate", selection)
        else:
            status.set("Chọn ít nhất một máy.")

    button = ttk.Button(panel, text="Cô lập các máy đã chọn", command=isolate)
    if not callable(getattr(node, "isolate", None)):
        button.state(("disabled",))
    button.pack(fill="x", pady=(5, 0))
    ttk.Button(panel, text="So sánh bật/tắt Token Ring (TH3)",
               command=lambda: open_contention_demo(view)).pack(fill="x", pady=(8, 0))


def open_contention_demo(view):
    existing = getattr(view, "contention_window", None)
    if existing is not None and existing.winfo_exists():
        existing.deiconify()
        existing.lift()
        return
    window = tk.Toplevel(view)
    view.contention_window = window
    window.title("TH3 · Tranh chấp thiết bị")
    panel = ttk.Frame(window, padding=16)
    panel.pack(fill="both", expand=True)
    ttk.Label(panel, text="Bốn nút cùng yêu cầu mượn DEV-01").pack(anchor="w")
    result = tk.StringVar(value="Chọn một chế độ để thử.")
    buttons = []
    timer = None

    def finish(winners, mode):
        result.set(
            f"{mode} · {len(winners)}/4 yêu cầu thành công\n"
            f"Máy nhận kết quả thành công: {', '.join(winners)}"
        )
        for button in buttons:
            button.state(("!disabled",))

    def run_with_token():
        ring = DemoRing()
        requests = {node: ring.submit(node, "DEV-01", True) for node in MEMBERS}
        for _ in MEMBERS:
            ring.step()
        finish([node for node, future in requests.items() if future.result()], "Bật Token Ring")

    def run_without_token():
        nonlocal timer
        try:
            from unsafe_ring import UnsafeRing
        except ImportError:
            # Giữ bản mô phỏng độc lập chạy được khi chỉ có file dashboard.
            device = DemoRing().state["DEV-01"]
            eligible = [node for node in MEMBERS if device["status"] == "AVAILABLE"]
            for node in eligible:
                device.update(status="BORROWED", by=node)
            finish(eligible, "Tắt Token Ring · Mô phỏng")
            result.set(result.get() + f"\nKho mô phỏng giữ người ghi cuối: {device['by']}")
            return
        ring = UnsafeRing(MEMBERS, ["DEV-01"])
        requests = {node: ring.submit(node, "DEV-01", "BORROW") for node in MEMBERS}
        for button in buttons:
            button.state(("disabled",))
        result.set("Bốn nút đang thử mượn cùng một thiết bị trong kho thử…")

        def poll(again):
            nonlocal timer
            if not all(future.done() for future in requests.values()):
                timer = window.after(50, again, again)
                return
            timer = None
            try:
                winners = [node for node, future in requests.items()
                           if future.result()["result"] == "SUCCESS"]
            except Exception as error:
                result.set(f"Lỗi chạy TH3: {error}")
                for button in buttons:
                    button.state(("!disabled",))
                return
            finish(winners, "Tắt Token Ring")
            borrower = ring.snapshot()["state"]["DEV-01"]["borrowed_by"]
            result.set(result.get() + f"\nKho chỉ còn ghi người mượn cuối: {borrower or '—'}")

        timer = window.after(50, poll, poll)

    def close():
        if timer is not None:
            window.after_cancel(timer)
        window.destroy()

    window.protocol("WM_DELETE_WINDOW", close)

    for label, action in (("Bật Token Ring", run_with_token),
                          ("Tắt Token Ring", run_without_token)):
        button = ttk.Button(panel, text=label, command=action)
        button.pack(fill="x", pady=(6, 0))
        buttons.append(button)
    ttk.Label(panel, textvariable=result, wraplength=390).pack(anchor="w", pady=(12, 0))


def run_network(root, node_id, config, observer):
    from token_ring import RingNode

    nodes = sorted(config["nodes"], key=lambda entry: entry["num"])
    addresses = {entry["id"]: f"{entry['host']}:{entry['port']}" for entry in nodes}
    events = SimpleQueue()
    node = RingNode(node_id, config,
                    lambda kind, data: events.put((kind, deepcopy(data), monotonic())))

    def submit(_node, device, borrow):
        request_id = f"req-{uuid4()}"
        action = "BORROW" if borrow else "RETURN"
        events.put(("UI_REQUEST", {"request_id": request_id, "device_id": device,
                                    "action": action}, monotonic()))
        return node.submit(device, action, request_id=request_id)

    view = RingView(
        root, tuple(addresses), submit,
        local_id=node_id, observer=observer, address=addresses[node_id], addresses=addresses,
    )
    view.pack(fill="both", expand=True)
    ttk.Button(view, text="Giả lập sự cố",
               command=lambda: open_chaos_panel(view, node)).pack(anchor="w", pady=(8, 0))
    try:
        feed = ObserverFeed(node_id, config)
    except OSError as error:
        feed = None
        view.write_log(f"Không mở được luồng giám sát UDP: {error}")
    last_monitor_token = None
    if observer:
        rotation = tk.StringVar(value="Thời gian một vòng đo tại Monitor: chưa có mẫu")
        ttk.Label(view, textvariable=rotation).pack(anchor="w", pady=(5, 0))

    def tick():
        nonlocal last_monitor_token
        snapshot = node.snapshot()
        now = monotonic()
        excluded = set(snapshot.get("isolated", ()))
        active_count = len(snapshot["members_alive"])
        if observer and feed is not None:
            topology = feed.ring_status(snapshot, excluded, now)
            active_count = len(topology["members_alive"])
        else:
            topology = snapshot
        if observer:
            view.journal.topology(topology["members_alive"], topology.get("epoch"))
        if observer and (snapshot.get("monitor") != node_id or
                         (last_monitor_token and last_monitor_token[0] != snapshot.get("epoch"))):
            last_monitor_token = None
            rotation.set("Thời gian một vòng đo tại Monitor: chưa có mẫu")
        for _ in range(100):
            try:
                kind, data, observed_at = events.get_nowait()
            except Empty:
                break
            receipt = kind == "TOKEN" and data.get("action") in ("created", "received")
            if feed is not None and receipt:
                feed.received_token(data, excluded, observed_at)
            compact = compact_event(kind, data)
            if compact is not None:
                if view.journal is not None:
                    view.journal.consume(node_id, kind, compact, active_count)
                if feed is not None and not receipt:
                    feed._send("event", {"kind": kind, "payload": compact}, excluded)
            if (observer and kind == "TOKEN" and data.get("action") == "received"
                    and snapshot.get("monitor") == data.get("monitor") == node_id
                    and data.get("epoch") == snapshot.get("epoch")):
                if last_monitor_token and data["seq"] > last_monitor_token[1]:
                    elapsed = observed_at - last_monitor_token[2]
                    rotation.set(f"Thời gian một vòng đo tại Monitor: {elapsed:.2f} giây")
                last_monitor_token = (data["epoch"], data["seq"], observed_at)
            message = data.get("message", data)
            event_type = message.get("type", kind)
            view.write_log(f"{kind} {json.dumps(data, ensure_ascii=False)}",
                           node=node_id, event_type=event_type)
        if feed is not None:
            feed.publish_status(snapshot, excluded, now)
        if feed is not None:
            for sender, kind, data in feed.receive(excluded, now):
                if observer:
                    view.journal.consume(sender, kind, data, active_count)
        if observer and feed is not None:
            topology = feed.ring_status(snapshot, excluded, now)
            view.update_snapshot(snapshot, ring_status=topology, hop=feed.latest_hop(topology, now))
        else:
            view.update_snapshot(snapshot)
        if observer and view.summary_visible and not view.showing_rehearsal and view.journal.changed:
            view.render_journal()
        root.after(150, tick)

    def close():
        try:
            node.stop()
        finally:
            if feed is not None:
                feed.socket.close()
            root.destroy()

    try:
        node.start()
        tick()
        root.protocol("WM_DELETE_WINDOW", close)
    except Exception:
        close()
        raise


def main():
    parser = argparse.ArgumentParser(description="Token Ring dashboard")
    parser.add_argument("--node", default="M1", help="Local node ID")
    parser.add_argument("--observer", action="store_true", help="Mở tab giám sát")
    parser.add_argument("--config", type=Path, help="Protocol config.json for TCP mode")
    args = parser.parse_args()
    config = None
    if args.config:
        try:
            config = json.loads(args.config.read_text(encoding="utf-8-sig"))
            nodes = config["nodes"]
            if not isinstance(nodes, list) or not nodes:
                raise ValueError("Cấu hình TCP cần danh sách nodes có ít nhất một nút.")
            for entry in nodes:
                if (not isinstance(entry, dict) or any(
                        not isinstance(entry.get(key), str) or not entry[key].strip()
                        for key in ("id", "host"))
                        or type(entry.get("num")) is not int
                        or type(entry.get("port")) is not int or not 1 <= entry["port"] <= 65535):
                    raise ValueError("Mỗi nút cần id, host, num là số nguyên và port từ 1 đến 65535.")
            members = [entry["id"] for entry in nodes]
            if len(set(members)) != len(members):
                raise ValueError("ID của các nút trong cấu hình TCP phải khác nhau.")
            from token_ring import RingNode
        except (ImportError, OSError, ValueError, KeyError, TypeError) as error:
            parser.error(str(error))
        if not all(callable(getattr(RingNode, name, None)) for name in ("start", "stop", "submit", "snapshot")):
            parser.error("TCP mode requires RingNode API from docs/PROTOCOL.md section 12.")
    else:
        members = MEMBERS
    if args.node not in members:
        parser.error(f"Unknown node ID: {args.node}")
    root = tk.Tk()
    role = "Máy chính" if args.observer else "Máy thành viên"
    mode = "TCP" if config is not None else "Mô phỏng cục bộ"
    root.title(f"Token Ring Lab · {role} · {mode}")
    root.geometry("760x800")
    root.minsize(690, 740)
    if config is not None:
        run_network(root, args.node, config, args.observer)
        root.mainloop()
        return
    demo = DemoRing()

    def submit_demo(node, device, borrow):
        future = demo.submit(node, device, borrow)
        if view.journal is not None:
            details = {"request_id": str(uuid4()), "device_id": device,
                       "action": "BORROW" if borrow else "RETURN"}
            view.journal.consume(node, "UI_REQUEST", details, len(MEMBERS))

            def finish(result):
                view.journal.consume(node, "REQUEST_ENTER_CS",
                                     {**details, "epoch": 0, "seq": demo.seq}, len(MEMBERS))
                view.journal.consume(node, "REQUEST_DONE",
                                     {**details, "result": "SUCCESS" if result.result() else "Bị từ chối"},
                                     len(MEMBERS))

            future.add_done_callback(finish)
        return future

    view = RingView(root, MEMBERS, submit_demo, local_id=args.node,
                    observer=args.observer, address="127.0.0.1 · mô phỏng")
    view.pack(fill="both", expand=True)
    ttk.Button(view, text="So sánh tranh chấp TH3",
               command=lambda: open_contention_demo(view)).pack(anchor="w", pady=(8, 0))
    view.write_log(f"Khởi động máy {args.node} · mô phỏng trong một tiến trình.")
    for node in MEMBERS:
        view.update_connection(node, "Hoạt động mô phỏng")

    def tick():
        sender, target, token = demo.step()
        view.update_token(sender, target, token, demo.state)
        if view.journal is not None:
            view.journal.consume(target, "TOKEN", {"action": "received", "epoch": 0, **token}, len(MEMBERS))
            view.journal.consume(sender, "MESSAGE_SENT",
                                 {"type": "TOKEN", "from": sender, "to": target, **token}, len(MEMBERS))
            if view.summary_visible and not view.showing_rehearsal and view.journal.changed:
                view.render_journal()
        root.after(650, tick)

    tick()
    root.mainloop()


if __name__ == "__main__":
    main()
