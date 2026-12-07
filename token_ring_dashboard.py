"""Bảng điều khiển Token Ring và chế độ mô phỏng trên một máy."""

from collections import deque
from concurrent.futures import Future
from copy import deepcopy
import argparse
from datetime import datetime
import json
from pathlib import Path
from queue import Empty, SimpleQueue
import tkinter as tk
from tkinter import ttk
from typing import Callable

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
SPEED_PRESETS = (
    ("Chậm (1.2s)", 1.2),
    ("Vừa (0.5s)", 0.5),
    ("Nhanh (0.25s)", 0.25),
)


def compute_active_ring_links(members, alive_members):
    """Trả về danh sách cung (src, dst) nối giữa các node còn sống theo chiều vòng."""
    alive = [node for node in members if node in alive_members]
    if len(alive) < 2:
        return []
    return [(alive[i], alive[(i + 1) % len(alive)]) for i in range(len(alive))]
LOG_FILTER_TOKENS = {
    "ELECTION": ("ELECTION", "COORDINATOR"),
    "JOIN": ("JOIN", "STATE_SYNC"),
    "TOKEN": ("TOKEN",),
}


def matches_log_filter(selected: str, event_type: str) -> bool:
    """Kiểm tra loại sự kiện có khớp bộ lọc nhật ký đang chọn hay không."""
    if selected == "Tất cả":
        return True
    tokens = LOG_FILTER_TOKENS.get(selected, (selected,))
    return any(token in event_type for token in tokens)


class DemoRing:
    """Mô phỏng vòng 4 máy trên một tiến trình, hỗ trợ giả lập đầy đủ TH1–TH14."""

    def __init__(self):
        self.state = {
            device: {"status": "AVAILABLE", "by": None} for device in DEVICES
        }
        self.pending = {node: deque() for node in MEMBERS}
        self.seq = 0
        self.epoch = 1
        self.unsafe_mode = False
        self.alive = set(MEMBERS)
        self.isolated = set()
        self.monitor = MEMBERS[-1]
        self.holder = MEMBERS[0]
        self.quorum = len(MEMBERS) // 2 + 1
        self.token_lost = False
        self.recover_countdown = 0
        self.crash_on_next = set()
        self.frozen_steps = {}
        self.drop_next_ack = False
        self.events = deque()

    def _log(self, event_type: str, text: str, node: str | None = None):
        self.events.append((event_type, text, node))

    def pop_events(self):
        items = list(self.events)
        self.events.clear()
        return items

    def active_ring(self) -> list[str]:
        return [node for node in MEMBERS if node in self.alive and node not in self.isolated]

    def can_write(self) -> bool:
        return len(self.active_ring()) >= self.quorum

    def _reject_all_pending(self):
        for node in MEMBERS:
            while self.pending[node]:
                _, _, fut = self.pending[node].popleft()
                if not fut.done():
                    fut.set_result(False)

    def _elect_monitor(self):
        ring = self.active_ring()
        if len(ring) >= self.quorum:
            new_mon = ring[-1]
            self.monitor = new_mon
            self._log("ELECTION", f"ELECTION vòng {ring} → đủ {len(ring)}/{len(MEMBERS)} phiếu")
            self._log("COORDINATOR", f"COORDINATOR: bầu {new_mon} làm Monitor mới", node=new_mon)
        else:
            self.monitor = None
            self._log("ELECTION", f"ELECTION thất bại: chỉ có {len(ring)}/{len(MEMBERS)} máy (cần {self.quorum})")

    def submit(self, node: str, device: str, borrow: bool) -> Future[bool]:
        future = Future()
        if not self.can_write() or node not in self.active_ring():
            future.set_result(False)
            self._log("QUORUM_CHANGED", f"{node} bị từ chối ({device}): NO_QUORUM", node=node)
            return future
        self.pending[node].append((device, borrow, future))
        return future

    def unsafe_borrow_race(self, device: str) -> dict[str, bool]:
        """Mô phỏng TH3 khi tắt Token Ring: 4 máy đọc cùng lúc rồi ghi đè nhau."""
        entry = self.state[device]
        snapshots = {node: entry["status"] == "AVAILABLE" for node in MEMBERS}
        results = {}
        for node, ok in snapshots.items():
            if ok:
                entry.update(status="BORROWED", by=node)
            results[node] = ok
        return results

    def drop_token(self):
        """TH4: Hủy Token khỏi vòng, Monitor sẽ đổi epoch tạo lại sau 3 nhịp."""
        self.token_lost = True
        self.holder = None
        self.recover_countdown = 3
        self._log("TOKEN", "TH4: Đã hủy Token (drop_token) — chờ Monitor phát hiện TOKEN_TIMEOUT")

    def resend_old_token(self):
        """TH5: Gửi lại Token mang epoch cũ -> bị từ chối (stale_epoch)."""
        old_epoch = max(0, self.epoch - 1)
        self._log(
            "TOKEN",
            f"TH5: MESSAGE_DROPPED (stale_epoch) — Token epoch {old_epoch} bị hủy (epoch hiện hành: {self.epoch})",
        )

    def kill_node(self, node: str):
        """TH6/TH8/TH9: Tắt một máy khỏi vòng."""
        if node not in self.alive:
            return
        self.alive.discard(node)
        self.crash_on_next.discard(node)
        self.frozen_steps.pop(node, None)
        self._log("ROLE_CHANGED", f"Máy {node} tắt (NODE_DEAD) — còn {len(self.active_ring())}/{len(MEMBERS)} máy", node=node)
        if self.holder == node:
            self.token_lost = True
            self.holder = None
            self.recover_countdown = 2
            self._log("TOKEN", f"TOKEN_LOST: {node} sập khi đang giữ Token → chờ phục hồi epoch mới", node=node)
        if self.monitor == node:
            self._elect_monitor()
        if not self.can_write():
            self._reject_all_pending()
            self._log("QUORUM_CHANGED", f"KHÓA GHI (NO_QUORUM): chỉ còn {len(self.active_ring())}/{len(MEMBERS)} máy")

    def revive_node(self, node: str):
        """TH10: Bật lại máy đã tắt -> JOIN_REQUEST -> STATE_SYNC -> ACTIVE."""
        self.alive.add(node)
        self.isolated.discard(node)
        self.crash_on_next.discard(node)
        self.frozen_steps.pop(node, None)
        self._log("JOIN_REQUEST", f"{node} gửi JOIN_REQUEST xin gia nhập vòng", node=node)
        if self.monitor is None and self.can_write():
            self._elect_monitor()
        if self.monitor is not None:
            self._log(
                "STATE_SYNC",
                f"Monitor {self.monitor} gửi STATE_SYNC (epoch {self.epoch}) cho {node} → {node} trở lại ACTIVE",
                node=node,
            )
        if self.token_lost and self.can_write() and self.recover_countdown <= 0:
            self.recover_countdown = 1

    def crash_on_next_token(self, node: str):
        """TH7: Đánh dấu máy sẽ tự sập ngay khi nhận Token tiếp theo."""
        self.crash_on_next.add(node)
        self._log("ROLE_CHANGED", f"TH7: Bật chế độ tự sập khi nhận Token trên {node}", node=node)

    def freeze_node(self, node: str, steps: int = 4):
        """TH11: Đóng băng máy trong vài nhịp rồi tự tỉnh lại và REJOINING."""
        if node not in self.alive:
            return
        self.alive.discard(node)
        self.frozen_steps[node] = max(1, int(steps))
        self._log("ROLE_CHANGED", f"TH11: Đóng băng {node} trong {steps} nhịp (vượt NODE_DEAD)", node=node)
        if self.holder == node:
            self.token_lost = True
            self.holder = None
            self.recover_countdown = 2
        if self.monitor == node:
            self._elect_monitor()
        if not self.can_write():
            self._reject_all_pending()

    def partition_3_1(self, lonely: str = "M1"):
        """TH12 (3-1): Cô lập 1 máy khỏi 3 máy còn lại."""
        self.isolated = {lonely}
        self._log("QUORUM_CHANGED", f"TH12 (3–1): Cô lập {lonely} khỏi nhóm 3 máy còn lại", node=lonely)
        if self.holder == lonely:
            self.token_lost = True
            self.holder = None
            self.recover_countdown = 2
        if self.monitor == lonely:
            self._elect_monitor()

    def partition_2_2(self):
        """TH12 (2-2): Chia mạng 2-2 -> cả hai nhóm đều không đủ quorum 3/4."""
        self.isolated = {"M3", "M4"}
        self._reject_all_pending()
        self._log("QUORUM_CHANGED", "TH12 (2–2): Chia mạng {M1, M2} | {M3, M4} — KHÓA GHI (2/4 < 3)")

    def heal_partition(self):
        """TH13: Hợp nhất mạng (bỏ cô lập)."""
        if not self.isolated:
            return
        healed = sorted(self.isolated)
        self.isolated.clear()
        self._log("JOIN_REQUEST", f"TH13: Hợp nhất mạng — {', '.join(healed)} gửi JOIN_REQUEST → STATE_SYNC (epoch {self.epoch})")
        if self.monitor is None and self.can_write():
            self._elect_monitor()
        if self.token_lost and self.can_write():
            self.recover_countdown = 1

    def drop_next_ack_once(self):
        """TH14: Bỏ TOKEN_ACK kế tiếp để minh họa gửi lại cùng seq, không tạo 2 Token."""
        self.drop_next_ack = True
        self._log("TOKEN", "TH14: Đã bật bỏ TOKEN_ACK kế tiếp (drop_next)")

    def reset_all(self):
        """Khôi phục đủ 4 máy về trạng thái bình thường."""
        self.alive = set(MEMBERS)
        self.isolated.clear()
        self.crash_on_next.clear()
        self.frozen_steps.clear()
        self.drop_next_ack = False
        self.monitor = MEMBERS[-1]
        self.token_lost = False
        self.recover_countdown = 0
        self.holder = MEMBERS[0]
        self._log("ROLE_CHANGED", "Đã khôi phục đủ 4 máy ACTIVE (Monitor M4)")

    def snapshot_dict(self, local_id: str) -> dict:
        ring = self.active_ring()
        return {
            "node_id": local_id,
            "status": "ACTIVE" if local_id in ring else ("ISOLATED" if local_id in self.isolated else "OFFLINE"),
            "monitor": self.monitor,
            "epoch": self.epoch,
            "holder": self.holder,
            "members_alive": ring,
            "isolated": sorted(self.isolated),
            "can_write": self.can_write(),
            "max_seq_seen": self.seq,
            "state": deepcopy(self.state),
        }

    def step(self):
        # 1. Đếm ngược máy đang đóng băng (TH11)
        for node in list(self.frozen_steps):
            self.frozen_steps[node] -= 1
            if self.frozen_steps[node] <= 0:
                del self.frozen_steps[node]
                self._log("JOIN_REQUEST", f"TH11: {node} hết đóng băng → chuyển REJOINING, bỏ Token cũ", node=node)
                self.revive_node(node)

        ring = self.active_ring()

        # 2. Phục hồi Token mất bằng đổi Epoch (TH4 / TH7)
        if self.token_lost:
            if self.can_write() and self.monitor is not None:
                self.recover_countdown -= 1
                if self.recover_countdown <= 0:
                    self.epoch += 1
                    self.seq = 0
                    self.token_lost = False
                    self.holder = self.monitor
                    self._log(
                        "TOKEN",
                        f"EPOCH_PROPOSE/VOTE đủ {len(ring)}/{len(MEMBERS)} phiếu → Monitor {self.monitor} tạo Token mới (epoch {self.epoch}, seq 0)",
                        node=self.monitor,
                    )
                    return self.monitor, self.monitor, {"seq": self.seq, "epoch": self.epoch}
            return None, None, {"seq": self.seq, "epoch": self.epoch}

        if not ring:
            self.holder = None
            return None, None, {"seq": self.seq, "epoch": self.epoch}

        # 3. Giả lập mất ACK (TH14): gửi lại đúng seq cũ, bên nhận bỏ bản trùng và gửi lại ACK
        if self.drop_next_ack:
            self.drop_next_ack = False
            sender = self.holder if self.holder in ring else ring[0]
            target = ring[(ring.index(sender) + 1) % len(ring)] if len(ring) > 1 else sender
            self._log(
                "TOKEN",
                f"TH14: Mất TOKEN_ACK (#{self.seq}) từ {target} → {sender} gửi lại đúng seq #{self.seq} → {target} bỏ bản trùng & gửi lại ACK",
                node=target,
            )
            return sender, target, {"seq": self.seq, "epoch": self.epoch}

        # 4. Chuyền Token theo vòng các máy còn sống (giữ y nguyên thứ tự M1->M2->M3->M4 khi đủ 4 máy)
        if self.holder in ring:
            sender = self.holder
            target = ring[(ring.index(sender) + 1) % len(ring)]
        else:
            sender = ring[self.seq % len(ring)]
            target = ring[(self.seq + 1) % len(ring)]
        self.seq += 1
        self.holder = target

        # 5. Nếu target bật tự sập khi nhận Token (TH7)
        if target in self.crash_on_next:
            self.crash_on_next.discard(target)
            self._log("TOKEN", f"TH7: {target} vừa nhận TOKEN #{self.seq} thì sập ngay!", node=target)
            self.kill_node(target)
            return sender, None, {"seq": self.seq, "epoch": self.epoch}

        # 6. Xử lý hàng đợi Mượn/Trả (chỉ ghi khi đủ quorum)
        if self.pending[target]:
            device, borrow, future = self.pending[target].popleft()
            if not self.can_write():
                future.set_result(False)
            else:
                entry = self.state[device]
                accepted = entry["status"] == "AVAILABLE" if borrow else entry["by"] == target
                if accepted:
                    entry.update(status="BORROWED" if borrow else "AVAILABLE",
                                 by=target if borrow else None)
                future.set_result(accepted)
        return sender, target, {"seq": self.seq, "epoch": self.epoch}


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
        self._last_target = None
        self._monitor_id = None
        self._alive_members = set(members)
        self._isolated_members = set()
        self._epoch = None
        self._seq = None
        self._quorum_needed = len(members) // 2 + 1
        self._anim_after_id = None
        self._anim_from = None
        self._anim_to = None
        self._anim_progress = 1.0
        self._token_caption = "Thẻ vàng: Token đang di chuyển · Xanh đậm: máy đang giữ Token"
        self.members = members
        self.local_id = local_id
        self.observer = observer
        self.addresses = addresses or {}
        self.connection_states = {node: "Chưa có thông tin" for node in members}
        self.submit = submit
        self.can_write = True
        self.pending_request = None
        self.device = tk.StringVar(value=next(iter(DEVICES)))
        self.status = {node: tk.StringVar(value="Sẵn sàng") for node in members}
        self.controls = {}
        self.logs = []
        self.system_events = deque(maxlen=LOG_LIMIT)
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
        self._label(overview, "Vòng token", size=14, bold=True).pack(anchor="w")
        badge_bar = tk.Frame(overview, bg=CARD)
        badge_bar.pack(fill="x", pady=(6, 4))
        self._badge_monitor = tk.Label(
            badge_bar, text="★ Monitor: —", bg="#ede9fe", fg="#5b21b6",
            font=("Segoe UI", 9, "bold"), padx=8, pady=3,
        )
        self._badge_monitor.pack(side="left", padx=(0, 6))
        self._badge_epoch = tk.Label(
            badge_bar, text="Epoch: — · Seq: —", bg="#dbeafe", fg="#1e40af",
            font=("Segoe UI", 9, "bold"), padx=8, pady=3,
        )
        self._badge_epoch.pack(side="left", padx=(0, 6))
        self._badge_quorum = tk.Label(
            badge_bar, text=f"Sống: {len(self.members)}/{len(self.members)} (cần {self._quorum_needed})",
            bg="#dcfce7", fg="#166534", font=("Segoe UI", 9, "bold"), padx=8, pady=3,
        )
        self._badge_quorum.pack(side="left", padx=(0, 6))
        self._badge_write = tk.Label(
            badge_bar, text="Quyền ghi: ĐƯỢC PHÉP", bg="#dcfce7", fg="#166534",
            font=("Segoe UI", 9, "bold"), padx=8, pady=3,
        )
        self._badge_write.pack(side="left")
        self.summary = tk.StringVar(value="Đang chờ trạng thái vòng")
        self._label(overview, variable=self.summary, color=MUTED).pack(anchor="w")
        self.metrics_text = tk.StringVar(value="Số liệu: chưa có mẫu đo")
        self._label(overview, variable=self.metrics_text, color=MUTED).pack(anchor="w", pady=(2, 0))
        self.ring_canvas = tk.Canvas(overview, height=175, highlightthickness=0)
        self.ring_canvas.pack(fill="x", pady=(8, 0))
        self.ring_canvas.bind("<Configure>", lambda event: self._highlight_token())
        machines = tk.Frame(monitor, bg=CARD, padx=16, pady=12)
        machines.pack(fill="x", pady=(0, 10))
        self._label(machines, "Máy tham gia kết nối", size=14, bold=True).pack(anchor="w")
        self.connections = ttk.Treeview(
            machines, columns=("id", "address", "status"), show="headings",
            height=min(len(self.members), 6),
        )
        for column, label, width in (("id", "ID máy", 80),
                                    ("address", "Địa chỉ", 160),
                                    ("status", "Trạng thái", 290)):
            self.connections.heading(column, text=label)
            self.connections.column(column, width=width)
        self.connections.pack(fill="x", pady=(10, 0))
        for node in self.members:
            self.connections.insert(
                "", "end", iid=node,
                values=(node, self.addresses.get(node, "—"), self.connection_states[node]),
            )
        journal = tk.Frame(monitor, bg=CARD, padx=16, pady=12)
        journal.pack(fill="both", expand=True)
        self._label(journal, "Nhật ký toàn hệ thống", size=14, bold=True).pack(anchor="w")
        filters = ("Tất cả", "TOKEN", "ELECTION", "JOIN")
        self.log_filter = tk.StringVar(value=filters[0])
        selector = ttk.Combobox(journal, values=filters, textvariable=self.log_filter,
                                state="readonly", width=14)
        selector.pack(anchor="w", pady=(6, 0))
        selector.bind("<<ComboboxSelected>>", self._refresh_system_log)
        self.system_log = self._make_log(journal)
        self.tabs.select(monitor)

    def update_connection(self, node, status):
        """Tầng kết nối gọi trên luồng Tk để báo trạng thái thực."""
        self.connection_states[node] = status
        if self.connections is not None:
            self.connections.item(
                node, values=(node, self.addresses.get(node, "—"), status)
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
        style.map("Treeview", background=[("selected", selected)],
                  foreground=[("selected", ink)])
        for name, color in (("Borrow", "#2563eb"), ("Return", "#a65808"),
                            ("Batch", "#7c3aed"), ("Theme", header)):
            foreground = ink if name == "Theme" else "white"
            style.configure(f"{name}.TButton", background=color, foreground=foreground,
                            borderwidth=0, padding=(4, 2) if name == "Theme" else (10, 6))
            style.map(f"{name}.TButton",
                      background=[("disabled", header), ("active", "#344b6e")],
                      foreground=[("disabled", muted), ("active", "white")])
        for widget, background, foreground in self._theme_widgets:
            if widget in (
                getattr(self, "_badge_monitor", None),
                getattr(self, "_badge_epoch", None),
                getattr(self, "_badge_quorum", None),
                getattr(self, "_badge_write", None),
            ):
                continue
            widget.configure(bg=colors.get(background, background))
            if foreground is not None:
                widget.configure(fg=colors.get(foreground, foreground))
        for log in self.logs:
            log.configure(bg=field, fg=ink, selectbackground=selected, selectforeground=ink)
        self.theme_button.configure(text="☀" if self._dark else "☾")
        self._highlight_token()

    def _update_status_badges(self):
        if not self.observer or not hasattr(self, "_badge_monitor"):
            return
        mon = self._monitor_id or "—"
        self._badge_monitor.configure(text=f"★ Monitor: {mon}")
        ep = "—" if self._epoch is None else str(self._epoch)
        sq = "—" if self._seq is None else str(self._seq)
        self._badge_epoch.configure(text=f"Epoch: {ep} · Seq: {sq}")
        alive_count = len(self._alive_members)
        total = len(self.members)
        has_q = alive_count >= self._quorum_needed
        self._badge_quorum.configure(
            text=f"Sống: {alive_count}/{total} (cần {self._quorum_needed})",
            bg="#dcfce7" if has_q else "#fee2e2",
            fg="#166534" if has_q else "#991b1b",
        )
        self._badge_write.configure(
            text="Quyền ghi: ĐƯỢC PHÉP" if self.can_write else "Quyền ghi: KHÓA (NO_QUORUM)",
            bg="#dcfce7" if self.can_write else "#fee2e2",
            fg="#166534" if self.can_write else "#991b1b",
        )

    def _animate_token_move(self, src, dst):
        if self._anim_after_id is not None:
            try:
                self.after_cancel(self._anim_after_id)
            except tk.TclError:
                pass
            self._anim_after_id = None
        if not src or not dst or src == dst or self.ring_canvas is None:
            self._anim_from = None
            self._anim_to = dst
            self._anim_progress = 1.0
            self._highlight_token()
            return
        self._anim_from = src
        self._anim_to = dst
        self._anim_progress = 0.0
        steps = 8

        def step(frame):
            self._anim_after_id = None
            try:
                if not self.winfo_exists():
                    return
                self._anim_progress = frame / steps
                self._highlight_token()
                if frame < steps:
                    self._anim_after_id = self.after(30, step, frame + 1)
            except tk.TclError:
                pass

        step(1)

    @staticmethod
    def _polyline_point(points, t):
        """Trả về tọa độ (x, y) tại tỷ lệ t (0..1) dọc theo đường gấp khúc."""
        t = max(0.0, min(1.0, t))
        if len(points) == 1:
            return points[0]
        segs = []
        total = 0.0
        for i in range(len(points) - 1):
            x1, y1 = points[i]
            x2, y2 = points[i + 1]
            length = ((x2 - x1) ** 2 + (y2 - y1) ** 2) ** 0.5
            segs.append((points[i], points[i + 1], length))
            total += length
        if total <= 0:
            return points[-1]
        target = t * total
        acc = 0.0
        for (x1, y1), (x2, y2), length in segs:
            if acc + length >= target or length == 0:
                ratio = 0.0 if length == 0 else (target - acc) / length
                return (x1 + (x2 - x1) * ratio, y1 + (y2 - y1) * ratio)
            acc += length
        return points[-1]

    def _link_points(self, src_idx, dst_idx, centers, half_width, node_y):
        sx, dx = centers[src_idx], centers[dst_idx]
        if dst_idx == src_idx + 1:
            return [(sx + half_width + 4, node_y), (dx - half_width - 4, node_y)]
        if dst_idx > src_idx + 1:
            # Cung nhảy nối tắt phía trên qua các máy chết (TH6)
            return [(sx, node_y - 22), (sx, node_y - 40), (dx, node_y - 40), (dx, node_y - 22)]
        # Cung vòng quay về phía dưới (last alive -> first alive)
        return [(sx, node_y + 22), (sx, node_y + 52), (dx, node_y + 52), (dx, node_y + 22)]

    def _highlight_token(self):
        if self.ring_canvas is None:
            return
        idle_bg, idle_fg = ("#293a50", "#e2e8f0") if self._dark else ("#e8eeeb", "#192b24")
        dead_bg, dead_fg = ("#1f2937", "#64748b") if self._dark else ("#e5e7eb", "#9ca3af")
        link_color = "#38bdf8" if self._dark else "#0284c7"
        bypass_color = "#f59e0b"
        canvas = self.ring_canvas
        canvas.configure(bg="#1e293b" if self._dark else CARD)
        canvas.delete("all")
        width = canvas.winfo_width()
        if width <= 1:
            width = 600
        spacing = width / len(self.members)
        half_width = min(46, spacing * 0.36)
        centers = [spacing * (index + 0.5) for index in range(len(self.members))]
        index_by_node = {node: idx for idx, node in enumerate(self.members)}
        node_y = 66

        # 1. Vẽ các mũi tên nối giữa những máy còn sống (tự nối tắt nếu có máy chết)
        active_links = compute_active_ring_links(self.members, self._alive_members)
        for src, dst in active_links:
            si, di = index_by_node[src], index_by_node[dst]
            pts = self._link_points(si, di, centers, half_width, node_y)
            is_bypass = (di > si + 1) or (di < si and len(self._alive_members) < len(self.members))
            flat = [coord for pt in pts for coord in pt]
            canvas.create_line(
                *flat, arrow="last",
                fill=bypass_color if is_bypass else link_color,
                width=2.5 if is_bypass else 2.0,
            )

        # 2. Vẽ từng node với màu trạng thái, nhãn MONITOR / MẤT KẾT NỐI / CÔ LẬP
        for index, node in enumerate(self.members):
            x = centers[index]
            is_alive = node in self._alive_members
            is_isolated = node in self._isolated_members
            is_holder = (node == self._last_target) and is_alive
            is_monitor = (node == self._monitor_id)

            if is_monitor:
                canvas.create_rectangle(x - 36, 4, x + 36, 20, outline="", fill="#7c3aed")
                canvas.create_text(x, 12, text="★ MONITOR", fill="white",
                                   font=("Segoe UI", 7, "bold"))

            if not is_alive:
                fill, fg, outline, dash = dead_bg, dead_fg, "#9ca3af", (4, 3)
            elif is_holder:
                fill, fg, outline, dash = "#15803d", "white", "#f59e0b", ()
            else:
                fill, fg, outline, dash = idle_bg, idle_fg, ("#ea580c" if is_isolated else ""), ((4, 2) if is_isolated else ())

            canvas.create_rectangle(
                x - half_width, node_y - 20, x + half_width, node_y + 20,
                fill=fill, outline=outline, width=2.5 if (is_holder or is_isolated) else 1,
                dash=dash,
            )
            canvas.create_text(x, node_y, text=node, fill=fg, font=("Segoe UI", 11, "bold"))

            if not is_alive:
                canvas.create_text(x, node_y + 30, text="MẤT KẾT NỐI", fill="#ef4444",
                                   font=("Segoe UI", 7, "bold"))
            elif is_isolated:
                canvas.create_text(x, node_y + 30, text="CÔ LẬP", fill="#ea580c",
                                   font=("Segoe UI", 7, "bold"))

        # 3. Vẽ thẻ Token màu vàng di chuyển mượt dọc theo cung
        token_label = f"TOKEN #{self._seq}" if self._seq is not None else "TOKEN"
        token_pos = None
        if (
            self._anim_from in index_by_node
            and self._anim_to in index_by_node
            and self._anim_progress < 1.0
        ):
            pts = self._link_points(
                index_by_node[self._anim_from],
                index_by_node[self._anim_to],
                centers, half_width, node_y,
            )
            token_pos = self._polyline_point(pts, self._anim_progress)
        elif self._last_target in index_by_node and self._last_target in self._alive_members:
            token_pos = (centers[index_by_node[self._last_target]], node_y - 26)

        if token_pos is not None:
            tx, ty = token_pos
            pill_w = 38 if self._seq is not None else 28
            canvas.create_rectangle(
                tx - pill_w, ty - 10, tx + pill_w, ty + 10,
                fill="#f59e0b", outline="#92400e", width=1.5,
            )
            canvas.create_text(tx, ty, text=token_label, fill="#111827",
                               font=("Segoe UI", 8, "bold"))

        caption = canvas.create_text(
            width / 2, node_y + 66, text=self._token_caption,
            anchor="n", justify="center", width=max(width - 24, 1),
            fill=idle_fg, font=("Segoe UI", 9),
        )
        caption_bounds = canvas.bbox(caption)
        height = max(165, caption_bounds[3] + 10)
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
        prev = self._last_target or sender
        self._last_target = target
        self._monitor_id = self.members[-1]
        self._alive_members = set(self.members)
        self._isolated_members = set()
        self._epoch = 1
        self._seq = token.get("seq")
        self._token_caption = f"Mô phỏng: TOKEN #{self._seq} chạy {sender} → {target}"
        self._update_status_badges()
        self._animate_token_move(prev, target)
        self.update_inventory(state)
        if self.observer:
            self.summary.set(f"Mô phỏng · Lượt {token['seq']} · Máy vừa xử lý {target}")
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

    def update_snapshot(self, snapshot):
        snapshot = snapshot or {}
        self.update_inventory(snapshot.get("state", {}))
        holder = snapshot.get("holder")
        alive = set(snapshot.get("members_alive", []))
        isolated = set(snapshot.get("isolated", []))
        monitor = snapshot.get("monitor")
        epoch = snapshot.get("epoch")
        token_info = snapshot.get("token") or {}
        seq = token_info.get("seq", snapshot.get("max_seq_seen"))
        if seq is not None and seq < 0:
            seq = None
        caption = f"Vị trí token gần nhất mà {self.local_id} biết: {holder or 'chưa rõ'}"
        prev_holder = self._last_target
        visual_changed = (
            holder != self._last_target
            or caption != self._token_caption
            or alive != self._alive_members
            or isolated != self._isolated_members
            or monitor != self._monitor_id
            or epoch != self._epoch
            or seq != self._seq
        )
        self._alive_members = alive
        self._isolated_members = isolated
        self._monitor_id = monitor
        self._epoch = epoch
        self._seq = seq
        self._token_caption = caption
        self._last_target = holder
        for node in self.members:
            if node in isolated:
                status_text = "Bị cô lập"
            elif node in alive:
                role_tag = " · ★ Monitor" if node == monitor else ""
                status_text = f"Đang hoạt động{role_tag}"
            else:
                status_text = "Không thấy"
            self.update_connection(node, status_text)
        self.can_write = snapshot.get("can_write", False)
        self._update_status_badges()
        if visual_changed:
            if prev_holder and holder and prev_holder != holder:
                self._animate_token_move(prev_holder, holder)
            else:
                self._highlight_token()
        if self.observer:
            access = "Cho phép mượn/trả" if self.can_write else "Chỉ xem"
            self.summary.set(
                f"{snapshot.get('status', '—')} · Monitor {monitor or '—'}"
                f" · Epoch {epoch if epoch is not None else '—'} · {access}"
            )
            self._update_metrics_summary(snapshot.get("metrics"))
        self._update_request_buttons()

    def _update_metrics_summary(self, metrics):
        if not metrics:
            return
        avg_hops = "—" if metrics.get("avg_hops") is None else f"{metrics['avg_hops']:.2f}"
        avg_wait = "—" if metrics.get("avg_wait_s") is None else f"{metrics['avg_wait_s']:.2f}s"
        avg_rt = "—" if metrics.get("avg_round_trip_s") is None else f"{metrics['avg_round_trip_s']:.2f}s"
        avg_msg = "—" if metrics.get("avg_messages_per_cs") is None else f"{metrics['avg_messages_per_cs']:.1f}"
        self.metrics_text.set(
            f"Chặng chờ TB: {avg_hops} (lý thuyết {metrics.get('theoretical_avg_hops', 2.0):.1f})"
            f" · Chờ TB: {avg_wait} · 1 vòng: {avg_rt}"
            f" · Msg/CS: {avg_msg} · HB: {metrics.get('heartbeat_messages', 0)}"
        )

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
        self.status[node].set(f"{outcome} · {label} {device}")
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
        return matches_log_filter(self.log_filter.get(), event_type)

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
        try:
            getattr(node, hook)(*arguments)
        except Exception as error:
            status.set(f"Không thực hiện được: {error}")
        else:
            status.set("Đã gửi lệnh giả lập.")

    actions = (
        ("Hủy token", "drop_token", ()),
        ("Gửi lại token cũ", "resend_old_token", ()),
        ("Tự dừng khi nhận token", "crash_on_next_token", (True,)),
        ("Hủy tự dừng", "crash_on_next_token", (False,)),
        ("Đóng băng 4 giây", "freeze", (4,)),
        ("Bỏ TOKEN kế tiếp", "drop_next", ("TOKEN",)),
        ("Bỏ TOKEN_ACK kế tiếp", "drop_next", ("TOKEN_ACK",)),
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


def run_network(root, node_id, config, observer):
    from token_ring import RingNode

    nodes = sorted(config["nodes"], key=lambda entry: entry["num"])
    addresses = {entry["id"]: f"{entry['host']}:{entry['port']}" for entry in nodes}
    events = SimpleQueue()
    node = RingNode(node_id, config, lambda kind, data: events.put((kind, deepcopy(data))))
    view = RingView(
        root, tuple(addresses),
        lambda _node, device, borrow: node.submit(device, "BORROW" if borrow else "RETURN"),
        local_id=node_id, observer=observer, address=addresses[node_id], addresses=addresses,
    )
    view.pack(fill="both", expand=True)
    action_bar = ttk.Frame(view)
    action_bar.pack(fill="x", pady=(8, 0))
    ttk.Button(action_bar, text="Giả lập sự cố",
               command=lambda: open_chaos_panel(view, node)).pack(side="left")

    speed_labels = [label for label, _ in SPEED_PRESETS]
    speed_map = dict(SPEED_PRESETS)
    speed_var = tk.StringVar(value=speed_labels[1])

    def on_speed_change(_event=None):
        delay = speed_map.get(speed_var.get(), 0.5)
        if callable(getattr(node, "set_pass_delay", None)):
            node.set_pass_delay(delay)
            view.write_log(f"Đã đổi tốc độ giữ token trên {node_id}: {delay:.2f}s", node=node_id)

    speed_box = ttk.Combobox(action_bar, values=speed_labels, textvariable=speed_var,
                             state="readonly", width=13)
    speed_box.pack(side="right")
    speed_box.bind("<<ComboboxSelected>>", on_speed_change)
    ttk.Label(action_bar, text="Tốc độ Token:").pack(side="right", padx=(0, 6))

    after_id = [None]
    closed = [False]

    def tick():
        if closed[0]:
            return
        try:
            view.update_snapshot(node.snapshot())
            for _ in range(100):
                try:
                    kind, data = events.get_nowait()
                except Empty:
                    break
                message = data.get("message", data)
                event_type = message.get("type", kind)
                if event_type == "HEARTBEAT":
                    continue
                view.write_log(f"{kind} {json.dumps(data, ensure_ascii=False)}",
                               node=node_id, event_type=event_type)
            if not closed[0]:
                after_id[0] = root.after(150, tick)
        except tk.TclError:
            pass

    def close():
        closed[0] = True
        if after_id[0] is not None:
            try:
                root.after_cancel(after_id[0])
            except tk.TclError:
                pass
            after_id[0] = None
        try:
            node.stop()
        finally:
            try:
                root.destroy()
            except tk.TclError:
                pass

    try:
        node.start()
        tick()
        root.protocol("WM_DELETE_WINDOW", close)
    except Exception:
        close()
        raise


def open_demo_chaos_panel(view, demo, on_refresh):
    """Bảng giả lập sự cố TH4–TH14 ngay trong chế độ mô phỏng 1 cửa sổ."""
    existing = getattr(view, "demo_chaos_window", None)
    if existing is not None and existing.winfo_exists():
        existing.deiconify()
        existing.lift()
        existing.focus_set()
        return

    window = tk.Toplevel(view)
    view.demo_chaos_window = window
    window.title("Giả lập sự cố (Mô phỏng TH4–TH14)")
    panel = ttk.Frame(window, padding=14)
    panel.pack(fill="both", expand=True)

    status = tk.StringVar(value="Bỏ tick máy để tắt (TH6/TH8/TH9), hoặc chọn máy mục tiêu rồi bấm sự cố.")
    ttk.Label(panel, textvariable=status, wraplength=360).pack(anchor="w", pady=(0, 8))

    # Hàng chọn bật/tắt trực tiếp từng máy (M1..M4)
    power_frame = ttk.LabelFrame(panel, text="Bật / Tắt từng máy (tick = đang chạy)", padding=8)
    power_frame.pack(fill="x", pady=(0, 8))
    node_vars = {node: tk.BooleanVar(value=(node in demo.alive)) for node in MEMBERS}

    def sync_node_checks():
        if not window.winfo_exists():
            return
        for node, var in node_vars.items():
            var.set(node in demo.alive)

    view._demo_chaos_sync = sync_node_checks

    def toggle_node_power(node):
        if node_vars[node].get():
            demo.revive_node(node)
            status.set(f"Đã bật lại {node} (TH10 Rejoin).")
        else:
            demo.kill_node(node)
            status.set(f"Đã tắt {node} (còn {len(demo.active_ring())}/{len(MEMBERS)} máy sống).")
        on_refresh()

    for node in MEMBERS:
        ttk.Checkbutton(
            power_frame, text=node, variable=node_vars[node],
            command=lambda n=node: toggle_node_power(n),
        ).pack(side="left", padx=8)

    target_row = ttk.Frame(panel)
    target_row.pack(fill="x", pady=(0, 8))
    ttk.Label(target_row, text="Máy mục tiêu (TH7 / TH11 / TH12):").pack(side="left", padx=(0, 6))
    target_var = tk.StringVar(value="M2")
    ttk.Combobox(target_row, values=MEMBERS, textvariable=target_var,
                 state="readonly", width=8).pack(side="left")

    def run_action(label, func):
        func()
        sync_node_checks()
        status.set(f"Đã kích hoạt: {label}")
        on_refresh()

    buttons = (
        ("TH4 · Hủy Token (Monitor đổi epoch tạo lại)", lambda: demo.drop_token()),
        ("TH5 · Gửi lại Token epoch cũ (bị hủy)", lambda: demo.resend_old_token()),
        ("TH6/TH8/TH9 · Tắt máy mục tiêu", lambda: demo.kill_node(target_var.get())),
        ("TH7 · Tự sập ngay khi nhận Token (máy mục tiêu)", lambda: demo.crash_on_next_token(target_var.get())),
        ("TH10 · Bật lại máy mục tiêu (Rejoin)", lambda: demo.revive_node(target_var.get())),
        ("TH11 · Đóng băng máy mục tiêu (4 nhịp)", lambda: demo.freeze_node(target_var.get(), 4)),
        ("TH12 · Chia mạng 3–1 (cô lập máy mục tiêu)", lambda: demo.partition_3_1(target_var.get())),
        ("TH12 · Chia mạng 2–2 (khóa ghi cả 2 bên)", lambda: demo.partition_2_2()),
        ("TH13 · Hợp nhất mạng (bỏ cô lập)", lambda: demo.heal_partition()),
        ("TH14 · Bỏ TOKEN_ACK kế tiếp", lambda: demo.drop_next_ack_once()),
        ("↺ Khôi phục đủ 4 máy bình thường", lambda: demo.reset_all()),
    )
    for label, action in buttons:
        ttk.Button(panel, text=label,
                   command=lambda lbl=label, act=action: run_action(lbl, act)).pack(fill="x", pady=2)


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
            members = [entry["id"] for entry in config["nodes"]]
            from token_ring import RingNode
        except (ImportError, OSError, ValueError, KeyError, TypeError) as error:
            parser.error(str(error))
        if not all(callable(getattr(RingNode, name, None)) for name in ("snapshot", "stop")):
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

    view = RingView(root, MEMBERS, demo.submit, local_id=args.node,
                    observer=args.observer, address="127.0.0.1 · mô phỏng")
    view.pack(fill="both", expand=True)

    sim_bar = ttk.Frame(view)
    sim_bar.pack(fill="x", pady=(8, 0))
    unsafe_var = tk.BooleanVar(value=False)

    def toggle_unsafe():
        demo.unsafe_mode = unsafe_var.get()
        mode_text = "TẮT Token Ring (unsafe)" if demo.unsafe_mode else "BẬT Token Ring (an toàn)"
        view.write_log(f"Chế độ TH3: {mode_text}")

    def run_th3_race():
        device = view.device.get()
        if demo.unsafe_mode:
            view.write_log(f"TH3 (unsafe): 4 máy cùng đọc {device}, chờ 300ms rồi ghi...")

            def finish_unsafe():
                results = demo.unsafe_borrow_race(device)
                winners = [n for n, ok in results.items() if ok]
                view.update_inventory(demo.state)
                view.write_log(
                    f"TH3 (unsafe) kết quả {device}: {len(winners)} máy cùng báo thành công ({', '.join(winners)})!"
                )

            root.after(300, finish_unsafe)
        else:
            view.write_log(f"TH3 (Token Ring): 4 máy cùng gửi yêu cầu mượn {device}...")
            for member in MEMBERS:
                fut = demo.submit(member, device, True)
                fut.add_done_callback(
                    lambda f, m=member: root.after(
                        0,
                        lambda: view.write_log(
                            f"TH3 (Token Ring) {m}: {'Thành công' if f.result() else 'Bị từ chối (đã có người mượn)'}",
                            node=m,
                            event_type="TOKEN",
                        ),
                    )
                )

    def refresh_demo_view():
        view.update_snapshot(demo.snapshot_dict(args.node))
        for event_type, text, ev_node in demo.pop_events():
            view.write_log(text, node=ev_node, event_type=event_type)
        sync_cb = getattr(view, "_demo_chaos_sync", None)
        if callable(sync_cb):
            try:
                sync_cb()
            except tk.TclError:
                pass

    paused = [False]
    tick_after_id = [None]
    speed_labels = [label for label, _ in SPEED_PRESETS]
    speed_map = dict(SPEED_PRESETS)
    sim_speed_var = tk.StringVar(value=speed_labels[1])
    step_delay_ms = [500]

    def do_one_step():
        sender, target, token = demo.step()
        refresh_demo_view()
        if sender and target:
            view.write_log(
                f"TOKEN #{token['seq']} (epoch {token.get('epoch', 1)}) đến {target} từ {sender}",
                node=target,
                event_type="TOKEN",
            )

    def tick():
        tick_after_id[0] = None
        if paused[0]:
            return
        do_one_step()
        if not paused[0]:
            tick_after_id[0] = root.after(step_delay_ms[0], tick)

    pause_btn = ttk.Button(sim_bar, text="⏸ Tạm dừng", width=12)

    def toggle_pause():
        paused[0] = not paused[0]
        if paused[0]:
            if tick_after_id[0] is not None:
                try:
                    root.after_cancel(tick_after_id[0])
                except tk.TclError:
                    pass
                tick_after_id[0] = None
            pause_btn.configure(text="▶ Tiếp tục")
            step_btn.state(("!disabled",))
            view.write_log("⏸ Đã tạm dừng vòng Token để giải thích.")
        else:
            pause_btn.configure(text="⏸ Tạm dừng")
            step_btn.state(("disabled",))
            view.write_log("▶ Tiếp tục chạy vòng Token.")
            tick()

    pause_btn.configure(command=toggle_pause)
    pause_btn.pack(side="left")

    step_btn = ttk.Button(sim_bar, text="⏭ 1 bước", width=9, command=do_one_step)
    step_btn.state(("disabled",))
    step_btn.pack(side="left", padx=(6, 0))

    ttk.Button(
        sim_bar,
        text="Giả lập sự cố",
        command=lambda: open_demo_chaos_panel(view, demo, refresh_demo_view),
    ).pack(side="left", padx=(8, 0))

    def on_sim_speed_change(_event=None):
        delay = speed_map.get(sim_speed_var.get(), 0.5)
        step_delay_ms[0] = int(delay * 1000)
        view.write_log(f"Đã đổi tốc độ Token mô phỏng: {delay:.2f}s/bước")

    sim_speed_box = ttk.Combobox(sim_bar, values=speed_labels, textvariable=sim_speed_var,
                                 state="readonly", width=13)
    sim_speed_box.pack(side="right")
    sim_speed_box.bind("<<ComboboxSelected>>", on_sim_speed_change)
    ttk.Label(sim_bar, text="Tốc độ:").pack(side="right", padx=(0, 4))

    sim_bar2 = ttk.Frame(view)
    sim_bar2.pack(fill="x", pady=(6, 0))
    ttk.Checkbutton(
        sim_bar2,
        text="Tắt Token Ring (unsafe - TH3)",
        variable=unsafe_var,
        command=toggle_unsafe,
    ).pack(side="left")
    ttk.Button(
        sim_bar2,
        text="4 máy bấm Mượn cùng lúc (TH3)",
        style="Batch.TButton",
        command=run_th3_race,
    ).pack(side="right")

    view.write_log(f"Khởi động máy {args.node} · mô phỏng trong một tiến trình (có nút Tạm dừng & Giả lập sự cố TH4–TH14).")
    refresh_demo_view()

    tick()
    root.mainloop()


if __name__ == "__main__":
    main()
