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
    """Mô phỏng tầng gửi bằng hàng đợi, mỗi bước giao đúng một gói."""

    def __init__(self):
        self.state = {
            device: {"status": "AVAILABLE", "by": None} for device in DEVICES
        }
        self.pending = {node: deque() for node in MEMBERS}
        self.seq = 0
        self.unsafe_mode = False

    def submit(self, node: str, device: str, borrow: bool) -> Future[bool]:
        future = Future()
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
        self._token_caption = "Màu xanh đậm: máy vừa xử lý token"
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
        self.summary = tk.StringVar(value="Đang chờ trạng thái vòng")
        self._label(overview, variable=self.summary, color=MUTED).pack(anchor="w")
        self.metrics_text = tk.StringVar(value="Số liệu: chưa có mẫu đo")
        self._label(overview, variable=self.metrics_text, color=MUTED).pack(anchor="w", pady=(2, 0))
        self.ring_canvas = tk.Canvas(overview, height=120, highlightthickness=0)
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
        canvas = self.ring_canvas
        canvas.configure(bg="#1e293b" if self._dark else CARD)
        canvas.delete("all")
        width = canvas.winfo_width()
        if width <= 1:
            width = 600
        spacing = width / len(self.members)
        half_width = min(40, spacing * 0.34)
        centers = [spacing * (index + 0.5) for index in range(len(self.members))]
        for index, node in enumerate(self.members):
            x = centers[index]
            active = node == self._last_target
            canvas.create_rectangle(x - half_width, 10, x + half_width, 46, outline="",
                                    fill="#175c48" if active else idle_bg)
            canvas.create_text(x, 28, text=node, fill="white" if active else idle_fg,
                               font=("Segoe UI", 11, "bold"))
            if index < len(self.members) - 1:
                canvas.create_line(x + half_width + 3, 28,
                                   centers[index + 1] - half_width - 3, 28,
                                   arrow="last", fill=idle_fg, width=1.5)
        canvas.create_line(centers[-1], 50, centers[-1], 78, centers[0], 78,
                           centers[0], 50, arrow="last", fill=idle_fg, width=1.5)
        caption = canvas.create_text(
            width / 2, 94, text=self._token_caption,
            anchor="n", justify="center", width=max(width - 24, 1),
            fill=idle_fg, font=("Segoe UI", 9),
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
        self._highlight_token()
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
        caption = f"Vị trí token gần nhất mà {self.local_id} biết: {holder or 'chưa rõ'}"
        if holder != self._last_target or caption != self._token_caption:
            self._token_caption = caption
            self._last_target = holder
            self._highlight_token()
        alive = set(snapshot.get("members_alive", []))
        for node in self.members:
            self.update_connection(node, "Đang hoạt động" if node in alive else "Không thấy")
        self.can_write = snapshot.get("can_write", False)
        if self.observer:
            access = "Cho phép mượn/trả" if self.can_write else "Chỉ xem"
            self.summary.set(
                f"{snapshot.get('status', '—')} · Monitor {snapshot.get('monitor') or '—'}"
                f" · Epoch {snapshot.get('epoch', '—')} · {access}"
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
    ttk.Button(view, text="Giả lập sự cố",
               command=lambda: open_chaos_panel(view, node)).pack(anchor="w", pady=(8, 0))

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

    ttk.Checkbutton(
        sim_bar,
        text="Tắt Token Ring (unsafe - TH3)",
        variable=unsafe_var,
        command=toggle_unsafe,
    ).pack(side="left")
    ttk.Button(
        sim_bar,
        text="4 máy bấm Mượn cùng lúc (TH3)",
        style="Batch.TButton",
        command=run_th3_race,
    ).pack(side="right")

    view.write_log(f"Khởi động máy {args.node} · mô phỏng trong một tiến trình.")
    for node in MEMBERS:
        view.update_connection(node, "Hoạt động mô phỏng")

    def tick():
        sender, target, token = demo.step()
        view.update_token(sender, target, token, demo.state)
        root.after(650, tick)

    tick()
    root.mainloop()


if __name__ == "__main__":
    main()
