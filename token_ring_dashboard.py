"""Bảng điều khiển Token Ring và chế độ mô phỏng trên một máy."""

from collections import deque
from concurrent.futures import Future
from copy import deepcopy
import argparse
from datetime import datetime
import tkinter as tk
from tkinter import ttk
from typing import Callable

from token_ring import RingNode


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


class DemoRing:
    """Mô phỏng tầng gửi bằng hàng đợi, mỗi bước giao đúng một gói."""

    def __init__(self):
        self.messages = deque()
        self.state = {
            device: {"status": "AVAILABLE", "by": None} for device in DEVICES
        }
        self.nodes = {
            node: RingNode(
                node,
                MEMBERS,
                lambda target, message, sender=node: self.messages.append(
                    (sender, target, message)
                ),
            )
            for node in MEMBERS
        }
        self.nodes[MEMBERS[0]].start(self.state)

    def submit(self, node: str, device: str, borrow: bool) -> Future[bool]:
        def operation(state):
            entry = state[device]
            if borrow and entry["status"] == "AVAILABLE":
                entry.update(status="BORROWED", by=node)
                return True
            if not borrow and entry["by"] == node:
                entry.update(status="AVAILABLE", by=None)
                return True
            return False

        return self.nodes[node].submit(operation)

    def step(self):
        sender, target, token = self.messages.popleft()
        self.nodes[target].receive(sender, token)
        self.state = deepcopy(self.messages[0][2]["state"])
        return sender, target, token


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
        self.members = members
        self.local_id = local_id
        self.observer = observer
        self.addresses = addresses or {}
        self.connection_states = {node: "Chưa có thông tin" for node in members}
        self.submit = submit
        self.device = tk.StringVar(value=next(iter(DEVICES)))
        self.status = {node: tk.StringVar(value="Sẵn sàng") for node in members}
        self.controls = {}
        self.logs = []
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
        log = tk.Text(parent, height=7, state="disabled", wrap="word",
                      bg="#f6f8fc", fg=INK, relief="flat", padx=8, pady=6,
                      font=("Consolas", 10))
        log.pack(fill="both", expand=True, pady=(8, 0))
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
            width / 2, 94, text="Màu xanh đậm: máy vừa xử lý token",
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
        for device, name in DEVICES.items():
            entry = state[device]
            label = "Sẵn sàng" if entry["status"] == "AVAILABLE" else "Đang mượn"
            self.table.item(device, values=(device, name, label, entry["by"] or "—"))
        self.write_log(f"TOKEN #{token['seq']} đến {target} từ {sender}", node=target)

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
        # Tk chạy cùng luồng xử lý token trong bản demo.
        result.add_done_callback(
            lambda future: self.after_idle(self._show_result, node, label, device, future)
        )

    def _show_result(self, node, label, device, future):
        try:
            outcome = "Thành công" if future.result() else "Bị từ chối"
        except Exception:
            outcome = "Không xử lý được yêu cầu"
        self.status[node].set(f"{outcome} · {label} {device}")
        self.write_log(f"{node} · {outcome} · {label} {device}", node=node)
        for button in self.controls[node]:
            button.state(("!disabled",))

    def write_log(self, message, *, node=None):
        """node chỉ định máy phát sự kiện, None dùng cho thông báo cục bộ."""
        targets = []
        if node is None or node == self.local_id:
            targets.append(self.log)
        if self.observer:
            targets.append(self.system_log)
        for log in targets:
            log.configure(state="normal")
            log.insert("end", f"[{datetime.now():%H:%M:%S}] {message}\n")
            if int(log.index("end-1c").split(".")[0]) > 200:
                log.delete("1.0", "2.0")
            log.see("end")
            log.configure(state="disabled")


def main():
    parser = argparse.ArgumentParser(description="Giao diện Token Ring · mô phỏng cục bộ")
    parser.add_argument("--node", choices=MEMBERS, default="M1", help="ID máy cục bộ")
    parser.add_argument("--observer", action="store_true", help="Mở tab giám sát")
    args = parser.parse_args()
    root = tk.Tk()
    role = "Máy chính" if args.observer else "Máy thành viên"
    root.title(f"Token Ring Lab · {role} · Mô phỏng cục bộ")
    root.geometry("760x800")
    root.minsize(690, 740)
    demo = DemoRing()

    view = RingView(root, MEMBERS, demo.submit, local_id=args.node,
                    observer=args.observer, address="127.0.0.1 · mô phỏng")
    view.pack(fill="both", expand=True)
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
