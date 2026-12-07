"""Giao diện LAN Chat (CustomTkinter) chạy trên backend ChatNode.

Khung giao diện lấy từ test2.py. Toàn bộ socket/giao thức riêng của test2.py đã được bỏ;
mọi thao tác mạng đi qua ChatNode (chat.py, discovery.py, protocol.py).

Mô hình luồng (bắt buộc giữ nguyên):
  * Một worker daemon lấy job từ Queue `jobs`; mọi lệnh mạng chạy ở đây.
  * Worker và callback `emit` của backend CHỈ đưa dữ liệu vào Queue `events`.
  * Chỉ luồng Tk (`_poll`, chạy mỗi POLL_MS) đọc `events` rồi cập nhật widget.
    Không có lời gọi `after()`/widget nào từ luồng nền.
"""
import argparse
from collections import Counter, deque
from datetime import datetime
import errno
from functools import partial
from hashlib import blake2b
from ipaddress import IPv4Address
import os
from pathlib import Path
import platform
from queue import Empty, Queue
import re
import socket
import subprocess
import sys
from tempfile import NamedTemporaryFile
from threading import Thread, get_ident
from time import monotonic
import traceback
from tkinter import Menu, TclError, filedialog

import customtkinter as ctk

from chat import ChatNode
from discovery import Peer
from protocol import MAX_FILE, text_error, valid_name, valid_text

POLL_MS = 120            # chu kỳ đọc hàng đợi sự kiện ở luồng Tk
BATCH = 50               # số tin tối đa đồng bộ/vẽ mỗi lượt (chat dài không treo UI)
VISIBLE_SECONDS = 90     # giữ peer vừa offline trong danh sách (vẫn giữ lịch sử)
CLOSE_TIMEOUT = 8        # quá hạn này mà worker chưa xong thì buộc đóng cửa sổ
DIAG_INTERVAL = 30       # giãn cách báo lỗi UDP/TCP lặp lại
TRANSFER_STALE = 600     # bỏ thanh tiến trình mồ côi sau từng ấy giây
LOG_LINES = 1000
CHAR_LIMIT = 4096
CHAR_WARN = 3500

C_RAIL = "#1E1F22"
C_SIDEBAR = "#2B2D31"
C_MAIN = "#313338"
C_CARD = "#232428"
C_INPUT = "#383A40"
C_HOVER = "#35373C"
C_ACTIVE = "#404249"
C_ACCENT = "#5865F2"
C_ACCENT_HOVER = "#4752C4"
C_BUBBLE_ME = "#5865F2"
C_BUBBLE_PEER = "#383A40"
C_TEXT = "#F2F3F5"
C_TEXT_SUB = "#949BA4"
C_BORDER = "#26282C"
C_BADGE = "#F23F43"

# Backend chỉ hỗ trợ online/away (Discovery.set_status), nên bỏ busy/sleep của test2.
STATUS_COLORS = {"online": "#23A55A", "away": "#F0B232", "offline": "#80848E"}
STATUS_TEXT = {"online": "Trực tuyến", "away": "Tạm vắng", "offline": "Ngoại tuyến"}
STATUS_KEYS = {"Trực tuyến": "online", "Tạm vắng": "away"}

AVATAR_PALETTE = [
    "#5865F2", "#23A55A", "#E67E22", "#E91E63",
    "#9B59B6", "#00A8FC", "#1ABC9C", "#F1C40F",
]
EMOJIS = ["👍", "❤️", "😂", "🔥", "🎉", "😭", "😎", "🚀", "✅", "🙏", "👀", "💯"]

WELCOME_SUB = "Chọn một người ở danh sách bên trái để nhắn tin hoặc gửi file"
PROGRESS = re.compile(r"(Sending|Receiving) (.+): (\d+)% \((\d+)/(\d+) bytes\)")
CONFIRMED = "File confirmed by receiver: "
DIAGNOSTICS = {
    "TCP listener failed:": "Cổng TCP lắng nghe gặp lỗi. Hãy kiểm tra IPv4 máy này và cổng TCP.",
    "UDP listener failed:": "Không nhận được tín hiệu tìm người dùng. Hãy kiểm tra cổng UDP chung.",
    "UDP broadcast failed:": "Không phát được tín hiệu UDP. Hãy kiểm tra địa chỉ broadcast và kết nối mạng.",
}
FILE_EVENTS = ("Incoming connection failed:", "File transfer failed:", CONFIRMED,
               "Receiving ", "Sending ", "Saved ", "Incoming file from ")

FONT = "Segoe UI" if os.name == "nt" else "Noto Sans"


def font(size, bold=False):
    return (FONT, size, "bold") if bold else (FONT, size)


def format_bytes(size):
    for unit in ["B", "KB", "MB", "GB"]:
        if size < 1024:
            return f"{size:.1f} {unit}" if unit != "B" else f"{size} B"
        size /= 1024
    return f"{size:.1f} TB"


def avatar_color_for(key):
    return AVATAR_PALETTE[blake2b(key.encode(), digest_size=1).digest()[0] % len(AVATAR_PALETTE)]


def shorten(text, limit):
    return text if len(text) <= limit else text[:limit - 1] + "…"


def endpoint(peer):
    return f"{peer.address}:{peer.port}"


def center_on_parent(window, parent):
    """Căn giữa hộp thoại con so với cửa sổ cha (nếu cửa sổ cha đã hiển thị)."""
    if parent is None:
        return
    try:
        window.update_idletasks()
        pw, ph = parent.winfo_width(), parent.winfo_height()
        px, py = parent.winfo_rootx(), parent.winfo_rooty()
        ww, wh = window.winfo_reqwidth(), window.winfo_reqheight()
        w = window.winfo_width() if window.winfo_width() > 1 else ww
        h = window.winfo_height() if window.winfo_height() > 1 else wh
        if pw > 1 and ph > 1:
            x = max(0, px + (pw - w) // 2)
            y = max(0, py + (ph - h) // 2)
            window.geometry(f"+{x}+{y}")
    except TclError:
        pass


def open_path(path):
    """Mở tệp/thư mục bằng ứng dụng mặc định. Ném OSError nếu hệ thống không mở được."""
    target = os.path.abspath(path)
    system = platform.system()
    if system == "Windows":
        os.startfile(target)
    elif system == "Darwin":
        subprocess.Popen(["open", target])
    else:
        subprocess.Popen(["xdg-open", target])


def reveal_in_folder(path):
    """Mở thư mục chứa tệp (chọn sẵn tệp trên Windows/macOS nếu có thể)."""
    target = os.path.abspath(path)
    system = platform.system()
    if system == "Windows":
        if os.path.exists(target):
            subprocess.Popen(["explorer", "/select,", target])
        else:
            os.startfile(os.path.dirname(target))
    elif system == "Darwin":
        subprocess.Popen(["open", "-R", target] if os.path.exists(target) else ["open", os.path.dirname(target)])
    else:
        subprocess.Popen(["xdg-open", os.path.dirname(target)])


def check_file(path):
    """Thông báo lỗi tiếng Việt nếu tệp không gửi được, ngược lại None."""
    try:
        if not path.is_file():
            return "Không tìm thấy tệp đã chọn."
        if path.stat().st_size > MAX_FILE:
            return "Tệp vượt quá giới hạn 2 GiB."
        if not os.access(path, os.R_OK):
            return "Không có quyền đọc tệp đã chọn."
    except OSError:
        return "Không đọc được tệp đã chọn."
    return None


def configure_app(app=None):
    ctk.set_appearance_mode("dark")


def parse_options(args=None):
    parser = argparse.ArgumentParser(description="Tin nhắn trực tiếp trong mạng LAN")
    parser.add_argument("--name", default=socket.gethostname()[:32])
    parser.add_argument("--port", default=5001, type=int)
    parser.add_argument("--udp-port", default=9999, type=int)
    parser.add_argument("--bind", default="0.0.0.0")
    parser.add_argument("--broadcast", default="255.255.255.255")
    parser.add_argument("--downloads", default=Path("downloads"), type=Path)
    return parser.parse_args(args)


# --------------------------------------------------------------------------------------
# Luồng nền: không được chạm vào widget ở đây.
# --------------------------------------------------------------------------------------
def run_jobs(jobs, events):
    while True:
        kind, action, context = jobs.get()
        try:
            result = action()
            error = None
        except Exception as exc:
            error, result = exc, None
        events.put(("done", kind, context, result, error))
        if kind == "close":
            return


def start_node(opts, events, status="online"):
    def emit(text):
        events.put(("network", get_ident(), text))

    node = ChatNode(opts.name, opts.port, opts.udp_port, opts.bind, opts.broadcast,
                    opts.downloads, emit, chat_emit=lambda _: None)
    try:
        node.discovery.set_status(status)
        node.start()
    except Exception:
        node.close()
        raise
    return node


def reconnect_node(old_node, previous, requested, events, status):
    old_node.close()
    try:
        return start_node(requested, events, status), requested, None
    except OSError as exc:
        try:
            restored = start_node(previous, events, status)
        except OSError as restore_error:
            raise OSError(f"{exc}. Khôi phục cấu hình cũ cũng thất bại: {restore_error}") from exc
        return restored, previous, exc


def open_peer(node, peer):
    node.open_chat(peer)
    setter = getattr(node, "set_viewed_peer", None)
    if setter:
        setter(peer.id)


def leave_peer(node):
    setter = getattr(node, "set_viewed_peer", None)
    if setter:
        setter(None)
    node.leave()


# --------------------------------------------------------------------------------------
# Hộp thoại
# --------------------------------------------------------------------------------------
class Notice(ctk.CTkToplevel):
    """Thông báo không chặn luồng (thay QMessageBox/messagebox để _poll không bị gọi lồng)."""

    def __init__(self, parent, message, title="LAN Chat"):
        super().__init__(parent)
        self.title(title)
        self.resizable(False, False)
        self.configure(fg_color=C_MAIN)
        ctk.CTkLabel(self, text=message, font=font(13), text_color=C_TEXT, wraplength=360,
                     justify="left").pack(padx=24, pady=(22, 14))
        ctk.CTkButton(self, text="Đóng", width=90, height=32, fg_color=C_ACCENT,
                      hover_color=C_ACCENT_HOVER, command=self.destroy).pack(pady=(0, 18))
        self.bind("<Return>", lambda _e: self.destroy())
        self.bind("<Escape>", lambda _e: self.destroy())
        self.transient(parent)
        center_on_parent(self, parent)
        self.after(80, self._safe_lift)

    def _safe_lift(self):
        try:
            if self.winfo_exists():
                self.lift()
        except TclError:
            pass


class SettingsDialog(ctk.CTkToplevel):
    FIELDS = (("name", "TÊN HIỂN THỊ"), ("port", "CỔNG TCP"), ("bind", "IPV4 MÁY NÀY"),
              ("broadcast", "BROADCAST"), ("udp_port", "CỔNG UDP CHUNG"),
              ("downloads", "THƯ MỤC NHẬN FILE"))

    def __init__(self, options, parent=None, connected=False):
        super().__init__(parent)
        self.options = options
        self.accepted = False
        self.fields = {}
        self.title("Cấu hình mạng LAN")
        self.geometry("540x560")
        self.resizable(False, False)
        self.configure(fg_color=C_MAIN)

        card = ctk.CTkFrame(self, fg_color=C_SIDEBAR, corner_radius=14)
        card.pack(fill="both", expand=True, padx=16, pady=16)
        card.grid_columnconfigure((0, 1), weight=1, uniform="col")
        ctk.CTkLabel(card, text="Cấu hình mạng LAN", font=font(20, True),
                     text_color=C_TEXT).grid(row=0, column=0, columnspan=2, pady=(20, 2))
        ctk.CTkLabel(card, text=("Đổi thông số mạng sẽ ngắt phiên chat và truyền tệp hiện tại." if connected else
                                 "Nếu cổng TCP đang bận, ứng dụng sẽ dùng cổng kế tiếp."), font=font(12),
                     text_color=C_TEXT_SUB).grid(row=1, column=0, columnspan=2, pady=(0, 14))
        for index, (key, title) in enumerate(self.FIELDS):
            base, column = (2, 5, 7)[index // 2], index % 2
            padx = (24, 8) if column == 0 else (8, 24)
            ctk.CTkLabel(card, text=title, font=font(11, True), text_color=C_TEXT_SUB).grid(
                row=base, column=column, sticky="w", padx=padx)
            if key == "downloads":
                wrap = ctk.CTkFrame(card, fg_color="transparent")
                wrap.grid(row=base + 1, column=column, sticky="ew", padx=padx, pady=(4, 12))
                wrap.grid_columnconfigure(0, weight=1)
                field = ctk.CTkEntry(wrap, height=38, fg_color=C_INPUT, border_width=0, text_color=C_TEXT)
                field.insert(0, str(getattr(options, key)))
                field.grid(row=0, column=0, sticky="ew")
                ctk.CTkButton(wrap, text="📁", width=38, height=38, fg_color=C_INPUT,
                              hover_color=C_ACTIVE, font=font(14),
                              command=self.browse_downloads).grid(row=0, column=1, padx=(6, 0))
            else:
                field = ctk.CTkEntry(card, height=38, fg_color=C_INPUT, border_width=0, text_color=C_TEXT)
                field.insert(0, str(getattr(options, key)))
                field.grid(row=base + 1, column=column, sticky="ew", padx=padx, pady=(4, 12))
            self.fields[key] = field

        self.mode = ctk.StringVar(value="local" if str(options.bind).startswith("127.") else "lan")
        modes = ctk.CTkFrame(card, fg_color="transparent")
        modes.grid(row=4, column=0, columnspan=2, sticky="w", padx=24, pady=(0, 10))
        for text, value in (("Test 1 máy (127.x)", "local"), ("Mạng LAN / Wi-Fi", "lan")):
            radio = ctk.CTkRadioButton(modes, text=text, variable=self.mode, value=value,
                                       command=self.apply_mode, text_color=C_TEXT)
            radio.pack(side="left", padx=(0, 18))

        self.error = ctk.CTkLabel(card, text="", text_color=C_BADGE, font=font(11, True),
                                  wraplength=440, justify="left")
        self.error.grid(row=9, column=0, columnspan=2, pady=(0, 4))
        ctk.CTkButton(card, text="Áp dụng" if connected else "Tham gia mạng", height=44, corner_radius=8,
                      fg_color=C_ACCENT, hover_color=C_ACCENT_HOVER, font=font(13, True),
                      command=self.validate).grid(row=10, column=0, columnspan=2, sticky="ew",
                                                padx=24, pady=(4, 20))
        self.bind("<Return>", lambda _e: self.validate())
        self.bind("<Escape>", lambda _e: self.destroy())
        center_on_parent(self, parent)
        self.after(150, self._focus_name)

    def _focus_name(self):
        try:
            if self.winfo_exists():
                self.fields["name"].focus_set()
        except TclError:
            pass

    def browse_downloads(self):
        current = self.fields["downloads"].get().strip() or str(Path.home())
        chosen = filedialog.askdirectory(parent=self, title="Chọn thư mục nhận file",
                                         initialdir=current if os.path.isdir(current) else None)
        if chosen:
            self.set_field("downloads", chosen)
            self.error.configure(text="")

    def show(self):
        """Hiện hộp thoại dạng modal; trả về options mới hoặc None nếu bị hủy."""
        try:
            self.transient(self.master)
            self.wait_visibility()
            self.grab_set()
        except TclError:
            pass
        self.wait_window()
        return self.options if self.accepted else None

    def set_field(self, key, value):
        self.fields[key].delete(0, "end")
        self.fields[key].insert(0, value)

    def apply_mode(self):
        if self.mode.get() == "local":
            self.loopback()
        else:
            self.set_field("bind", "0.0.0.0")
            self.set_field("broadcast", "255.255.255.255")
            self.error.configure(text="")

    def loopback(self):
        self.set_field("bind", "127.0.0.1")
        self.set_field("broadcast", "127.255.255.255")
        self.error.configure(text="")

    def validate(self):
        values = {k: w.get().strip() for k, w in self.fields.items()}
        try:
            if not valid_name(values["name"]):
                raise ValueError("Tên hiển thị phải có từ 1 đến 32 ký tự hợp lệ.")
            for key, title in (("port", "Cổng TCP"), ("udp_port", "Cổng UDP")):
                try:
                    values[key] = int(values[key])
                except ValueError:
                    raise ValueError(f"{title} phải là số nguyên.") from None
                if not 1 <= values[key] <= 65535:
                    raise ValueError(f"{title} phải từ 1 đến 65535.")
            for key, title in (("bind", "IPv4 máy này"), ("broadcast", "Broadcast")):
                try:
                    values[key] = str(IPv4Address(values[key]))
                except ValueError:
                    raise ValueError(f"{title} phải là địa chỉ IPv4 hợp lệ.") from None
            if not values["downloads"]:
                raise ValueError("Hãy nhập thư mục nhận file.")
            dest = Path(values["downloads"]).expanduser().resolve()
            dest.mkdir(parents=True, exist_ok=True)
            with NamedTemporaryFile(dir=dest):
                pass
            values["downloads"] = dest
        except ValueError as exc:
            self.error.configure(text=str(exc))
            return False
        except (OSError, RuntimeError):
            self.error.configure(text="Không thể tạo hoặc ghi vào thư mục nhận file.")
            return False
        self.options = argparse.Namespace(**values)
        self.accepted = True
        self.destroy()
        return True


class Avatar(ctk.CTkFrame):
    """Avatar tròn đúng kích thước (khung tròn + chữ cái ở giữa), độc lập phiên bản CustomTkinter."""

    def __init__(self, master, size, text="?", color=C_INPUT, text_color="#FFFFFF", font_size=14):
        super().__init__(master, width=size, height=size, corner_radius=size // 2, fg_color=color)
        self.pack_propagate(False)
        self.grid_propagate(False)
        self.key = (text, color, text_color)
        self.letter = ctk.CTkLabel(self, text=text, text_color=text_color, fg_color="transparent",
                                   font=font(font_size, True))
        self.letter.place(relx=0.5, rely=0.5, anchor="center")

    def set(self, text, color, text_color="#FFFFFF"):
        key = (text, color, text_color)
        if key != self.key:
            self.key = key
            self.configure(fg_color=color)
            self.letter.configure(text=text, text_color=text_color)


# --------------------------------------------------------------------------------------
# Một dòng trong danh sách người dùng. Được cập nhật tại chỗ (không dựng lại cả danh sách).
# --------------------------------------------------------------------------------------
class PeerCard(ctk.CTkFrame):
    def __init__(self, master, on_click):
        super().__init__(master, height=58, corner_radius=8, fg_color="transparent")
        self.grid_propagate(False)
        self.row = -1
        self.selected = False
        self.shown = {}
        self.avatar = Avatar(self, 38)
        self.avatar.place(x=10, y=10)
        self.dot = ctk.CTkFrame(self, width=13, height=13, corner_radius=7,
                                fg_color=STATUS_COLORS["offline"])
        self.dot.place(x=37, y=35)
        self.name_lbl = ctk.CTkLabel(self, text="", font=font(13, True), anchor="w")
        self.name_lbl.place(x=58, y=9)
        self.sub_lbl = ctk.CTkLabel(self, text="", font=font(11), anchor="w")
        self.sub_lbl.place(x=58, y=31)
        self.badge = ctk.CTkLabel(self, text="", width=22, height=22, corner_radius=11,
                                  fg_color=C_BADGE, text_color="#FFFFFF", font=font(10, True))
        for widget in (self, self.avatar, self.avatar.letter, self.dot, self.name_lbl, self.sub_lbl,
                       self.badge):
            widget.bind("<Button-1>", lambda _e: on_click())
            widget.bind("<Enter>", self.hover_on)
            widget.bind("<Leave>", self.hover_off)

    def hover_on(self, _event=None):
        if not self.selected:
            self.configure(fg_color=C_HOVER)

    def hover_off(self, event=None):
        if self.selected:
            return
        if event is not None:
            try:
                x0, y0 = self.winfo_rootx(), self.winfo_rooty()
                if x0 <= event.x_root < x0 + self.winfo_width() and y0 <= event.y_root < y0 + self.winfo_height():
                    return
            except TclError:
                pass
        self.configure(fg_color="transparent")

    def refresh(self, name, sub, status, unread, selected, color):
        values = dict(name=name, sub=sub, status=status, unread=unread, selected=selected, color=color)
        if values == self.shown:
            return
        old, self.shown = self.shown, values
        if old.get("color") != color or old.get("name") != name:
            self.avatar.set(name[:1].upper() or "?", color)
        if old.get("status") != status:
            self.dot.configure(fg_color=STATUS_COLORS[status])
        if old.get("selected") != selected:
            self.selected = selected
            self.configure(fg_color=C_ACTIVE if selected else "transparent")
        highlight = selected or unread > 0
        self.name_lbl.configure(text=shorten(name, 24), text_color="#FFFFFF" if highlight else C_TEXT)
        self.sub_lbl.configure(text=shorten(sub, 34), text_color="#FFFFFF" if unread else C_TEXT_SUB)
        if unread:
            self.badge.configure(text="99+" if unread > 99 else str(unread))
            self.badge.place(relx=0.95, rely=0.5, anchor="e")
        else:
            self.badge.place_forget()


# --------------------------------------------------------------------------------------
# Cửa sổ chính
# --------------------------------------------------------------------------------------
class ChatWindow(ctk.CTk):
    def __init__(self, options):
        ctk.set_appearance_mode("dark")
        super().__init__()
        self.options = options
        self.node = self.selected = self.pending = None
        self.busy = self.starting = self.closing = self.closed = self.polling = False
        self.close_queued = False
        self.close_deadline = 0.0
        self.events, self.jobs = Queue(), Queue()
        self.known: dict[str, Peer] = {}
        self.live: dict[str, Peer] = {}
        self.last_seen, self.first_seen, self.prev_status = {}, {}, {}
        self.snapshot = {"current": None, "connected": set(), "unread": {}}
        self.unread, self.observed_unread = {}, {}
        self.drafts, self.last_preview = {}, {}
        self.timeline, self.synced = {}, {}
        self.cards = {}
        self.render_id = None
        self.rendered = 0
        self.bubbles = []
        self.transfer_threads, self.sent_files, self.transfers = {}, {}, {}
        self.status = "online"
        self.current_tab = "chat"
        self.was_connected = False
        self.dup_warned, self.last_diag = set(), {}
        self.last_poll_error = 0.0
        self.notice = self.dialog = None
        self.emoji_visible = False
        self.toast_after_id = None
        self.shown = {}
        self.entry_key = None
        self.entry_ready = False
        self.top_visible = False
        self.empty_shown = False
        self.progress_visible = False
        self.window_title_cache = ""
        self.raw_log = deque(maxlen=LOG_LINES)

        self.update_window_title()
        self.geometry("1100x680")
        self.minsize(860, 560)
        self.configure(fg_color=C_MAIN)
        self.protocol("WM_DELETE_WINDOW", self.on_close)
        self.build_ui()
        # Tên cũ (GUI.py PySide6) trỏ sang widget tương ứng của test2.py.
        self.entry, self.search, self.log = self.msg_entry, self.search_entry, self.activity_box
        self.bind("<Escape>", self.on_escape)
        self.bind("<Control-k>", lambda _e: self.search_entry.focus_set())
        self.bind("<Control-o>", lambda _e: self.pick_and_send_file())
        self.bind("<Control-comma>", lambda _e: self.settings())

        self.worker = Thread(target=run_jobs, args=(self.jobs, self.events), daemon=True)
        self.worker.start()
        self.sync_header()
        self.update_self()
        self.after(POLL_MS, self._poll)

    # ---------------------------------------------------------------- dựng giao diện
    def build_ui(self):
        self.grid_columnconfigure(0, weight=0)
        self.grid_columnconfigure(1, weight=0)
        self.grid_columnconfigure(2, weight=1)
        self.grid_rowconfigure(0, weight=1)

        self.rail = ctk.CTkFrame(self, width=68, corner_radius=0, fg_color=C_RAIL)
        self.rail.grid(row=0, column=0, sticky="nsew")
        self.rail.grid_propagate(False)
        self.rail.pack_propagate(False)  # các nút trong rail dùng pack; thiếu dòng này rail co còn ~55px
        ctk.CTkButton(self.rail, text="LC", width=46, height=46, corner_radius=16, fg_color=C_ACCENT,
                      hover_color=C_ACCENT_HOVER, font=font(16, True),
                      command=lambda: self.switch_main_tab("chat")).pack(pady=(14, 10))
        ctk.CTkFrame(self.rail, height=2, width=32, fg_color="#35363C").pack(pady=4)
        self.nav_chat_btn = ctk.CTkButton(
            self.rail, text="💬", width=46, height=46, corner_radius=14, fg_color=C_ACTIVE,
            hover_color=C_HOVER, font=font(20), command=lambda: self.switch_main_tab("chat"))
        self.nav_chat_btn.pack(pady=6)
        self.nav_act_btn = ctk.CTkButton(
            self.rail, text="🔔", width=46, height=46, corner_radius=14, fg_color="transparent",
            hover_color=C_HOVER, font=font(20), command=lambda: self.switch_main_tab("activity"))
        self.nav_act_btn.pack(pady=6)
        ctk.CTkButton(self.rail, text="📁", width=46, height=46, corner_radius=14,
                      fg_color="transparent", hover_color=C_HOVER, font=font(20),
                      command=self.open_folder).pack(side="bottom", pady=(0, 14))
        self.network_btn = ctk.CTkButton(
            self.rail, text="⚙", width=46, height=46, corner_radius=14, fg_color="transparent",
            hover_color=C_HOVER, font=font(22), command=self.settings)
        self.network_btn.pack(side="bottom", pady=(0, 6))

        self.sidebar = ctk.CTkFrame(self, width=275, corner_radius=0, fg_color=C_SIDEBAR)
        self.sidebar.grid(row=0, column=1, sticky="nsew")
        self.sidebar.grid_propagate(False)
        self.sidebar.grid_rowconfigure(2, weight=1)
        self.sidebar.grid_columnconfigure(0, weight=1)

        search_wrap = ctk.CTkFrame(self.sidebar, height=54, corner_radius=0, fg_color=C_SIDEBAR)
        search_wrap.grid(row=0, column=0, sticky="ew")
        search_wrap.grid_propagate(False)
        self.search_entry = ctk.CTkEntry(
            search_wrap, placeholder_text="🔍 Tìm người dùng...", height=34, corner_radius=8,
            fg_color=C_RAIL, border_width=0, text_color=C_TEXT, font=font(12))
        self.search_entry.pack(fill="x", padx=12, pady=10)
        self.search_entry.bind("<KeyRelease>", self._refresh_peers)

        self.peer_count_lbl = ctk.CTkLabel(self.sidebar, text="TRỰC TUYẾN — 0", font=font(11, True),
                                           text_color=C_TEXT_SUB)
        self.peer_count_lbl.grid(row=1, column=0, padx=14, pady=(4, 4), sticky="w")
        self.peer_list_frame = ctk.CTkScrollableFrame(self.sidebar, fg_color="transparent",
                                                      scrollbar_button_color=C_RAIL)
        self.peer_list_frame.grid(row=2, column=0, padx=6, pady=2, sticky="nsew")
        self.peer_list_frame.grid_columnconfigure(0, weight=1)
        self.empty_lbl = ctk.CTkLabel(self.peer_list_frame, text="", font=font(12), text_color=C_TEXT_SUB)

        profile = ctk.CTkFrame(self.sidebar, height=64, corner_radius=0, fg_color=C_CARD)
        profile.grid(row=3, column=0, sticky="ew")
        profile.grid_propagate(False)
        self.my_avatar = Avatar(profile, 36)
        self.my_avatar.place(x=12, y=14)
        self.my_status_dot = ctk.CTkFrame(profile, width=13, height=13, corner_radius=7,
                                          fg_color=STATUS_COLORS["offline"])
        self.my_status_dot.place(x=38, y=37)
        self.my_name_lbl = ctk.CTkLabel(profile, text="", font=font(13, True), text_color=C_TEXT)
        self.my_name_lbl.place(x=56, y=11)
        self.my_sub_lbl = ctk.CTkLabel(profile, text="", font=font(10), text_color=C_TEXT_SUB)
        self.my_sub_lbl.place(x=56, y=32)
        self.status_menu = ctk.CTkOptionMenu(
            profile, values=list(STATUS_KEYS), command=self.change_status, width=92, height=26,
            fg_color=C_INPUT, button_color=C_ACTIVE, text_color=C_TEXT, font=font(11))
        self.status_menu.set(STATUS_TEXT["online"])
        self.status_menu.place(x=172, y=19)

        self.main_area = ctk.CTkFrame(self, corner_radius=0, fg_color=C_MAIN)
        self.main_area.grid(row=0, column=2, sticky="nsew")
        self.main_area.grid_rowconfigure(1, weight=1)
        self.main_area.grid_columnconfigure(0, weight=1)

        self.topbar = ctk.CTkFrame(self.main_area, height=54, corner_radius=0, fg_color=C_MAIN)
        self.topbar.grid(row=0, column=0, sticky="ew")
        self.topbar.grid_propagate(False)
        self.topbar.pack_propagate(False)
        self.partner_avatar_lbl = Avatar(self.topbar, 34, "@", C_INPUT, C_TEXT_SUB)
        self.partner_avatar_lbl.pack(side="left", padx=(16, 10), pady=10)
        title_col = ctk.CTkFrame(self.topbar, fg_color="transparent")
        title_col.pack(side="left", pady=6)
        self.partner_label = ctk.CTkLabel(title_col, text="Chào mừng đến với LAN Chat",
                                          font=font(14, True), text_color=C_TEXT)
        self.partner_label.pack(anchor="w")
        self.partner_sub_label = ctk.CTkLabel(title_col, text=WELCOME_SUB, font=font(11),
                                              text_color=C_TEXT_SUB)
        self.partner_sub_label.pack(anchor="w")
        self.leave_btn = ctk.CTkButton(
            self.topbar, text="Rời chat", width=78, height=30, corner_radius=6, fg_color="#DA373C",
            hover_color="#A1282C", font=font(12, True), command=self.leave)
        self.send_file_top_btn = ctk.CTkButton(
            self.topbar, text="📎 Gửi file", width=86, height=30, corner_radius=6, fg_color=C_INPUT,
            hover_color=C_ACTIVE, font=font(12), command=self.pick_and_send_file)
        ctk.CTkFrame(self.topbar, height=1, fg_color=C_BORDER).pack(side="bottom", fill="x")

        self.chat_scroll = ctk.CTkScrollableFrame(self.main_area, fg_color=C_MAIN,
                                                  scrollbar_button_color=C_CARD)
        self.chat_scroll.grid(row=1, column=0, padx=10, pady=(6, 4), sticky="nsew")
        self.chat_scroll.grid_columnconfigure(0, weight=1)
        self.activity_box = ctk.CTkTextbox(self.main_area, fg_color=C_MAIN, text_color=C_TEXT,
                                           font=("Consolas" if os.name == "nt" else "DejaVu Sans Mono", 12),
                                           state="disabled", border_width=0)
        self.activity_box.bind("<Button-3>", self.show_activity_menu)

        self.progress_frame = ctk.CTkFrame(self.main_area, fg_color=C_CARD, corner_radius=8)
        self.progress_label = ctk.CTkLabel(self.progress_frame, text="", font=font(12), text_color=C_TEXT)
        self.progress_label.pack(side="left", padx=12, pady=6)
        self.progress_bar = ctk.CTkProgressBar(self.progress_frame, progress_color=C_ACCENT, height=8)
        self.progress_bar.pack(side="left", fill="x", expand=True, padx=(4, 12), pady=6)
        self.progress_bar.set(0)

        self.input_container = ctk.CTkFrame(self.main_area, height=52, corner_radius=12, fg_color=C_INPUT)
        self.input_container.grid(row=3, column=0, padx=16, pady=(4, 16), sticky="ew")
        self.input_container.grid_columnconfigure(2, weight=1)
        self.upload_btn = ctk.CTkButton(
            self.input_container, text="+", width=36, height=36, corner_radius=18, fg_color="#4E5058",
            hover_color="#6D6F78", font=font(18, True), command=self.pick_and_send_file)
        self.upload_btn.grid(row=0, column=0, padx=(8, 4), pady=8)
        self.emoji_btn = ctk.CTkButton(
            self.input_container, text="😊", width=36, height=36, corner_radius=18,
            fg_color="transparent", hover_color=C_ACTIVE, font=font(16), command=self.toggle_emoji_picker)
        self.emoji_btn.grid(row=0, column=1, padx=2, pady=8)
        self.msg_entry = ctk.CTkEntry(
            self.input_container, placeholder_text="Chọn một người để nhắn tin", fg_color="transparent",
            border_width=0, text_color=C_TEXT, font=font(13), height=36)
        self.msg_entry.grid(row=0, column=2, padx=6, pady=8, sticky="ew")
        self.msg_entry.bind("<Return>", self.on_send_click)
        self.msg_entry.bind("<KP_Enter>", self.on_send_click)
        self.msg_entry.bind("<KeyRelease>", self.edit_draft)
        self.msg_entry.bind("<Button-1>", lambda _e: self.close_emoji())
        self.chat_scroll.bind("<Button-1>", lambda _e: self.close_emoji())
        self.counter = ctk.CTkLabel(self.input_container, text="", font=font(11, True), text_color=C_BADGE)
        self.counter.grid(row=0, column=3, padx=4)
        self.send_btn = ctk.CTkButton(
            self.input_container, text="Gửi ➤", width=78, height=36, corner_radius=9, fg_color=C_ACCENT,
            hover_color=C_ACCENT_HOVER, font=font(13, True), command=self.on_send_click)
        self.send_btn.grid(row=0, column=4, padx=(4, 8), pady=8)

        self.emoji_popup = ctk.CTkFrame(self.main_area, fg_color=C_CARD, corner_radius=10,
                                        border_width=1, border_color=C_ACTIVE)
        for idx, em in enumerate(EMOJIS):
            r, c = divmod(idx, 6)
            ctk.CTkButton(self.emoji_popup, text=em, width=36, height=36, fg_color="transparent",
                          hover_color=C_HOVER, font=font(16),
                          command=lambda e=em: self.insert_emoji(e)).grid(row=r, column=c, padx=3, pady=3)

        self.toast_frame = ctk.CTkFrame(self.main_area, fg_color=C_CARD, corner_radius=10,
                                        border_width=1, border_color=C_ACCENT)
        self.toast_label = ctk.CTkLabel(self.toast_frame, text="", font=font(12, True), text_color=C_TEXT)
        self.toast_label.pack(padx=14, pady=8)
        self.show_welcome_placeholder()

    def put(self, widget, **options):
        """configure() chỉ khi giá trị đổi, tránh nháy khi _poll chạy mỗi 120 ms."""
        cache = self.shown.setdefault(widget, {})
        changed = {k: v for k, v in options.items() if k not in cache or cache[k] != v}
        if changed:
            cache.update(changed)
            widget.configure(**changed)

    # ---------------------------------------------------------------- vòng sự kiện
    def _submit(self, kind, action, context=None):
        if self.closing or self.busy:
            return False
        self.busy = True
        self.starting = kind in ("start", "reconnect")
        self.jobs.put((kind, action, context))
        self.sync_header()
        return True

    def _poll(self):
        if self.polling or self.closed:
            return
        self.polling = True
        try:
            for _ in range(200):
                try:
                    event = self.events.get_nowait()
                except Empty:
                    break
                if event[0] == "done":
                    self.finish(*event[1:])
                    if self.closed:
                        return
                elif not self.closing and event[0] in ("network", "log"):
                    self.handle_log(event[-1], event[1] if event[0] == "network" else None)
            if not self.closing:
                self.expire_transfers()
                self._refresh_peers()
                self._show_history()
                self.sync_header()
            elif not self.busy and not self.close_queued:
                self.queue_close()
            elif monotonic() > self.close_deadline:
                # Worker kẹt (ví dụ đang chờ kết nối) quá lâu: bỏ qua, luồng daemon sẽ chết theo tiến trình.
                self.closed = True
                self.destroy()
        except Exception:
            self.report_error()
        finally:
            self.polling = False
            if not self.closed:
                self.after(POLL_MS, self._poll)

    def report_error(self):
        now = monotonic()
        if now - self.last_poll_error < 5:
            return
        self.last_poll_error = now
        traceback.print_exc()
        try:
            self.log_activity("Lỗi giao diện không mong muốn (chi tiết ở cửa sổ dòng lệnh).")
        except TclError:
            pass

    def finish(self, kind, context, result, error):
        self.busy = self.starting = False
        if kind == "close":
            self.closed = True
            self.destroy()
            return
        if kind in ("start", "reconnect"):
            if not error:
                warning = None
                if kind == "reconnect":
                    result, context, warning = result
                self.options = context
                requested_port = context.port
                self.options.port = result.port
                self.node = result
                self.update_self()
                self.update_window_title()
                self.log_activity(f"Đã tham gia mạng với tên '{result.name}' "
                                  f"(TCP:{result.port}, UDP:{self.options.udp_port})")
                if warning:
                    self.problem(f"Không áp dụng được cấu hình mới ({warning}). Đã kết nối lại với cấu hình cũ.")
                elif result.port != requested_port and not self.closing:
                    self.show_toast(f"Cổng TCP {requested_port} đang bận. Đang dùng cổng {result.port}.", C_ACCENT)
            else:
                self.update_self()
                self.update_window_title()
        if self.closing:
            return
        if kind == "select":
            self.pending = None
            if not error:
                self.activate_peer(context)
        elif kind == "send" and not error and context:
            key, value = context
            if self.drafts.get(key) == value:
                self.drafts[key] = ""
                if self.selected and self.selected.id == key:
                    self.set_entry_text("")
                    self.edit_draft()
        elif kind == "status":
            if not error:
                self.status = context
                self.log_activity(f"Bạn đã đổi trạng thái thành {STATUS_TEXT[context]}")
            self.update_self()
        elif kind == "leave":
            self.deselect()
        elif kind == "file" and error and context:
            key, filename, path = context
            self._pop_sent_file(filename, key, path)
            self.add_local(key, "sys", "Không gửi được tệp.")
        self.sync_header()
        if kind in ("select", "send") and self.entry_ready:
            self.msg_entry.focus_set()
        if error:
            self.problem(self.error_text(kind, error))

    def error_text(self, kind, error):
        if isinstance(error, FileNotFoundError):
            return "Không tìm thấy tệp đã chọn."
        if kind in ("start", "reconnect"):
            code = getattr(error, "errno", None)
            if code == errno.EADDRINUSE:
                return f"Không thể mở cổng mạng: {error}"
            if code == errno.EADDRNOTAVAIL:
                return "IPv4 máy này không thuộc máy của bạn. Hãy kiểm tra lại địa chỉ IPv4."
            if isinstance(error, PermissionError):
                return "Không có quyền dùng cổng này. Hãy chọn cổng từ 1024 trở lên hoặc kiểm tra tường lửa."
            return f"Không thể tham gia mạng. Hãy kiểm tra IPv4 và cổng UDP. Chi tiết: {error}"
        if kind == "select":
            return "Không kết nối được với người này. Hãy kiểm tra họ còn trực tuyến rồi chọn lại."
        if kind == "send" and isinstance(error, ValueError):
            return "Chưa gửi được tin. Hãy kiểm tra nội dung và chọn lại người nhận."
        return {"send": "Gửi tin thất bại. Bản nháp đã được giữ lại.",
                "file": "Không thể gửi tệp. Hãy kiểm tra đường dẫn và kết nối.",
                "leave": "Cuộc trò chuyện đã ngắt kết nối.",
                "status": "Không thể đổi trạng thái."}.get(kind, "Thao tác chưa hoàn tất.")

    def problem(self, message, title="LAN Chat"):
        if self.closing:
            return
        if self.notice is not None:
            try:
                self.notice.destroy()
            except TclError:
                pass
        self.notice = Notice(self, message, title)
        self.show_toast("⚠️ " + shorten(message, 70), C_BADGE)

    # ---------------------------------------------------------------- thông báo/nhật ký
    def update_window_title(self):
        total_unread = sum(self.unread.values())
        prefix = f"({total_unread}) " if total_unread > 0 else ""
        if self.node:
            title = f"{prefix}LAN Chat — {self.node.name} (Port {self.node.port})"
        else:
            title = f"{prefix}LAN Chat — {self.options.name} (Port {self.options.port})"
        if title != self.window_title_cache:
            self.window_title_cache = title
            self.title(title)

    def _hide_toast(self):
        self.toast_after_id = None
        if not self.closed:
            try:
                self.toast_frame.place_forget()
            except TclError:
                pass

    def show_toast(self, message, border_color=C_ACCENT):
        if self.closed:
            return
        self.toast_frame.configure(border_color=border_color)
        self.toast_label.configure(text=message)
        self.toast_frame.place(relx=0.98, y=64, anchor="ne")
        self.toast_frame.lift()
        if self.toast_after_id:
            self.after_cancel(self.toast_after_id)
        self.toast_after_id = self.after(4000, self._hide_toast)

    def log_activity(self, text):
        line = f"[{datetime.now():%H:%M:%S}] {text}"
        box = self.activity_box
        box.configure(state="normal")
        box.insert("end", line + "\n")
        total_lines = int(box.index("end-1c").split(".")[0])
        if total_lines > LOG_LINES:
            box.delete("1.0", f"{total_lines - LOG_LINES + 1}.0")
        box.see("end")
        box.configure(state="disabled")

    def copy_text(self, text, notice="📋 Đã sao chép"):
        try:
            self.clipboard_clear()
            self.clipboard_append(text)
            self.show_toast(notice, C_ACCENT)
        except TclError:
            pass

    def _popup_menu(self, event, items):
        menu = Menu(self, tearoff=0, bg=C_CARD, fg=C_TEXT, activebackground=C_ACCENT,
                    activeforeground="#FFFFFF", bd=0, relief="flat")
        for label, cmd in items:
            menu.add_command(label=label, command=cmd)
        try:
            menu.tk_popup(event.x_root, event.y_root)
        finally:
            menu.grab_release()

    def show_activity_menu(self, event):
        def copy_all():
            content = self.activity_box.get("1.0", "end-1c").strip()
            if content:
                self.copy_text(content, "📋 Đã sao chép nhật ký hoạt động")

        def clear_all():
            self.activity_box.configure(state="normal")
            self.activity_box.delete("1.0", "end")
            self.activity_box.configure(state="disabled")

        self._popup_menu(event, [("Sao chép toàn bộ nhật ký", copy_all),
                                 ("Xóa nhật ký hiển thị", clear_all)])

    def _pop_sent_file(self, filename, key=None, path=None):
        queue = self.sent_files.get(filename)
        if not queue:
            return None
        if key is None:
            item = queue.popleft()
            if not queue:
                self.sent_files.pop(filename, None)
            return item
        for idx, (item_key, item_path) in enumerate(queue):
            if item_key == key and (path is None or item_path == path):
                del queue[idx]
                if not queue:
                    self.sent_files.pop(filename, None)
                return (item_key, item_path)
        return None

    def handle_log(self, text, thread_id):
        """Phân tích log của backend (chạy ở luồng Tk). Không hiển thị nguyên văn tiếng Anh,
        không đưa nội dung tin nhắn vào nhật ký; chỉ giữ sự kiện kết nối/tệp."""
        self.raw_log.append(text)
        if any(text.startswith(p.name + ": ") for p in self.known.values()):
            return
        for prefix, message in DIAGNOSTICS.items():
            if text.startswith(prefix):
                now = monotonic()
                if now - self.last_diag.get(prefix, -DIAG_INTERVAL) >= DIAG_INTERVAL:
                    self.last_diag[prefix] = now
                    self.log_activity(message)
                    self.show_toast("⚠️ " + message, C_BADGE)
                return
        if ": " in text and not text.startswith(FILE_EVENTS):
            return
        if thread_id is None:
            return
        if text.startswith("Incoming file from ") and text.endswith("."):
            name = text[len("Incoming file from "):-1]
            matches = [p.id for p in self.live.values() if p.name == name]
            if not matches:
                matches = [p.id for p in self.known.values() if p.name == name]
            self.transfer_threads.pop(thread_id, None)
            if len(matches) == 1:
                self.transfer_threads[thread_id] = (matches[0], None)
            self.log_activity(f"Đang nhận tệp từ {name}…")
            return
        progress = PROGRESS.fullmatch(text)
        if progress:
            direction, filename = progress.group(1), progress.group(2)
            if direction == "Sending" and thread_id not in self.transfer_threads:
                entry = self._pop_sent_file(filename)
                if entry is not None:
                    self.transfer_threads[thread_id] = entry
            self.transfers[thread_id] = (direction, filename, int(progress.group(3)),
                                         int(progress.group(4)), int(progress.group(5)), monotonic())
            self.show_progress()
            return
        if text.startswith(CONFIRMED):
            filename = text[len(CONFIRMED):]
            info = self.transfers.pop(thread_id, None)
            mapped = self.transfer_threads.pop(thread_id, None)
            if mapped is None:
                mapped = self._pop_sent_file(filename)
            key, path = mapped if mapped is not None else (None, None)
            self.show_progress()
            peer = self.known.get(key)
            self.log_activity(f"Đã gửi tệp '{filename}'" + (f" tới {peer.name}" if peer else ""))
            if key is not None and path is not None:
                self.last_preview[key] = f"📎 {filename}"
                self.add_local(key, "file", filename, own=True, path=str(path),
                               size=info[4] if info else 0)
            return
        if text.startswith("Saved "):
            path = text[len("Saved "):]
            name = Path(path).name
            info = self.transfers.pop(thread_id, None)
            mapped = self.transfer_threads.pop(thread_id, None)
            key = mapped[0] if mapped is not None else None
            self.show_progress()
            peer = self.known.get(key)
            self.log_activity(f"Đã lưu tệp '{name}'" + (f" từ {peer.name}" if peer else ""))
            self.show_toast(f"📥 Nhận tệp '{shorten(name, 30)}'" + (f" từ {peer.name}" if peer else ""),
                            STATUS_COLORS["online"])
            if key is not None:
                self.last_preview[key] = f"📎 {name}"
                self.add_local(key, "file", name, own=False, path=path, size=info[4] if info else 0)
            return
        if text.startswith(("File transfer failed:", "Incoming connection failed:")):
            info = self.transfers.pop(thread_id, None)
            mapped = self.transfer_threads.pop(thread_id, None)
            key = mapped[0] if mapped is not None else None
            if info and mapped is None and info[0] == "Sending":
                self._pop_sent_file(info[1])
            self.show_progress()
            sending = text.startswith("File transfer failed:")
            if sending or info or key is not None:
                self.log_activity("Không thể hoàn tất truyền tệp.")
            if key is not None:
                self.add_local(key, "sys", "Không thể hoàn tất truyền tệp.")
            elif sending:
                self.problem("Không thể gửi tệp. Hãy kiểm tra tệp nguồn và kết nối.")

    def show_progress(self):
        if not self.transfers:
            if self.progress_visible:
                self.progress_frame.grid_remove()
                self.progress_visible = False
            return
        direction, filename, percent, done_bytes, total_bytes, _stamp = list(self.transfers.values())[-1]
        more = f" (+{len(self.transfers) - 1} tệp khác)" if len(self.transfers) > 1 else ""
        if not self.progress_visible:
            self.progress_frame.grid(row=2, column=0, padx=16, pady=4, sticky="ew")
            self.progress_visible = True
        size_info = f" • {format_bytes(done_bytes)}/{format_bytes(total_bytes)}" if total_bytes > 0 else ""
        self.put(self.progress_label, text=f"Đang {'gửi' if direction == 'Sending' else 'nhận'} "
                                           f"{shorten(filename, 26)} ({percent}%{size_info}){more}")
        self.progress_bar.set(percent / 100)

    def expire_transfers(self):
        now = monotonic()
        stale = [t for t, v in self.transfers.items() if now - v[5] > TRANSFER_STALE]
        for thread_id in stale:
            self.transfers.pop(thread_id, None)
            self.transfer_threads.pop(thread_id, None)
        if stale:
            self.show_progress()

    # ---------------------------------------------------------------- tab / header
    def switch_main_tab(self, tab):
        self.current_tab = tab
        self.close_emoji()
        if tab == "chat":
            self.nav_chat_btn.configure(fg_color=C_ACTIVE)
            self.nav_act_btn.configure(fg_color="transparent")
            self.activity_box.grid_forget()
            self.chat_scroll.grid(row=1, column=0, padx=10, pady=(6, 4), sticky="nsew")
            self.input_container.grid(row=3, column=0, padx=16, pady=(4, 16), sticky="ew")
            self.sync_header()
        else:
            self.nav_chat_btn.configure(fg_color="transparent")
            self.nav_act_btn.configure(fg_color=C_ACTIVE)
            self.chat_scroll.grid_forget()
            self.input_container.grid_forget()
            self.leave_btn.pack_forget()
            self.send_file_top_btn.pack_forget()
            self.top_visible = False
            self.activity_box.grid(row=1, column=0, padx=16, pady=12, sticky="nsew")
            self.partner_avatar_lbl.set("🔔", C_ACCENT)
            self.put(self.partner_label, text="Nhật ký hoạt động")
            self.put(self.partner_sub_label, text="Theo dõi sự kiện Online, Offline, đổi trạng thái và truyền file",
                     text_color=C_TEXT_SUB)

    def connected(self):
        if not self.selected or not self.node:
            return False
        state = self.snapshot
        return state["current"] == self.selected.id and self.selected.id in state["connected"]

    def sync_header(self):
        connected = self.connected()
        ready = connected and not self.busy and not self.closing
        p = self.pending or self.selected
        if self.current_tab == "chat":
            if p:
                self.partner_avatar_lbl.set(p.name[:1].upper() or "?", avatar_color_for(p.id))
                self.put(self.partner_label, text=shorten(p.name, 40))
            else:
                self.partner_avatar_lbl.set("@", C_INPUT, C_TEXT_SUB)
                self.put(self.partner_label, text="Chào mừng đến với LAN Chat")
            if self.pending:
                text, color = f"Đang kết nối với {self.pending.name}…", C_TEXT_SUB
            elif self.starting:
                text, color = "Đang tham gia mạng…", C_TEXT_SUB
            elif not self.node:
                text, color = "Chưa kết nối mạng — bấm ⚙ ở thanh bên trái để tham gia", C_TEXT_SUB
            elif connected:
                live_peer = self.live.get(self.selected.id)
                peer_status = live_peer.status if live_peer else "online"
                state = STATUS_TEXT[peer_status] if live_peer else "Sẵn sàng"
                text, color = f"● {state}  •  {endpoint(self.selected)}", STATUS_COLORS[peer_status]
            elif self.selected:
                text, color = "● Đã ngắt kết nối — chọn lại để nhắn", STATUS_COLORS["offline"]
            else:
                text, color = WELCOME_SUB, C_TEXT_SUB
            self.put(self.partner_sub_label, text=text, text_color=color)
            want = bool(self.selected)
            if want != self.top_visible:
                self.top_visible = want
                if want:
                    self.leave_btn.pack(side="right", padx=(6, 16), pady=12)
                    self.send_file_top_btn.pack(side="right", padx=4, pady=12)
                else:
                    self.leave_btn.pack_forget()
                    self.send_file_top_btn.pack_forget()
        placeholder = f"Nhắn @{self.selected.name}" if connected else (
            "Đang xử lý…" if self.busy else "Chọn một người để nhắn tin")
        self.apply_entry(ready, placeholder)
        self.put(self.network_btn, state="disabled" if self.busy or self.closing else "normal")

    def apply_entry(self, ready, placeholder):
        key = (ready, placeholder)
        if self.entry_key == key:
            return
        self.entry_key = key
        self.entry_ready = ready
        # Entry bị khóa thì Tk bỏ qua insert(): bật lại tạm thời để cập nhật placeholder.
        self.msg_entry.configure(state="normal")
        self.msg_entry.configure(placeholder_text=placeholder)
        if not ready:
            self.msg_entry.configure(state="disabled")
        for widget in (self.upload_btn, self.emoji_btn, self.send_btn, self.leave_btn,
                       self.send_file_top_btn):
            self.put(widget, state="normal" if ready else "disabled")
        if not ready:
            self.close_emoji()

    def update_self(self):
        name = self.node.name if self.node else self.options.name
        online = self.node is not None
        self.my_avatar.set(name[:1].upper() or "?", avatar_color_for("local:" + name))
        self.put(self.my_name_lbl, text=shorten(name, 14))
        self.put(self.my_sub_lbl, text=f"TCP :{self.node.port}" if online else "Chưa kết nối")
        self.put(self.my_status_dot, fg_color=STATUS_COLORS[self.status if online else "offline"])
        self.status_menu.set(STATUS_TEXT[self.status])
        self.put(self.status_menu, state="normal" if online else "disabled")

    # ---------------------------------------------------------------- danh sách người dùng
    def _refresh_peers(self, *_):
        if not self.node:
            self.render_peer_cards(monotonic())
            return
        now = monotonic()
        live = {p.id: p for p in self.node.discovery.peers()}
        state = self.node.view_state()
        self.snapshot = state
        self.track_presence(live)
        self.live = live
        self.known.update(live)
        for key in live:
            self.last_seen[key] = now
        self.sync_histories(state)
        raw = state["unread"]
        for key, count in raw.items():
            if count > self.observed_unread.get(key, 0):
                peer = self.known.get(key)
                self.show_toast(f"💬 Tin nhắn mới từ {peer.name if peer else 'người dùng khác'} "
                                f"({count} chưa đọc)", C_ACCENT)
        self.observed_unread = dict(raw)
        self.unread = {k: n for k, n in raw.items() if n > 0}
        self.update_window_title()
        connected = self.connected()
        if self.was_connected and not connected and not self.busy and self.selected:
            text = f"{self.selected.name} đã rời cuộc trò chuyện"
            self.log_activity(text)
            self.add_local(self.selected.id, "sys", text)
            self.show_toast(f"👋 {text}", STATUS_COLORS["away"])
        self.was_connected = connected
        self.render_peer_cards(now)

    def track_presence(self, live):
        me = self.node.name
        for key, peer in live.items():
            old = self.prev_status.get(key)
            if key not in self.first_seen:
                self.first_seen[key] = datetime.now()
                self.announce(peer, f"{peer.name} ({endpoint(peer)}) đã online", "online")
            elif old is None:
                self.announce(peer, f"{peer.name} đã online trở lại", "online")
            elif old != peer.status:
                self.log_activity(f"{peer.name} đổi trạng thái thành {STATUS_TEXT[peer.status]}")
            if peer.name == me and key not in self.dup_warned:
                self.dup_warned.add(key)
                warn = f"Có người khác đang dùng trùng tên '{me}' ({endpoint(peer)})!"
                self.log_activity(warn)
                self.show_toast("⚠️ " + warn, STATUS_COLORS["away"])
        for key in self.prev_status.keys() - live.keys():
            peer = self.known.get(key)
            if peer:
                self.announce(peer, f"{peer.name} đã offline (mất tín hiệu hoặc đã thoát)", "offline")
        self.prev_status = {key: peer.status for key, peer in live.items()}

    def announce(self, peer, text, status):
        self.log_activity(text)
        if status == "online":
            self.show_toast("🟢 " + text, STATUS_COLORS["online"])
        else:
            self.show_toast("🔴 " + text, C_BADGE)
        if self.selected and self.selected.id == peer.id:
            self.add_local(peer.id, "sys", text)

    def render_peer_cards(self, now):
        live, state = self.live, self.snapshot
        query = self.search_entry.get().strip().casefold()
        selected_id = self.selected.id if self.selected else None
        visible = [p for p in self.known.values()
                   if (p.id in live or p.id in state["connected"] or self.unread.get(p.id)
                       or p.id == selected_id or now - self.last_seen.get(p.id, now) < VISIBLE_SECONDS)
                   and (query in p.name.casefold() or query in endpoint(p))]
        visible.sort(key=lambda p: (
            0 if self.unread.get(p.id, 0) > 0 else 1,
            0 if p.id in live else 1,
            p.name.casefold(), p.address, p.port, p.id,
        ))
        wanted = {p.id for p in visible}
        for key in list(self.cards.keys() - wanted):
            self.cards.pop(key).destroy()
        names = Counter(p.name for p in visible)
        for row, peer in enumerate(visible):
            card = self.cards.get(peer.id)
            if card is None:
                card = PeerCard(self.peer_list_frame, partial(self._choose_peer, peer.id))
                card.grid(row=row, column=0, pady=2, sticky="ew")
                card.row = row
                self.cards[peer.id] = card
            elif card.row != row:
                card.grid_configure(row=row)
                card.row = row
            status = live[peer.id].status if peer.id in live else "offline"
            preview = self.last_preview.get(peer.id, "")
            detail = endpoint(peer) if (names[peer.name] > 1 or not preview) else preview
            card.refresh(peer.name, f"{STATUS_TEXT[status]} • {detail}", status,
                         self.unread.get(peer.id, 0), peer.id == selected_id, avatar_color_for(peer.id))
        if visible:
            if self.empty_shown:
                self.empty_lbl.grid_remove()
                self.empty_shown = False
        else:
            message = ("Không tìm thấy kết quả" if query else "Đang quét mạng LAN..."
                       if self.node else "Chưa kết nối mạng")
            self.put(self.empty_lbl, text=message)
            if not self.empty_shown:
                self.empty_lbl.grid(row=0, column=0, pady=24)
                self.empty_shown = True
        self.put(self.peer_count_lbl, text=f"TRỰC TUYẾN — {len(live)}")

    def _choose_peer(self, key):
        peer = self.known.get(key.id if isinstance(key, Peer) else key)
        if peer:
            self.select_peer(peer)

    def select_peer(self, peer):
        if not self.node or self.busy or self.closing:
            return
        if self.selected and self.selected.id == peer.id and self.connected():
            if self.current_tab != "chat":
                self.switch_main_tab("chat")
            if self.entry_ready:
                self.msg_entry.focus_set()
            return
        self.pending = peer
        if not self._submit("select", partial(open_peer, self.node, peer), peer):
            self.pending = None

    def activate_peer(self, peer):
        if self.selected and self.selected.id != peer.id:
            self.drafts[self.selected.id] = self.msg_entry.get()
        self.selected = peer
        self.was_connected = False
        self.snapshot = self.node.view_state()
        if self.current_tab != "chat":
            self.switch_main_tab("chat")
        self.set_entry_text(self.drafts.get(peer.id, ""))
        self.edit_draft()
        if self.render_id != peer.id:
            self.reset_history(peer)

    def deselect(self):
        if self.selected:
            self.drafts[self.selected.id] = self.msg_entry.get()
        self.selected = None
        self.was_connected = False
        self.set_entry_text("")
        self.edit_draft()
        self.show_welcome_placeholder()

    # ---------------------------------------------------------------- lịch sử chat
    def add_local(self, key, kind, text, own=False, path="", size=0):
        self.timeline.setdefault(key, []).append(
            dict(kind=kind, own=own, sender="", text=text, time=datetime.now().strftime("%H:%M"),
                 path=path, size=size))

    def sync_histories(self, state):
        keys = set(state["unread"]) | set(state["connected"])
        if self.selected:
            keys.add(self.selected.id)
        for key in keys:
            done = self.synced.get(key, 0)
            part = self.node.view_state(key, start=done, limit=BATCH)
            rows = list(zip(part["history"], part["outgoing"]))
            if not rows:
                continue
            stamp = datetime.now().strftime("%H:%M")
            entries = self.timeline.setdefault(key, [])
            for (sender, text), own in rows:
                entries.append(dict(kind="msg", own=own, sender=sender, text=text, time=stamp,
                                    path="", size=0))
                self.last_preview[key] = text
            self.synced[key] = done + len(rows)
            if (self.selected and key == self.selected.id and self.current_tab != "chat"
                    and any(not own for _, own in rows)):
                self.show_toast(f"💬 Tin nhắn mới từ {self.selected.name}", C_ACCENT)

    def show_welcome_placeholder(self):
        for widget in self.chat_scroll.winfo_children():
            widget.destroy()
        self.bubbles.clear()
        self.render_id, self.rendered = None, 0
        box = ctk.CTkFrame(self.chat_scroll, fg_color=C_SIDEBAR, corner_radius=14)
        box.pack(pady=80, padx=40)
        ctk.CTkLabel(box, text="👋 Sẵn sàng kết nối mạng LAN!", font=font(18, True),
                     text_color=C_TEXT).pack(padx=32, pady=(24, 6))
        ctk.CTkLabel(box, text="Chương trình phát tín hiệu UDP mỗi 3 giây.\nKhi bạn bè xuất hiện ở cột bên "
                               "trái, bấm vào tên để bắt đầu chat và gửi file.",
                     font=font(13), text_color=C_TEXT_SUB, justify="center").pack(padx=32, pady=(0, 24))

    def reset_history(self, peer):
        for widget in self.chat_scroll.winfo_children():
            widget.destroy()
        self.bubbles.clear()
        self.render_id, self.rendered = peer.id, 0
        pill = ctk.CTkFrame(self.chat_scroll, fg_color=C_SIDEBAR, corner_radius=12)
        pill.pack(pady=(16, 10))
        ctk.CTkLabel(pill, text=f"Đây là phần mở đầu trong lịch sử các tin nhắn trực tiếp của bạn "
                                f"với {peer.name}.", font=font(12), text_color=C_TEXT_SUB,
                     wraplength=460).pack(padx=18, pady=8)

    def at_bottom(self):
        try:
            return self.chat_scroll._parent_canvas.yview()[1] >= 0.97
        except (AttributeError, TclError):
            return True

    def scroll_to_end(self):
        try:
            self.chat_scroll.update_idletasks()
            self.chat_scroll._parent_canvas.yview_moveto(1.0)
        except (AttributeError, TclError):
            pass

    def _show_history(self):
        if not self.node or not self.selected or self.current_tab != "chat":
            return
        peer = self.selected
        if self.render_id != peer.id:
            self.reset_history(peer)
        entries = self.timeline.get(peer.id, [])
        if self.rendered >= len(entries):
            return
        stick = self.rendered == 0 or self.at_bottom()
        for entry in entries[self.rendered:self.rendered + BATCH]:
            self.append_bubble_widget(entry)
            self.rendered += 1
        if stick:
            self.scroll_to_end()

    def _bubble_wraplength(self):
        try:
            width = self.chat_scroll.winfo_width()
            if width > 100:
                return max(320, min(620, width - 220))
        except TclError:
            pass
        return 430

    def append_bubble_widget(self, entry):
        kind, ts, own = entry["kind"], entry["time"], entry["own"]
        if kind == "sys":
            pill = ctk.CTkFrame(self.chat_scroll, fg_color=C_SIDEBAR, corner_radius=12)
            pill.pack(pady=6)
            ctk.CTkLabel(pill, text=f"{entry['text']}  •  {ts}", font=font(11),
                         text_color=C_TEXT_SUB).pack(padx=14, pady=4)
            self.bubbles.append(pill)
            return
        row = ctk.CTkFrame(self.chat_scroll, fg_color="transparent")
        row.pack(fill="x", padx=8, pady=4)
        if not own:
            sender = entry["sender"] or (self.selected.name if self.selected else "?")
            Avatar(row, 30, sender[:1].upper() or "?", avatar_color_for(self.render_id or sender),
                   font_size=12).pack(side="left", anchor="n", padx=(2, 8), pady=2)
        bubble = ctk.CTkFrame(row, fg_color=C_BUBBLE_ME if own else C_BUBBLE_PEER, corner_radius=14)
        bubble.pack(side="right" if own else "left", padx=4)
        if kind == "msg":
            # CTkLabel hiển thị văn bản thuần; wraplength tự ngắt cả từ dài không có khoảng trắng.
            msg_lbl = ctk.CTkLabel(bubble, text=entry["text"], font=font(13),
                                   text_color="#FFFFFF" if own else C_TEXT,
                                   wraplength=self._bubble_wraplength(), justify="left")
            msg_lbl.pack(anchor="w", padx=12, pady=(8, 2))
            show_menu = lambda e, t=entry["text"]: self._popup_menu(
                e, [("Sao chép tin nhắn", lambda: self.copy_text(t, "📋 Đã sao chép tin nhắn"))])
            for widget in (bubble, msg_lbl):
                widget.bind("<Button-3>", show_menu)
        else:
            file_row = ctk.CTkFrame(bubble, fg_color="#4752C4" if own else "#000000", corner_radius=10)
            file_row.pack(padx=8, pady=(8, 4), fill="x")
            file_lbl = ctk.CTkLabel(
                file_row, text=f"📄 {shorten(entry['text'], 40)}\n     {format_bytes(entry['size'])}",
                font=font(12, True), text_color="#FFFFFF", justify="left")
            file_lbl.pack(side="left", padx=10, pady=8)
            file_path = entry["path"]
            if file_path and os.path.exists(file_path):
                ctk.CTkButton(file_row, text="Mở", width=50, height=26, corner_radius=6, fg_color=C_CARD,
                              hover_color=C_ACTIVE, font=font(11, True),
                              command=partial(self.open_file, file_path)).pack(
                    side="right", padx=(6, 10), pady=8)
            menu_items = []
            if file_path and os.path.exists(file_path):
                menu_items.append(("Mở tệp", partial(self.open_file, file_path)))
                menu_items.append(("Mở thư mục chứa tệp", partial(self.reveal_file, file_path)))
            menu_items.append(("Sao chép tên tệp",
                               lambda t=entry["text"]: self.copy_text(t, "📋 Đã sao chép tên tệp")))
            show_file_menu = lambda e, items=menu_items: self._popup_menu(e, items)
            for widget in (bubble, file_row, file_lbl):
                widget.bind("<Button-3>", show_file_menu)
        ctk.CTkLabel(bubble, text=ts, font=font(10), text_color="#D9DCFF" if own else C_TEXT_SUB).pack(
            anchor="e" if own else "w", padx=12, pady=(0, 6))
        self.bubbles.append(row)

    def open_file(self, path):
        try:
            open_path(path)
        except OSError:
            self.problem("Không mở được tệp này.")

    def reveal_file(self, path):
        try:
            reveal_in_folder(path)
        except OSError:
            self.problem("Không mở được thư mục chứa tệp này.")

    # ---------------------------------------------------------------- nhập liệu & gửi
    def set_entry_text(self, text):
        self.msg_entry.configure(state="normal")
        self.msg_entry.delete(0, "end")
        if text:
            self.msg_entry.insert(0, text)
        self.entry_key = None  # ép sync_header áp lại trạng thái khóa/mở
        self.apply_entry_now()

    def apply_entry_now(self):
        connected = self.connected()
        ready = connected and not self.busy and not self.closing
        self.apply_entry(ready, f"Nhắn @{self.selected.name}" if connected else "Chọn một người để nhắn tin")

    def edit_draft(self, _event=None):
        text = self.msg_entry.get()
        if self.selected:
            self.drafts[self.selected.id] = text
        count = len(text)  # cùng đơn vị (code point) với backend
        self.put(self.counter, text=f"{count}/{CHAR_LIMIT}" if count > CHAR_WARN else "")

    def valid_message(self, text):
        return bool(self.node and valid_text(text))

    def on_send_click(self, _event=None):
        if self.busy or self.closing or self.current_tab != "chat":
            return
        if not self.selected or not self.connected():
            self.show_toast("⚠️ Hãy chọn một người bên trái trước khi nhắn!", STATUS_COLORS["away"])
            return
        raw = self.msg_entry.get()
        if not raw.strip():
            return
        self.drafts[self.selected.id] = raw
        text = raw.strip()
        if not self.valid_message(text):
            reason = text_error(text)
            if "4096" in reason:
                self.problem(f"Tin nhắn vượt quá giới hạn {CHAR_LIMIT} ký tự.")
            else:
                self.problem("Tin nhắn phải có từ 1 đến 4096 ký tự trên một dòng và chỉ chứa ký tự được hỗ trợ.")
            return
        self._submit("send", partial(self.node.send_message, text), (self.selected.id, raw))

    def leave(self):
        if self.connected() and not self.busy:
            self._submit("leave", partial(leave_peer, self.node))

    def toggle_emoji_picker(self):
        if self.emoji_visible:
            self.close_emoji()
        elif self.entry_ready:
            self.emoji_popup.place(x=54, rely=1.0, y=-78, anchor="sw")
            self.emoji_popup.lift()
            self.emoji_visible = True

    def close_emoji(self):
        self.emoji_popup.place_forget()
        self.emoji_visible = False

    def insert_emoji(self, emoji):
        self.close_emoji()
        if not self.entry_ready:
            return
        self.msg_entry.insert("insert", emoji)
        self.msg_entry.focus_set()
        self.edit_draft()

    def on_escape(self, _event=None):
        if self.emoji_visible:
            self.close_emoji()
        elif self.search_entry.get():
            self.search_entry.delete(0, "end")
            self._refresh_peers()
        elif self.current_tab != "chat":
            self.switch_main_tab("chat")

    def change_status(self, label):
        key = STATUS_KEYS.get(label)
        if not self.node:
            self.update_self()
            self.settings()
            return
        if key is None or key == self.status:
            return
        if not self._submit("status", partial(self.node.discovery.set_status, key), key):
            self.update_self()  # đang bận: trả menu về trạng thái thật

    # ---------------------------------------------------------------- tệp
    def pick_and_send_file(self):
        if self.closing:
            return
        if self.busy:
            self.show_toast("⏳ Đang xử lý thao tác trước, hãy thử lại sau giây lát.", STATUS_COLORS["away"])
            return
        if not self.selected or not self.connected():
            self.show_toast("⚠️ Hãy chọn người nhận ở danh sách bên trái!", STATUS_COLORS["away"])
            return
        peer_id = self.selected.id
        filepath = filedialog.askopenfilename(parent=self, title="Tải lên một tệp")
        if filepath and self.selected and self.selected.id == peer_id:
            self.send_file(Path(filepath))

    def send_file(self, path):
        if self.closing:
            return
        if not self.connected():
            self.show_toast("⚠️ Cuộc trò chuyện đã ngắt kết nối, chưa gửi được tệp.", STATUS_COLORS["away"])
            return
        if self.busy:
            self.show_toast("⏳ Đang xử lý thao tác trước, hãy gửi lại tệp sau giây lát.", STATUS_COLORS["away"])
            return
        error = check_file(path)
        if error:
            self.problem(error)
            return
        key = self.selected.id
        self.sent_files.setdefault(path.name, deque()).append((key, path))
        self.log_activity(f"Đang gửi tệp '{path.name}' tới {self.selected.name}…")
        if not self._submit("file", partial(self.node.send_path, path), (key, path.name, path)):
            self._pop_sent_file(path.name, key, path)

    def open_folder(self):
        try:
            path = Path(self.options.downloads).expanduser().resolve()
            path.mkdir(parents=True, exist_ok=True)
            open_path(path)
        except (OSError, RuntimeError):
            self.problem("Không mở được thư mục nhận file.")

    # ---------------------------------------------------------------- cấu hình & đóng
    def settings(self):
        if self.busy or self.closing or self.dialog is not None:
            return
        self.dialog = SettingsDialog(self.options, self, connected=self.node is not None)
        try:
            result = self.dialog.show()
        finally:
            self.dialog = None
        if result is None or self.closing:
            return
        if self.node is None:
            self.options = result
            self._submit("start", partial(start_node, result, self.events, self.status), result)
            return
        network_fields = ("name", "bind", "broadcast", "port", "udp_port")
        if all(getattr(result, key) == getattr(self.options, key) for key in network_fields):
            self.node.downloads = result.downloads
            self.options = result
            return

        previous_node = self.node
        self.deselect()
        self.node = self.pending = None
        self.snapshot = {"current": None, "connected": set(), "unread": {}}
        for cache in (self.live, self.known, self.last_seen, self.first_seen, self.prev_status,
                      self.unread, self.observed_unread, self.synced, self.transfer_threads,
                      self.sent_files, self.transfers, self.dup_warned):
            cache.clear()
        self.show_progress()
        self.update_self()
        self._submit("reconnect", partial(reconnect_node, previous_node, self.options,
                                          result, self.events, self.status))

    def queue_close(self):
        self.close_queued = True
        action = self.node.close if self.node else (lambda: None)
        self.jobs.put(("close", action, None))

    def on_close(self):
        if self.closed:
            self.destroy()
            return
        if self.closing:
            return
        self.closing = True
        self.close_deadline = monotonic() + CLOSE_TIMEOUT
        if self.toast_after_id:
            try:
                self.after_cancel(self.toast_after_id)
            except TclError:
                pass
            self.toast_after_id = None
        for extra in (self.dialog, self.notice):
            if extra is not None:
                try:
                    extra.destroy()
                except TclError:
                    pass
        self.withdraw()
        if not self.busy and not self.close_queued:
            self.queue_close()

    close = on_close


def main():
    options = parse_options()
    configure_app()
    window = ChatWindow(options)
    window.after(200, window.settings)
    window.mainloop()
    return 0


if __name__ == "__main__":
    sys.exit(main())