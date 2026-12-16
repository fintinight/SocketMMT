"""Giao diện LAN Chat (CustomTkinter) chạy trực tiếp trên backend của nhánh main.

Sử dụng nguyên vẹn các module mạng:
  * protocol.py      — giao thức delimiter `|` (UDP HELLO/GOODBYE, TCP MSG/FILE/BYE)
  * discovery.py     — tìm peer qua UDP broadcast (cổng 9999)
  * chat_manager.py  — kết nối TCP và nhắn tin 2 chiều
  * file_transfer.py — truyền tệp qua kết nối TCP riêng

Tương thích hoàn toàn với bản console (`lanchat.py`): một máy chạy GUI và máy kia
chạy console vẫn phát hiện nhau, nhắn tin và gửi tệp bình thường.

Mô hình luồng (bắt buộc giữ nguyên):
  * Một luồng worker daemon lấy job từ Queue `jobs`; mọi thao tác mạng chạy ở đây.
  * Worker, `Discovery.on_event` và `ui.print_message` CHỈ đưa sự kiện vào Queue `events`.
  * Chỉ luồng Tk (`_poll`, chu kỳ POLL_MS) đọc `events` rồi cập nhật widget.
"""
import argparse
from collections import deque
from dataclasses import dataclass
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
from threading import Lock, Thread, get_ident
from time import monotonic
import traceback
from tkinter import Menu, TclError, filedialog

import customtkinter as ctk

try:
    from PIL import Image, ImageDraw, ImageFont
except ImportError:
    Image = ImageDraw = ImageFont = None

from chat_manager import ChatManager
from discovery import Discovery, find_free_port
import file_transfer
from protocol import (
    BROADCAST_IP,
    DEFAULT_TCP_PORT,
    MAX_HEADER_FIELD,
    UDP_PORT,
    validate_field,
)

POLL_MS = 120            # chu kỳ đọc hàng đợi sự kiện ở luồng Tk
BATCH = 50               # số tin tối đa vẽ mỗi lượt (chat dài không treo UI)
VISIBLE_SECONDS = 90     # giữ peer vừa offline trong danh sách (vẫn giữ lịch sử)
CLOSE_TIMEOUT = 8        # quá hạn này mà worker chưa xong thì buộc đóng cửa sổ
TRANSFER_STALE = 600     # bỏ thanh tiến trình mồ côi sau từng ấy giây
LOG_LINES = 1000
CHAR_LIMIT = 4096
CHAR_WARN = 3500
MAX_FILE = 2 * 1024**3   # 2 GiB

C_RAIL = "#141516"
C_SIDEBAR = "#1C1D1F"
C_MAIN = "#242526"
C_CARD = "#18191A"
C_INPUT = "#3A3B3C"
C_HOVER = "#303133"
C_ACTIVE = "#2B3A52"          # thẻ đang chọn: xanh rất nhạt
C_ACCENT = "#0866FF"          # tương phản 4.8:1 với chữ trắng
C_ACCENT_HOVER = "#0756D9"
C_BUBBLE_ME = "#0866FF"
C_BUBBLE_PEER = "#3A3B3C"
C_TEXT = "#E4E6EB"
C_TEXT_SUB = "#B0B3B8"
C_BORDER = "#2F3031"
C_BADGE = "#E41E3F"
C_DANGER_HOVER = "#3A1F23"
C_FILE_ICON_ME = "#0652CC"
C_FILE_ICON_PEER = "#4E4F50"
C_FILE_SUB_ME = "#D6E4FF"

BUBBLE_RADIUS = 18
GROUP_GAP = 5 * 60        # tin cùng phía, cách nhau ≤ 5 phút → cùng nhóm
TIME_GAP = 15 * 60        # cách nhau > 15 phút → chèn dòng giờ ở giữa
MAX_RENDERED = 300        # chỉ vẽ tối đa 300 tin gần nhất khi mở một cuộc trò chuyện
IMAGE_EXTS = {".png", ".jpg", ".jpeg", ".gif", ".webp", ".bmp"}
EMOJI_FONT = "Segoe UI Emoji" if os.name == "nt" else "Noto Color Emoji"
EMOJI_ONLY = re.compile(
    r"(?:[\U0001F000-\U0001FAFF\u2190-\u21FF\u2600-\u27BF\u2B00-\u2BFF]"
    r"[\uFE0F\U0001F3FB-\U0001F3FF]*\u200D?)+")

STATUS_COLORS = {"online": "#23A55A", "away": "#F0B232", "offline": "#80848E"}
STATUS_TEXT = {"online": "Trực tuyến", "away": "Tạm vắng", "offline": "Ngoại tuyến"}
STATUS_KEYS = {"Trực tuyến": "online", "Tạm vắng": "away"}

AVATAR_PALETTE = [
    "#0866FF", "#23A55A", "#E67E22", "#E91E63",
    "#9B59B6", "#00A8FC", "#1ABC9C", "#F1C40F",
]
EMOJIS = ["👍", "❤️", "😂", "🔥", "🎉", "😭", "😎", "🚀", "✅", "🙏", "👀", "💯"]

WELCOME_SUB = "Chọn một người ở danh sách bên trái để nhắn tin hoặc gửi file"
FONT = "Segoe UI" if os.name == "nt" else "Noto Sans"

# Mẫu chuỗi sự kiện do ChatManager / file_transfer phát ra qua ui.print_message
RE_MSG = re.compile(r"^\[([^\]]+)\] (.*)$", re.DOTALL)
RE_SENDING_START = re.compile(r"^\[\*\] Sending (.+) \(([^)]+)\) to (.+)\.\.\.$")
RE_SENDING_PCT = re.compile(r"^\[\*\] Sending (.+): (\d+)%$")
RE_SENDING_DONE = re.compile(r"^\[\*\] Sending (.+): 100% Done\.$")
RE_SEND_FAIL = re.compile(r"^\[!\] File transfer failed \((.+)\): (.*)$")
RE_RECV_START = re.compile(r"^\[\*\] Receiving (.+) \(([^)]+)\) from (.+)\.\.\.$")
RE_RECV_PCT = re.compile(r"^\[\*\] Receiving (.+): (\d+)%$")
RE_RECV_DONE = re.compile(r"^\[\*\] File received from (.+): saved to (.+)$")
RE_RECV_FAIL = re.compile(r"^\[!\] File transfer interrupted from (.+) \((.+)\): (.*)$")
RE_PEER_LEFT = re.compile(r"^\[\*\] (.+) left the chat\.$")
RE_CONN_CLOSED = re.compile(r"^\[!\] Connection with (.+) closed\. Returned to main prompt\.$")

_EMOJI_CACHE = {}
_EMOJI_PIL_FONT = None
_EMOJI_PIL_TRIED = False


@dataclass(frozen=True)
class Peer:
    name: str
    address: str
    port: int
    status: str
    last_seen: float

    @property
    def id(self):
        return self.name


def font(size, bold=False):
    return (FONT, size, "bold") if bold else (FONT, size)


def emoji_image(char, size=22):
    """Vẽ emoji màu bằng Pillow + Segoe UI Emoji (tùy chọn); trả về None nếu không có."""
    if Image is None or ImageDraw is None or ImageFont is None:
        return None
    global _EMOJI_PIL_FONT, _EMOJI_PIL_TRIED
    key = (char, size)
    if key in _EMOJI_CACHE:
        return _EMOJI_CACHE[key]
    if not _EMOJI_PIL_TRIED:
        _EMOJI_PIL_TRIED = True
        try:
            _EMOJI_PIL_FONT = ImageFont.truetype("seguiemj.ttf", 64)
        except OSError:
            _EMOJI_PIL_FONT = None
    if _EMOJI_PIL_FONT is None:
        return None
    try:
        canvas = Image.new("RGBA", (128, 128), (0, 0, 0, 0))
        ImageDraw.Draw(canvas).text((16, 16), char, font=_EMOJI_PIL_FONT, embedded_color=True)
        bbox = canvas.getbbox()
        if not bbox:
            return None
        cropped = canvas.crop(bbox)
        img = ctk.CTkImage(light_image=cropped, dark_image=cropped, size=(size, size))
        _EMOJI_CACHE[key] = img
        return img
    except Exception:
        return None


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
    return f"{peer.address}:{peer.port}" if peer.address and peer.port else ""


def valid_username(name):
    if not isinstance(name, str) or not 1 <= len(name) <= 32 or name.strip() != name:
        return False
    if name in ("*", "!") or any(ch in "|[]\r\n" for ch in name):
        return False
    try:
        validate_field(name)
        return True
    except ValueError:
        return False


def valid_message_text(text):
    if not isinstance(text, str) or not text or len(text) > CHAR_LIMIT:
        return False
    return not any(ch in "\r\n\u2028\u2029" for ch in text)


def check_file(path):
    """Thông báo lỗi tiếng Việt nếu tệp không gửi được, ngược lại None."""
    try:
        if not path.is_file():
            return "Không tìm thấy tệp đã chọn."
        if "|" in path.name or len(path.name.encode("utf-8")) > MAX_HEADER_FIELD:
            return "Tên tệp không hợp lệ (không được chứa ký tự '|' hoặc quá dài)."
        if path.stat().st_size > MAX_FILE:
            return "Tệp vượt quá giới hạn 2 GiB."
        if not os.access(path, os.R_OK):
            return "Không có quyền đọc tệp đã chọn."
    except OSError:
        return "Không đọc được tệp đã chọn."
    return None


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
    target = os.path.abspath(path)
    system = platform.system()
    if system == "Windows":
        os.startfile(target)
    elif system == "Darwin":
        subprocess.Popen(["open", target])
    else:
        subprocess.Popen(["xdg-open", target])


def reveal_in_folder(path):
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


def parse_options(args=None):
    default_name = re.sub(r"[|\[\]\r\n]", "_", socket.gethostname())[:32] or "User"
    parser = argparse.ArgumentParser(description="Tin nhắn trực tiếp trong mạng LAN")
    parser.add_argument("--name", default=default_name)
    parser.add_argument("--port", default=DEFAULT_TCP_PORT, type=int)
    parser.add_argument("--broadcast", default=BROADCAST_IP)
    parser.add_argument("--downloads", default=Path(file_transfer.DOWNLOAD_DIR), type=Path)
    return parser.parse_args(args)


# --------------------------------------------------------------------------------------
# Cầu nối (Adapter) giữa GUI và backend nhánh main (Discovery + ChatManager + file_transfer).
# Không chạm vào widget; mọi sự kiện chỉ đưa vào Queue `events`.
# --------------------------------------------------------------------------------------
class _EventUI:
    """Cài đặt giao diện `ui.print_message` cho ChatManager và file_transfer."""

    def __init__(self, on_print):
        self._on_print = on_print

    def print_message(self, message):
        self._on_print(get_ident(), message)


class BackendAdapter:
    """Bọc Discovery, ChatManager và file_transfer thành API gọn cho GUI."""

    def __init__(self, options, events, status="online"):
        self.name = options.name
        self.requested_port = options.port
        self.port = options.port
        self.broadcast = options.broadcast
        self.downloads = Path(options.downloads)
        self.events = events
        self._initial_status = status
        self._lock = Lock()
        self._send_thread = None
        self._send_ok = False
        self._send_err = ""
        self._last_peer_addr = {}
        self.discovery = None
        self.chat = None
        self._ui = _EventUI(self._handle_ui_message)

    def _handle_ui_message(self, thread_id, message):
        with self._lock:
            is_send_tid = (thread_id == self._send_thread)
        if is_send_tid:
            if message.startswith(f"[{self.name}] "):
                with self._lock:
                    self._send_ok = True
                return
            if message.startswith("[!] Failed to send") or message.startswith("[!] Not in a chat"):
                with self._lock:
                    self._send_err = message
                return
        self.events.put(("ui", thread_id, message))

    def _on_discovery(self, event, peer_name, info):
        if info and "ip" in info and "port" in info:
            with self._lock:
                self._last_peer_addr[peer_name] = (info["ip"], info["port"])
        self.events.put(("presence", event, peer_name, dict(info) if info else {}))

    def start(self):
        self.port = find_free_port(self.requested_port)
        self.downloads.mkdir(parents=True, exist_ok=True)
        file_transfer.DOWNLOAD_DIR = str(self.downloads)
        self.chat = ChatManager(name=self.name, tcp_port=self.port, ui=self._ui)
        self.discovery = Discovery(
            name=self.name,
            tcp_port=self.port,
            broadcast_ip=self.broadcast,
            on_event=self._on_discovery,
        )
        self.chat.start()
        try:
            self.discovery.start()
            if self._initial_status != "online":
                self.discovery.set_status(self._initial_status)
        except Exception:
            self.close()
            raise

    def set_downloads(self, path):
        self.downloads = Path(path)
        self.downloads.mkdir(parents=True, exist_ok=True)
        file_transfer.DOWNLOAD_DIR = str(self.downloads)

    def peers(self):
        if not self.discovery:
            return []
        raw = self.discovery.get_peers()
        result = []
        for name, info in raw.items():
            with self._lock:
                self._last_peer_addr[name] = (info["ip"], info["port"])
            result.append(Peer(name, info["ip"], info["port"], info["status"], info["last_seen"]))
        return result

    def snapshot(self):
        if not self.chat:
            return {"current": None, "connected": set(), "unread": {}, "unread_last": {}}
        with self.chat.lock:
            unread_counts = {k: len(v) for k, v in self.chat.unread_messages.items() if v}
            unread_last = {k: v[-1] for k, v in self.chat.unread_messages.items() if v}
            return {
                "current": self.chat.current_partner,
                "connected": set(self.chat.connections),
                "unread": unread_counts,
                "unread_last": unread_last,
            }

    def open_chat(self, peer):
        info = self.discovery.get_peer(peer.name) if self.discovery else None
        if info is None:
            info = {"ip": peer.address, "port": peer.port}
        self.chat.start_chat(peer.name, info)
        with self.chat.lock:
            ok = (self.chat.current_partner == peer.name and peer.name in self.chat.connections)
        if not ok:
            raise ConnectionError(f"Cannot connect to {peer.name}")

    def send_message(self, text):
        if not valid_message_text(text):
            raise ValueError("Invalid message")
        with self.chat.lock:
            partner = self.chat.current_partner
            has_sock = bool(partner and partner in self.chat.connections)
        if not has_sock:
            raise ValueError("Not in a chat")
        tid = get_ident()
        with self._lock:
            self._send_thread = tid
            self._send_ok = False
            self._send_err = ""
        try:
            self.chat.send_chat_message(text)
        finally:
            with self._lock:
                ok, err = self._send_ok, self._send_err
                self._send_thread = None
        if not ok:
            raise OSError(err or "Failed to send message")
        return partner

    def send_path(self, path):
        with self.chat.lock:
            partner = self.chat.current_partner
        if not partner:
            raise ValueError("Not in a chat")
        path = Path(path).expanduser()
        if not path.is_file():
            raise FileNotFoundError(str(path))
        info = self.discovery.get_peer(partner) if self.discovery else None
        if info:
            ip, port = info["ip"], info["port"]
        else:
            with self._lock:
                cached = self._last_peer_addr.get(partner)
            if not cached:
                raise ConnectionError(f"{partner} is offline")
            ip, port = cached
        file_transfer.send_file(self.name, partner, ip, port, str(path), self._ui)

    def set_status(self, status):
        self.discovery.set_status(status)

    def leave(self):
        self.chat.leave_chat()

    def close(self):
        if self.chat:
            try:
                self.chat.stop()
            except Exception:
                pass
        if self.discovery:
            try:
                self.discovery.stop()
            except Exception:
                pass


def run_jobs(jobs, events):
    """Luồng nền duy nhất chạy các thao tác mạng nối tiếp; không chạm widget."""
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


def start_backend(opts, events, status="online"):
    node = BackendAdapter(opts, events, status)
    node.start()
    return node


def reconnect_backend(old_node, previous, requested, events, status):
    old_node.close()
    try:
        return start_backend(requested, events, status), requested, None
    except OSError as exc:
        try:
            restored = start_backend(previous, events, status)
        except OSError as restore_error:
            raise OSError(f"{exc}. Khôi phục cấu hình cũ cũng thất bại: {restore_error}") from exc
        return restored, previous, exc


# --------------------------------------------------------------------------------------
# Hộp thoại & widget tùy biến
# --------------------------------------------------------------------------------------
class Notice(ctk.CTkToplevel):
    """Thông báo không chặn luồng để _poll không bị gọi lồng."""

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
    FIELDS = (
        ("name", "TÊN HIỂN THỊ"),
        ("port", "CỔNG TCP BẮT ĐẦU"),
        ("broadcast", "ĐỊA CHỈ BROADCAST"),
        ("downloads", "THƯ MỤC NHẬN FILE"),
    )

    def __init__(self, options, parent=None, connected=False):
        super().__init__(parent)
        self.options = options
        self.accepted = False
        self.fields = {}
        self.title("Cấu hình mạng LAN")
        self.geometry("520x460")
        self.resizable(False, False)
        self.configure(fg_color=C_MAIN)

        card = ctk.CTkFrame(self, fg_color=C_SIDEBAR, corner_radius=14)
        card.pack(fill="both", expand=True, padx=16, pady=16)
        card.grid_columnconfigure((0, 1), weight=1, uniform="col")
        ctk.CTkLabel(card, text="Cấu hình mạng LAN", font=font(20, True),
                     text_color=C_TEXT).grid(row=0, column=0, columnspan=2, pady=(20, 2))
        subtitle = (
            "Đổi thông số mạng sẽ ngắt phiên chat hiện tại." if connected
            else f"UDP tìm người dùng cố định cổng {UDP_PORT}. Nếu cổng TCP bận sẽ tự chọn cổng kế tiếp."
        )
        ctk.CTkLabel(card, text=subtitle, font=font(11), text_color=C_TEXT_SUB,
                     wraplength=440).grid(row=1, column=0, columnspan=2, pady=(0, 14))

        for index, (key, title) in enumerate(self.FIELDS):
            base, column = (2, 5)[index // 2], index % 2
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

        self.mode = ctk.StringVar(value="local" if str(options.broadcast).startswith("127.") else "lan")
        modes = ctk.CTkFrame(card, fg_color="transparent")
        modes.grid(row=4, column=0, columnspan=2, sticky="w", padx=24, pady=(0, 10))
        for text, value in (("Test 1 máy (127.x)", "local"), ("Mạng LAN / Wi-Fi", "lan")):
            ctk.CTkRadioButton(modes, text=text, variable=self.mode, value=value,
                               command=self.apply_mode, text_color=C_TEXT).pack(side="left", padx=(0, 18))

        self.error = ctk.CTkLabel(card, text="", text_color=C_BADGE, font=font(11, True),
                                  wraplength=440, justify="left")
        self.error.grid(row=7, column=0, columnspan=2, pady=(0, 4))
        ctk.CTkButton(card, text="Áp dụng" if connected else "Tham gia mạng", height=44, corner_radius=8,
                      fg_color=C_ACCENT, hover_color=C_ACCENT_HOVER, font=font(13, True),
                      command=self.validate).grid(row=8, column=0, columnspan=2, sticky="ew",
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
            self.set_field("broadcast", "127.255.255.255")
        else:
            self.set_field("broadcast", BROADCAST_IP)
        self.error.configure(text="")

    def validate(self):
        values = {k: w.get().strip() for k, w in self.fields.items()}
        try:
            if not valid_username(values["name"]):
                raise ValueError("Tên hiển thị phải từ 1–32 ký tự và không chứa '|', '[' hoặc ']'.")
            try:
                values["port"] = int(values["port"])
            except ValueError:
                raise ValueError("Cổng TCP phải là số nguyên.") from None
            if not 1 <= values["port"] <= 65535:
                raise ValueError("Cổng TCP phải từ 1 đến 65535.")
            try:
                values["broadcast"] = str(IPv4Address(values["broadcast"]))
            except ValueError:
                raise ValueError("Địa chỉ Broadcast phải là IPv4 hợp lệ.") from None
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


class CircleButton(ctk.CTkButton):
    """Nút icon bo tròn: tránh CTkButton trừ 2*corner_radius vào bề rộng chữ làm kẹp icon."""

    def _create_grid(self):
        super()._create_grid()
        pad = self._apply_widget_scaling(max(self._border_width + 1, self._border_spacing))
        self.grid_columnconfigure(0, weight=1000, minsize=pad)
        self.grid_columnconfigure(4, weight=1000, minsize=pad)


class Avatar(ctk.CTkFrame):
    """Avatar tròn đúng kích thước (khung tròn + chữ cái ở giữa)."""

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


class PeerCard(ctk.CTkFrame):
    """Một dòng trong danh sách người dùng; cập nhật tại chỗ không dựng lại cả danh sách."""

    def __init__(self, master, on_click):
        super().__init__(master, height=58, corner_radius=8, fg_color="transparent")
        self.grid_propagate(False)
        self.row = -1
        self.selected = False
        self.shown = {}
        self.avatar = Avatar(self, 38)
        self.avatar.place(x=10, y=10)
        self.dot = ctk.CTkFrame(self, width=14, height=14, corner_radius=7, border_width=2,
                                border_color=C_SIDEBAR, fg_color=STATUS_COLORS["offline"])
        self.dot.place(x=36, y=34)
        self.name_lbl = ctk.CTkLabel(self, text="", font=font(13, True), anchor="w")
        self.name_lbl.place(x=58, y=9)
        self.sub_lbl = ctk.CTkLabel(self, text="", font=font(11), anchor="w")
        self.sub_lbl.place(x=58, y=31)
        self.badge = ctk.CTkLabel(self, text="", width=22, height=22, corner_radius=11,
                                  fg_color=C_BADGE, text_color="#FFFFFF", font=font(10, True))
        self._paint("transparent")
        for widget in (self, self.avatar, self.avatar.letter, self.dot, self.name_lbl, self.sub_lbl,
                       self.badge):
            widget.bind("<Button-1>", lambda _e: on_click())
            widget.bind("<Enter>", self.hover_on)
            widget.bind("<Leave>", self.hover_off)

    def _paint(self, bg):
        solid = C_SIDEBAR if bg == "transparent" else bg
        self.configure(fg_color=bg)
        self.dot.configure(border_color=solid)
        for widget in (self.avatar, self.name_lbl, self.sub_lbl, self.badge):
            widget.configure(bg_color=solid)

    def hover_on(self, _event=None):
        if not self.selected:
            self._paint(C_HOVER)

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
        self._paint("transparent")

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
            self._paint(C_ACTIVE if selected else "transparent")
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
        self.last_seen = {}
        self.snapshot = {"current": None, "connected": set(), "unread": {}, "unread_last": {}}
        self.unread = {}
        self.drafts, self.last_preview, self.last_activity = {}, {}, {}
        self.timeline = {}
        self.cards = {}
        self.render_id = None
        self.rendered = 0
        self.bubbles = []
        self.tail = None
        self.last_at = None
        self.media_refs = []
        self.last_alert = 0.0
        self.transfer_threads, self.sent_files, self.transfers = {}, {}, {}
        self.left_noticed = set()
        self.status = "online"
        self.current_tab = "chat"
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

        self.update_window_title()
        self.geometry("1100x680")
        self.minsize(860, 560)
        self.configure(fg_color=C_MAIN)
        self.protocol("WM_DELETE_WINDOW", self.on_close)
        self.build_ui()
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
        self.rail.pack_propagate(False)
        CircleButton(self.rail, text="LC", width=46, height=46, corner_radius=16, fg_color=C_ACCENT,
                     hover_color=C_ACCENT_HOVER, font=font(16, True),
                     command=lambda: self.switch_main_tab("chat")).pack(pady=(14, 10))
        ctk.CTkFrame(self.rail, height=2, width=32, fg_color=C_BORDER).pack(pady=4)
        self.nav_chat_btn = CircleButton(
            self.rail, text="💬", width=46, height=46, corner_radius=14, fg_color=C_ACTIVE,
            hover_color=C_HOVER, font=font(20), command=lambda: self.switch_main_tab("chat"))
        self.nav_chat_btn.pack(pady=6)
        self.nav_act_btn = CircleButton(
            self.rail, text="🔔", width=46, height=46, corner_radius=14, fg_color="transparent",
            hover_color=C_HOVER, font=font(20), command=lambda: self.switch_main_tab("activity"))
        self.nav_act_btn.pack(pady=6)
        CircleButton(self.rail, text="📁", width=46, height=46, corner_radius=14,
                     fg_color="transparent", hover_color=C_HOVER, font=font(20),
                     command=self.open_folder).pack(side="bottom", pady=(0, 14))
        self.network_btn = CircleButton(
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
        self.peer_list_frame = ctk.CTkScrollableFrame(
            self.sidebar, fg_color="transparent",
            scrollbar_button_color=C_SIDEBAR, scrollbar_button_hover_color=C_INPUT)
        self.peer_list_frame.grid(row=2, column=0, padx=6, pady=2, sticky="nsew")
        self.peer_list_frame.grid_columnconfigure(0, weight=1)
        self.empty_lbl = ctk.CTkLabel(self.peer_list_frame, text="", font=font(12), text_color=C_TEXT_SUB)

        profile = ctk.CTkFrame(self.sidebar, height=64, corner_radius=0, fg_color=C_CARD)
        profile.grid(row=3, column=0, sticky="ew")
        profile.grid_propagate(False)
        self.my_avatar = Avatar(profile, 36)
        self.my_avatar.place(x=12, y=14)
        self.my_status_dot = ctk.CTkFrame(profile, width=14, height=14, corner_radius=7,
                                          border_width=2, border_color=C_CARD,
                                          fg_color=STATUS_COLORS["offline"])
        self.my_status_dot.place(x=37, y=36)
        self.my_name_lbl = ctk.CTkLabel(profile, text="", font=font(13, True), text_color=C_TEXT)
        self.my_name_lbl.place(x=56, y=11)
        self.my_sub_lbl = ctk.CTkLabel(profile, text="", font=font(10), text_color=C_TEXT_SUB)
        self.my_sub_lbl.place(x=56, y=32)
        self.status_menu = ctk.CTkOptionMenu(
            profile, values=list(STATUS_KEYS), command=self.change_status, width=96, height=26,
            fg_color=C_INPUT, button_color=C_ACTIVE, text_color=C_TEXT, font=font(11))
        self.status_menu.set(STATUS_TEXT["online"])
        self.status_menu.place(x=168, y=19)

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
            self.topbar, text="Rời chat", width=88, height=30, corner_radius=15, fg_color="transparent",
            border_width=1, border_color=C_BADGE, text_color=C_BADGE, hover_color=C_DANGER_HOVER,
            font=font(12, True), command=self.leave)
        ctk.CTkFrame(self.topbar, height=1, fg_color=C_BORDER).pack(side="bottom", fill="x")

        self.chat_scroll = ctk.CTkScrollableFrame(
            self.main_area, fg_color=C_MAIN,
            scrollbar_button_color=C_MAIN, scrollbar_button_hover_color=C_INPUT)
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

        self.input_container = ctk.CTkFrame(self.main_area, height=52, corner_radius=0, fg_color="transparent")
        self.input_container.grid(row=3, column=0, padx=16, pady=(4, 14), sticky="ew")
        self.input_container.grid_columnconfigure(2, weight=1)
        self.upload_btn = ctk.CTkButton(
            self.input_container, text="Gửi File", width=96, height=38, corner_radius=18,
            fg_color=C_ACTIVE, hover_color=C_ACCENT, border_width=1, border_color=C_ACCENT,
            text_color="#FFFFFF", font=font(12, True), command=self.pick_and_send_file)
        self.upload_btn.grid(row=0, column=0, padx=(0, 6), pady=7)
        self.emoji_btn = CircleButton(
            self.input_container, text="😊", width=38, height=38, corner_radius=19,
            fg_color="transparent", hover_color=C_HOVER, text_color=C_ACCENT, font=font(16),
            command=self.toggle_emoji_picker)
        self.emoji_btn.grid(row=0, column=1, padx=(0, 6), pady=7)
        self.msg_entry = ctk.CTkEntry(
            self.input_container, placeholder_text="Chọn một người để nhắn tin", fg_color=C_INPUT,
            corner_radius=18, border_width=0, text_color=C_TEXT, font=font(13), height=38)
        self.msg_entry.grid(row=0, column=2, padx=4, pady=7, sticky="ew")
        self.msg_entry.bind("<Return>", self.on_send_click)
        self.msg_entry.bind("<KP_Enter>", self.on_send_click)
        self.msg_entry.bind("<KeyRelease>", self.edit_draft)
        self.msg_entry.bind("<Button-1>", lambda _e: self.close_emoji())
        self.chat_scroll.bind("<Button-1>", lambda _e: self.close_emoji())
        self.counter = ctk.CTkLabel(self.input_container, text="", font=font(11, True), text_color=C_BADGE)
        self.counter.grid(row=0, column=3, padx=4)
        self.send_btn = CircleButton(
            self.input_container, text="👍", width=38, height=38, corner_radius=19, fg_color="transparent",
            hover_color=C_HOVER, text_color=C_ACCENT, font=font(17, True), command=self.on_send_button)
        self.send_btn.grid(row=0, column=4, padx=(4, 0), pady=7)

        self.jump_btn = ctk.CTkButton(
            self.main_area, text="↓ Tin nhắn mới", width=132, height=30, corner_radius=15,
            fg_color=C_ACCENT, hover_color=C_ACCENT_HOVER, text_color="#FFFFFF",
            font=font(12, True), command=self.jump_to_end)

        self.emoji_popup = ctk.CTkFrame(self.main_area, fg_color=C_CARD, corner_radius=12,
                                        border_width=1, border_color=C_BORDER)
        for idx, em in enumerate(EMOJIS):
            r, c = divmod(idx, 6)
            img = emoji_image(em, 22)
            btn_opts = {"image": img, "text": ""} if img is not None else {"text": em, "font": font(16)}
            ctk.CTkButton(self.emoji_popup, width=36, height=36, fg_color="transparent",
                          hover_color=C_HOVER, command=lambda e=em: self.insert_emoji(e),
                          **btn_opts).grid(row=r, column=c, padx=3, pady=3)

        self.toast_frame = ctk.CTkFrame(self.main_area, fg_color=C_CARD, corner_radius=18, border_width=0)
        self.toast_label = ctk.CTkLabel(self.toast_frame, text="", font=font(12, True), text_color=C_TEXT)
        self.toast_label.pack(padx=16, pady=8)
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
                elif not self.closing and event[0] == "presence":
                    self.handle_presence(*event[1:])
                elif not self.closing and event[0] == "ui":
                    self.handle_ui_event(event[1], event[2])
            if not self.closing:
                self.expire_transfers()
                self._refresh_peers()
                self._show_history()
                if self.jump_btn.winfo_ismapped() and self.at_bottom():
                    self.jump_btn.place_forget()
                self.sync_header()
            elif not self.busy and not self.close_queued:
                self.queue_close()
            elif monotonic() > self.close_deadline:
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
                                  f"(TCP:{result.port}, UDP:{UDP_PORT})")
                if warning:
                    self.problem(f"Không áp dụng được cấu hình mới ({warning}). Đã kết nối lại với cấu hình cũ.")
                elif result.port != requested_port and not self.closing:
                    self.show_toast(f"Cổng TCP {requested_port} đang bận. Đang dùng cổng {result.port}.")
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
            key, raw, sent_text = context
            self.add_message(key, own=True, sender=self.node.name if self.node else self.options.name,
                             text=sent_text)
            if raw is not None and self.drafts.get(key) == raw:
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
            if isinstance(error, PermissionError):
                return "Không có quyền dùng cổng này. Hãy chọn cổng từ 1024 trở lên hoặc kiểm tra tường lửa."
            return f"Không thể tham gia mạng. Hãy kiểm tra cổng UDP {UDP_PORT} và tường lửa. Chi tiết: {error}"
        if kind == "select":
            return "Không kết nối được với người này. Hãy kiểm tra họ còn trực tuyến rồi chọn lại."
        if kind == "send" and isinstance(error, ValueError):
            return "Chưa gửi được tin. Hãy kiểm tra nội dung và chọn lại người nhận."
        return {
            "send": "Gửi tin thất bại. Bản nháp đã được giữ lại.",
            "file": "Không thể gửi tệp. Hãy kiểm tra đường dẫn và kết nối.",
            "leave": "Cuộc trò chuyện đã ngắt kết nối.",
            "status": "Không thể đổi trạng thái.",
        }.get(kind, "Thao tác chưa hoàn tất.")

    def problem(self, message, title="LAN Chat"):
        if self.closing:
            return
        if self.notice is not None:
            try:
                self.notice.destroy()
            except TclError:
                pass
        self.notice = Notice(self, message, title)
        self.show_toast("⚠️ " + shorten(message, 70))

    # ---------------------------------------------------------------- thông báo/nhật ký
    def update_window_title(self):
        total_unread = sum(self.unread.values())
        prefix = f"({total_unread}) " if total_unread > 0 else ""
        name = self.node.name if self.node else self.options.name
        port = self.node.port if self.node else self.options.port
        title = f"{prefix}LAN Chat — {name} (Port {port})"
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

    def show_toast(self, message):
        if self.closed:
            return
        self.toast_label.configure(text=message)
        self.toast_frame.place(relx=0.5, y=64, anchor="n")
        self.toast_frame.lift()
        if self.toast_after_id:
            self.after_cancel(self.toast_after_id)
        self.toast_after_id = self.after(4000, self._hide_toast)

    def alert_user(self):
        now = monotonic()
        if now - self.last_alert < 3:
            return
        try:
            if self.focus_get() is not None:
                return
        except (KeyError, TclError):
            pass
        self.last_alert = now
        try:
            self.bell()
            if os.name == "nt":
                import ctypes
                ctypes.windll.user32.FlashWindow(int(self.wm_frame(), 16), True)
        except (TclError, OSError, ValueError, AttributeError):
            pass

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
            self.show_toast(notice)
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

    # ---------------------------------------------------------------- sự kiện từ backend main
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

    def handle_presence(self, event, name, info):
        ip, port = info.get("ip", ""), info.get("port", 0)
        ep = f"{ip}:{port}" if ip and port else ""
        if event == "online":
            text = f"{name} ({ep}) đã online" if ep else f"{name} đã online"
            self.log_activity(text)
            self.show_toast("🟢 " + text)
            if self.selected and self.selected.id == name:
                self.add_local(name, "sys", text)
        elif event == "offline":
            reason = {"goodbye": "đã thoát", "offline": "chuyển ngoại tuyến",
                      "timeout": "mất tín hiệu"}.get(info.get("reason"), "đã offline")
            text = f"{name} đã offline ({reason})"
            self.log_activity(text)
            self.show_toast("🔴 " + text)
            if self.selected and self.selected.id == name:
                self.add_local(name, "sys", text)
        elif event == "status_changed":
            st = STATUS_TEXT.get(info.get("status"), info.get("status", ""))
            self.log_activity(f"{name} đổi trạng thái thành {st}")
        elif event == "duplicate_name":
            warn = f"Phát hiện trùng tên '{name}'" + (f" ({ep})" if ep else "")
            self.log_activity(warn)
            self.show_toast("⚠️ " + warn)

    def handle_ui_event(self, thread_id, text):
        """Phân tích thông điệp từ ChatManager / file_transfer trên luồng Tk."""
        # 1. Tin nhắn đến: "[Sender] body" (loại trừ "[*]" và "[!]")
        m = RE_MSG.match(text)
        if m:
            sender, body = m.group(1), m.group(2)
            if sender not in ("*", "!"):
                if self.node and sender == self.node.name:
                    return
                self.add_message(sender, own=False, sender=sender, text=body)
                if self.selected and self.selected.id == sender and self.current_tab != "chat":
                    self.show_toast(f"💬 Tin nhắn mới từ {sender}")
                self.alert_user()
                return

        # 2. Thông báo tin chưa đọc từ peer khác
        if text.startswith("[*] New message from "):
            m_unread = re.match(r"^\[\*\] New message from (.+) \((\d+) unread\)$", text)
            if m_unread:
                sender, count = m_unread.group(1), m_unread.group(2)
                self.show_toast(f"💬 Tin nhắn mới từ {sender} ({count} chưa đọc)")
                self.alert_user()
                self.last_activity[sender] = monotonic()
            return

        # 3. Đối phương rời chat / mất kết nối
        m = RE_PEER_LEFT.match(text)
        if m:
            sender = m.group(1)
            self.left_noticed.add(sender)
            msg = f"{sender} đã rời cuộc trò chuyện"
            self.log_activity(msg)
            self.add_local(sender, "sys", msg)
            self.show_toast(f"👋 {msg}")
            return

        m = RE_CONN_CLOSED.match(text)
        if m:
            peer_name = m.group(1)
            if peer_name in self.left_noticed:
                self.left_noticed.discard(peer_name)
                return
            msg = f"Kết nối với {peer_name} đã đóng"
            self.log_activity(msg)
            self.add_local(peer_name, "sys", msg)
            self.show_toast(f"👋 {msg}")
            return

        # 4. Tiến trình gửi tệp
        m = RE_SENDING_START.match(text)
        if m:
            filename, size_str, peer_name = m.group(1), m.group(2), m.group(3)
            entry = self._pop_sent_file(filename, key=peer_name) or self._pop_sent_file(filename)
            path = entry[1] if entry else None
            self.transfer_threads[thread_id] = (peer_name, path)
            self.transfers[thread_id] = ("Sending", filename, 0, size_str, monotonic())
            self.show_progress()
            return

        m = RE_SENDING_PCT.match(text)
        if m:
            filename, pct = m.group(1), int(m.group(2))
            prev = self.transfers.get(thread_id)
            size_str = prev[3] if prev else ""
            self.transfers[thread_id] = ("Sending", filename, pct, size_str, monotonic())
            self.show_progress()
            return

        m = RE_SENDING_DONE.match(text)
        if m:
            filename = m.group(1)
            self.transfers.pop(thread_id, None)
            mapped = self.transfer_threads.pop(thread_id, None)
            if mapped is None:
                mapped = self._pop_sent_file(filename)
            key, path = mapped if mapped is not None else (None, None)
            self.show_progress()
            self.log_activity(f"Đã gửi tệp '{filename}'" + (f" tới {key}" if key else ""))
            if key is not None:
                size = 0
                if path:
                    try:
                        size = Path(path).stat().st_size
                    except OSError:
                        pass
                self.add_local(key, "file", filename, own=True, path=str(path) if path else "", size=size)
            return

        m = RE_SEND_FAIL.match(text)
        if m:
            filename = m.group(1)
            self.transfers.pop(thread_id, None)
            mapped = self.transfer_threads.pop(thread_id, None)
            if mapped is None:
                mapped = self._pop_sent_file(filename)
            key = mapped[0] if mapped is not None else None
            self.show_progress()
            self.log_activity(f"Không thể gửi tệp '{filename}'.")
            if key is not None:
                self.add_local(key, "sys", f"Không thể gửi tệp '{filename}'.")
            else:
                self.problem("Không thể gửi tệp. Hãy kiểm tra tệp nguồn và kết nối.")
            return

        # 5. Tiến trình nhận tệp
        m = RE_RECV_START.match(text)
        if m:
            filename, size_str, sender = m.group(1), m.group(2), m.group(3)
            self.transfer_threads[thread_id] = (sender, None)
            self.transfers[thread_id] = ("Receiving", filename, 0, size_str, monotonic())
            self.log_activity(f"Đang nhận tệp '{filename}' ({size_str}) từ {sender}…")
            self.show_progress()
            return

        m = RE_RECV_PCT.match(text)
        if m:
            filename, pct = m.group(1), int(m.group(2))
            prev = self.transfers.get(thread_id)
            size_str = prev[3] if prev else ""
            self.transfers[thread_id] = ("Receiving", filename, pct, size_str, monotonic())
            self.show_progress()
            return

        m = RE_RECV_DONE.match(text)
        if m:
            sender, dest = m.group(1), m.group(2)
            name = Path(dest).name
            self.transfers.pop(thread_id, None)
            self.transfer_threads.pop(thread_id, None)
            self.show_progress()
            try:
                size = Path(dest).stat().st_size
            except OSError:
                size = 0
            self.log_activity(f"Đã lưu tệp '{name}' từ {sender}")
            self.show_toast(f"📥 Nhận tệp '{shorten(name, 30)}' từ {sender}")
            self.alert_user()
            self.add_local(sender, "file", name, own=False, path=dest, size=size)
            return

        m = RE_RECV_FAIL.match(text)
        if m:
            sender, filename = m.group(1), m.group(2)
            self.transfers.pop(thread_id, None)
            self.transfer_threads.pop(thread_id, None)
            self.show_progress()
            self.log_activity(f"Nhận tệp '{filename}' từ {sender} bị gián đoạn.")
            self.add_local(sender, "sys", f"Không thể hoàn tất nhận tệp '{filename}'.")

    def show_progress(self):
        if not self.transfers:
            if self.progress_visible:
                self.progress_frame.grid_remove()
                self.progress_visible = False
            return
        direction, filename, percent, size_str, _stamp = list(self.transfers.values())[-1]
        more = f" (+{len(self.transfers) - 1} tệp khác)" if len(self.transfers) > 1 else ""
        if not self.progress_visible:
            self.progress_frame.grid(row=2, column=0, padx=16, pady=4, sticky="ew")
            self.progress_visible = True
        size_info = f" • {size_str}" if size_str else ""
        verb = "gửi" if direction == "Sending" else "nhận"
        self.put(self.progress_label,
                 text=f"Đang {verb} {shorten(filename, 26)} ({percent}%{size_info}){more}")
        self.progress_bar.set(percent / 100)

    def expire_transfers(self):
        now = monotonic()
        stale = [t for t, v in self.transfers.items() if now - v[4] > TRANSFER_STALE]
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
            self.input_container.grid(row=3, column=0, padx=16, pady=(4, 14), sticky="ew")
            self.sync_header()
        else:
            self.nav_chat_btn.configure(fg_color="transparent")
            self.nav_act_btn.configure(fg_color=C_ACTIVE)
            self.jump_btn.place_forget()
            self.chat_scroll.grid_forget()
            self.input_container.grid_forget()
            self.leave_btn.pack_forget()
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
                ep = endpoint(self.selected)
                text = f"● {state}  •  {ep}" if ep else f"● {state}"
                color = STATUS_COLORS[peer_status]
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
                else:
                    self.leave_btn.pack_forget()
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
        self.msg_entry.configure(state="normal")
        self.msg_entry.configure(placeholder_text=placeholder)
        if not ready:
            self.msg_entry.configure(state="disabled")
        for widget in (self.upload_btn, self.emoji_btn, self.send_btn, self.leave_btn):
            self.put(widget, state="normal" if ready else "disabled")
        if not ready:
            self.close_emoji()

    def update_self(self):
        name = self.node.name if self.node else self.options.name
        online = self.node is not None
        self.my_avatar.set(name[:1].upper() or "?", avatar_color_for("local:" + name))
        self.put(self.my_name_lbl, text=shorten(name, 13))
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
        live = {p.id: p for p in self.node.peers()}
        state = self.node.snapshot()
        self.snapshot = state
        self.live = live
        self.known.update(live)
        for key in live:
            self.last_seen[key] = now
        # Nếu có tin nhắn chưa đọc từ peer chưa có trong self.known (ví dụ kết nối đến trước khi nhận UDP)
        for key, text in state["unread_last"].items():
            if key not in self.known:
                self.known[key] = Peer(key, "", 0, "online", now)
                self.last_seen[key] = now
            prev = self.last_preview.get(key)
            if not prev or prev[1] != text or prev[0]:
                self.last_preview[key] = (False, text, datetime.now().strftime("%H:%M"))
        self.unread = dict(state["unread"])
        self.update_window_title()
        self.render_peer_cards(now)

    def preview_text(self, key):
        item = self.last_preview.get(key)
        if not item:
            return ""
        own, text, at = item
        prefix = "Bạn: " if own else ""
        suffix = f" · {at}"
        body = shorten(text, max(8, 34 - len(prefix) - len(suffix)))
        return f"{prefix}{body}{suffix}"

    def render_peer_cards(self, now):
        live, state = self.live, self.snapshot
        query = self.search_entry.get().strip().casefold()
        selected_id = self.selected.id if self.selected else None
        visible = [
            p for p in self.known.values()
            if (p.id in live or p.id in state["connected"] or self.unread.get(p.id)
                or p.id == selected_id or now - self.last_seen.get(p.id, now) < VISIBLE_SECONDS)
            and (query in p.name.casefold() or query in endpoint(p))
        ]
        visible.sort(key=lambda p: (
            0 if self.unread.get(p.id, 0) > 0 else 1,
            0 if p.id in live else 1,
            -self.last_activity.get(p.id, 0.0),
            p.name.casefold(),
        ))
        wanted = {p.id for p in visible}
        for key in list(self.cards.keys() - wanted):
            self.cards.pop(key).destroy()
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
            preview = self.preview_text(peer.id)
            if preview:
                sub = preview
            elif peer.address and peer.port:
                sub = f"{STATUS_TEXT[status]} • {endpoint(peer)}"
            else:
                sub = STATUS_TEXT[status]
            card.refresh(peer.name, sub, status,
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
        peer = self.known.get(key)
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
        if not self._submit("select", partial(self.node.open_chat, peer), peer):
            self.pending = None

    def activate_peer(self, peer):
        if self.selected and self.selected.id != peer.id:
            self.drafts[self.selected.id] = self.msg_entry.get()
        self.selected = self.known.get(peer.id, peer)
        self.left_noticed.discard(peer.id)
        self.snapshot = self.node.snapshot()
        if self.current_tab != "chat":
            self.switch_main_tab("chat")
        self.set_entry_text(self.drafts.get(peer.id, ""))
        self.edit_draft()
        if self.render_id != peer.id:
            self.reset_history(self.selected)

    def deselect(self):
        if self.selected:
            self.drafts[self.selected.id] = self.msg_entry.get()
        self.selected = None
        self.set_entry_text("")
        self.edit_draft()
        self.show_welcome_placeholder()

    # ---------------------------------------------------------------- lịch sử chat & bong bóng
    def add_message(self, key, *, own, sender, text):
        now = datetime.now()
        stamp = now.strftime("%H:%M")
        if not own and key not in self.known:
            self.known[key] = Peer(key, "", 0, "online", monotonic())
            self.last_seen[key] = monotonic()
        self.timeline.setdefault(key, []).append(
            dict(kind="msg", own=own, sender=sender, text=text, time=stamp, at=now, path="", size=0))
        self.last_preview[key] = (own, text, stamp)
        self.last_activity[key] = monotonic()

    def add_local(self, key, kind, text, own=False, path="", size=0):
        now = datetime.now()
        stamp = now.strftime("%H:%M")
        if not own and kind == "file" and key not in self.known:
            self.known[key] = Peer(key, "", 0, "online", monotonic())
            self.last_seen[key] = monotonic()
        self.timeline.setdefault(key, []).append(
            dict(kind=kind, own=own, sender="", text=text, time=stamp, at=now, path=path, size=size))
        if kind == "file":
            self.last_preview[key] = (own, "📄 " + text, stamp)
            self.last_activity[key] = monotonic()

    def show_welcome_placeholder(self):
        for widget in self.chat_scroll.winfo_children():
            widget.destroy()
        self.bubbles.clear()
        self.media_refs.clear()
        self.render_id, self.rendered = None, 0
        self.tail = self.last_at = None
        self.jump_btn.place_forget()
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
        self.media_refs.clear()
        self.render_id, self.rendered = peer.id, 0
        self.tail = self.last_at = None
        self.jump_btn.place_forget()
        head = ctk.CTkFrame(self.chat_scroll, fg_color="transparent")
        head.pack(pady=(24, 16))
        Avatar(head, 64, peer.name[:1].upper() or "?", avatar_color_for(peer.id), font_size=26).pack()
        ctk.CTkLabel(head, text=peer.name, font=font(16, True), text_color=C_TEXT).pack(pady=(8, 0))
        sub = f"Trò chuyện trực tiếp qua mạng LAN • {endpoint(peer)}" if peer.address else "Trò chuyện trực tiếp qua mạng LAN"
        ctk.CTkLabel(head, text=sub, font=font(11), text_color=C_TEXT_SUB).pack()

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

    def jump_to_end(self):
        self.jump_btn.place_forget()
        self.scroll_to_end()

    def _show_history(self):
        if not self.node or not self.selected or self.current_tab != "chat":
            return
        peer = self.selected
        if self.render_id != peer.id:
            self.reset_history(peer)
        entries = self.timeline.get(peer.id, [])
        first = self.rendered == 0
        if first and len(entries) > MAX_RENDERED:
            self.rendered = len(entries) - MAX_RENDERED
            ctk.CTkLabel(self.chat_scroll, text=f"Đang hiển thị {MAX_RENDERED} tin gần nhất",
                         font=font(11), text_color=C_TEXT_SUB).pack(pady=4)
        if self.rendered >= len(entries):
            return
        stick = first or self.at_bottom()
        incoming = False
        for entry in entries[self.rendered:self.rendered + BATCH]:
            self.append_bubble_widget(entry)
            self.rendered += 1
            incoming = incoming or (entry["kind"] != "sys" and not entry["own"])
        if stick:
            self.scroll_to_end()
        elif incoming:
            self.jump_btn.place(relx=0.5, rely=1.0, y=-84, anchor="s")
            self.jump_btn.lift()

    def _bubble_wraplength(self):
        try:
            width = self.chat_scroll.winfo_width()
            if width > 100:
                return max(320, min(620, width - 220))
        except TclError:
            pass
        return 430

    def add_time_separator(self, at):
        same_day = at.date() == datetime.now().date()
        text = at.strftime("%H:%M") if same_day else at.strftime("%H:%M, %d/%m/%Y")
        lbl = ctk.CTkLabel(self.chat_scroll, text=text, font=font(11, True), text_color=C_TEXT_SUB)
        lbl.pack(pady=(14, 4))
        self.bubbles.append(lbl)

    def append_bubble_widget(self, entry):
        kind, own, at = entry["kind"], entry["own"], entry["at"]
        if self.last_at is None or (at - self.last_at).total_seconds() > TIME_GAP:
            self.add_time_separator(at)
            self.tail = None
        self.last_at = at

        if kind == "sys":
            lbl = ctk.CTkLabel(self.chat_scroll, text=f"{entry['text']} · {entry['time']}",
                               font=font(11), text_color=C_TEXT_SUB,
                               wraplength=self._bubble_wraplength())
            lbl.pack(pady=6)
            self.bubbles.append(lbl)
            self.tail = None
            return

        tail = self.tail
        same = tail is not None and tail["own"] == own and (at - tail["at"]).total_seconds() <= GROUP_GAP
        if same:
            for key in ("avatar", "meta"):
                if tail[key] is not None:
                    try:
                        tail[key].destroy()
                    except TclError:
                        pass

        row = ctk.CTkFrame(self.chat_scroll, fg_color="transparent")
        row.pack(fill="x", padx=(8, 14), pady=(1 if same else 10, 1))
        meta = ctk.CTkLabel(row, text=entry["time"] + (" · Đã gửi" if own else ""), height=16,
                            font=font(10), text_color=C_TEXT_SUB)
        meta.pack(side="bottom", anchor="e" if own else "w", padx=(0, 4) if own else (38, 0))
        avatar = None
        if not own:
            slot = ctk.CTkFrame(row, width=28, height=28, fg_color="transparent")
            slot.pack(side="left", anchor="s", padx=(2, 8))
            slot.pack_propagate(False)
            sender = entry["sender"] or (self.selected.name if self.selected else "?")
            avatar = Avatar(slot, 28, sender[:1].upper() or "?",
                            avatar_color_for(self.render_id or sender), font_size=11)
            avatar.pack()
        body = self.message_body(row, entry) if kind == "msg" else self.file_body(row, entry)
        body.pack(side="right" if own else "left", anchor="s")
        self.tail = dict(own=own, at=at, avatar=avatar, meta=meta)
        self.bubbles.append(row)

    def message_body(self, row, entry):
        own, text = entry["own"], entry["text"]
        if len(text) <= 16 and EMOJI_ONLY.fullmatch(text):
            body = ctk.CTkLabel(row, text=text, font=(EMOJI_FONT, 32), text_color=C_TEXT)
        else:
            body = ctk.CTkLabel(row, text=text, font=font(14), justify="left",
                                text_color="#FFFFFF" if own else C_TEXT,
                                fg_color=C_BUBBLE_ME if own else C_BUBBLE_PEER,
                                corner_radius=BUBBLE_RADIUS, wraplength=self._bubble_wraplength(),
                                padx=4, pady=6)
        items = [("Sao chép tin nhắn", lambda: self.copy_text(text, "📋 Đã sao chép tin nhắn"))]
        body.bind("<Button-3>", lambda e: self._popup_menu(e, items))
        return body

    def _load_image_preview(self, path):
        if Image is None or Path(path).suffix.lower() not in IMAGE_EXTS:
            return None
        try:
            with Image.open(path) as img:
                thumb = img.convert("RGBA")
                thumb.thumbnail((240, 240))
            preview = ctk.CTkImage(light_image=thumb, dark_image=thumb, size=thumb.size)
            self.media_refs.append(preview)
            return preview
        except Exception:
            return None

    def file_body(self, row, entry):
        own, path = entry["own"], entry["path"]
        exists = bool(path) and os.path.exists(path)
        card = ctk.CTkFrame(row, fg_color=C_BUBBLE_ME if own else C_BUBBLE_PEER,
                            corner_radius=BUBBLE_RADIUS)
        items = []
        if exists:
            items += [("Mở tệp", partial(self.open_file, path)),
                      ("Mở thư mục chứa tệp", partial(self.reveal_file, path))]
        items.append(("Sao chép tên tệp",
                      lambda t=entry["text"]: self.copy_text(t, "📋 Đã sao chép tên tệp")))
        bind_targets = [card]

        preview_img = self._load_image_preview(path) if exists else None
        if preview_img is not None:
            preview_lbl = ctk.CTkLabel(card, image=preview_img, text="", cursor="hand2")
            preview_lbl.pack(padx=10, pady=(10, 4))
            preview_lbl.bind("<Button-1>", lambda _e, p=path: self.open_file(p))
            bind_targets.append(preview_lbl)
            content = ctk.CTkFrame(card, fg_color="transparent")
            content.pack(fill="x", padx=6, pady=(0, 4))
            bind_targets.append(content)
        else:
            content = card

        icon = ctk.CTkLabel(content, text="📄", width=40, height=40, corner_radius=20, font=font(18),
                            fg_color=C_FILE_ICON_ME if own else C_FILE_ICON_PEER)
        icon.pack(side="left", padx=(10, 8), pady=10)
        info = ctk.CTkFrame(content, fg_color="transparent")
        info.pack(side="left", padx=(0, 10), pady=8)
        name_lbl = ctk.CTkLabel(info, text=shorten(entry["text"], 34), font=font(13, True),
                                text_color="#FFFFFF", anchor="w", height=18)
        name_lbl.pack(anchor="w")
        size_lbl = ctk.CTkLabel(info, text=format_bytes(entry["size"]), font=font(11), anchor="w",
                                text_color=C_FILE_SUB_ME if own else C_TEXT_SUB, height=16)
        size_lbl.pack(anchor="w")
        if exists:
            ctk.CTkButton(content, text="Mở", width=56, height=28, corner_radius=14,
                          font=font(11, True),
                          fg_color="#FFFFFF" if own else C_FILE_ICON_PEER,
                          text_color=C_ACCENT if own else C_TEXT,
                          hover_color="#E4E6EB" if own else C_HOVER,
                          command=partial(self.open_file, path)).pack(side="right", padx=(0, 10))
        bind_targets.extend((icon, info, name_lbl, size_lbl))
        show_file_menu = lambda e, menu_items=items: self._popup_menu(e, menu_items)
        for widget in bind_targets:
            widget.bind("<Button-3>", show_file_menu)
        return card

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
        self.entry_key = None
        self.apply_entry_now()

    def apply_entry_now(self):
        connected = self.connected()
        ready = connected and not self.busy and not self.closing
        self.apply_entry(ready, f"Nhắn @{self.selected.name}" if connected else "Chọn một người để nhắn tin")

    def edit_draft(self, _event=None):
        text = self.msg_entry.get()
        if self.selected:
            self.drafts[self.selected.id] = text
        count = len(text)
        self.put(self.counter, text=f"{count}/{CHAR_LIMIT}" if count > CHAR_WARN else "")
        self.put(self.send_btn, text="➤" if text.strip() else "👍")

    def on_send_button(self):
        if self.msg_entry.get().strip():
            self.on_send_click()
        elif self.entry_ready and self.connected() and not self.busy and self.selected:
            self._submit("send", partial(self.node.send_message, "👍"), (self.selected.id, None, "👍"))

    def on_send_click(self, _event=None):
        if self.busy or self.closing or self.current_tab != "chat":
            return
        if not self.selected or not self.connected():
            self.show_toast("⚠️ Hãy chọn một người bên trái trước khi nhắn!")
            return
        raw = self.msg_entry.get()
        if not raw.strip():
            return
        self.drafts[self.selected.id] = raw
        text = raw.strip()
        if not valid_message_text(text):
            if len(text) > CHAR_LIMIT:
                self.problem(f"Tin nhắn vượt quá giới hạn {CHAR_LIMIT} ký tự.")
            else:
                self.problem("Tin nhắn phải nằm trên một dòng và không được để trống.")
            return
        self._submit("send", partial(self.node.send_message, text), (self.selected.id, raw, text))

    def leave(self):
        if self.connected() and not self.busy:
            self._submit("leave", self.node.leave)

    def toggle_emoji_picker(self):
        if self.emoji_visible:
            self.close_emoji()
        elif self.entry_ready:
            self.emoji_popup.place(x=116, rely=1.0, y=-78, anchor="sw")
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
        if not self._submit("status", partial(self.node.set_status, key), key):
            self.update_self()

    # ---------------------------------------------------------------- tệp
    def pick_and_send_file(self):
        if self.closing:
            return
        if self.busy:
            self.show_toast("⏳ Đang xử lý thao tác trước, hãy thử lại sau giây lát.")
            return
        if not self.selected or not self.connected():
            self.show_toast("⚠️ Hãy chọn người nhận ở danh sách bên trái!")
            return
        peer_id = self.selected.id
        filepath = filedialog.askopenfilename(parent=self, title="Tải lên một tệp")
        if filepath and self.selected and self.selected.id == peer_id:
            self.send_file(Path(filepath))

    def send_file(self, path):
        if self.closing:
            return
        if not self.connected():
            self.show_toast("⚠️ Cuộc trò chuyện đã ngắt kết nối, chưa gửi được tệp.")
            return
        if self.busy:
            self.show_toast("⏳ Đang xử lý thao tác trước, hãy gửi lại tệp sau giây lát.")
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
            self._submit("start", partial(start_backend, result, self.events, self.status), result)
            return
        if (result.name == self.options.name and result.port == self.options.port
                and result.broadcast == self.options.broadcast):
            self.node.set_downloads(result.downloads)
            self.options = result
            return

        previous_node = self.node
        self.deselect()
        self.node = self.pending = None
        self.snapshot = {"current": None, "connected": set(), "unread": {}, "unread_last": {}}
        for cache in (self.live, self.known, self.last_seen, self.last_activity, self.unread,
                      self.transfer_threads, self.sent_files, self.transfers, self.left_noticed):
            cache.clear()
        self.show_progress()
        self.update_self()
        self._submit("reconnect", partial(reconnect_backend, previous_node, self.options,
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


def main():
    options = parse_options()
    ctk.set_appearance_mode("dark")
    window = ChatWindow(options)
    window.after(200, window.settings)
    window.mainloop()
    return 0


if __name__ == "__main__":
    sys.exit(main())