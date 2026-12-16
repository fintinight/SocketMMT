"""Giao diện LAN Chat (CustomTkinter) chạy trực tiếp trên backend nhánh main.

Mô hình luồng: luồng worker xử lý mạng từ `jobs Queue`; callback nền chỉ đẩy sự kiện vào
`events Queue`; chỉ luồng Tk (`_poll`, chu kỳ 120ms) đọc `events` và cập nhật widget.
"""
import argparse, errno, os, platform, re, socket, subprocess, sys, traceback
from collections import deque
from dataclasses import dataclass
from datetime import datetime
from functools import partial
from hashlib import blake2b
from ipaddress import IPv4Address
from pathlib import Path
from queue import Empty, Queue
from tempfile import NamedTemporaryFile
from threading import Lock, Thread, get_ident
from time import monotonic
from tkinter import Menu, TclError, filedialog

import customtkinter as ctk
try:
    from PIL import Image, ImageDraw, ImageFont
except ImportError:
    Image = ImageDraw = ImageFont = None

from chat_manager import ChatManager
from discovery import Discovery, find_free_port
import file_transfer
from protocol import BROADCAST_IP, DEFAULT_TCP_PORT, MAX_HEADER_FIELD, UDP_PORT, validate_field

POLL_MS, BATCH, VISIBLE_SECONDS, CLOSE_TIMEOUT, TRANSFER_STALE = 120, 50, 90, 8, 600
LOG_LINES, CHAR_LIMIT, CHAR_WARN, MAX_FILE = 1000, 4096, 3500, 2 * 1024**3
BUBBLE_RADIUS, GROUP_GAP, TIME_GAP, MAX_RENDERED = 18, 300, 900, 300

C_RAIL, C_SIDEBAR, C_MAIN, C_CARD = "#141516", "#1C1D1F", "#242526", "#18191A"
C_INPUT, C_HOVER, C_ACTIVE, C_BORDER = "#3A3B3C", "#303133", "#2B3A52", "#2F3031"
C_ACCENT, C_ACCENT_HOVER, C_BUBBLE_ME, C_BUBBLE_PEER = "#0866FF", "#0756D9", "#0866FF", "#3A3B3C"
C_TEXT, C_TEXT_SUB, C_BADGE, C_DANGER_HOVER = "#E4E6EB", "#B0B3B8", "#E41E3F", "#3A1F23"
C_FILE_ICON_ME, C_FILE_ICON_PEER, C_FILE_SUB_ME = "#0652CC", "#4E4F50", "#D6E4FF"

STATUS_COLORS = {"online": "#23A55A", "away": "#F0B232", "offline": "#80848E"}
STATUS_TEXT = {"online": "Trực tuyến", "away": "Tạm vắng", "offline": "Ngoại tuyến"}
STATUS_KEYS = {"Trực tuyến": "online", "Tạm vắng": "away"}
AVATAR_PALETTE = ("#0866FF", "#23A55A", "#E67E22", "#E91E63", "#9B59B6", "#00A8FC", "#1ABC9C", "#F1C40F")
EMOJIS = ("👍", "❤️", "😂", "🔥", "🎉", "😭", "😎", "🚀", "✅", "🙏", "👀", "💯")
IMAGE_EXTS = {".png", ".jpg", ".jpeg", ".gif", ".webp", ".bmp"}

WELCOME_SUB = "Chọn một người ở danh sách bên trái để nhắn tin hoặc gửi file"
FONT = "Segoe UI" if os.name == "nt" else "Noto Sans"
EMOJI_FONT = "Segoe UI Emoji" if os.name == "nt" else "Noto Color Emoji"
EMOJI_ONLY = re.compile(
    r"(?:[\U0001F000-\U0001FAFF\u2190-\u21FF\u2600-\u27BF\u2B00-\u2BFF][\uFE0F\U0001F3FB-\U0001F3FF]*\u200D?)+")

RE_MSG = re.compile(r"^\[([^\]]+)\] (.*)$", re.DOTALL)
RE_UNREAD = re.compile(r"^\[\*\] New message from (.+) \((\d+) unread\)$")
RE_XFER_START = re.compile(r"^\[\*\] (Sending|Receiving) (.+) \(([^)]+)\) (?:to|from) (.+)\.\.\.$")
RE_XFER_PCT = re.compile(r"^\[\*\] (Sending|Receiving) (.+): (\d+)%$")
RE_SEND_DONE = re.compile(r"^\[\*\] Sending (.+): 100% Done\.$")
RE_SEND_FAIL = re.compile(r"^\[!\] File transfer failed \((.+)\): (.*)$")
RE_RECV_DONE = re.compile(r"^\[\*\] File received from (.+): saved to (.+)$")
RE_RECV_FAIL = re.compile(r"^\[!\] File transfer interrupted from (.+) \((.+)\): (.*)$")
RE_PEER_LEFT = re.compile(r"^\[\*\] (.+) left the chat\.$")
RE_CONN_CLOSED = re.compile(r"^\[!\] Connection with (.+) closed\. Returned to main prompt\.$")

_EMOJI_CACHE, _EMOJI_FONT_OBJ = {}, False  # False = chưa thử tải font


@dataclass(frozen=True)
class Peer:
    name: str
    address: str
    port: int
    status: str
    last_seen: float
    id = property(lambda self: self.name)


font = lambda size, bold=False: (FONT, size, "bold") if bold else (FONT, size)
shorten = lambda text, n: text if len(text) <= n else text[:n - 1] + "…"
endpoint = lambda p: f"{p.address}:{p.port}" if p.address and p.port else ""
avatar_color_for = lambda k: AVATAR_PALETTE[blake2b(k.encode(), digest_size=1).digest()[0] % len(AVATAR_PALETTE)]


def format_bytes(size):
    for unit in ("B", "KB", "MB", "GB"):
        if size < 1024:
            return f"{size} B" if unit == "B" else f"{size:.1f} {unit}"
        size /= 1024
    return f"{size:.1f} TB"


def valid_username(name):
    if not isinstance(name, str) or not 1 <= len(name) <= 32 or name.strip() != name:
        return False
    if name in ("*", "!") or any(c in "|[]\r\n" for c in name):
        return False
    try:
        return bool(validate_field(name))
    except ValueError:
        return False


def valid_message_text(text):
    return isinstance(text, str) and 0 < len(text) <= CHAR_LIMIT and not any(c in "\r\n\u2028\u2029" for c in text)


def check_file(path):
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


def emoji_image(char, size=22):
    global _EMOJI_FONT_OBJ
    if Image is None:
        return None
    if (key := (char, size)) in _EMOJI_CACHE:
        return _EMOJI_CACHE[key]
    if _EMOJI_FONT_OBJ is False:
        try:
            _EMOJI_FONT_OBJ = ImageFont.truetype("seguiemj.ttf", 64)
        except OSError:
            _EMOJI_FONT_OBJ = None
    if _EMOJI_FONT_OBJ is None:
        return None
    try:
        cv = Image.new("RGBA", (128, 128), (0, 0, 0, 0))
        ImageDraw.Draw(cv).text((16, 16), char, font=_EMOJI_FONT_OBJ, embedded_color=True)
        if not (bbox := cv.getbbox()):
            return None
        crop = cv.crop(bbox)
        img = ctk.CTkImage(light_image=crop, dark_image=crop, size=(size, size))
        _EMOJI_CACHE[key] = img
        return img
    except Exception:
        return None


def center_on_parent(win, parent):
    if not parent:
        return
    try:
        win.update_idletasks()
        pw, ph = parent.winfo_width(), parent.winfo_height()
        w = win.winfo_width() if win.winfo_width() > 1 else win.winfo_reqwidth()
        h = win.winfo_height() if win.winfo_height() > 1 else win.winfo_reqheight()
        if pw > 1 and ph > 1:
            win.geometry(f"+{max(0, parent.winfo_rootx() + (pw - w) // 2)}+{max(0, parent.winfo_rooty() + (ph - h) // 2)}")
    except TclError:
        pass


def open_system_path(path, reveal=False):
    target, sys_name = os.path.abspath(path), platform.system()
    if sys_name == "Windows":
        subprocess.Popen(["explorer", "/select,", target]) if (reveal and os.path.exists(target)) else os.startfile(
            os.path.dirname(target) if reveal else target)
    elif sys_name == "Darwin":
        subprocess.Popen(["open", "-R", target] if (reveal and os.path.exists(target)) else ["open", os.path.dirname(target) if reveal else target])
    else:
        subprocess.Popen(["xdg-open", os.path.dirname(target) if reveal else target])


def parse_options(args=None):
    default_name = re.sub(r"[|\[\]\r\n]", "_", socket.gethostname())[:32] or "User"
    p = argparse.ArgumentParser(description="Tin nhắn trực tiếp trong mạng LAN")
    p.add_argument("--name", default=default_name)
    p.add_argument("--port", default=DEFAULT_TCP_PORT, type=int)
    p.add_argument("--broadcast", default=BROADCAST_IP)
    p.add_argument("--downloads", default=Path(file_transfer.DOWNLOAD_DIR), type=Path)
    return p.parse_args(args)


# --------------------------------------------------------------------------------------
# Cầu nối (Adapter) với backend nhánh main + luồng worker nền
# --------------------------------------------------------------------------------------
class _EventUI:
    def __init__(self, on_print):
        self._on_print = on_print

    def print_message(self, message):
        self._on_print(get_ident(), message)


class BackendAdapter:
    def __init__(self, opts, events, status="online"):
        self.name, self.requested_port, self.port = opts.name, opts.port, opts.port
        self.broadcast, self.downloads, self.events = opts.broadcast, Path(opts.downloads), events
        self._status, self._lock = status, Lock()
        self._send_tid, self._send_ok, self._send_err = None, False, ""
        self._last_addr, self.discovery, self.chat = {}, None, None
        self._ui = _EventUI(self._on_ui)

    def _on_ui(self, tid, msg):
        with self._lock:
            is_send = tid == self._send_tid
            if is_send and msg.startswith(f"[{self.name}] "):
                self._send_ok = True
                return
            if is_send and msg.startswith(("[!] Failed to send", "[!] Not in a chat")):
                self._send_err = msg
                return
        self.events.put(("ui", tid, msg))

    def _on_discovery(self, event, name, info):
        if info and "ip" in info and "port" in info:
            with self._lock:
                self._last_addr[name] = (info["ip"], info["port"])
        self.events.put(("presence", event, name, dict(info) if info else {}))

    def start(self):
        self.port = find_free_port(self.requested_port)
        self.set_downloads(self.downloads)
        self.chat = ChatManager(self.name, self.port, self._ui)
        self.discovery = Discovery(self.name, self.port, self.broadcast, on_event=self._on_discovery)
        self.chat.start()
        try:
            self.discovery.start()
            if self._status != "online":
                self.discovery.set_status(self._status)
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
        with self._lock:
            for name, info in raw.items():
                self._last_addr[name] = (info["ip"], info["port"])
        return [Peer(n, i["ip"], i["port"], i["status"], i["last_seen"]) for n, i in raw.items()]

    def snapshot(self):
        if not self.chat:
            return {"current": None, "connected": set(), "unread": {}, "unread_last": {}}
        with self.chat.lock:
            return {
                "current": self.chat.current_partner,
                "connected": set(self.chat.connections),
                "unread": {k: len(v) for k, v in self.chat.unread_messages.items() if v},
                "unread_last": {k: v[-1] for k, v in self.chat.unread_messages.items() if v},
            }

    def open_chat(self, peer):
        info = (self.discovery.get_peer(peer.name) if self.discovery else None) or {"ip": peer.address, "port": peer.port}
        self.chat.start_chat(peer.name, info)
        with self.chat.lock:
            if self.chat.current_partner != peer.name or peer.name not in self.chat.connections:
                raise ConnectionError(f"Cannot connect to {peer.name}")

    def send_message(self, text):
        if not valid_message_text(text):
            raise ValueError("Invalid message")
        with self.chat.lock:
            partner = self.chat.current_partner
            if not partner or partner not in self.chat.connections:
                raise ValueError("Not in a chat")
        with self._lock:
            self._send_tid, self._send_ok, self._send_err = get_ident(), False, ""
        try:
            self.chat.send_chat_message(text)
        finally:
            with self._lock:
                ok, err, self._send_tid = self._send_ok, self._send_err, None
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
                cached = self._last_addr.get(partner)
            if not cached:
                raise ConnectionError(f"{partner} is offline")
            ip, port = cached
        file_transfer.send_file(self.name, partner, ip, port, str(path), self._ui)

    def set_status(self, status):
        self.discovery.set_status(status)

    def leave(self):
        self.chat.leave_chat()

    def close(self):
        for comp in (self.chat, self.discovery):
            if comp:
                try:
                    comp.stop()
                except Exception:
                    pass


def run_jobs(jobs, events):
    while True:
        kind, action, ctx = jobs.get()
        try:
            result, error = action(), None
        except Exception as exc:
            result, error = None, exc
        events.put(("done", kind, ctx, result, error))
        if kind == "close":
            return


def start_backend(opts, events, status="online"):
    node = BackendAdapter(opts, events, status)
    node.start()
    return node


def reconnect_backend(old_node, prev_opts, new_opts, events, status):
    old_node.close()
    try:
        return start_backend(new_opts, events, status), new_opts, None
    except OSError as exc:
        try:
            return start_backend(prev_opts, events, status), prev_opts, exc
        except OSError as err:
            raise OSError(f"{exc}. Khôi phục cấu hình cũ cũng thất bại: {err}") from exc


# --------------------------------------------------------------------------------------
# Hộp thoại & Widget tùy biến
# --------------------------------------------------------------------------------------
class Notice(ctk.CTkToplevel):
    def __init__(self, parent, message, title="LAN Chat"):
        super().__init__(parent)
        self.title(title)
        self.resizable(False, False)
        self.configure(fg_color=C_MAIN)
        ctk.CTkLabel(self, text=message, font=font(13), text_color=C_TEXT, wraplength=360, justify="left").pack(padx=24, pady=(22, 14))
        ctk.CTkButton(self, text="Đóng", width=90, height=32, fg_color=C_ACCENT, hover_color=C_ACCENT_HOVER, command=self.destroy).pack(pady=(0, 18))
        for k in ("<Return>", "<Escape>"):
            self.bind(k, lambda _e: self.destroy())
        self.transient(parent)
        center_on_parent(self, parent)
        self.after(80, lambda: self.winfo_exists() and self.lift())


class SettingsDialog(ctk.CTkToplevel):
    FIELDS = (("name", "TÊN HIỂN THỊ"), ("port", "CỔNG TCP BẮT ĐẦU"),
              ("broadcast", "ĐỊA CHỈ BROADCAST"), ("downloads", "THƯ MỤC NHẬN FILE"))

    def __init__(self, options, parent=None, connected=False):
        super().__init__(parent)
        self.options, self.accepted, self.fields = options, False, {}
        self.title("Cấu hình mạng LAN")
        self.geometry("520x460")
        self.resizable(False, False)
        self.configure(fg_color=C_MAIN)

        card = ctk.CTkFrame(self, fg_color=C_SIDEBAR, corner_radius=14)
        card.pack(fill="both", expand=True, padx=16, pady=16)
        card.grid_columnconfigure((0, 1), weight=1, uniform="col")
        ctk.CTkLabel(card, text="Cấu hình mạng LAN", font=font(20, True), text_color=C_TEXT).grid(row=0, column=0, columnspan=2, pady=(20, 2))
        sub = ("Đổi thông số mạng sẽ ngắt phiên chat hiện tại." if connected
               else f"UDP tìm người dùng cố định cổng {UDP_PORT}. Nếu cổng TCP bận sẽ tự chọn cổng kế tiếp.")
        ctk.CTkLabel(card, text=sub, font=font(11), text_color=C_TEXT_SUB, wraplength=440).grid(row=1, column=0, columnspan=2, pady=(0, 14))

        for i, (key, title) in enumerate(self.FIELDS):
            base, col = (2, 5)[i // 2], i % 2
            padx = (24, 8) if col == 0 else (8, 24)
            ctk.CTkLabel(card, text=title, font=font(11, True), text_color=C_TEXT_SUB).grid(row=base, column=col, sticky="w", padx=padx)
            host = card
            if key == "downloads":
                host = ctk.CTkFrame(card, fg_color="transparent")
                host.grid(row=base + 1, column=col, sticky="ew", padx=padx, pady=(4, 12))
                host.grid_columnconfigure(0, weight=1)
                ctk.CTkButton(host, text="📁", width=38, height=38, fg_color=C_INPUT, hover_color=C_ACTIVE,
                              font=font(14), command=self.browse_downloads).grid(row=0, column=1, padx=(6, 0))
            field = ctk.CTkEntry(host, height=38, fg_color=C_INPUT, border_width=0, text_color=C_TEXT)
            field.insert(0, str(getattr(options, key)))
            field.grid(row=0, column=0, sticky="ew") if key == "downloads" else field.grid(row=base + 1, column=col, sticky="ew", padx=padx, pady=(4, 12))
            self.fields[key] = field

        self.mode = ctk.StringVar(value="local" if str(options.broadcast).startswith("127.") else "lan")
        modes = ctk.CTkFrame(card, fg_color="transparent")
        modes.grid(row=4, column=0, columnspan=2, sticky="w", padx=24, pady=(0, 10))
        for text, val in (("Test 1 máy (127.x)", "local"), ("Mạng LAN / Wi-Fi", "lan")):
            ctk.CTkRadioButton(modes, text=text, variable=self.mode, value=val, text_color=C_TEXT,
                               command=lambda: self._set("broadcast", "127.255.255.255" if self.mode.get() == "local" else BROADCAST_IP)).pack(side="left", padx=(0, 18))

        self.error = ctk.CTkLabel(card, text="", text_color=C_BADGE, font=font(11, True), wraplength=440, justify="left")
        self.error.grid(row=7, column=0, columnspan=2, pady=(0, 4))
        ctk.CTkButton(card, text="Áp dụng" if connected else "Tham gia mạng", height=44, corner_radius=8,
                      fg_color=C_ACCENT, hover_color=C_ACCENT_HOVER, font=font(13, True), command=self.validate).grid(
            row=8, column=0, columnspan=2, sticky="ew", padx=24, pady=(4, 20))
        self.bind("<Return>", lambda _e: self.validate())
        self.bind("<Escape>", lambda _e: self.destroy())
        center_on_parent(self, parent)
        self.after(150, lambda: self.winfo_exists() and self.fields["name"].focus_set())

    def _set(self, key, val):
        self.fields[key].delete(0, "end")
        self.fields[key].insert(0, val)
        self.error.configure(text="")

    def browse_downloads(self):
        cur = self.fields["downloads"].get().strip() or str(Path.home())
        if chosen := filedialog.askdirectory(parent=self, title="Chọn thư mục nhận file", initialdir=cur if os.path.isdir(cur) else None):
            self._set("downloads", chosen)

    def show(self):
        try:
            self.transient(self.master)
            self.wait_visibility()
            self.grab_set()
        except TclError:
            pass
        self.wait_window()
        return self.options if self.accepted else None

    def validate(self):
        v = {k: w.get().strip() for k, w in self.fields.items()}
        try:
            if not valid_username(v["name"]):
                raise ValueError("Tên hiển thị phải từ 1–32 ký tự và không chứa '|', '[' hoặc ']'.")
            try:
                v["port"] = int(v["port"])
            except ValueError:
                raise ValueError("Cổng TCP phải là số nguyên.") from None
            if not 1 <= v["port"] <= 65535:
                raise ValueError("Cổng TCP phải từ 1 đến 65535.")
            try:
                v["broadcast"] = str(IPv4Address(v["broadcast"]))
            except ValueError:
                raise ValueError("Địa chỉ Broadcast phải là IPv4 hợp lệ.") from None
            if not v["downloads"]:
                raise ValueError("Hãy nhập thư mục nhận file.")
            dest = Path(v["downloads"]).expanduser().resolve()
            dest.mkdir(parents=True, exist_ok=True)
            with NamedTemporaryFile(dir=dest):
                pass
            v["downloads"] = dest
        except ValueError as exc:
            self.error.configure(text=str(exc))
            return False
        except (OSError, RuntimeError):
            self.error.configure(text="Không thể tạo hoặc ghi vào thư mục nhận file.")
            return False
        self.options, self.accepted = argparse.Namespace(**v), True
        self.destroy()
        return True


class CircleButton(ctk.CTkButton):
    def _create_grid(self):
        super()._create_grid()
        pad = self._apply_widget_scaling(max(self._border_width + 1, self._border_spacing))
        self.grid_columnconfigure(0, weight=1000, minsize=pad)
        self.grid_columnconfigure(4, weight=1000, minsize=pad)


class Avatar(ctk.CTkFrame):
    def __init__(self, master, size, text="?", color=C_INPUT, text_color="#FFFFFF", font_size=14):
        super().__init__(master, width=size, height=size, corner_radius=size // 2, fg_color=color)
        self.pack_propagate(False)
        self.grid_propagate(False)
        self.key = (text, color, text_color)
        self.letter = ctk.CTkLabel(self, text=text, text_color=text_color, fg_color="transparent", font=font(font_size, True))
        self.letter.place(relx=0.5, rely=0.5, anchor="center")

    def set(self, text, color, text_color="#FFFFFF"):
        if (key := (text, color, text_color)) != self.key:
            self.key = key
            self.configure(fg_color=color)
            self.letter.configure(text=text, text_color=text_color)


class PeerCard(ctk.CTkFrame):
    def __init__(self, master, on_click):
        super().__init__(master, height=58, corner_radius=8, fg_color="transparent")
        self.grid_propagate(False)
        self.row, self.selected, self.shown = -1, False, ()
        self.avatar = Avatar(self, 38)
        self.avatar.place(x=10, y=10)
        self.dot = ctk.CTkFrame(self, width=14, height=14, corner_radius=7, border_width=2, border_color=C_SIDEBAR, fg_color=STATUS_COLORS["offline"])
        self.dot.place(x=36, y=34)
        self.name_lbl = ctk.CTkLabel(self, text="", font=font(13, True), anchor="w")
        self.name_lbl.place(x=58, y=9)
        self.sub_lbl = ctk.CTkLabel(self, text="", font=font(11), anchor="w")
        self.sub_lbl.place(x=58, y=31)
        self.badge = ctk.CTkLabel(self, text="", width=22, height=22, corner_radius=11, fg_color=C_BADGE, text_color="#FFFFFF", font=font(10, True))
        self._paint("transparent")
        for w in (self, self.avatar, self.avatar.letter, self.dot, self.name_lbl, self.sub_lbl, self.badge):
            w.bind("<Button-1>", lambda _e: on_click())
            w.bind("<Enter>", lambda _e: not self.selected and self._paint(C_HOVER))
            w.bind("<Leave>", self.hover_off)

    def _paint(self, bg):
        solid = C_SIDEBAR if bg == "transparent" else bg
        self.configure(fg_color=bg)
        self.dot.configure(border_color=solid)
        for w in (self.avatar, self.name_lbl, self.sub_lbl, self.badge):
            w.configure(bg_color=solid)

    def hover_off(self, e=None):
        if self.selected:
            return
        if e is not None:
            try:
                x0, y0 = self.winfo_rootx(), self.winfo_rooty()
                if x0 <= e.x_root < x0 + self.winfo_width() and y0 <= e.y_root < y0 + self.winfo_height():
                    return
            except TclError:
                pass
        self._paint("transparent")

    def refresh(self, name, sub, status, unread, selected, color):
        if (vals := (name, sub, status, unread, selected, color)) == self.shown:
            return
        old, self.shown = self.shown, vals
        if not old or old[0] != name or old[5] != color:
            self.avatar.set(name[:1].upper() or "?", color)
        if not old or old[2] != status:
            self.dot.configure(fg_color=STATUS_COLORS[status])
        if not old or old[4] != selected:
            self.selected = selected
            self._paint(C_ACTIVE if selected else "transparent")
        self.name_lbl.configure(text=shorten(name, 24), text_color="#FFFFFF" if (selected or unread) else C_TEXT)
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
        self.node = self.selected = self.pending = self.notice = self.dialog = self.toast_after_id = None
        self.busy = self.starting = self.closing = self.closed = self.polling = self.close_queued = False
        self.close_deadline = self.last_alert = self.last_poll_error = 0.0
        self.events, self.jobs = Queue(), Queue()
        self.known, self.live, self.last_seen, self.unread = {}, {}, {}, {}
        self.snapshot = {"current": None, "connected": set(), "unread": {}, "unread_last": {}}
        self.drafts, self.last_preview, self.last_activity, self.timeline, self.cards = {}, {}, {}, {}, {}
        self.render_id, self.rendered, self.bubbles, self.tail, self.last_at, self.media_refs = None, 0, [], None, None, []
        self.transfer_threads, self.sent_files, self.transfers, self.left_noticed = {}, {}, {}, set()
        self.status, self.current_tab, self.shown, self.window_title_cache = "online", "chat", {}, ""
        self.entry_key, self.entry_ready = None, False
        self.emoji_visible = self.top_visible = self.empty_shown = self.progress_visible = False

        self.update_window_title()
        self.geometry("1100x680")
        self.minsize(860, 560)
        self.configure(fg_color=C_MAIN)
        self.protocol("WM_DELETE_WINDOW", self.on_close)
        self.build_ui()
        for seq, fn in (("<Escape>", self.on_escape), ("<Control-k>", lambda _e: self.search_entry.focus_set()),
                        ("<Control-o>", lambda _e: self.pick_and_send_file()), ("<Control-comma>", lambda _e: self.settings())):
            self.bind(seq, fn)

        Thread(target=run_jobs, args=(self.jobs, self.events), daemon=True).start()
        self.sync_header()
        self.update_self()
        self.after(POLL_MS, self._poll)

    def build_ui(self):
        self.grid_columnconfigure(2, weight=1)
        self.grid_rowconfigure(0, weight=1)

        # Rail trái
        self.rail = ctk.CTkFrame(self, width=68, corner_radius=0, fg_color=C_RAIL)
        self.rail.grid(row=0, column=0, sticky="nsew")
        self.rail.grid_propagate(False)
        self.rail.pack_propagate(False)
        rb = lambda t, cmd, fg="transparent", hv=C_HOVER, fs=20, cr=14, bold=False: CircleButton(
            self.rail, text=t, width=46, height=46, corner_radius=cr, fg_color=fg, hover_color=hv, font=font(fs, bold), command=cmd)
        rb("LC", lambda: self.switch_main_tab("chat"), C_ACCENT, C_ACCENT_HOVER, 16, 16, True).pack(pady=(14, 10))
        ctk.CTkFrame(self.rail, height=2, width=32, fg_color=C_BORDER).pack(pady=4)
        self.nav_chat_btn = rb("💬", lambda: self.switch_main_tab("chat"), C_ACTIVE)
        self.nav_chat_btn.pack(pady=6)
        self.nav_act_btn = rb("🔔", lambda: self.switch_main_tab("activity"))
        self.nav_act_btn.pack(pady=6)
        rb("📁", self.open_folder).pack(side="bottom", pady=(0, 14))
        self.network_btn = rb("⚙", self.settings, fs=22)
        self.network_btn.pack(side="bottom", pady=(0, 6))

        # Sidebar danh sách peer + hồ sơ bản thân
        self.sidebar = ctk.CTkFrame(self, width=275, corner_radius=0, fg_color=C_SIDEBAR)
        self.sidebar.grid(row=0, column=1, sticky="nsew")
        self.sidebar.grid_propagate(False)
        self.sidebar.grid_rowconfigure(2, weight=1)
        self.sidebar.grid_columnconfigure(0, weight=1)

        sw = ctk.CTkFrame(self.sidebar, height=54, corner_radius=0, fg_color=C_SIDEBAR)
        sw.grid(row=0, column=0, sticky="ew")
        sw.grid_propagate(False)
        self.search_entry = ctk.CTkEntry(sw, placeholder_text="🔍 Tìm người dùng...", height=34, corner_radius=8,
                                         fg_color=C_RAIL, border_width=0, text_color=C_TEXT, font=font(12))
        self.search_entry.pack(fill="x", padx=12, pady=10)
        self.search_entry.bind("<KeyRelease>", self._refresh_peers)

        self.peer_count_lbl = ctk.CTkLabel(self.sidebar, text="TRỰC TUYẾN — 0", font=font(11, True), text_color=C_TEXT_SUB)
        self.peer_count_lbl.grid(row=1, column=0, padx=14, pady=4, sticky="w")
        self.peer_list_frame = ctk.CTkScrollableFrame(self.sidebar, fg_color="transparent", scrollbar_button_color=C_SIDEBAR, scrollbar_button_hover_color=C_INPUT)
        self.peer_list_frame.grid(row=2, column=0, padx=6, pady=2, sticky="nsew")
        self.peer_list_frame.grid_columnconfigure(0, weight=1)
        self.empty_lbl = ctk.CTkLabel(self.peer_list_frame, text="", font=font(12), text_color=C_TEXT_SUB)

        prof = ctk.CTkFrame(self.sidebar, height=64, corner_radius=0, fg_color=C_CARD)
        prof.grid(row=3, column=0, sticky="ew")
        prof.grid_propagate(False)
        self.my_avatar = Avatar(prof, 36)
        self.my_avatar.place(x=12, y=14)
        self.my_status_dot = ctk.CTkFrame(prof, width=14, height=14, corner_radius=7, border_width=2, border_color=C_CARD, fg_color=STATUS_COLORS["offline"])
        self.my_status_dot.place(x=37, y=36)
        self.my_name_lbl = ctk.CTkLabel(prof, text="", font=font(13, True), text_color=C_TEXT)
        self.my_name_lbl.place(x=56, y=11)
        self.my_sub_lbl = ctk.CTkLabel(prof, text="", font=font(10), text_color=C_TEXT_SUB)
        self.my_sub_lbl.place(x=56, y=32)
        self.status_menu = ctk.CTkOptionMenu(prof, values=list(STATUS_KEYS), command=self.change_status, width=96, height=26,
                                             fg_color=C_INPUT, button_color=C_ACTIVE, text_color=C_TEXT, font=font(11))
        self.status_menu.set(STATUS_TEXT["online"])
        self.status_menu.place(x=168, y=19)

        # Khu vực chính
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
        tcol = ctk.CTkFrame(self.topbar, fg_color="transparent")
        tcol.pack(side="left", pady=6)
        self.partner_label = ctk.CTkLabel(tcol, text="Chào mừng đến với LAN Chat", font=font(14, True), text_color=C_TEXT)
        self.partner_label.pack(anchor="w")
        self.partner_sub_label = ctk.CTkLabel(tcol, text=WELCOME_SUB, font=font(11), text_color=C_TEXT_SUB)
        self.partner_sub_label.pack(anchor="w")
        self.leave_btn = ctk.CTkButton(self.topbar, text="Rời chat", width=88, height=30, corner_radius=15,
                                       fg_color="transparent", border_width=1, border_color=C_BADGE, text_color=C_BADGE,
                                       hover_color=C_DANGER_HOVER, font=font(12, True),
                                       command=lambda: self.connected() and not self.busy and self._submit("leave", self.node.leave))
        ctk.CTkFrame(self.topbar, height=1, fg_color=C_BORDER).pack(side="bottom", fill="x")

        self.chat_scroll = ctk.CTkScrollableFrame(self.main_area, fg_color=C_MAIN, scrollbar_button_color=C_MAIN, scrollbar_button_hover_color=C_INPUT)
        self.chat_scroll.grid(row=1, column=0, padx=10, pady=(6, 4), sticky="nsew")
        self.chat_scroll.grid_columnconfigure(0, weight=1)
        self.activity_box = ctk.CTkTextbox(self.main_area, fg_color=C_MAIN, text_color=C_TEXT,
                                           font=("Consolas" if os.name == "nt" else "DejaVu Sans Mono", 12), state="disabled", border_width=0)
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
        self.upload_btn = ctk.CTkButton(self.input_container, text="Gửi File", width=96, height=38, corner_radius=18,
                                        fg_color=C_ACTIVE, hover_color=C_ACCENT, border_width=1, border_color=C_ACCENT,
                                        text_color="#FFFFFF", font=font(12, True), command=self.pick_and_send_file)
        self.upload_btn.grid(row=0, column=0, padx=(0, 6), pady=7)
        self.emoji_btn = CircleButton(self.input_container, text="😊", width=38, height=38, corner_radius=19,
                                      fg_color="transparent", hover_color=C_HOVER, text_color=C_ACCENT, font=font(16), command=self.toggle_emoji_picker)
        self.emoji_btn.grid(row=0, column=1, padx=(0, 6), pady=7)
        self.msg_entry = ctk.CTkEntry(self.input_container, placeholder_text="Chọn một người để nhắn tin", fg_color=C_INPUT,
                                      corner_radius=18, border_width=0, text_color=C_TEXT, font=font(13), height=38)
        self.msg_entry.grid(row=0, column=2, padx=4, pady=7, sticky="ew")
        for seq in ("<Return>", "<KP_Enter>"):
            self.msg_entry.bind(seq, self.on_send_click)
        self.msg_entry.bind("<KeyRelease>", self.edit_draft)
        for w in (self.msg_entry, self.chat_scroll):
            w.bind("<Button-1>", lambda _e: self._close_emoji())
        self.counter = ctk.CTkLabel(self.input_container, text="", font=font(11, True), text_color=C_BADGE)
        self.counter.grid(row=0, column=3, padx=4)
        self.send_btn = CircleButton(self.input_container, text="👍", width=38, height=38, corner_radius=19,
                                     fg_color="transparent", hover_color=C_HOVER, text_color=C_ACCENT, font=font(17, True), command=self.on_send_button)
        self.send_btn.grid(row=0, column=4, padx=(4, 0), pady=7)

        self.jump_btn = ctk.CTkButton(self.main_area, text="↓ Tin nhắn mới", width=132, height=30, corner_radius=15,
                                      fg_color=C_ACCENT, hover_color=C_ACCENT_HOVER, text_color="#FFFFFF", font=font(12, True),
                                      command=lambda: (self.jump_btn.place_forget(), self.scroll_to_end()))
        self.emoji_popup = ctk.CTkFrame(self.main_area, fg_color=C_CARD, corner_radius=12, border_width=1, border_color=C_BORDER)
        for i, em in enumerate(EMOJIS):
            img = emoji_image(em, 22)
            ctk.CTkButton(self.emoji_popup, width=36, height=36, fg_color="transparent", hover_color=C_HOVER,
                          command=lambda e=em: self.insert_emoji(e),
                          **({"image": img, "text": ""} if img else {"text": em, "font": font(16)})).grid(row=i // 6, column=i % 6, padx=3, pady=3)

        self.toast_frame = ctk.CTkFrame(self.main_area, fg_color=C_CARD, corner_radius=18, border_width=0)
        self.toast_label = ctk.CTkLabel(self.toast_frame, text="", font=font(12, True), text_color=C_TEXT)
        self.toast_label.pack(padx=16, pady=8)
        self.show_welcome_placeholder()

    def put(self, w, **opts):
        cache = self.shown.setdefault(w, {})
        if changed := {k: v for k, v in opts.items() if k not in cache or cache[k] != v}:
            cache.update(changed)
            w.configure(**changed)

    # ---------------------------------------------------------------- vòng sự kiện & hoàn tất
    def _submit(self, kind, action, ctx=None):
        if self.closing or self.busy:
            return False
        self.busy, self.starting = True, kind in ("start", "reconnect")
        self.jobs.put((kind, action, ctx))
        self.sync_header()
        return True

    def _poll(self):
        if self.polling or self.closed:
            return
        self.polling = True
        try:
            for _ in range(200):
                try:
                    ev = self.events.get_nowait()
                except Empty:
                    break
                if ev[0] == "done":
                    self.finish(*ev[1:])
                    if self.closed:
                        return
                elif not self.closing and ev[0] == "presence":
                    self.handle_presence(*ev[1:])
                elif not self.closing and ev[0] == "ui":
                    self.handle_ui_event(ev[1], ev[2])
            if not self.closing:
                self._expire_transfers()
                self._refresh_peers()
                self._show_history()
                if self.jump_btn.winfo_ismapped() and self.at_bottom():
                    self.jump_btn.place_forget()
                self.sync_header()
            elif not self.busy and not self.close_queued:
                self.close_queued = True
                self.jobs.put(("close", self.node.close if self.node else (lambda: None), None))
            elif monotonic() > self.close_deadline:
                self.closed = True
                self.destroy()
        except Exception:
            if monotonic() - self.last_poll_error >= 5:
                self.last_poll_error = monotonic()
                traceback.print_exc()
                try:
                    self.log_activity("Lỗi giao diện không mong muốn (chi tiết ở cửa sổ dòng lệnh).")
                except TclError:
                    pass
        finally:
            self.polling = False
            if not self.closed:
                self.after(POLL_MS, self._poll)

    def finish(self, kind, ctx, res, err):
        self.busy = self.starting = False
        if kind == "close":
            self.closed = True
            self.destroy()
            return
        if kind in ("start", "reconnect"):
            if not err:
                warn = None
                if kind == "reconnect":
                    res, ctx, warn = res
                req_port = ctx.port
                ctx.port, self.options, self.node = res.port, ctx, res
                self.log_activity(f"Đã tham gia mạng với tên '{res.name}' (TCP:{res.port}, UDP:{UDP_PORT})")
                if warn:
                    self.problem(f"Không áp dụng được cấu hình mới ({warn}). Đã kết nối lại với cấu hình cũ.")
                elif res.port != req_port and not self.closing:
                    self.show_toast(f"Cổng TCP {req_port} đang bận. Đang dùng cổng {res.port}.")
            self.update_self()
            self.update_window_title()
        if self.closing:
            return
        if kind == "select":
            self.pending = None
            if not err:
                self.activate_peer(ctx)
        elif kind == "send" and not err and ctx:
            key, raw, sent_text = ctx
            self._append_timeline(key, "msg", sent_text, own=True, sender=self.node.name if self.node else self.options.name)
            if raw is not None and self.drafts.get(key) == raw:
                self.drafts[key] = ""
                if self.selected and self.selected.id == key:
                    self.set_entry_text("")
                    self.edit_draft()
        elif kind == "status":
            if not err:
                self.status = ctx
                self.log_activity(f"Bạn đã đổi trạng thái thành {STATUS_TEXT[ctx]}")
            self.update_self()
        elif kind == "leave":
            self.deselect()
        elif kind == "file" and err and ctx:
            self._pop_sent_file(ctx[1], ctx[0], ctx[2])
            self._append_timeline(ctx[0], "sys", "Không gửi được tệp.")
        self.sync_header()
        if kind in ("select", "send") and self.entry_ready:
            self.msg_entry.focus_set()
        if err:
            self.problem(self._error_text(kind, err))

    def _error_text(self, kind, err):
        if isinstance(err, FileNotFoundError):
            return "Không tìm thấy tệp đã chọn."
        if kind in ("start", "reconnect"):
            if getattr(err, "errno", None) == errno.EADDRINUSE:
                return f"Không thể mở cổng mạng: {err}"
            if isinstance(err, PermissionError):
                return "Không có quyền dùng cổng này. Hãy chọn cổng từ 1024 trở lên hoặc kiểm tra tường lửa."
            return f"Không thể tham gia mạng. Hãy kiểm tra cổng UDP {UDP_PORT} và tường lửa. Chi tiết: {err}"
        if kind == "send" and isinstance(err, ValueError):
            return "Chưa gửi được tin. Hãy kiểm tra nội dung và chọn lại người nhận."
        return {"select": "Không kết nối được với người này. Hãy kiểm tra họ còn trực tuyến rồi chọn lại.",
                "send": "Gửi tin thất bại. Bản nháp đã được giữ lại.",
                "file": "Không thể gửi tệp. Hãy kiểm tra đường dẫn và kết nối.",
                "leave": "Cuộc trò chuyện đã ngắt kết nối.",
                "status": "Không thể đổi trạng thái."}.get(kind, "Thao tác chưa hoàn tất.")

    def problem(self, msg, title="LAN Chat"):
        if self.closing:
            return
        if self.notice:
            try:
                self.notice.destroy()
            except TclError:
                pass
        self.notice = Notice(self, msg, title)
        self.show_toast("⚠️ " + shorten(msg, 70))

    # ---------------------------------------------------------------- thông báo & nhật ký
    def update_window_title(self):
        total = sum(self.unread.values())
        name = self.node.name if self.node else self.options.name
        port = self.node.port if self.node else self.options.port
        if (title := f"{f'({total}) ' if total else ''}LAN Chat — {name} (Port {port})") != self.window_title_cache:
            self.window_title_cache = title
            self.title(title)

    def show_toast(self, msg):
        if self.closed:
            return
        self.toast_label.configure(text=msg)
        self.toast_frame.place(relx=0.5, y=64, anchor="n")
        self.toast_frame.lift()
        if self.toast_after_id:
            self.after_cancel(self.toast_after_id)
        self.toast_after_id = self.after(4000, lambda: not self.closed and self.toast_frame.place_forget())

    def alert_user(self):
        if monotonic() - self.last_alert < 3:
            return
        try:
            if self.focus_get() is not None:
                return
        except (KeyError, TclError):
            pass
        self.last_alert = monotonic()
        try:
            self.bell()
            if os.name == "nt":
                import ctypes
                ctypes.windll.user32.FlashWindow(int(self.wm_frame(), 16), True)
        except (TclError, OSError, ValueError, AttributeError):
            pass

    def log_activity(self, text):
        box = self.activity_box
        box.configure(state="normal")
        box.insert("end", f"[{datetime.now():%H:%M:%S}] {text}\n")
        if (total := int(box.index("end-1c").split(".")[0])) > LOG_LINES:
            box.delete("1.0", f"{total - LOG_LINES + 1}.0")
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
        m = Menu(self, tearoff=0, bg=C_CARD, fg=C_TEXT, activebackground=C_ACCENT, activeforeground="#FFFFFF", bd=0, relief="flat")
        for label, cmd in items:
            m.add_command(label=label, command=cmd)
        try:
            m.tk_popup(event.x_root, event.y_root)
        finally:
            m.grab_release()

    def show_activity_menu(self, event):
        def copy_all():
            if txt := self.activity_box.get("1.0", "end-1c").strip():
                self.copy_text(txt, "📋 Đã sao chép nhật ký hoạt động")

        def clear_all():
            self.activity_box.configure(state="normal")
            self.activity_box.delete("1.0", "end")
            self.activity_box.configure(state="disabled")

        self._popup_menu(event, [("Sao chép toàn bộ nhật ký", copy_all), ("Xóa nhật ký hiển thị", clear_all)])

    # ---------------------------------------------------------------- sự kiện từ backend
    def _pop_sent_file(self, fname, key=None, path=None):
        if not (q := self.sent_files.get(fname)):
            return None
        item = q.popleft() if key is None else next((x for x in q if x[0] == key and (path is None or x[1] == path)), None)
        if item is None:
            return None
        if key is not None:
            q.remove(item)
        if not q:
            self.sent_files.pop(fname, None)
        return item

    def handle_presence(self, event, name, info):
        ep = f"{info['ip']}:{info['port']}" if info.get("ip") and info.get("port") else ""
        if event == "online":
            text = f"{name} ({ep}) đã online" if ep else f"{name} đã online"
            self.log_activity(text)
            self.show_toast("🟢 " + text)
        elif event == "offline":
            reason = {"goodbye": "đã thoát", "offline": "chuyển ngoại tuyến", "timeout": "mất tín hiệu"}.get(info.get("reason"), "đã offline")
            text = f"{name} đã offline ({reason})"
            self.log_activity(text)
            self.show_toast("🔴 " + text)
        elif event == "status_changed":
            self.log_activity(f"{name} đổi trạng thái thành {STATUS_TEXT.get(info.get('status'), '')}")
            return
        elif event == "duplicate_name":
            warn = f"Phát hiện trùng tên '{name}'" + (f" ({ep})" if ep else "")
            self.log_activity(warn)
            self.show_toast("⚠️ " + warn)
            return
        else:
            return
        if self.selected and self.selected.id == name:
            self._append_timeline(name, "sys", text)

    def handle_ui_event(self, tid, text):
        if (m := RE_MSG.match(text)) and m.group(1) not in ("*", "!"):
            sender, body = m.groups()
            if not (self.node and sender == self.node.name):
                self._append_timeline(sender, "msg", body, own=False, sender=sender)
                if self.selected and self.selected.id == sender and self.current_tab != "chat":
                    self.show_toast(f"💬 Tin nhắn mới từ {sender}")
                self.alert_user()
            return
        if m := RE_UNREAD.match(text):
            self.show_toast(f"💬 Tin nhắn mới từ {m.group(1)} ({m.group(2)} chưa đọc)")
            self.alert_user()
            self.last_activity[m.group(1)] = monotonic()
            return
        if m := RE_PEER_LEFT.match(text):
            self.left_noticed.add(m.group(1))
            msg = f"{m.group(1)} đã rời cuộc trò chuyện"
            self.log_activity(msg)
            self._append_timeline(m.group(1), "sys", msg)
            self.show_toast("👋 " + msg)
            return
        if m := RE_CONN_CLOSED.match(text):
            if (peer := m.group(1)) in self.left_noticed:
                self.left_noticed.discard(peer)
                return
            msg = f"Kết nối với {peer} đã đóng"
            self.log_activity(msg)
            self._append_timeline(peer, "sys", msg)
            self.show_toast("👋 " + msg)
            return
        if m := RE_XFER_START.match(text):
            d, fname, sz, peer = m.groups()
            entry = (self._pop_sent_file(fname, peer) or self._pop_sent_file(fname)) if d == "Sending" else None
            self.transfer_threads[tid] = (peer, entry[1] if entry else None)
            self.transfers[tid] = (d, fname, 0, sz, monotonic())
            if d == "Receiving":
                self.log_activity(f"Đang nhận tệp '{fname}' ({sz}) từ {peer}…")
            self.show_progress()
            return
        if m := RE_XFER_PCT.match(text):
            prev = self.transfers.get(tid)
            self.transfers[tid] = (m.group(1), m.group(2), int(m.group(3)), prev[3] if prev else "", monotonic())
            self.show_progress()
            return
        if m := RE_SEND_DONE.match(text):
            fname = m.group(1)
            self.transfers.pop(tid, None)
            key, path = self.transfer_threads.pop(tid, None) or self._pop_sent_file(fname) or (None, None)
            self.show_progress()
            self.log_activity(f"Đã gửi tệp '{fname}'" + (f" tới {key}" if key else ""))
            if key:
                sz = Path(path).stat().st_size if path and os.path.exists(path) else 0
                self._append_timeline(key, "file", fname, own=True, path=str(path or ""), size=sz)
            return
        if m := RE_RECV_DONE.match(text):
            sender, dest = m.groups()
            name = Path(dest).name
            self.transfers.pop(tid, None)
            self.transfer_threads.pop(tid, None)
            self.show_progress()
            sz = Path(dest).stat().st_size if os.path.exists(dest) else 0
            self.log_activity(f"Đã lưu tệp '{name}' từ {sender}")
            self.show_toast(f"📥 Nhận tệp '{shorten(name, 30)}' từ {sender}")
            self.alert_user()
            self._append_timeline(sender, "file", name, own=False, path=dest, size=sz)
            return
        if m := RE_SEND_FAIL.match(text):
            fname = m.group(1)
            self.transfers.pop(tid, None)
            mapped = self.transfer_threads.pop(tid, None) or self._pop_sent_file(fname)
            self.show_progress()
            self.log_activity(f"Không thể gửi tệp '{fname}'.")
            self._append_timeline(mapped[0], "sys", f"Không thể gửi tệp '{fname}'.") if mapped else self.problem("Không thể gửi tệp. Hãy kiểm tra tệp nguồn và kết nối.")
        elif m := RE_RECV_FAIL.match(text):
            self.transfers.pop(tid, None)
            self.transfer_threads.pop(tid, None)
            self.show_progress()
            self.log_activity(f"Nhận tệp '{m.group(2)}' từ {m.group(1)} bị gián đoạn.")
            self._append_timeline(m.group(1), "sys", f"Không thể hoàn tất nhận tệp '{m.group(2)}'.")

    def show_progress(self):
        if not self.transfers:
            if self.progress_visible:
                self.progress_frame.grid_remove()
                self.progress_visible = False
            return
        d, fname, pct, sz, _ = list(self.transfers.values())[-1]
        more = f" (+{len(self.transfers) - 1} tệp khác)" if len(self.transfers) > 1 else ""
        if not self.progress_visible:
            self.progress_frame.grid(row=2, column=0, padx=16, pady=4, sticky="ew")
            self.progress_visible = True
        self.put(self.progress_label, text=f"Đang {'gửi' if d == 'Sending' else 'nhận'} {shorten(fname, 26)} ({pct}%{f' • {sz}' if sz else ''}){more}")
        self.progress_bar.set(pct / 100)

    def _expire_transfers(self):
        now = monotonic()
        if stale := [t for t, v in self.transfers.items() if now - v[4] > TRANSFER_STALE]:
            for t in stale:
                self.transfers.pop(t, None)
                self.transfer_threads.pop(t, None)
            self.show_progress()

    # ---------------------------------------------------------------- tab, header & sidebar
    def switch_main_tab(self, tab):
        self.current_tab = tab
        self._close_emoji()
        is_chat = tab == "chat"
        self.nav_chat_btn.configure(fg_color=C_ACTIVE if is_chat else "transparent")
        self.nav_act_btn.configure(fg_color="transparent" if is_chat else C_ACTIVE)
        if is_chat:
            self.activity_box.grid_forget()
            self.chat_scroll.grid(row=1, column=0, padx=10, pady=(6, 4), sticky="nsew")
            self.input_container.grid(row=3, column=0, padx=16, pady=(4, 14), sticky="ew")
            self.sync_header()
        else:
            self.jump_btn.place_forget()
            self.chat_scroll.grid_forget()
            self.input_container.grid_forget()
            self.leave_btn.pack_forget()
            self.top_visible = False
            self.activity_box.grid(row=1, column=0, padx=16, pady=12, sticky="nsew")
            self.partner_avatar_lbl.set("🔔", C_ACCENT)
            self.put(self.partner_label, text="Nhật ký hoạt động")
            self.put(self.partner_sub_label, text="Theo dõi sự kiện Online, Offline, đổi trạng thái và truyền file", text_color=C_TEXT_SUB)

    def connected(self):
        return bool(self.selected and self.node and self.snapshot["current"] == self.selected.id and self.selected.id in self.snapshot["connected"])

    def sync_header(self):
        conn = self.connected()
        ready = conn and not self.busy and not self.closing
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
            elif conn:
                lp = self.live.get(self.selected.id)
                st = lp.status if lp else "online"
                ep = endpoint(self.selected)
                text, color = f"● {STATUS_TEXT[st] if lp else 'Sẵn sàng'}" + (f"  •  {ep}" if ep else ""), STATUS_COLORS[st]
            elif self.selected:
                text, color = "● Đã ngắt kết nối — chọn lại để nhắn", STATUS_COLORS["offline"]
            else:
                text, color = WELCOME_SUB, C_TEXT_SUB
            self.put(self.partner_sub_label, text=text, text_color=color)
            if (want := bool(self.selected)) != self.top_visible:
                self.top_visible = want
                self.leave_btn.pack(side="right", padx=(6, 16), pady=12) if want else self.leave_btn.pack_forget()
        self.apply_entry(ready, f"Nhắn @{self.selected.name}" if conn else ("Đang xử lý…" if self.busy else "Chọn một người để nhắn tin"))
        self.put(self.network_btn, state="disabled" if self.busy or self.closing else "normal")

    def apply_entry(self, ready, placeholder):
        if (key := (ready, placeholder)) == self.entry_key:
            return
        self.entry_key, self.entry_ready = key, ready
        self.msg_entry.configure(state="normal")
        self.msg_entry.configure(placeholder_text=placeholder)
        if not ready:
            self.msg_entry.configure(state="disabled")
            self._close_emoji()
        for w in (self.upload_btn, self.emoji_btn, self.send_btn, self.leave_btn):
            self.put(w, state="normal" if ready else "disabled")

    def update_self(self):
        name, online = (self.node.name if self.node else self.options.name), self.node is not None
        self.my_avatar.set(name[:1].upper() or "?", avatar_color_for("local:" + name))
        self.put(self.my_name_lbl, text=shorten(name, 13))
        self.put(self.my_sub_lbl, text=f"TCP :{self.node.port}" if online else "Chưa kết nối")
        self.put(self.my_status_dot, fg_color=STATUS_COLORS[self.status if online else "offline"])
        self.status_menu.set(STATUS_TEXT[self.status])
        self.put(self.status_menu, state="normal" if online else "disabled")

    def _refresh_peers(self, *_):
        now = monotonic()
        if self.node:
            live = {p.id: p for p in self.node.peers()}
            self.snapshot, self.live = self.node.snapshot(), live
            self.known.update(live)
            for k in live:
                self.last_seen[k] = now
            for k, text in self.snapshot["unread_last"].items():
                if k not in self.known:
                    self.known[k], self.last_seen[k] = Peer(k, "", 0, "online", now), now
                if not (prev := self.last_preview.get(k)) or prev[1] != text or prev[0]:
                    self.last_preview[k] = (False, text, datetime.now().strftime("%H:%M"))
            self.unread = dict(self.snapshot["unread"])
            self.update_window_title()
        self.render_peer_cards(now)

    def render_peer_cards(self, now):
        live, state = self.live, self.snapshot
        q, sel_id = self.search_entry.get().strip().casefold(), (self.selected.id if self.selected else None)
        visible = sorted(
            (p for p in self.known.values()
             if (p.id in live or p.id in state["connected"] or self.unread.get(p.id) or p.id == sel_id
                 or now - self.last_seen.get(p.id, now) < VISIBLE_SECONDS)
             and (q in p.name.casefold() or q in endpoint(p))),
            key=lambda p: (0 if self.unread.get(p.id, 0) > 0 else 1, 0 if p.id in live else 1,
                           -self.last_activity.get(p.id, 0.0), p.name.casefold()),
        )
        for k in list(self.cards.keys() - {p.id for p in visible}):
            self.cards.pop(k).destroy()
        for row, p in enumerate(visible):
            if (card := self.cards.get(p.id)) is None:
                card = PeerCard(self.peer_list_frame, lambda k=p.id: (t := self.known.get(k)) and self.select_peer(t))
                card.grid(row=row, column=0, pady=2, sticky="ew")
                card.row = row
                self.cards[p.id] = card
            elif card.row != row:
                card.grid_configure(row=row)
                card.row = row
            st, ep = (live[p.id].status if p.id in live else "offline"), endpoint(p)
            if item := self.last_preview.get(p.id):
                pre, suf = ("Bạn: " if item[0] else ""), f" · {item[2]}"
                sub = f"{pre}{shorten(item[1], max(8, 34 - len(pre) - len(suf)))}{suf}"
            else:
                sub = f"{STATUS_TEXT[st]} • {ep}" if ep else STATUS_TEXT[st]
            card.refresh(p.name, sub, st, self.unread.get(p.id, 0), p.id == sel_id, avatar_color_for(p.id))
        if visible:
            if self.empty_shown:
                self.empty_lbl.grid_remove()
                self.empty_shown = False
        else:
            self.put(self.empty_lbl, text="Không tìm thấy kết quả" if q else ("Đang quét mạng LAN..." if self.node else "Chưa kết nối mạng"))
            if not self.empty_shown:
                self.empty_lbl.grid(row=0, column=0, pady=24)
                self.empty_shown = True
        self.put(self.peer_count_lbl, text=f"TRỰC TUYẾN — {len(live)}")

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

    # ---------------------------------------------------------------- lịch sử & bong bóng
    def _append_timeline(self, key, kind, text, *, own=False, sender="", path="", size=0):
        now, stamp = datetime.now(), datetime.now().strftime("%H:%M")
        if not own and kind in ("msg", "file") and key not in self.known:
            self.known[key], self.last_seen[key] = Peer(key, "", 0, "online", monotonic()), monotonic()
        self.timeline.setdefault(key, []).append(dict(kind=kind, own=own, sender=sender, text=text, time=stamp, at=now, path=path, size=size))
        if kind in ("msg", "file"):
            self.last_preview[key] = (own, ("📄 " + text) if kind == "file" else text, stamp)
            self.last_activity[key] = monotonic()

    def _clear_chat(self, render_id=None):
        for w in self.chat_scroll.winfo_children():
            w.destroy()
        self.bubbles.clear()
        self.media_refs.clear()
        self.render_id, self.rendered, self.tail, self.last_at = render_id, 0, None, None
        self.jump_btn.place_forget()

    def show_welcome_placeholder(self):
        self._clear_chat()
        box = ctk.CTkFrame(self.chat_scroll, fg_color=C_SIDEBAR, corner_radius=14)
        box.pack(pady=80, padx=40)
        ctk.CTkLabel(box, text="👋 Sẵn sàng kết nối mạng LAN!", font=font(18, True), text_color=C_TEXT).pack(padx=32, pady=(24, 6))
        ctk.CTkLabel(box, text="Chương trình phát tín hiệu UDP mỗi 3 giây.\nKhi bạn bè xuất hiện ở cột bên trái, bấm vào tên để bắt đầu chat và gửi file.",
                     font=font(13), text_color=C_TEXT_SUB, justify="center").pack(padx=32, pady=(0, 24))

    def reset_history(self, peer):
        self._clear_chat(peer.id)
        head = ctk.CTkFrame(self.chat_scroll, fg_color="transparent")
        head.pack(pady=(24, 16))
        Avatar(head, 64, peer.name[:1].upper() or "?", avatar_color_for(peer.id), font_size=26).pack()
        ctk.CTkLabel(head, text=peer.name, font=font(16, True), text_color=C_TEXT).pack(pady=(8, 0))
        ep = endpoint(peer)
        ctk.CTkLabel(head, text="Trò chuyện trực tiếp qua mạng LAN" + (f" • {ep}" if ep else ""), font=font(11), text_color=C_TEXT_SUB).pack()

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
        entries, first = self.timeline.get(peer.id, []), self.rendered == 0
        if first and len(entries) > MAX_RENDERED:
            self.rendered = len(entries) - MAX_RENDERED
            ctk.CTkLabel(self.chat_scroll, text=f"Đang hiển thị {MAX_RENDERED} tin gần nhất", font=font(11), text_color=C_TEXT_SUB).pack(pady=4)
        if self.rendered >= len(entries):
            return
        stick, incoming = first or self.at_bottom(), False
        for entry in entries[self.rendered:self.rendered + BATCH]:
            self.append_bubble_widget(entry)
            self.rendered += 1
            incoming = incoming or (entry["kind"] != "sys" and not entry["own"])
        if stick:
            self.scroll_to_end()
        elif incoming:
            self.jump_btn.place(relx=0.5, rely=1.0, y=-84, anchor="s")
            self.jump_btn.lift()

    def _wrap_w(self):
        try:
            return max(320, min(620, w - 220)) if (w := self.chat_scroll.winfo_width()) > 100 else 430
        except TclError:
            return 430

    def append_bubble_widget(self, entry):
        kind, own, at = entry["kind"], entry["own"], entry["at"]
        if self.last_at is None or (at - self.last_at).total_seconds() > TIME_GAP:
            txt = at.strftime("%H:%M") if at.date() == datetime.now().date() else at.strftime("%H:%M, %d/%m/%Y")
            lbl = ctk.CTkLabel(self.chat_scroll, text=txt, font=font(11, True), text_color=C_TEXT_SUB)
            lbl.pack(pady=(14, 4))
            self.bubbles.append(lbl)
            self.tail = None
        self.last_at = at
        if kind == "sys":
            lbl = ctk.CTkLabel(self.chat_scroll, text=f"{entry['text']} · {entry['time']}", font=font(11), text_color=C_TEXT_SUB, wraplength=self._wrap_w())
            lbl.pack(pady=6)
            self.bubbles.append(lbl)
            self.tail = None
            return

        tail = self.tail
        same = tail is not None and tail["own"] == own and (at - tail["at"]).total_seconds() <= GROUP_GAP
        if same:
            for w in (tail["avatar"], tail["meta"]):
                if w:
                    try:
                        w.destroy()
                    except TclError:
                        pass

        row = ctk.CTkFrame(self.chat_scroll, fg_color="transparent")
        row.pack(fill="x", padx=(8, 14), pady=(1 if same else 10, 1))
        meta = ctk.CTkLabel(row, text=entry["time"] + (" · Đã gửi" if own else ""), height=16, font=font(10), text_color=C_TEXT_SUB)
        meta.pack(side="bottom", anchor="e" if own else "w", padx=(0, 4) if own else (38, 0))
        avatar = None
        if not own:
            slot = ctk.CTkFrame(row, width=28, height=28, fg_color="transparent")
            slot.pack(side="left", anchor="s", padx=(2, 8))
            slot.pack_propagate(False)
            sender = entry["sender"] or (self.selected.name if self.selected else "?")
            avatar = Avatar(slot, 28, sender[:1].upper() or "?", avatar_color_for(self.render_id or sender), font_size=11)
            avatar.pack()
        body = self._message_body(row, entry) if kind == "msg" else self._file_body(row, entry)
        body.pack(side="right" if own else "left", anchor="s")
        self.tail = dict(own=own, at=at, avatar=avatar, meta=meta)
        self.bubbles.append(row)

    def _message_body(self, row, entry):
        own, text = entry["own"], entry["text"]
        if len(text) <= 16 and EMOJI_ONLY.fullmatch(text):
            body = ctk.CTkLabel(row, text=text, font=(EMOJI_FONT, 32), text_color=C_TEXT)
        else:
            body = ctk.CTkLabel(row, text=text, font=font(14), justify="left", text_color="#FFFFFF" if own else C_TEXT,
                                fg_color=C_BUBBLE_ME if own else C_BUBBLE_PEER, corner_radius=BUBBLE_RADIUS, wraplength=self._wrap_w(), padx=4, pady=6)
        body.bind("<Button-3>", lambda e: self._popup_menu(e, [("Sao chép tin nhắn", lambda: self.copy_text(text, "📋 Đã sao chép tin nhắn"))]))
        return body

    def _file_body(self, row, entry):
        own, path = entry["own"], entry["path"]
        exists = bool(path) and os.path.exists(path)
        card = ctk.CTkFrame(row, fg_color=C_BUBBLE_ME if own else C_BUBBLE_PEER, corner_radius=BUBBLE_RADIUS)
        items = ([("Mở tệp", partial(self._open_os, path, False)), ("Mở thư mục chứa tệp", partial(self._open_os, path, True))] if exists else [])
        items.append(("Sao chép tên tệp", lambda t=entry["text"]: self.copy_text(t, "📋 Đã sao chép tên tệp")))
        targets, content = [card], card

        if exists and Image is not None and Path(path).suffix.lower() in IMAGE_EXTS:
            try:
                with Image.open(path) as im:
                    thumb = im.convert("RGBA")
                    thumb.thumbnail((240, 240))
                prev = ctk.CTkImage(light_image=thumb, dark_image=thumb, size=thumb.size)
                self.media_refs.append(prev)
                plbl = ctk.CTkLabel(card, image=prev, text="", cursor="hand2")
                plbl.pack(padx=10, pady=(10, 4))
                plbl.bind("<Button-1>", lambda _e, p=path: self._open_os(p, False))
                content = ctk.CTkFrame(card, fg_color="transparent")
                content.pack(fill="x", padx=6, pady=(0, 4))
                targets.extend((plbl, content))
            except Exception:
                pass

        icon = ctk.CTkLabel(content, text="📄", width=40, height=40, corner_radius=20, font=font(18),
                            fg_color=C_FILE_ICON_ME if own else C_FILE_ICON_PEER)
        icon.pack(side="left", padx=(10, 8), pady=10)
        info = ctk.CTkFrame(content, fg_color="transparent")
        info.pack(side="left", padx=(0, 10), pady=8)
        name_lbl = ctk.CTkLabel(info, text=shorten(entry["text"], 34), font=font(13, True), text_color="#FFFFFF", anchor="w", height=18)
        name_lbl.pack(anchor="w")
        size_lbl = ctk.CTkLabel(info, text=format_bytes(entry["size"]), font=font(11), anchor="w", text_color=C_FILE_SUB_ME if own else C_TEXT_SUB, height=16)
        size_lbl.pack(anchor="w")
        if exists:
            ctk.CTkButton(content, text="Mở", width=56, height=28, corner_radius=14, font=font(11, True),
                          fg_color="#FFFFFF" if own else C_FILE_ICON_PEER, text_color=C_ACCENT if own else C_TEXT,
                          hover_color="#E4E6EB" if own else C_HOVER, command=partial(self._open_os, path, False)).pack(side="right", padx=(0, 10))
        for w in (*targets, icon, info, name_lbl, size_lbl):
            w.bind("<Button-3>", lambda e, it=items: self._popup_menu(e, it))
        return card

    def _open_os(self, path, reveal=False):
        try:
            open_system_path(path, reveal)
        except OSError:
            self.problem("Không mở được thư mục chứa tệp này." if reveal else "Không mở được tệp này.")

    # ---------------------------------------------------------------- nhập liệu, gửi & tệp
    def set_entry_text(self, text):
        self.msg_entry.configure(state="normal")
        self.msg_entry.delete(0, "end")
        if text:
            self.msg_entry.insert(0, text)
        self.entry_key = None
        c = self.connected()
        self.apply_entry(c and not self.busy and not self.closing, f"Nhắn @{self.selected.name}" if c else "Chọn một người để nhắn tin")

    def edit_draft(self, _e=None):
        text = self.msg_entry.get()
        if self.selected:
            self.drafts[self.selected.id] = text
        self.put(self.counter, text=f"{len(text)}/{CHAR_LIMIT}" if len(text) > CHAR_WARN else "")
        self.put(self.send_btn, text="➤" if text.strip() else "👍")

    def on_send_button(self):
        if self.msg_entry.get().strip():
            self.on_send_click()
        elif self.entry_ready and self.connected() and not self.busy and self.selected:
            self._submit("send", partial(self.node.send_message, "👍"), (self.selected.id, None, "👍"))

    def on_send_click(self, _e=None):
        if self.busy or self.closing or self.current_tab != "chat":
            return
        if not self.selected or not self.connected():
            self.show_toast("⚠️ Hãy chọn một người bên trái trước khi nhắn!")
            return
        if not (raw := self.msg_entry.get()).strip():
            return
        self.drafts[self.selected.id], text = raw, raw.strip()
        if not valid_message_text(text):
            self.problem(f"Tin nhắn vượt quá giới hạn {CHAR_LIMIT} ký tự." if len(text) > CHAR_LIMIT
                         else "Tin nhắn phải nằm trên một dòng và không được để trống.")
            return
        self._submit("send", partial(self.node.send_message, text), (self.selected.id, raw, text))

    def _close_emoji(self):
        self.emoji_popup.place_forget()
        self.emoji_visible = False

    def toggle_emoji_picker(self):
        if self.emoji_visible:
            self._close_emoji()
        elif self.entry_ready:
            self.emoji_popup.place(x=116, rely=1.0, y=-78, anchor="sw")
            self.emoji_popup.lift()
            self.emoji_visible = True

    def insert_emoji(self, emoji):
        self._close_emoji()
        if self.entry_ready:
            self.msg_entry.insert("insert", emoji)
            self.msg_entry.focus_set()
            self.edit_draft()

    def on_escape(self, _e=None):
        if self.emoji_visible:
            self._close_emoji()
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
        if key and key != self.status and not self._submit("status", partial(self.node.set_status, key), key):
            self.update_self()

    def pick_and_send_file(self):
        if self.closing:
            return
        if self.busy:
            self.show_toast("⏳ Đang xử lý thao tác trước, hãy thử lại sau giây lát.")
            return
        if not self.selected or not self.connected():
            self.show_toast("⚠️ Hãy chọn người nhận ở danh sách bên trái!")
            return
        pid = self.selected.id
        if (fp := filedialog.askopenfilename(parent=self, title="Tải lên một tệp")) and self.selected and self.selected.id == pid:
            path = Path(fp)
            if err := check_file(path):
                self.problem(err)
                return
            self.sent_files.setdefault(path.name, deque()).append((pid, path))
            self.log_activity(f"Đang gửi tệp '{path.name}' tới {self.selected.name}…")
            if not self._submit("file", partial(self.node.send_path, path), (pid, path.name, path)):
                self._pop_sent_file(path.name, pid, path)

    def open_folder(self):
        try:
            p = Path(self.options.downloads).expanduser().resolve()
            p.mkdir(parents=True, exist_ok=True)
            open_system_path(p)
        except (OSError, RuntimeError):
            self.problem("Không mở được thư mục nhận file.")

    # ---------------------------------------------------------------- cấu hình & đóng
    def settings(self):
        if self.busy or self.closing or self.dialog is not None:
            return
        self.dialog = SettingsDialog(self.options, self, connected=self.node is not None)
        try:
            res = self.dialog.show()
        finally:
            self.dialog = None
        if res is None or self.closing:
            return
        if self.node is None:
            self.options = res
            self._submit("start", partial(start_backend, res, self.events, self.status), res)
            return
        if (res.name, res.port, res.broadcast) == (self.options.name, self.options.port, self.options.broadcast):
            self.node.set_downloads(res.downloads)
            self.options = res
            return
        prev_node = self.node
        self.deselect()
        self.node = self.pending = None
        self.snapshot = {"current": None, "connected": set(), "unread": {}, "unread_last": {}}
        for c in (self.live, self.known, self.last_seen, self.last_activity, self.unread,
                  self.transfer_threads, self.sent_files, self.transfers, self.left_noticed):
            c.clear()
        self.show_progress()
        self.update_self()
        self._submit("reconnect", partial(reconnect_backend, prev_node, self.options, res, self.events, self.status))

    def on_close(self):
        if self.closed:
            self.destroy()
            return
        if self.closing:
            return
        self.closing, self.close_deadline = True, monotonic() + CLOSE_TIMEOUT
        if self.toast_after_id:
            try:
                self.after_cancel(self.toast_after_id)
            except TclError:
                pass
            self.toast_after_id = None
        for extra in (self.dialog, self.notice):
            if extra:
                try:
                    extra.destroy()
                except TclError:
                    pass
        self.withdraw()
        if not self.busy and not self.close_queued:
            self.close_queued = True
            self.jobs.put(("close", self.node.close if self.node else (lambda: None), None))


def main():
    ctk.set_appearance_mode("dark")
    window = ChatWindow(parse_options())
    window.after(200, window.settings)
    window.mainloop()
    return 0


if __name__ == "__main__":
    sys.exit(main())
