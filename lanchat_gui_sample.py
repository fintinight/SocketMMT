import argparse
from datetime import datetime
import os
import platform
import socket
import subprocess
import threading
import time
from tkinter import filedialog
import customtkinter as ctk

UDP_PORT = 9999
BROADCAST_INTERVAL = 3
PEER_TIMEOUT = 10
BUFFER_SIZE = 4096
DOWNLOAD_DIR = "downloads"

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

STATUS_COLORS = {
    "online": "#23A55A",
    "away": "#F0B232",
    "busy": "#F23F43",
    "sleep": "#5865F2",
    "offline": "#80848E",
}

AVATAR_PALETTE = [
    "#5865F2", "#23A55A", "#E67E22", "#E91E63",
    "#9B59B6", "#00A8FC", "#1ABC9C", "#F1C40F",
]

EMOJIS = ["👍", "❤️", "😂", "🔥", "🎉", "😭", "😎", "🚀", "✅", "🙏", "👀", "💯"]


def format_bytes(size):
    for unit in ["B", "KB", "MB", "GB"]:
        if size < 1024:
            return f"{size:.1f} {unit}" if unit != "B" else f"{size} B"
        size /= 1024
    return f"{size:.1f} TB"


def avatar_color_for(name):
    return AVATAR_PALETTE[sum(ord(c) for c in name) % len(AVATAR_PALETTE)]


def open_path(path):
    abs_path = os.path.abspath(path)
    system = platform.system()
    if system == "Windows":
        os.startfile(abs_path)
    elif system == "Darwin":
        subprocess.Popen(["open", abs_path])
    else:
        subprocess.Popen(["xdg-open", abs_path])


def unique_save_path(directory, filename):
    """Tránh ghi đè file trùng tên bằng cách thêm hậu tố (1), (2)..."""
    base, ext = os.path.splitext(filename)
    candidate = os.path.join(directory, filename)
    counter = 1
    while os.path.exists(candidate):
        candidate = os.path.join(directory, f"{base} ({counter}){ext}")
        counter += 1
    return candidate


def get_local_ips():
    ips = {"127.0.0.1"}
    try:
        hostname = socket.gethostname()
        for ip in socket.gethostbyname_ex(hostname)[2]:
            ips.add(ip)
    except Exception:
        pass
    try:
        s = socket.socket(socket.AF_INET, socket.SOCK_DGRAM)
        s.connect(("8.8.8.8", 80))
        ips.add(s.getsockname()[0])
        s.close()
    except Exception:
        pass
    return ips


def create_tcp_server(port):
    """Tạo và bind TCP server độc quyền cổng (chống trùng port trên Windows)."""
    sock = socket.socket(socket.AF_INET, socket.SOCK_STREAM)
    if os.name == "nt" and hasattr(socket, "SO_EXCLUSIVEADDRUSE"):
        sock.setsockopt(socket.SOL_SOCKET, socket.SO_EXCLUSIVEADDRUSE, 1)
    elif os.name != "nt":
        sock.setsockopt(socket.SOL_SOCKET, socket.SO_REUSEADDR, 1)
    sock.bind(("", port))
    sock.listen(10)
    sock.settimeout(1.0)
    return sock


def find_free_port(start_port=5001, max_tries=100):
    for port in range(start_port, start_port + max_tries):
        try:
            test_sock = create_tcp_server(port)
            test_sock.close()
            return port
        except OSError:
            continue
    return start_port


class LoginDialog(ctk.CTk):
    def __init__(self):
        super().__init__()
        self.result = None
        ctk.set_appearance_mode("dark")
        self.title("LAN Chat — Đăng nhập")
        self.geometry("430x405")
        self.resizable(False, False)
        self.configure(fg_color=C_MAIN)

        card = ctk.CTkFrame(self, fg_color=C_SIDEBAR, corner_radius=14)
        card.pack(fill="both", expand=True, padx=20, pady=20)

        ctk.CTkLabel(
            card, text="LAN CHAT & SHARE", font=("Segoe UI", 20, "bold"), text_color=C_TEXT
        ).pack(pady=(22, 4))
        ctk.CTkLabel(
            card, text="Kết nối ngang hàng qua UDP & TCP Socket", font=("Segoe UI", 12), text_color=C_TEXT_SUB
        ).pack(pady=(0, 18))

        ctk.CTkLabel(card, text="TÊN HIỂN THỊ", font=("Segoe UI", 11, "bold"), text_color=C_TEXT_SUB).pack(
            anchor="w", padx=28
        )
        self.name_entry = ctk.CTkEntry(
            card, height=38, fg_color=C_INPUT, border_width=0, placeholder_text="Ví dụ: MTai"
        )
        self.name_entry.pack(fill="x", padx=28, pady=(4, 12))

        ctk.CTkLabel(card, text="CỔNG TCP (PORT)", font=("Segoe UI", 11, "bold"), text_color=C_TEXT_SUB).pack(
            anchor="w", padx=28
        )
        self.port_entry = ctk.CTkEntry(card, height=38, fg_color=C_INPUT, border_width=0)
        self.port_entry.insert(0, str(find_free_port(5001)))
        self.port_entry.pack(fill="x", padx=28, pady=(4, 12))

        self.mode_var = ctk.StringVar(value="local")
        mode_frame = ctk.CTkFrame(card, fg_color="transparent")
        mode_frame.pack(fill="x", padx=28, pady=(4, 12))
        ctk.CTkRadioButton(
            mode_frame, text="Test 1 máy (127.255.255.255)", variable=self.mode_var, value="local"
        ).pack(anchor="w", pady=2)
        ctk.CTkRadioButton(
            mode_frame, text="Mạng LAN / Wi-Fi (255.255.255.255)", variable=self.mode_var, value="lan"
        ).pack(anchor="w", pady=2)

        self.error_lbl = ctk.CTkLabel(
            card, text="", text_color=C_BADGE, font=("Segoe UI", 11, "bold"), wraplength=340
        )
        self.error_lbl.pack(pady=(2, 4))

        ctk.CTkButton(
            card,
            text="Bắt đầu trò chuyện",
            height=40,
            corner_radius=8,
            fg_color=C_ACCENT,
            hover_color=C_ACCENT_HOVER,
            font=("Segoe UI", 13, "bold"),
            command=self.submit,
        ).pack(fill="x", padx=28, pady=(4, 18))

        self.bind("<Return>", lambda e: self.submit())

    def submit(self):
        name = self.name_entry.get().strip()
        port_str = self.port_entry.get().strip()
        if not name or "|" in name:
            self.error_lbl.configure(text="Vui lòng nhập tên hợp lệ (không chứa dấu |).")
            return
        if not port_str.isdigit() or not (1024 <= int(port_str) <= 65535):
            self.error_lbl.configure(text="Port phải là số từ 1024 đến 65535.")
            return

        port = int(port_str)
        try:
            server_sock = create_tcp_server(port)
        except OSError:
            self.error_lbl.configure(
                text=f"Cổng {port} đã có người sử dụng! Hãy chọn cổng khác (vd: {port + 1})."
            )
            return

        bcast = "127.255.255.255" if self.mode_var.get() == "local" else "255.255.255.255"
        self.result = (name, port, bcast, server_sock)
        self.destroy()


class LanChatGUI(ctk.CTk):
    def __init__(self, name, tcp_port, broadcast_ip, server_sock):
        super().__init__()
        self.name = name
        self.tcp_port = tcp_port
        self.broadcast_ip = broadcast_ip
        self.server_sock = server_sock
        self.local_ips = get_local_ips()
        self.status = "online"
        self.running = True

        self.lock = threading.Lock()
        self.peers = {}
        self.unread = {}
        self.last_preview = {}
        self.chat_history = {}
        self.chat_sockets = {}
        self.activity_logs = []
        self.current_partner = None
        self.current_tab = "chat"
        self.search_query = ""
        self._last_peer_snapshot = None
        self._toast_after_id = None
        self._emoji_visible = False
        self._last_dup_warn = 0.0

        os.makedirs(DOWNLOAD_DIR, exist_ok=True)

        ctk.set_appearance_mode("dark")
        self.title(f"LAN Chat — {self.name} (Port {self.tcp_port})")
        self.geometry("1100x680")
        self.minsize(860, 560)
        self.configure(fg_color=C_MAIN)
        self.protocol("WM_DELETE_WINDOW", self.on_close)

        self._build_ui()
        self.log_activity(f"Đã đăng nhập với tên '{self.name}' (TCP:{self.tcp_port}, UDP:{UDP_PORT})")

        threading.Thread(target=self.udp_broadcaster, daemon=True).start()
        threading.Thread(target=self.udp_listener, daemon=True).start()
        threading.Thread(target=self.tcp_acceptor, daemon=True).start()

        self.after(500, self.refresh_peer_list_ui)

    def safe_after(self, fn):
        """Đẩy callback lên UI thread an toàn, tránh TclError khi app đang đóng."""
        if not self.running:
            return
        try:
            self.after(0, fn)
        except Exception:
            pass

    def _build_ui(self):
        self.grid_columnconfigure(0, weight=0)
        self.grid_columnconfigure(1, weight=0)
        self.grid_columnconfigure(2, weight=1)
        self.grid_rowconfigure(0, weight=1)

        self.rail = ctk.CTkFrame(self, width=68, corner_radius=0, fg_color=C_RAIL)
        self.rail.grid(row=0, column=0, sticky="nsew")
        self.rail.grid_propagate(False)

        logo = ctk.CTkButton(
            self.rail,
            text="LC",
            width=46,
            height=46,
            corner_radius=16,
            fg_color=C_ACCENT,
            hover_color=C_ACCENT_HOVER,
            font=("Segoe UI", 16, "bold"),
            command=lambda: self.switch_main_tab("chat"),
        )
        logo.pack(pady=(14, 10))

        ctk.CTkFrame(self.rail, height=2, width=32, fg_color="#35363C").pack(pady=4)

        self.nav_chat_btn = ctk.CTkButton(
            self.rail,
            text="💬",
            width=46,
            height=46,
            corner_radius=14,
            fg_color=C_ACTIVE,
            hover_color=C_HOVER,
            font=("Segoe UI", 20),
            command=lambda: self.switch_main_tab("chat"),
        )
        self.nav_chat_btn.pack(pady=6)

        self.nav_act_btn = ctk.CTkButton(
            self.rail,
            text="🔔",
            width=46,
            height=46,
            corner_radius=14,
            fg_color="transparent",
            hover_color=C_HOVER,
            font=("Segoe UI", 20),
            command=lambda: self.switch_main_tab("activity"),
        )
        self.nav_act_btn.pack(pady=6)

        ctk.CTkButton(
            self.rail,
            text="📁",
            width=46,
            height=46,
            corner_radius=14,
            fg_color="transparent",
            hover_color=C_HOVER,
            font=("Segoe UI", 20),
            command=lambda: open_path(DOWNLOAD_DIR),
        ).pack(side="bottom", pady=14)

        self.sidebar = ctk.CTkFrame(self, width=275, corner_radius=0, fg_color=C_SIDEBAR)
        self.sidebar.grid(row=0, column=1, sticky="nsew")
        self.sidebar.grid_propagate(False)
        self.sidebar.grid_rowconfigure(2, weight=1)
        self.sidebar.grid_columnconfigure(0, weight=1)

        search_wrap = ctk.CTkFrame(self.sidebar, height=54, corner_radius=0, fg_color=C_SIDEBAR)
        search_wrap.grid(row=0, column=0, sticky="ew")
        search_wrap.grid_propagate(False)

        self.search_entry = ctk.CTkEntry(
            search_wrap,
            placeholder_text="🔍 Tìm người dùng...",
            height=34,
            corner_radius=8,
            fg_color=C_RAIL,
            border_width=0,
            text_color=C_TEXT,
            font=("Segoe UI", 12),
        )
        self.search_entry.pack(fill="x", padx=12, pady=10)
        self.search_entry.bind("<KeyRelease>", self.on_search_change)

        self.peer_count_lbl = ctk.CTkLabel(
            self.sidebar,
            text="TRỰC TUYẾN — 0",
            font=("Segoe UI", 11, "bold"),
            text_color=C_TEXT_SUB,
        )
        self.peer_count_lbl.grid(row=1, column=0, padx=14, pady=(4, 4), sticky="w")

        self.peer_list_frame = ctk.CTkScrollableFrame(
            self.sidebar, fg_color="transparent", scrollbar_button_color=C_RAIL
        )
        self.peer_list_frame.grid(row=2, column=0, padx=6, pady=2, sticky="nsew")
        self.peer_list_frame.grid_columnconfigure(0, weight=1)

        profile = ctk.CTkFrame(self.sidebar, height=64, corner_radius=0, fg_color=C_CARD)
        profile.grid(row=3, column=0, sticky="ew")
        profile.grid_propagate(False)

        my_avatar = ctk.CTkFrame(
            profile, width=36, height=36, corner_radius=18, fg_color=avatar_color_for(self.name)
        )
        my_avatar.place(x=12, y=14)
        my_avatar.pack_propagate(False)
        ctk.CTkLabel(
            my_avatar, text=self.name[0].upper(), font=("Segoe UI", 14, "bold"), text_color="#FFFFFF"
        ).place(relx=0.5, rely=0.5, anchor="center")

        self.my_status_dot = ctk.CTkLabel(
            profile, text="●", font=("Segoe UI", 13), text_color=STATUS_COLORS["online"], fg_color="transparent"
        )
        self.my_status_dot.place(x=38, y=34)

        ctk.CTkLabel(
            profile, text=self.name, font=("Segoe UI", 13, "bold"), text_color=C_TEXT
        ).place(x=56, y=11)
        ctk.CTkLabel(
            profile, text=f"TCP :{self.tcp_port}", font=("Segoe UI", 10), text_color=C_TEXT_SUB
        ).place(x=56, y=32)

        self.status_menu = ctk.CTkOptionMenu(
            profile,
            values=["online", "away", "busy", "sleep", "offline"],
            command=self.change_status,
            width=92,
            height=26,
            fg_color=C_INPUT,
            button_color=C_ACTIVE,
            text_color=C_TEXT,
            font=("Segoe UI", 11),
        )
        self.status_menu.set("online")
        self.status_menu.place(x=172, y=19)

        self.main_area = ctk.CTkFrame(self, corner_radius=0, fg_color=C_MAIN)
        self.main_area.grid(row=0, column=2, sticky="nsew")
        self.main_area.grid_rowconfigure(1, weight=1)
        self.main_area.grid_columnconfigure(0, weight=1)

        self.topbar = ctk.CTkFrame(self.main_area, height=54, corner_radius=0, fg_color=C_MAIN)
        self.topbar.grid(row=0, column=0, sticky="ew")
        self.topbar.grid_propagate(False)

        self.partner_avatar_lbl = ctk.CTkLabel(
            self.topbar,
            text="@",
            width=34,
            height=34,
            corner_radius=17,
            fg_color=C_INPUT,
            font=("Segoe UI", 14, "bold"),
            text_color=C_TEXT_SUB,
        )
        self.partner_avatar_lbl.pack(side="left", padx=(16, 10), pady=10)

        title_col = ctk.CTkFrame(self.topbar, fg_color="transparent")
        title_col.pack(side="left", pady=6)

        self.partner_label = ctk.CTkLabel(
            title_col,
            text="Chào mừng đến với LAN Chat",
            font=("Segoe UI", 14, "bold"),
            text_color=C_TEXT,
        )
        self.partner_label.pack(anchor="w")

        self.partner_sub_label = ctk.CTkLabel(
            title_col,
            text="Chọn một người ở danh sách bên trái để nhắn tin hoặc gửi file",
            font=("Segoe UI", 11),
            text_color=C_TEXT_SUB,
        )
        self.partner_sub_label.pack(anchor="w")

        self.leave_btn = ctk.CTkButton(
            self.topbar,
            text="Rời chat",
            width=78,
            height=30,
            corner_radius=6,
            fg_color="#DA373C",
            hover_color="#A1282C",
            font=("Segoe UI", 12, "bold"),
            command=self.leave_chat,
        )

        self.send_file_top_btn = ctk.CTkButton(
            self.topbar,
            text="📎 Gửi file",
            width=86,
            height=30,
            corner_radius=6,
            fg_color=C_INPUT,
            hover_color=C_ACTIVE,
            font=("Segoe UI", 12),
            command=self.pick_and_send_file,
        )

        ctk.CTkFrame(self.topbar, height=1, fg_color=C_BORDER).pack(side="bottom", fill="x")

        self.chat_scroll = ctk.CTkScrollableFrame(
            self.main_area, fg_color=C_MAIN, scrollbar_button_color=C_CARD
        )
        self.chat_scroll.grid(row=1, column=0, padx=10, pady=(6, 4), sticky="nsew")
        self.chat_scroll.grid_columnconfigure(0, weight=1)

        self.activity_box = ctk.CTkTextbox(
            self.main_area,
            fg_color=C_MAIN,
            text_color=C_TEXT,
            font=("Consolas", 12),
            state="disabled",
            border_width=0,
        )

        self.progress_frame = ctk.CTkFrame(self.main_area, fg_color=C_CARD, corner_radius=8)
        self.progress_label = ctk.CTkLabel(
            self.progress_frame, text="", font=("Segoe UI", 12), text_color=C_TEXT
        )
        self.progress_label.pack(side="left", padx=12, pady=6)
        self.progress_bar = ctk.CTkProgressBar(
            self.progress_frame, progress_color=C_ACCENT, height=8
        )
        self.progress_bar.pack(side="left", fill="x", expand=True, padx=(4, 12), pady=6)
        self.progress_bar.set(0)

        self.input_container = ctk.CTkFrame(
            self.main_area, height=52, corner_radius=12, fg_color=C_INPUT
        )
        self.input_container.grid(row=3, column=0, padx=16, pady=(4, 16), sticky="ew")
        self.input_container.grid_columnconfigure(2, weight=1)

        ctk.CTkButton(
            self.input_container,
            text="+",
            width=36,
            height=36,
            corner_radius=18,
            fg_color="#4E5058",
            hover_color="#6D6F78",
            font=("Segoe UI", 18, "bold"),
            command=self.pick_and_send_file,
        ).grid(row=0, column=0, padx=(8, 4), pady=8)

        ctk.CTkButton(
            self.input_container,
            text="😊",
            width=36,
            height=36,
            corner_radius=18,
            fg_color="transparent",
            hover_color=C_ACTIVE,
            font=("Segoe UI", 16),
            command=self.toggle_emoji_picker,
        ).grid(row=0, column=1, padx=2, pady=8)

        self.msg_entry = ctk.CTkEntry(
            self.input_container,
            placeholder_text="Nhập tin nhắn và nhấn Enter...",
            fg_color="transparent",
            border_width=0,
            text_color=C_TEXT,
            font=("Segoe UI", 13),
            height=36,
        )
        self.msg_entry.grid(row=0, column=2, padx=6, pady=8, sticky="ew")
        self.msg_entry.bind("<Return>", lambda e: self.on_send_click())

        ctk.CTkButton(
            self.input_container,
            text="Gửi ➤",
            width=78,
            height=36,
            corner_radius=9,
            fg_color=C_ACCENT,
            hover_color=C_ACCENT_HOVER,
            font=("Segoe UI", 13, "bold"),
            command=self.on_send_click,
        ).grid(row=0, column=3, padx=(4, 8), pady=8)

        self.emoji_popup = ctk.CTkFrame(
            self.main_area, fg_color=C_CARD, corner_radius=10, border_width=1, border_color=C_ACTIVE
        )
        for idx, em in enumerate(EMOJIS):
            r, c = divmod(idx, 6)
            ctk.CTkButton(
                self.emoji_popup,
                text=em,
                width=36,
                height=36,
                fg_color="transparent",
                hover_color=C_HOVER,
                font=("Segoe UI", 16),
                command=lambda e=em: self.insert_emoji(e),
            ).grid(row=r, column=c, padx=3, pady=3)

        self.toast_frame = ctk.CTkFrame(
            self.main_area, fg_color=C_CARD, corner_radius=10, border_width=1, border_color=C_ACCENT
        )
        self.toast_label = ctk.CTkLabel(
            self.toast_frame, text="", font=("Segoe UI", 12, "bold"), text_color=C_TEXT
        )
        self.toast_label.pack(padx=14, pady=8)

        self.show_welcome_placeholder()

    def show_welcome_placeholder(self):
        for w in self.chat_scroll.winfo_children():
            w.destroy()
        box = ctk.CTkFrame(self.chat_scroll, fg_color=C_SIDEBAR, corner_radius=14)
        box.pack(pady=80, padx=40)
        ctk.CTkLabel(
            box, text="👋 Sẵn sàng kết nối mạng LAN!", font=("Segoe UI", 18, "bold"), text_color=C_TEXT
        ).pack(padx=32, pady=(24, 6))
        ctk.CTkLabel(
            box,
            text="Chương trình đang phát tín hiệu UDP mỗi 3 giây.\nKhi bạn bè xuất hiện ở cột bên trái, bấm vào tên để bắt đầu chat & gửi file.",
            font=("Segoe UI", 13),
            text_color=C_TEXT_SUB,
            justify="center",
        ).pack(padx=32, pady=(0, 24))

    def show_toast(self, message, border_color=C_ACCENT):
        self.toast_frame.configure(border_color=border_color)
        self.toast_label.configure(text=message)
        self.toast_frame.place(relx=0.98, y=64, anchor="ne")
        self.toast_frame.lift()
        if self._toast_after_id:
            self.after_cancel(self._toast_after_id)
        self._toast_after_id = self.after(4000, self.toast_frame.place_forget)

    def log_activity(self, text):
        ts = datetime.now().strftime("%H:%M:%S")
        line = f"[{ts}] {text}"
        self.activity_logs.append(line)
        self.activity_box.configure(state="normal")
        self.activity_box.insert("end", line + "\n")
        self.activity_box.see("end")
        self.activity_box.configure(state="disabled")

    def switch_main_tab(self, tab):
        self.current_tab = tab
        if tab == "chat":
            self.nav_chat_btn.configure(fg_color=C_ACTIVE)
            self.nav_act_btn.configure(fg_color="transparent")
            self.activity_box.grid_forget()
            self.chat_scroll.grid(row=1, column=0, padx=10, pady=(6, 4), sticky="nsew")
            self.input_container.grid(row=3, column=0, padx=16, pady=(4, 16), sticky="ew")
            if self.current_partner:
                self.update_topbar_for_partner(self.current_partner)
            else:
                self.partner_avatar_lbl.configure(text="@", fg_color=C_INPUT, text_color=C_TEXT_SUB)
                self.partner_label.configure(text="Chào mừng đến với LAN Chat")
                self.partner_sub_label.configure(text="Chọn một người ở danh sách bên trái để nhắn tin")
        else:
            self.nav_chat_btn.configure(fg_color="transparent")
            self.nav_act_btn.configure(fg_color=C_ACTIVE)
            self.chat_scroll.grid_forget()
            self.input_container.grid_forget()
            self.leave_btn.pack_forget()
            self.send_file_top_btn.pack_forget()
            self.activity_box.grid(row=1, column=0, rowspan=3, padx=16, pady=12, sticky="nsew")
            self.partner_avatar_lbl.configure(text="🔔", fg_color=C_ACCENT, text_color="#FFFFFF")
            self.partner_label.configure(text="Nhật ký hoạt động (Activity Log)")
            self.partner_sub_label.configure(text="Theo dõi tất cả sự kiện Online, Offline, Đổi trạng thái & Truyền file")

    def toggle_emoji_picker(self):
        if self._emoji_visible:
            self.emoji_popup.place_forget()
            self._emoji_visible = False
        else:
            self.emoji_popup.place(x=54, rely=1.0, y=-78, anchor="sw")
            self.emoji_popup.lift()
            self._emoji_visible = True

    def insert_emoji(self, emoji):
        self.msg_entry.insert("end", emoji)
        self.msg_entry.focus()
        self.emoji_popup.place_forget()
        self._emoji_visible = False

    def on_search_change(self, _event=None):
        self.search_query = self.search_entry.get().strip().lower()
        self._last_peer_snapshot = None
        self.refresh_peer_list_ui(schedule_next=False)

    def append_bubble_widget(self, entry):
        kind = entry["kind"]
        ts = entry["time"]

        if kind == "sys":
            pill = ctk.CTkFrame(self.chat_scroll, fg_color=C_SIDEBAR, corner_radius=12)
            pill.pack(pady=6)
            ctk.CTkLabel(
                pill, text=f"{entry['text']}  •  {ts}", font=("Segoe UI", 11), text_color=C_TEXT_SUB
            ).pack(padx=14, pady=4)
        else:
            is_me = entry["sender"] == self.name
            row = ctk.CTkFrame(self.chat_scroll, fg_color="transparent")
            row.pack(fill="x", padx=8, pady=4)

            bubble_bg = C_BUBBLE_ME if is_me else C_BUBBLE_PEER
            side = "right" if is_me else "left"

            if not is_me:
                av = ctk.CTkLabel(
                    row,
                    text=entry["sender"][0].upper(),
                    width=30,
                    height=30,
                    corner_radius=15,
                    fg_color=avatar_color_for(entry["sender"]),
                    text_color="#FFFFFF",
                    font=("Segoe UI", 12, "bold"),
                )
                av.pack(side="left", anchor="n", padx=(2, 8), pady=2)

            bubble = ctk.CTkFrame(row, fg_color=bubble_bg, corner_radius=14)
            bubble.pack(side=side, padx=4)

            if kind == "msg":
                ctk.CTkLabel(
                    bubble,
                    text=entry["text"],
                    font=("Segoe UI", 13),
                    text_color="#FFFFFF" if is_me else C_TEXT,
                    wraplength=430,
                    justify="left",
                ).pack(anchor="w", padx=12, pady=(8, 2))
            elif kind == "file":
                file_row = ctk.CTkFrame(bubble, fg_color="#000000" if not is_me else "#4752C4", corner_radius=10)
                file_row.pack(padx=8, pady=(8, 4), fill="x")
                ctk.CTkLabel(
                    file_row,
                    text=f"📄 {entry['text']}\n     {format_bytes(entry.get('size', 0))}",
                    font=("Segoe UI", 12, "bold"),
                    text_color="#FFFFFF",
                    justify="left",
                ).pack(side="left", padx=10, pady=8)

                target_path = entry.get("path", "")
                if target_path and os.path.exists(target_path):
                    ctk.CTkButton(
                        file_row,
                        text="Mở",
                        width=50,
                        height=26,
                        corner_radius=6,
                        fg_color=C_CARD,
                        hover_color=C_ACTIVE,
                        font=("Segoe UI", 11, "bold"),
                        command=lambda p=target_path: open_path(p),
                    ).pack(side="right", padx=(6, 10), pady=8)

            ctk.CTkLabel(
                bubble,
                text=ts,
                font=("Segoe UI", 10),
                text_color="#D9DCFF" if is_me else C_TEXT_SUB,
            ).pack(anchor="e" if is_me else "w", padx=12, pady=(0, 6))

        self.chat_scroll.update_idletasks()
        self.chat_scroll._parent_canvas.yview_moveto(1.0)

    def add_chat_entry(self, partner, kind, sender, text, path="", size=0):
        entry = {
            "kind": kind,
            "sender": sender,
            "text": text,
            "time": datetime.now().strftime("%H:%M"),
            "path": path,
            "size": size,
        }
        with self.lock:
            self.chat_history.setdefault(partner, []).append(entry)
            if kind in ("msg", "file"):
                self.last_preview[partner] = f"📄 {text}" if kind == "file" else text
            should_render = (self.current_partner == partner and self.current_tab == "chat")

        if should_render:
            self.append_bubble_widget(entry)

    def render_full_chat(self, partner):
        for w in self.chat_scroll.winfo_children():
            w.destroy()
        with self.lock:
            entries = list(self.chat_history.get(partner, []))
        if not entries:
            pill = ctk.CTkFrame(self.chat_scroll, fg_color=C_SIDEBAR, corner_radius=12)
            pill.pack(pady=30)
            ctk.CTkLabel(
                pill,
                text=f"Đây là điểm khởi đầu cuộc trò chuyện với {partner}",
                font=("Segoe UI", 12),
                text_color=C_TEXT_SUB,
            ).pack(padx=18, pady=8)
            return
        for entry in entries:
            self.append_bubble_widget(entry)

    def refresh_peer_list_ui(self, schedule_next=True):
        if not self.running:
            return

        with self.lock:
            filtered = [
                (k, dict(v))
                for k, v in sorted(self.peers.items())
                if not self.search_query or self.search_query in k.lower() or self.search_query in v["ip"]
            ]
            snapshot = (
                tuple(
                    (
                        k,
                        v["status"],
                        v["ip"],
                        v["port"],
                        len(self.unread.get(k, [])),
                        self.last_preview.get(k, ""),
                    )
                    for k, v in filtered
                ),
                self.current_partner,
                len(self.peers),
            )

        # Chỉ render lại khi dữ liệu thay đổi để tránh nháy UI
        if snapshot != self._last_peer_snapshot:
            self._last_peer_snapshot = snapshot
            self.peer_count_lbl.configure(text=f"TRỰC TUYẾN — {len(self.peers)}")

            for widget in self.peer_list_frame.winfo_children():
                widget.destroy()

            if not filtered:
                msg = "Không tìm thấy kết quả" if self.search_query else "Đang quét mạng LAN..."
                ctk.CTkLabel(
                    self.peer_list_frame, text=msg, font=("Segoe UI", 12), text_color=C_TEXT_SUB
                ).grid(row=0, column=0, pady=24)
            else:
                for idx, (p_name, info) in enumerate(filtered):
                    unread_cnt = len(self.unread.get(p_name, []))
                    preview = self.last_preview.get(p_name, f"{info['ip']}:{info['port']}")
                    is_active = p_name == self.current_partner
                    self._create_peer_card(idx, p_name, info, unread_cnt, preview, is_active)

        if schedule_next:
            self.after(600, self.refresh_peer_list_ui)

    def _create_peer_card(self, row_idx, p_name, info, unread_cnt, preview, is_active):
        card = ctk.CTkFrame(
            self.peer_list_frame,
            height=58,
            corner_radius=8,
            fg_color=C_ACTIVE if is_active else "transparent",
        )
        card.grid(row=row_idx, column=0, pady=2, sticky="ew")
        card.grid_propagate(False)

        av = ctk.CTkFrame(card, width=38, height=38, corner_radius=19, fg_color=avatar_color_for(p_name))
        av.place(x=10, y=10)
        av.pack_propagate(False)
        av_lbl = ctk.CTkLabel(av, text=p_name[0].upper(), font=("Segoe UI", 14, "bold"), text_color="#FFFFFF")
        av_lbl.place(relx=0.5, rely=0.5, anchor="center")

        dot = ctk.CTkLabel(
            card,
            text="●",
            font=("Segoe UI", 13),
            text_color=STATUS_COLORS.get(info["status"], "#80848E"),
            fg_color="transparent",
        )
        dot.place(x=37, y=31)

        name_lbl = ctk.CTkLabel(
            card,
            text=p_name,
            font=("Segoe UI", 13, "bold"),
            text_color="#FFFFFF" if (is_active or unread_cnt > 0) else C_TEXT,
        )
        name_lbl.place(x=58, y=9)

        short_prev = (preview[:22] + "…") if len(preview) > 22 else preview
        sub_lbl = ctk.CTkLabel(
            card,
            text=f"{info['status']} • {short_prev}",
            font=("Segoe UI", 11),
            text_color="#FFFFFF" if unread_cnt > 0 else C_TEXT_SUB,
        )
        sub_lbl.place(x=58, y=31)

        if unread_cnt > 0:
            badge = ctk.CTkLabel(
                card,
                text=str(unread_cnt if unread_cnt < 100 else "99+"),
                width=22,
                height=22,
                corner_radius=11,
                fg_color=C_BADGE,
                text_color="#FFFFFF",
                font=("Segoe UI", 10, "bold"),
            )
            badge.place(relx=0.95, rely=0.5, anchor="e")

        def on_click(_e=None, name=p_name):
            self.select_partner(name)

        def on_enter(_e=None):
            if p_name != self.current_partner:
                card.configure(fg_color=C_HOVER)

        def on_leave(_e=None):
            if p_name != self.current_partner:
                card.configure(fg_color="transparent")

        for w in (card, av, av_lbl, dot, name_lbl, sub_lbl):
            w.bind("<Button-1>", on_click)
            w.bind("<Enter>", on_enter)
            w.bind("<Leave>", on_leave)

    def update_topbar_for_partner(self, partner):
        with self.lock:
            info = self.peers.get(partner)
        self.partner_avatar_lbl.configure(
            text=partner[0].upper(), fg_color=avatar_color_for(partner), text_color="#FFFFFF"
        )
        self.partner_label.configure(text=partner)
        if info:
            self.partner_sub_label.configure(
                text=f"● {info['status']}  •  {info['ip']}:{info['port']}",
                text_color=STATUS_COLORS.get(info["status"], C_TEXT_SUB),
            )
        else:
            self.partner_sub_label.configure(text="● offline", text_color=STATUS_COLORS["offline"])
        self.leave_btn.pack(side="right", padx=(6, 16), pady=12)
        self.send_file_top_btn.pack(side="right", padx=4, pady=12)

    def select_partner(self, target_name):
        if self.current_tab != "chat":
            self.switch_main_tab("chat")

        # Kết nối TCP ở luồng nền để không làm đơ UI nếu peer vừa mất mạng
        threading.Thread(target=self.get_or_connect_chat, args=(target_name,), daemon=True).start()

        with self.lock:
            self.current_partner = target_name
            unread_msgs = self.unread.pop(target_name, [])
            for m in unread_msgs:
                self.chat_history.setdefault(target_name, []).append(
                    {"kind": "msg", "sender": target_name, "text": m, "time": datetime.now().strftime("%H:%M")}
                )

        self.update_topbar_for_partner(target_name)
        self.render_full_chat(target_name)
        self._last_peer_snapshot = None
        self.refresh_peer_list_ui(schedule_next=False)

    def leave_chat(self):
        with self.lock:
            if not self.current_partner:
                return
            partner = self.current_partner
            self.current_partner = None
            sock = self.chat_sockets.pop(partner, None)
        if sock:
            try:
                sock.sendall(f"BYE|{self.name}|".encode("utf-8"))
                sock.close()
            except Exception:
                pass
        self.leave_btn.pack_forget()
        self.send_file_top_btn.pack_forget()
        self.partner_avatar_lbl.configure(text="@", fg_color=C_INPUT, text_color=C_TEXT_SUB)
        self.partner_label.configure(text="Chào mừng đến với LAN Chat")
        self.partner_sub_label.configure(
            text="Chọn một người ở danh sách bên trái để nhắn tin hoặc gửi file", text_color=C_TEXT_SUB
        )
        self.show_welcome_placeholder()
        self._last_peer_snapshot = None
        self.refresh_peer_list_ui(schedule_next=False)

    def change_status(self, new_status):
        old = self.status
        self.status = new_status
        self.my_status_dot.configure(text_color=STATUS_COLORS.get(new_status, "#80848E"))
        self.log_activity(f"Bạn đã đổi trạng thái: {old} → {new_status}")
        if new_status == "offline":
            self.send_udp_goodbye()

    def recv_until(self, sock, delimiter=b"|"):
        data = bytearray()
        while True:
            chunk = sock.recv(1)
            if not chunk:
                return None
            if chunk == delimiter:
                return data.decode("utf-8", errors="replace")
            data.extend(chunk)

    def recv_exact(self, sock, num_bytes):
        data = bytearray()
        while len(data) < num_bytes:
            chunk = sock.recv(min(BUFFER_SIZE, num_bytes - len(data)))
            if not chunk:
                return None
            data.extend(chunk)
        return bytes(data)

    def send_udp_goodbye(self):
        try:
            s = socket.socket(socket.AF_INET, socket.SOCK_DGRAM)
            s.setsockopt(socket.SOL_SOCKET, socket.SO_BROADCAST, 1)
            s.sendto(f"GOODBYE|{self.name}".encode("utf-8"), (self.broadcast_ip, UDP_PORT))
            s.close()
        except Exception:
            pass

    def udp_broadcaster(self):
        sock = socket.socket(socket.AF_INET, socket.SOCK_DGRAM)
        sock.setsockopt(socket.SOL_SOCKET, socket.SO_BROADCAST, 1)
        while self.running:
            if self.status != "offline":
                msg = f"HELLO|{self.name}|{self.tcp_port}|{self.status}"
                try:
                    sock.sendto(msg.encode("utf-8"), (self.broadcast_ip, UDP_PORT))
                except Exception:
                    pass
            time.sleep(BROADCAST_INTERVAL)
        sock.close()

    def handle_peer_departed(self, p_name, reason):
        with self.lock:
            if p_name not in self.peers:
                return
            del self.peers[p_name]
            sock = self.chat_sockets.pop(p_name, None)
            is_cur = self.current_partner == p_name
        if sock:
            try:
                sock.close()
            except Exception:
                pass

        msg = f"{p_name} đã rời khỏi mạng ({reason})"
        self.safe_after(lambda m=msg: self.log_activity(m))
        self.safe_after(lambda m=msg: self.show_toast(f"🔴 {m}", border_color=C_BADGE))
        self.safe_after(lambda n=p_name, r=reason: self.add_chat_entry(n, "sys", "SYSTEM", f"{n} đã offline ({r})"))
        if is_cur:
            self.safe_after(lambda n=p_name: self.update_topbar_for_partner(n))

    def udp_listener(self):
        sock = socket.socket(socket.AF_INET, socket.SOCK_DGRAM)
        sock.setsockopt(socket.SOL_SOCKET, socket.SO_REUSEADDR, 1)
        if hasattr(socket, "SO_REUSEPORT"):
            try:
                sock.setsockopt(socket.SOL_SOCKET, socket.SO_REUSEPORT, 1)
            except OSError:
                pass
        sock.bind(("", UDP_PORT))
        sock.settimeout(1.0)

        while self.running:
            try:
                data, addr = sock.recvfrom(1024)
                parts = data.decode("utf-8", errors="replace").split("|")

                if len(parts) == 4 and parts[0] == "HELLO":
                    _, peer_name, peer_port, peer_status = parts
                    if peer_name == self.name:
                        if int(peer_port) != self.tcp_port or addr[0] not in self.local_ips:
                            now_t = time.time()
                            if now_t - self._last_dup_warn > 10:
                                self._last_dup_warn = now_t
                                warn = f"⚠️ Cảnh báo: Có người khác đang dùng trùng tên '{self.name}' ({addr[0]}:{peer_port})!"
                                self.safe_after(lambda w=warn: self.show_toast(w, border_color=STATUS_COLORS["away"]))
                                self.safe_after(lambda w=warn: self.log_activity(w))
                        continue

                    with self.lock:
                        prev = self.peers.get(peer_name)
                        is_new = prev is None
                        status_changed = (not is_new) and (prev["status"] != peer_status)
                        self.peers[peer_name] = {
                            "ip": addr[0],
                            "port": int(peer_port),
                            "status": peer_status,
                            "last_seen": time.time(),
                        }
                        is_cur = self.current_partner == peer_name

                    if is_new:
                        msg = f"{peer_name} ({addr[0]}:{peer_port}) đã online"
                        self.safe_after(lambda m=msg: self.log_activity(m))
                        self.safe_after(lambda m=msg: self.show_toast(f"🟢 {m}", border_color=STATUS_COLORS["online"]))
                        if is_cur:
                            self.safe_after(lambda n=peer_name: self.add_chat_entry(n, "sys", "SYSTEM", f"{n} đã online trở lại"))
                            self.safe_after(lambda n=peer_name: self.update_topbar_for_partner(n))
                    elif status_changed:
                        msg = f"{peer_name} đổi trạng thái thành {peer_status}"
                        self.safe_after(lambda m=msg: self.log_activity(m))
                        if is_cur:
                            self.safe_after(lambda n=peer_name: self.update_topbar_for_partner(n))

                elif len(parts) == 2 and parts[0] == "GOODBYE":
                    peer_name = parts[1]
                    if peer_name != self.name:
                        self.handle_peer_departed(peer_name, "đã thoát")

            except socket.timeout:
                pass
            except Exception:
                pass

            now = time.time()
            with self.lock:
                timed_out = [
                    p_name for p_name, info in self.peers.items()
                    if now - info["last_seen"] > PEER_TIMEOUT
                ]
            for p_name in timed_out:
                self.handle_peer_departed(p_name, "mất tín hiệu")

        sock.close()

    def tcp_acceptor(self):
        while self.running:
            try:
                conn, addr = self.server_sock.accept()
                threading.Thread(target=self.tcp_receiver, args=(conn, addr), daemon=True).start()
            except socket.timeout:
                continue
            except Exception:
                break
        try:
            self.server_sock.close()
        except Exception:
            pass

    def tcp_receiver(self, conn, addr):
        peer_name = None
        try:
            while self.running:
                msg_type = self.recv_until(conn, b"|")
                if msg_type is None:
                    break

                if msg_type == "MSG":
                    sender = self.recv_until(conn, b"|")
                    length_str = self.recv_until(conn, b"|")
                    if sender is None or length_str is None:
                        break
                    peer_name = sender
                    payload = self.recv_exact(conn, int(length_str))
                    if payload is None:
                        break
                    text = payload.decode("utf-8", errors="replace")

                    with self.lock:
                        is_active_chat = (self.current_partner == sender and self.current_tab == "chat")
                        if not is_active_chat:
                            self.unread.setdefault(sender, []).append(text)
                            self.last_preview[sender] = text
                            cnt = len(self.unread[sender])

                    if is_active_chat:
                        self.safe_after(lambda s=sender, t=text: self.add_chat_entry(s, "msg", s, t))
                    else:
                        self.safe_after(
                            lambda s=sender, c=cnt: self.show_toast(
                                f"💬 Tin nhắn mới từ {s} ({c} chưa đọc)", border_color=C_ACCENT
                            )
                        )

                elif msg_type == "FILE":
                    sender = self.recv_until(conn, b"|")
                    filename = self.recv_until(conn, b"|")
                    size_str = self.recv_until(conn, b"|")
                    if sender is None or filename is None or size_str is None:
                        break

                    file_size = int(size_str)
                    safe_name = os.path.basename(filename)
                    save_path = unique_save_path(DOWNLOAD_DIR, safe_name)

                    self.safe_after(lambda s=sender, fn=safe_name: self.log_activity(f"Đang nhận file '{fn}' từ {s}..."))
                    self.safe_after(lambda: self.progress_frame.grid(row=2, column=0, padx=16, pady=4, sticky="ew"))
                    self.safe_after(lambda fn=safe_name: self.progress_label.configure(text=f"Đang nhận {fn} (0%)"))

                    received = 0
                    last_pct = -1
                    try:
                        with open(save_path, "wb") as f:
                            while received < file_size:
                                chunk = conn.recv(min(BUFFER_SIZE, file_size - received))
                                if not chunk:
                                    raise ConnectionError("Mất kết nối giữa chừng")
                                f.write(chunk)
                                received += len(chunk)
                                ratio = received / file_size if file_size > 0 else 1.0
                                pct = int(ratio * 100)
                                if pct != last_pct:
                                    last_pct = pct
                                    self.safe_after(lambda r=ratio, p=pct, fn=safe_name: (
                                        self.progress_bar.set(r),
                                        self.progress_label.configure(text=f"Đang nhận {fn} ({p}%)"),
                                    ))

                        self.safe_after(lambda s=sender, fn=safe_name: self.log_activity(f"Đã nhận file '{fn}' từ {s}"))
                        self.safe_after(
                            lambda s=sender, fn=safe_name, p=save_path, sz=file_size: self.add_chat_entry(
                                s, "file", s, fn, path=p, size=sz
                            )
                        )
                        self.safe_after(
                            lambda s=sender, fn=safe_name: self.show_toast(
                                f"📥 Nhận file '{fn}' từ {s}", border_color=STATUS_COLORS["online"]
                            )
                        )
                    except Exception as e:
                        if os.path.exists(save_path):
                            os.remove(save_path)
                        self.safe_after(
                            lambda s=sender, err=e: self.add_chat_entry(
                                s, "sys", "SYSTEM", f"Lỗi nhận file: {err}"
                            )
                        )
                        break
                    finally:
                        self.safe_after(lambda: self.progress_frame.grid_forget())

                elif msg_type == "BYE":
                    sender = self.recv_until(conn, b"|")
                    if sender:
                        self.safe_after(lambda s=sender: self.log_activity(f"{s} đã đóng cuộc trò chuyện"))
                        self.safe_after(lambda s=sender: self.add_chat_entry(s, "sys", "SYSTEM", f"{s} đã rời cuộc trò chuyện"))
                        self.safe_after(lambda s=sender: self.show_toast(f"👋 {s} đã rời cuộc trò chuyện", border_color=STATUS_COLORS["away"]))
                    break
        except Exception:
            pass
        finally:
            conn.close()
            if peer_name:
                with self.lock:
                    if self.chat_sockets.get(peer_name) == conn:
                        del self.chat_sockets[peer_name]

    def get_or_connect_chat(self, target_name):
        with self.lock:
            if target_name in self.chat_sockets:
                return self.chat_sockets[target_name]
            if target_name not in self.peers:
                return None
            ip = self.peers[target_name]["ip"]
            port = self.peers[target_name]["port"]

        try:
            sock = socket.socket(socket.AF_INET, socket.SOCK_STREAM)
            sock.settimeout(5.0)
            sock.connect((ip, port))
            sock.settimeout(None)
            with self.lock:
                self.chat_sockets[target_name] = sock
            return sock
        except Exception:
            return None

    def on_send_click(self):
        text = self.msg_entry.get().strip()
        if not text:
            return
        self.msg_entry.delete(0, "end")

        partner = self.current_partner
        if not partner:
            self.show_toast("⚠️ Hãy chọn một người bên trái trước khi nhắn!", border_color=STATUS_COLORS["away"])
            return

        sock = self.get_or_connect_chat(partner)
        if not sock:
            self.add_chat_entry(partner, "sys", "SYSTEM", f"Không thể gửi: {partner} đang offline.")
            return

        data = text.encode("utf-8")
        packet = f"MSG|{self.name}|{len(data)}|".encode("utf-8") + data
        try:
            sock.sendall(packet)
            self.add_chat_entry(partner, "msg", self.name, text)
        except Exception as e:
            self.add_chat_entry(partner, "sys", "SYSTEM", f"Gửi thất bại: {e}")
            sock.close()
            with self.lock:
                self.chat_sockets.pop(partner, None)

    def pick_and_send_file(self):
        if not self.current_partner:
            self.show_toast("⚠️ Hãy chọn người nhận ở danh sách bên trái!", border_color=STATUS_COLORS["away"])
            return
        filepath = filedialog.askopenfilename()
        if not filepath:
            return
        threading.Thread(
            target=self.send_file_worker, args=(self.current_partner, filepath), daemon=True
        ).start()

    def send_file_worker(self, target_name, filepath):
        with self.lock:
            if target_name not in self.peers:
                self.safe_after(lambda: self.show_toast(f"⚠️ {target_name} đã offline!", border_color=C_BADGE))
                return
            ip = self.peers[target_name]["ip"]
            port = self.peers[target_name]["port"]

        filename = os.path.basename(filepath)
        file_size = os.path.getsize(filepath)

        self.safe_after(lambda: self.progress_frame.grid(row=2, column=0, padx=16, pady=4, sticky="ew"))
        self.safe_after(lambda fn=filename: self.progress_label.configure(text=f"Đang gửi {fn} (0%)"))

        try:
            sock = socket.socket(socket.AF_INET, socket.SOCK_STREAM)
            sock.connect((ip, port))
            header = f"FILE|{self.name}|{filename}|{file_size}|".encode("utf-8")
            sock.sendall(header)

            sent = 0
            last_pct = -1
            with open(filepath, "rb") as f:
                while sent < file_size:
                    chunk = f.read(BUFFER_SIZE)
                    if not chunk:
                        break
                    sock.sendall(chunk)
                    sent += len(chunk)
                    ratio = sent / file_size if file_size > 0 else 1.0
                    pct = int(ratio * 100)
                    if pct != last_pct:
                        last_pct = pct
                        self.safe_after(lambda r=ratio, p=pct, fn=filename: (
                            self.progress_bar.set(r),
                            self.progress_label.configure(text=f"Đang gửi {fn} ({p}%)"),
                        ))

            sock.close()
            self.safe_after(lambda fn=filename: self.log_activity(f"Đã gửi file '{fn}' tới {target_name}"))
            self.safe_after(
                lambda t=target_name, fn=filename, fp=filepath, sz=file_size: self.add_chat_entry(
                    t, "file", self.name, fn, path=fp, size=sz
                )
            )
        except Exception as e:
            self.safe_after(
                lambda t=target_name, err=e: self.add_chat_entry(t, "sys", "SYSTEM", f"Lỗi gửi file: {err}")
            )
        finally:
            self.safe_after(lambda: self.progress_frame.grid_forget())

    def on_close(self):
        self.running = False
        self.send_udp_goodbye()
        try:
            self.server_sock.close()
        except Exception:
            pass
        with self.lock:
            for s in self.chat_sockets.values():
                try:
                    s.sendall(f"BYE|{self.name}|".encode("utf-8"))
                    s.close()
                except Exception:
                    pass
        self.destroy()


if __name__ == "__main__":
    parser = argparse.ArgumentParser(description="LAN Chat GUI")
    parser.add_argument("--name", help="Your display name")
    parser.add_argument("--port", type=int, default=5000, help="TCP port")
    parser.add_argument("--broadcast", default="255.255.255.255", help="Broadcast IP")
    args = parser.parse_args()

    if not args.name:
        login = LoginDialog()
        login.mainloop()
        if not login.result:
            raise SystemExit(0)
        user_name, user_port, user_bcast, tcp_srv = login.result
    else:
        try:
            tcp_srv = create_tcp_server(args.port)
        except OSError:
            print(f"[!] LỖI: Cổng TCP {args.port} đang được sử dụng! Hãy chọn cổng khác (--port).")
            raise SystemExit(1)
        user_name, user_port, user_bcast = args.name, args.port, args.broadcast

    app = LanChatGUI(user_name, user_port, user_bcast, tcp_srv)
    app.mainloop()
