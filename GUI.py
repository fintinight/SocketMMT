"""Giao diện tin nhắn trực tiếp cho ứng dụng LAN Chat."""
import argparse
from collections import Counter
from datetime import datetime, timedelta
from functools import lru_cache, partial
from hashlib import blake2b
from ipaddress import IPv4Address
from pathlib import Path
from queue import Empty, Queue
import re
import socket
import sys
from tempfile import NamedTemporaryFile
from threading import Thread, get_ident
from time import monotonic

from PySide6.QtCore import QPoint, QRect, QRectF, QSize, Qt, QTimer, QUrl
from PySide6.QtGui import (
    QColor, QDesktopServices, QFont, QFontMetrics, QIcon, QKeySequence,
    QPainter, QPen, QPixmap, QShortcut, QTextLayout, QTextOption,
)
from PySide6.QtSvg import QSvgRenderer
from PySide6.QtWidgets import (
    QAbstractItemView, QApplication, QDialog, QFileDialog, QFrame, QHBoxLayout,
    QLabel, QLineEdit, QListWidget, QListWidgetItem, QMainWindow, QMenu,
    QMessageBox, QPlainTextEdit, QPushButton, QScrollArea, QSizePolicy,
    QStackedWidget, QStyle, QStyledItemDelegate, QVBoxLayout, QWidget,
)

from chat import ChatNode
from discovery import Peer
from protocol import valid_name

SHOW_DECORATIVE = True
C = dict(
    rail="#1e1f22", sidebar="#2b2d31", chat="#313338", composer="#383a40",
    field="#1e1f22", userpanel="#232428", panel="#232428", card="#1e1f22",
    hover_side="#35373c", selected_side="#404249", hover_msg="#2e3035",
    header_border="#26272b", divider="#3f4147", text="#dbdee1", strong="#f2f3f5",
    muted="#949ba4", faint="#6d6f78", icon="#b5bac1", blurple="#5865f2",
    blurple_hover="#4752c4", green="#23a55a", yellow="#f0b232", red="#f23f43",
    offline="#80848e", scroll_thumb="#1a1b1e", scroll_track="#2b2d31",
    pop="#111214", white="#ffffff", link="#79bdff",
    avatars=("#5865f2", "#eb459e", "#23a55a", "#f0b232", "#ed4245", "#747f8d"),
)

QSS = """
QWidget {color:%(text)s; font-size:16px;}
QMainWindow,QDialog,#chat,#header {background:%(chat)s;}
QLabel {background:transparent;}
#rail {background:%(rail)s;} #sidebar,QListWidget {background:%(sidebar)s;}
#userpanel,#profile {background:%(panel)s;border-radius:8px;}
#composer {background:%(composer)s;border-radius:8px;}
#card,#welcomeCard {background:%(sidebar)s;border-radius:8px;}
#divider,#headerLine {background:%(divider)s;} #headerLine {background:%(header_border)s;}
#marker {background:%(strong)s;border-radius:2px;}
QLabel[role="muted"] {font-size:14px;color:%(muted)s;}
QLabel[role="caption"] {font-size:12px;color:%(muted)s;}
QLabel[role="section"] {font-size:12px;color:%(muted)s;font-weight:700;}
QLabel[role="strong"] {font-weight:600;color:%(strong)s;}
QLabel[role="name"] {font-size:32px;font-weight:700;color:%(strong)s;}
QLabel[role="title"] {font-size:24px;font-weight:700;color:%(strong)s;}
QLabel[role="profileName"] {font-size:20px;font-weight:700;color:%(strong)s;}
QLabel[role="error"] {color:%(red)s;font-size:13px;}
#badge {background:%(red)s;color:%(white)s;border:4px solid %(rail)s;border-radius:12px;
font-size:12px;font-weight:bold;padding:0 3px;}
QLineEdit {background:%(field)s;border:1px solid transparent;border-radius:4px;padding:0 8px;
selection-background-color:%(blurple)s;placeholder-text-color:%(faint)s;}
QLineEdit:focus {border-color:%(blurple)s;} QLineEdit:disabled {color:%(faint)s;}
#entry,#entry:focus {background:transparent;border:0;padding:0;}
#search {font-size:14px;}
QPushButton,QToolButton {background:transparent;border:1px solid transparent;border-radius:4px;
color:%(icon)s;padding:3px 6px;}
QPushButton:hover,QToolButton:hover {background:%(hover_side)s;color:%(strong)s;}
QPushButton:pressed,QToolButton:pressed,QPushButton:checked {background:%(selected_side)s;color:%(strong)s;}
QPushButton:focus,QToolButton:focus {border:1px solid %(blurple)s;}
QPushButton:disabled,QToolButton:disabled {color:%(faint)s;background:transparent;}
QPushButton[role="primary"],#home {background:%(blurple)s;color:%(white)s;font-weight:600;}
QPushButton[role="primary"]:hover,#home:hover {background:%(blurple_hover)s;}
QPushButton[role="primary"]:pressed {background:%(selected_side)s;}
QPushButton[role="primary"]:disabled {background:%(hover_side)s;color:%(faint)s;}
QPushButton[role="rail"] {background:%(chat)s;border-radius:24px;}
QPushButton[role="rail"]:hover,QPushButton[role="rail"]:pressed,#home {border-radius:16px;}
QPushButton[role="rail"]:hover {background:%(blurple_hover)s;}
#link {color:%(link)s;font-size:14px;}
QPushButton[role="nav"] {text-align:left;padding:5px 10px;font-weight:500;color:%(muted)s;}
QPushButton[role="nav"]:hover {color:%(strong)s;}
QListWidget,QScrollArea {border:0;outline:0;} QScrollArea>QWidget>QWidget {background:%(chat)s;}
#message:hover {background:%(hover_msg)s;}
QScrollBar:vertical {width:8px;background:%(scroll_track)s;}
QScrollBar::handle:vertical {background:%(scroll_thumb)s;border-radius:4px;min-height:24px;}
QScrollBar::add-line:vertical,QScrollBar::sub-line:vertical {height:0;}
QScrollBar::add-page:vertical,QScrollBar::sub-page:vertical {background:transparent;}
QToolTip,QMenu {background:%(pop)s;color:%(strong)s;border:0;border-radius:4px;padding:4px;}
QMenu::item {padding:6px 12px;} QMenu::item:selected {background:%(blurple)s;color:%(white)s;}
QMenu::item:disabled {color:%(muted)s;}
QFileDialog,QMessageBox,QAbstractItemView,QHeaderView::section,QTreeView,QListView {
background:%(panel)s;color:%(text)s;selection-background-color:%(blurple)s;selection-color:%(white)s;}
QListWidget#peers {background:%(sidebar)s;}
""" % C

# Original outline artwork on a 24-unit grid.
GLYPHS = {
    "bell": "M5 17h14l-2-3V9a5 5 0 0 0-10 0v5z M10 20q2 2 4 0",
    "plus": "M12 5v14 M5 12h14",
    "folder": "M3 7V5h7l2 2h9v12H3z M3 10h18",
    "settings": "M9 3h6l.5 2.5 2 .9 2.1-.7 2 3.5-1.8 1.8v2l1.8 1.8-2 3.5-2.2-.7-2 .9L15 21H9l-.5-2.5-2-.9-2.1.7-2-3.5L4.2 13v-2L2.4 9.2l2-3.5 2.1.7 2-.9z M15.5 12a3.5 3.5 0 1 1-7 0 3.5 3.5 0 1 1 7 0",
    "search": "M16 10a6 6 0 1 1-12 0 6 6 0 1 1 12 0 M15 15l6 6",
    "emoji": "M21 12a9 9 0 1 1-18 0 9 9 0 1 1 18 0 M8 14q4 5 8 0 M8 9h.2 M15.8 9h.2",
    "close": "M6 6l12 12 M18 6 6 18",
    "more": "M4 12h1 M11.5 12h1 M19 12h1", "down": "M5 9l7 7 7-7",
    "profile": "M3 4h18v16H3z M14 4v16", "pin": "M8 3h8l-1 6 3 4v1H6v-1l3-4z M12 14v7",
    "video": "M3 6h12v12H3z M15 10l6-3v10l-6-3z",
    "phone": "M5 3l4 1 1 5-2 1q2 4 6 6l2-3 4 2 1 4q-1 4-7 1Q4 15 3 7q-1-2 2-4z",
    "gift": "M3 9h18v4H3z M5 13v8h14v-8 M12 9v12 M12 9Q4 9 6 5q3-4 6 4q3-8 6-4 2 4-6 4",
    "friends": "M15 8a3.5 3.5 0 1 1-7 0 3.5 3.5 0 1 1 7 0 M4 21v-3q0-5 7-5t7 5v3 M17 5q5 1 3 6 M19 14q3 1 3 5",
    "mail": "M3 5h18v14H3z M3 6l9 7 9-7",
    "shop": "M4 10l2-6h12l2 6q-2 3-4 0-2 3-4 0-2 3-4 0-2 3-4 0z M5 12v8h14v-8 M10 20v-5h4v5",
    "flag": "M5 21V4q4-3 8 0t7 0v9q-4 3-8 0t-7 0",
}
STATUS = {"online": "Trực tuyến", "away": "Tạm vắng", "offline": "Ngoại tuyến"}
USER = Qt.ItemDataRole.UserRole
PLAIN = Qt.TextFormat.PlainText
CENTER = Qt.AlignmentFlag.AlignCenter


def layout(widget, kind=QVBoxLayout, margins=(0, 0, 0, 0), spacing=0):
    box = kind(widget)
    box.setContentsMargins(*margins)
    box.setSpacing(spacing)
    return box


def surface(name):
    w = QFrame()
    w.setObjectName(name)
    return w


def label(value="", role=""):
    w = QLabel(value)
    w.setTextFormat(PLAIN)
    w.setProperty("role", role)
    w.setMinimumWidth(0)
    return w


def button(title, action=None, role=""):
    b = QPushButton(title)
    b.setProperty("role", role)
    b.setCursor(Qt.CursorShape.PointingHandCursor)
    b.setAutoDefault(False)
    if action is not None:
        b.clicked.connect(action)
    return b


@lru_cache(maxsize=192)
def glyph(name, color, size, dpr):
    svg = (f'<svg xmlns="http://www.w3.org/2000/svg" viewBox="0 0 24 24">'
           f'<path d="{GLYPHS[name]}" fill="none" stroke="{color}" stroke-width="2" '
           'stroke-linecap="round" stroke-linejoin="round"/></svg>')
    pix = QPixmap(round(size*dpr), round(size*dpr))
    pix.fill(Qt.GlobalColor.transparent)
    p = QPainter(pix)
    QSvgRenderer(svg.encode()).render(p)
    p.end()
    pix.setDevicePixelRatio(dpr)
    return pix


def icon(widget, name, size=20):
    result = QIcon()
    for mode, color in ((QIcon.Mode.Normal, "icon"), (QIcon.Mode.Active, "strong"),
                        (QIcon.Mode.Disabled, "faint"), (QIcon.Mode.Selected, "white")):
        result.addPixmap(glyph(name, C[color], size, widget.devicePixelRatioF()), mode)
    return result


def tool(name, tip, action=None, size=30, role=""):
    b = button("", action, role)
    b.setToolTip(tip)
    b.setAccessibleName(tip)
    b.setFixedSize(size, size)
    b.setIcon(icon(b, name, 22))
    b.setIconSize(QSize(22, 22))
    return b


def avatar_color(key):
    return C["avatars"][blake2b(key.encode(), digest_size=1).digest()[0] % len(C["avatars"])]


@lru_cache(maxsize=768)
def avatar(key, name, size, dpr, status="", border="sidebar"):
    pix = QPixmap(round(size*dpr), round(size*dpr))
    pix.setDevicePixelRatio(dpr)
    pix.fill(Qt.GlobalColor.transparent)
    painter = QPainter(pix)
    painter.setRenderHint(QPainter.RenderHint.Antialiasing)
    painter.setPen(Qt.PenStyle.NoPen)
    painter.setBrush(QColor(avatar_color(key)))
    painter.drawEllipse(QRectF(0, 0, size, size))
    words = name.split() or ["?"]
    initials = words[0][0] + (words[-1][0] if len(words) > 1 else "")
    font = QFont(QApplication.font())
    font.setPixelSize(round(size*.40))
    font.setBold(True)
    painter.setFont(font)
    painter.setPen(QColor(C["white"]))
    painter.drawText(QRectF(0, 0, size, size), CENTER, initials.upper())
    if status:
        d = max(9, size*.29)
        ring = max(1.5, size*.046)
        circle = QRectF(size-d-ring, size-d-ring, d, d)
        painter.setPen(QPen(QColor(C[border]), ring*2))
        painter.setBrush(QColor(C[{"away":"yellow","online":"green","offline":"offline"}[status]]))
        painter.drawEllipse(circle)
        if status == "offline":
            painter.setPen(Qt.PenStyle.NoPen)
            painter.setBrush(QColor(C[border]))
            painter.drawEllipse(circle.adjusted(d*.25,d*.25,-d*.25,-d*.25))
    painter.end()
    return pix


def endpoint(peer):
    return f"{peer.address}:{peer.port}"


def date_text(d):
    return f"{d.day} tháng {d.month}, {d.year}"


def configure_app(app):
    app.setStyle("Fusion")
    font = QFont()
    font.setFamilies(["gg sans", "Segoe UI", "Noto Sans", "sans-serif"])
    font.setPixelSize(16)
    app.setFont(font)
    app.setStyleSheet(QSS)
    app.setApplicationName("LAN Chat")


def parse_options(args=None):
    parser = argparse.ArgumentParser(description="Tin nhắn trực tiếp trong mạng LAN")
    parser.add_argument("--name", default=socket.gethostname()[:32])
    parser.add_argument("--port", default=5001, type=int)
    parser.add_argument("--udp-port", default=9999, type=int)
    parser.add_argument("--bind", default="0.0.0.0")
    parser.add_argument("--broadcast", default="255.255.255.255")
    parser.add_argument("--downloads", default=Path("downloads"), type=Path)
    return parser.parse_args(args)


class SettingsDialog(QDialog):
    def __init__(self, options, parent=None, readonly=False):
        super().__init__(parent)
        self.setWindowTitle("Cấu hình mạng LAN")
        self.setMinimumWidth(480)
        self.fields = {}
        self.options = options
        self.readonly = readonly
        outer = layout(self, margins=(32, 24, 32, 24), spacing=7)
        for value, role in (("Chào mừng đến với LAN Chat!", "title"),
                            ("Kết nối với mọi người trong mạng LAN của bạn.", "muted")):
            heading = label(value, role)
            heading.setAlignment(CENTER)
            outer.addWidget(heading)
        outer.addSpacing(7)
        for key, title in (("name","TÊN HIỂN THỊ"), ("port","CỔNG TCP"), ("bind","IPV4 MÁY NÀY"),
                           ("broadcast","BROADCAST"), ("udp_port","CỔNG UDP CHUNG"),
                           ("downloads","THƯ MỤC NHẬN FILE")):
            field = QLineEdit(str(getattr(options, key)))
            field.setReadOnly(readonly)
            field.setFixedHeight(40)
            self.fields[key] = field
            outer.addWidget(label(title, "section"))
            outer.addWidget(field)
        self.error = label("", "error")
        self.error.setWordWrap(True)
        outer.addWidget(self.error)
        submit = button("Đóng" if readonly else "Tham gia mạng", self.accept if readonly else self.validate, "primary")
        submit.setFixedHeight(44)
        outer.addWidget(submit)
        submit.setDefault(True)
        if not readonly:
            quick = button("Thử hai phiên trên cùng máy", self.loopback)
            quick.setObjectName("link")
            outer.addWidget(quick)

    def loopback(self):
        self.fields["bind"].setText("127.0.0.1")
        self.fields["broadcast"].setText("127.255.255.255")
        for port in range(5001, 65536):
            try:
                with socket.socket() as probe:
                    probe.bind(("127.0.0.1", port))
            except OSError:
                continue
            self.fields["port"].setText(str(port))
            self.error.clear()
            return
        self.error.setText("Không tìm được cổng TCP trống trên máy này.")

    def validate(self):
        values = {k: w.text().strip() for k, w in self.fields.items()}
        try:
            if not valid_name(values["name"]):
                raise ValueError("Tên hiển thị phải có từ 1 đến 32 ký tự hợp lệ.")
            for key, title in (("port","Cổng TCP"), ("udp_port","Cổng UDP")):
                try:
                    values[key] = int(values[key])
                except ValueError:
                    raise ValueError(f"{title} phải là số nguyên.") from None
                if not 1 <= values[key] <= 65535:
                    raise ValueError(f"{title} phải từ 1 đến 65535.")
            for key, title in (("bind","IPv4 máy này"), ("broadcast","Broadcast")):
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
            self.error.setText(str(exc))
            return False
        except (OSError, RuntimeError):
            self.error.setText("Không thể tạo hoặc ghi vào thư mục nhận file.")
            return False
        self.options = argparse.Namespace(**values)
        self.accept()
        return True


class PeerDelegate(QStyledItemDelegate):
    def paint(self, painter, option, index):
        data = index.data(USER + 1)
        if not data:
            return
        peer, status, unread, duplicate = data
        painter.save()
        painter.setRenderHint(QPainter.RenderHint.Antialiasing)
        r = option.rect.adjusted(3, 1, -3, -1)
        flags = QStyle.StateFlag
        selected = bool(option.state & flags.State_Selected)
        hovered = bool(option.state & (flags.State_MouseOver | flags.State_Sunken))
        bg = "selected_side" if selected else "hover_side" if hovered else "sidebar"
        painter.setPen(Qt.PenStyle.NoPen)
        painter.setBrush(QColor(C[bg]))
        painter.drawRoundedRect(r, 4, 4)
        if option.state & flags.State_HasFocus:
            painter.setPen(QPen(QColor(C["blurple"]), 1))
            painter.setBrush(Qt.BrushStyle.NoBrush)
            painter.drawRoundedRect(r.adjusted(1,1,-1,-1), 4, 4)
        x, y = r.x()+8, r.center().y()-16
        painter.drawPixmap(x, y, avatar(peer.id, peer.name, 32, painter.device().devicePixelRatioF(), status, bg))
        x += 42
        width = max(10, r.right()-x-(44 if unread else 7))
        sub = endpoint(peer) if status == "online" else STATUS[status]
        if duplicate and status != "online":
            sub += " · " + endpoint(peer)
        for value, px, bold, top, color in (
            (peer.name, 16, bool(unread), y-2, "strong" if unread else "text"),
            (sub, 12, False, y+17, "muted"),
        ):
            font = QFont(option.font)
            font.setPixelSize(px)
            font.setBold(bold)
            painter.setFont(font)
            painter.setPen(QColor(C[color]))
            painter.drawText(QRect(x, top, width, px+5), Qt.AlignmentFlag.AlignVCenter,
                             QFontMetrics(font).elidedText(value, Qt.TextElideMode.ElideRight, width))
        if unread:
            box = QRect(r.right()-38, r.center().y()-9, 32, 18)
            painter.setPen(Qt.PenStyle.NoPen)
            painter.setBrush(QColor(C["red"]))
            painter.drawRoundedRect(box, 9, 9)
            font.setBold(True)
            painter.setFont(font)
            painter.setPen(QColor(C["white"]))
            painter.drawText(box, CENTER, "99+" if unread > 99 else str(unread))
        painter.restore()


class MessageBody(QLabel):
    """One plain-text layout drives both wrapping and height calculation."""
    def __init__(self, text):
        super().__init__(text)
        self.setTextFormat(PLAIN)
        self.setWordWrap(True)
        self.setMinimumWidth(0)
        policy = QSizePolicy(QSizePolicy.Policy.Ignored, QSizePolicy.Policy.Preferred)
        policy.setHeightForWidth(True)
        self.setSizePolicy(policy)
        self._cache_key = None
        self._layout = None
        self._height = 0

    def measure(self, width):
        key = max(1, width), self.font().key()
        if self._cache_key != key:
            lines = QTextLayout(self.text(), self.font())
            option = QTextOption()
            option.setWrapMode(QTextOption.WrapMode.WrapAtWordBoundaryOrAnywhere)
            lines.setTextOption(option)
            lines.beginLayout()
            height = 0
            while True:
                line = lines.createLine()
                if not line.isValid():
                    break
                line.setLineWidth(key[0])
                line.setPosition(QPoint(0, height))
                height += max(22, int(line.height()+.99))
            lines.endLayout()
            self._cache_key, self._layout, self._height = key, lines, height
        return self._height

    def hasHeightForWidth(self):
        return True

    def heightForWidth(self, width):
        return self.measure(width)

    def minimumSizeHint(self):
        return QSize(0, 22)

    def sizeHint(self):
        return QSize(80, 22)

    def paintEvent(self, event):
        self.measure(self.width())
        p = QPainter(self)
        p.setPen(QColor(C["text"]))
        self._layout.draw(p, QPoint(0, 0))
        p.end()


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


def start_node(opts, events):
    # Separate chat output when supported. Older backend versions multiplex it into emit.
    from inspect import signature
    extra = {"chat_emit": lambda text: None} if "chat_emit" in signature(ChatNode).parameters else {}
    def emit(text):
        events.put(("network", get_ident(), text))
    node = ChatNode(opts.name, opts.port, opts.udp_port, opts.bind, opts.broadcast,
                    opts.downloads, emit, **extra)
    try:
        node.start()
    except Exception:
        node.close()
        raise
    return node


class ChatWindow(QMainWindow):
    def __init__(self, options):
        super().__init__()
        self.options = options
        self.node = self.selected = self.pending = None
        self.busy = self.starting = self.closing = self.closed = self.polling = False
        self.close_queued = False
        self.events, self.jobs = Queue(), Queue()
        self.known: dict[str, Peer] = {}
        self.live, self.last_seen, self.first_seen = {}, {}, {}
        self.drafts, self.positions, self.stamps = {}, {}, {}
        self.items, self.unread, self.read_offsets, self.observed_unread = {}, {}, {}, {}
        self.transfer_threads, self.sent_files, self.activities = {}, {}, {}
        self.status = "online"
        self.prefer_profile = None
        self.wide = True
        self.render_id = None
        self.rendered = 0
        self.bubbles = []
        self.last_sender = self.last_time = None
        self.pin_end = True
        self.restore_pos = None
        self.notice = None
        self.wave_box = self.wave_button = None
        self.friends_dialog = None
        self.setAcceptDrops(True)
        self.setMinimumSize(900, 600)
        self.resize(1280, 780)
        self.setWindowTitle(f"LAN Chat — {options.name} (Port {options.port})")
        base = surface("chat")
        self.setCentralWidget(base)
        row = layout(base, QHBoxLayout)
        self.build_rail(row)
        self.build_sidebar(row)
        middle = surface("chat")
        row.addWidget(middle, 1)
        column = layout(middle)
        self.build_header(column)
        self.build_history(column)
        self.build_composer(column)
        self.build_profile(row)
        self.log = QPlainTextEdit(self)
        self.log.setReadOnly(True)
        self.log.setMaximumBlockCount(1000)
        self.log.hide()
        self.escape = QShortcut(QKeySequence("Escape"), self)
        self.escape.activated.connect(self.search.clear)
        self.jump = QShortcut(QKeySequence("Ctrl+K"), self)
        self.jump.activated.connect(self.search.setFocus)
        self.worker = Thread(target=run_jobs, args=(self.jobs, self.events), daemon=True)
        self.worker.start()
        self.timer = QTimer(self)
        self.timer.setInterval(120)
        self.timer.timeout.connect(self._poll)
        self.timer.start()
        self.sync_header()
        self.update_self()

    def build_rail(self, parent):
        rail = surface("rail")
        rail.setFixedWidth(72)
        parent.addWidget(rail)
        col = layout(rail, margins=(12,12,12,12), spacing=8)
        home = button("LC", self.home)
        home.setObjectName("home")
        home.setToolTip("Tin nhắn trực tiếp")
        home.setFixedSize(48,48)
        col.addWidget(home)
        marker = surface("marker")
        marker.setParent(rail)
        marker.setGeometry(0,16,4,40)
        self.bell = tool("bell","Thông báo",self.notifications,48,"rail")
        col.addWidget(self.bell)
        self.badge = label("", "strong")
        self.badge.setObjectName("badge")
        self.badge.setParent(rail)
        self.badge.setAlignment(CENTER)
        self.badge.setAttribute(Qt.WidgetAttribute.WA_TransparentForMouseEvents)
        self.badge.hide()
        col.addStretch()
        self.network_btn = tool("plus","Kết nối mạng",self.settings,48,"rail")
        col.addWidget(self.network_btn)
        col.addWidget(tool("folder","Mở thư mục nhận file",self.open_folder,48,"rail"))

    def build_sidebar(self, parent):
        side = surface("sidebar")
        side.setFixedWidth(300)
        parent.addWidget(side)
        col = layout(side, margins=(8,8,8,8), spacing=8)
        self.search = QLineEdit()
        self.search.setObjectName("search")
        self.search.setFixedHeight(30)
        self.search.setPlaceholderText("Tìm hoặc bắt đầu cuộc trò chuyện")
        self.search.addAction(icon(self.search, "search", 16), QLineEdit.ActionPosition.LeadingPosition)
        self.clear_search = self.search.addAction(icon(self.search,"close",14), QLineEdit.ActionPosition.TrailingPosition)
        self.clear_search.setText("Xóa tìm kiếm")
        self.clear_search.triggered.connect(self.search.clear)
        self.clear_search.setVisible(False)
        self.search.textChanged.connect(self._refresh_peers)
        col.addWidget(self.search)
        col.addSpacing(12)
        friends = button("  Bạn bè",self.friends,"nav")
        friends.setIcon(icon(friends,"friends",24))
        friends.setFixedHeight(40)
        col.addWidget(friends)
        if SHOW_DECORATIVE:
            for title, symbol in (("Yêu cầu tin nhắn","mail"),("Cửa hàng","shop"),("Nhiệm Vụ","flag")):
                link = button("  "+title,role="nav")
                link.setIcon(icon(link,symbol,24))
                link.setFixedHeight(40)
                link.setToolTip("Không có trong LAN Chat")
                col.addWidget(link)
        col.addSpacing(6)
        title = label("Tin nhắn trực tiếp","muted")
        col.addWidget(title)
        self.peers = QListWidget()
        self.peers.setObjectName("peers")
        self.peers.setItemDelegate(PeerDelegate(self.peers))
        self.peers.setMouseTracking(True)
        self.peers.setUniformItemSizes(True)
        self.peers.setVerticalScrollMode(QAbstractItemView.ScrollMode.ScrollPerPixel)
        self.peers.viewport().setCursor(Qt.CursorShape.PointingHandCursor)
        self.peers.setContextMenuPolicy(Qt.ContextMenuPolicy.CustomContextMenu)
        self.peers.customContextMenuRequested.connect(self.peer_menu)
        self.peers.itemClicked.connect(self._choose_peer)
        self.peers.itemActivated.connect(self._choose_peer)
        col.addWidget(self.peers,1)
        panel = surface("userpanel")
        panel.setFixedHeight(58)
        strip = layout(panel,QHBoxLayout,(8,3,6,3),4)
        self.self_pic = button("",self.status_menu)
        self.self_pic.setFixedSize(42,42)
        self.self_pic.setIconSize(QSize(36,36))
        strip.addWidget(self.self_pic)
        self.identity = button("",self.status_menu)
        self.identity.setToolTip("Đổi trạng thái")
        strip.addWidget(self.identity,1)
        strip.addWidget(tool("down","Đổi trạng thái",self.status_menu,24))
        strip.addWidget(tool("settings","Cấu hình mạng LAN",self.settings))
        col.addWidget(panel)

    def build_header(self, col):
        head = surface("header")
        head.setFixedHeight(44)
        row = layout(head,QHBoxLayout,(12,0,8,0),6)
        self.head_pic, self.head_name = label(), label("Tin nhắn trực tiếp","strong")
        self.subtitle = label("", "muted")
        self.subtitle.setSizePolicy(QSizePolicy.Policy.Ignored,QSizePolicy.Policy.Preferred)
        for w in (self.head_pic,self.head_name,self.subtitle):
            row.addWidget(w, 1 if w is self.subtitle else 0)
        self.head_name.setMaximumWidth(160)
        self.decorations = []
        if SHOW_DECORATIVE:
            for name, tip in (("phone","Gọi thoại"),("video","Gọi video"),("pin","Ghim")):
                b = tool(name, tip+" · Chưa hỗ trợ", size=28)
                row.addWidget(b)
                self.decorations.append(b)
        self.leave_btn = button("Rời chat",self.leave)
        row.addWidget(self.leave_btn)
        self.profile_btn = tool("profile","Hiện hoặc ẩn hồ sơ",self.toggle_profile)
        self.profile_btn.setCheckable(True)
        row.addWidget(self.profile_btn)
        col.addWidget(head)
        line = surface("headerLine")
        line.setFixedHeight(1)
        col.addWidget(line)

    def build_history(self, col):
        self.pages = QStackedWidget()
        col.addWidget(self.pages,1)
        welcome = QWidget()
        center = layout(welcome, margins=(16,16,16,16))
        card = surface("welcomeCard")
        card.setMaximumWidth(510)
        content = layout(card,margins=(24,24,24,24),spacing=10)
        for value, role in (("Sẵn sàng kết nối mạng LAN!","title"),
                            ("Chọn một người ở danh sách bên trái để nhắn tin hoặc gửi file.","muted")):
            w = label(value,role)
            w.setWordWrap(True)
            w.setAlignment(CENTER)
            content.addWidget(w)
        center.addWidget(card,0,CENTER)
        self.pages.addWidget(welcome)
        self.scroll = QScrollArea()
        self.scroll.setWidgetResizable(True)
        self.scroll.setHorizontalScrollBarPolicy(Qt.ScrollBarPolicy.ScrollBarAlwaysOff)
        self.timeline = QWidget()
        self.lines = layout(self.timeline,margins=(0,16,0,10))
        self.lines.setAlignment(Qt.AlignmentFlag.AlignTop)
        self.scroll.setWidget(self.timeline)
        self.scroll.verticalScrollBar().rangeChanged.connect(self.scroll_range)
        self.pages.addWidget(self.scroll)

    def build_composer(self, col):
        wrap = QWidget()
        shell = layout(wrap,margins=(16,6,16,16))
        box = surface("composer")
        box.setFixedHeight(48)
        row = layout(box,QHBoxLayout,(8,0,8,0),6)
        self.upload = tool("plus","Tải lên một tệp",self.file_menu)
        row.addWidget(self.upload)
        self.entry = QLineEdit()
        self.entry.setObjectName("entry")
        self.entry.returnPressed.connect(self.send)
        self.entry.textChanged.connect(self.edit_draft)
        row.addWidget(self.entry,1)
        self.counter = label("","error")
        self.counter.hide()
        row.addWidget(self.counter)
        if SHOW_DECORATIVE:
            row.addWidget(tool("gift","Quà tặng · Chưa hỗ trợ"))
        self.emoji = tool("emoji","Chèn biểu tượng cảm xúc",self.emoji_menu)
        row.addWidget(self.emoji)
        shell.addWidget(box)
        col.addWidget(wrap)

    def build_profile(self, parent):
        self.profile = surface("profile")
        self.profile.setFixedWidth(272)
        self.profile_wrap = QWidget()
        inset = layout(self.profile_wrap,margins=(0,8,8,8))
        inset.addWidget(self.profile)
        parent.addWidget(self.profile_wrap)
        box = layout(self.profile,margins=(12,8,12,12),spacing=8)
        self.banner = QFrame()
        self.banner.setFixedHeight(100)
        self.banner.setAutoFillBackground(True)
        box.addWidget(self.banner)
        self.more = tool("more","Tùy chọn cuộc trò chuyện",self.profile_menu)
        self.more.setParent(self.banner)
        self.more.move(211,4)
        self.profile_pic = label()
        self.profile_pic.setParent(self.profile)
        self.profile_pic.move(24,64)
        self.profile_pic.setFixedSize(80,80)
        box.addSpacing(34)
        self.profile_name = label("","profileName")
        self.profile_name.setWordWrap(True)
        self.profile_detail = label("","muted")
        self.chips = label("","section")
        self.net_size = label("","caption")
        self.since = label("","muted")
        for widget in (self.profile_name,self.profile_detail,self.chips,self.net_size,
                       label("Xuất hiện từ","section"),self.since):
            box.addWidget(widget)
        self.activity = surface("card")
        ac = layout(self.activity,margins=(10,10,10,10),spacing=4)
        ac.addWidget(label("Hoạt động","section"))
        self.activity_text = label("","muted")
        self.activity_text.setWordWrap(True)
        ac.addWidget(self.activity_text)
        box.addWidget(self.activity)
        box.addWidget(button("Mở thư mục nhận file", self.open_folder))
        box.addStretch()
        box.addWidget(button("Xem hồ sơ đầy đủ",self.show_profile))
        self.profile_pic.raise_()


    def settings(self):
        if self.busy or self.closing:
            return
        dialog = SettingsDialog(self.options,self,readonly=self.node is not None)
        if dialog.exec() == QDialog.DialogCode.Accepted and self.node is None and not self.closing:
            self.options = dialog.options
            self._submit("start",partial(start_node,self.options,self.events))

    def home(self):
        self.search.clear()
        self.search.setFocus()

    def friends(self):
        if self.friends_dialog is not None:
            self.friends_dialog.raise_()
            return
        dialog = QDialog(self)
        self.friends_dialog = dialog
        dialog.setWindowTitle("Bạn bè trong mạng LAN")
        dialog.resize(460,440)
        box = layout(dialog,margins=(18,18,18,18),spacing=10)
        box.addWidget(label("Bạn bè","title"))
        search = QLineEdit()
        search.setPlaceholderText("Tìm theo tên hoặc IP:cổng")
        search.setMinimumHeight(34)
        box.addWidget(search)
        tabs = QWidget()
        row = layout(tabs,QHBoxLayout,spacing=6)
        online, all_peers = button("Trực tuyến"), button("Tất cả")
        for tab in (online,all_peers):
            tab.setCheckable(True)
            tab.setAutoExclusive(True)
            row.addWidget(tab)
        online.setChecked(True)
        box.addWidget(tabs)
        listing = QListWidget()
        box.addWidget(listing,1)
        empty = label("Chưa tìm thấy người dùng.","muted")
        box.addWidget(empty)
        snapshot = None

        def refresh():
            nonlocal snapshot
            source = self.live if online.isChecked() else self.known
            query = search.text().casefold().strip()
            rows = [(p.id,f"{p.name} · {endpoint(p)} · {STATUS[self.live[p.id].status if p.id in self.live else 'offline']}")
                    for p in sorted(source.values(),key=lambda p:p.name.casefold())
                    if query in (p.name+" "+endpoint(p)).casefold()]
            if rows == snapshot:
                return
            snapshot = rows
            listing.clear()
            for key,title in rows:
                item = QListWidgetItem(title,listing)
                item.setData(USER,key)
            empty.setVisible(not rows)

        def choose(item):
            dialog.accept()
            self.select_peer(self.known[item.data(USER)])

        listing.itemClicked.connect(choose)
        listing.itemActivated.connect(choose)
        search.textChanged.connect(refresh)
        online.toggled.connect(refresh)
        timer = QTimer(dialog)
        timer.timeout.connect(refresh)
        timer.start(600)
        refresh()
        dialog.exec()
        self.friends_dialog = None
        dialog.deleteLater()

    def update_self(self):
        name = self.node.name if self.node else self.options.name
        self.identity.setText(f"{name}\n{STATUS[self.status] if self.node else 'Chưa kết nối'}")
        self.self_pic.setIcon(QIcon(avatar("local:"+name,name,36,self.devicePixelRatioF(),
                                          self.status if self.node else "offline","userpanel")))
        self.self_pic.setToolTip("Đổi trạng thái")
        self.network_btn.setToolTip("Xem cấu hình mạng" if self.node else "Kết nối mạng")
        self.network_btn.setAccessibleName(self.network_btn.toolTip())

    def _submit(self, kind, action, context=None):
        if self.closing or self.busy:
            return False
        self.busy = True
        self.starting = kind == "start"
        self.jobs.put((kind,action,context))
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
                elif not self.closing and event[0] in ("network","log"):
                    self.handle_log(event[-1], event[1] if event[0] == "network" else None)
            if not self.closing:
                self._refresh_peers()
                self._show_history()
                self.sync_header()
            elif not self.busy and not self.close_queued:
                self.queue_close()
        finally:
            self.polling = False

    def finish(self, kind, context, result, error):
        self.busy = self.starting = False
        if kind == "close":
            self.closed = True
            self.timer.stop()
            self.close()
            return
        if kind == "start" and not error:
            self.node = result
            self.setWindowTitle(f"LAN Chat — {result.name} (Port {result.port})")
            self.update_self()
        if self.closing:
            return
        if kind == "select":
            self.pending = None
            if not error:
                self.activate_peer(context)
            self.highlight()
        elif kind == "send" and not error and context:
            key, value = context
            if self.drafts.get(key) == value:
                self.drafts[key] = ""
                if self.selected and self.selected.id == key:
                    self.entry.clear()
        elif kind == "status" and not error:
            self.status = context
            self.update_self()
        elif kind == "file" and error:
            self.activities[context] = "Không gửi được tệp."
        self.sync_header()
        if kind in ("select","send","wave") and self.entry.isEnabled():
            self.entry.setFocus()
        if error:
            self.problem(self.error_text(kind,error))

    @staticmethod
    def error_text(kind, error):
        if isinstance(error, FileNotFoundError):
            return "Không tìm thấy tệp đã chọn."
        if kind == "start":
            return "Không thể tham gia mạng. Hãy kiểm tra IPv4 máy này và xem cổng TCP hoặc UDP có đang được sử dụng không."
        if kind == "select":
            return "Không kết nối được với người này. Hãy kiểm tra họ còn trực tuyến rồi chọn lại."
        if kind == "send" and isinstance(error, ValueError):
            return "Chưa gửi được tin. Hãy kiểm tra nội dung và chọn lại người nhận."
        return {"send":"Gửi tin thất bại. Bản nháp đã được giữ lại.",
                "file":"Không thể gửi tệp. Hãy kiểm tra đường dẫn và kết nối.",
                "leave":"Cuộc trò chuyện đã ngắt kết nối.",
                "status":"Không thể đổi trạng thái."}.get(kind,"Thao tác chưa hoàn tất.")

    def problem(self, message, title="LAN Chat"):
        if self.closing:
            return
        if self.notice:
            self.notice.close()
        self.notice = QMessageBox(QMessageBox.Icon.Information,title,message,parent=self)
        self.notice.setTextFormat(PLAIN)
        self.notice.addButton("Đóng",QMessageBox.ButtonRole.AcceptRole)
        self.notice.setAttribute(Qt.WidgetAttribute.WA_DeleteOnClose)
        self.notice.finished.connect(self.notice_finished)
        self.notice.open()

    def notice_finished(self):
        self.notice = None

    def _refresh_peers(self, *_):
        self.clear_search.setVisible(bool(self.search.text()))
        if not self.node:
            return
        now = monotonic()
        live = {p.id:p for p in self.node.discovery.peers()}
        self.live = live
        state = self.node.view_state()
        self.known.update(live)
        for key in live:
            self.first_seen.setdefault(key,datetime.now())
            self.last_seen[key] = now
        raw = state["unread"]
        for key,count in raw.items():
            if count > self.observed_unread.get(key,0):
                size = len(self.node.view_state(key)["history"])
                stamps = self.stamps.setdefault(key,[])
                stamps.extend([datetime.now()]*max(0,size-len(stamps)))
        self.observed_unread = dict(raw)
        self.read_offsets = {k:min(v,raw[k]) for k,v in self.read_offsets.items() if raw.get(k)}
        self.unread = {k:n-self.read_offsets.get(k,0) for k,n in raw.items() if n > self.read_offsets.get(k,0)}
        query = self.search.text().strip().casefold()
        visible = [p for p in self.known.values()
                   if (p.id in live or p.id in state["connected"] or self.unread.get(p.id)
                       or (self.selected and p.id == self.selected.id)
                       or now-self.last_seen.get(p.id,now) < 90)
                   and (query in p.name.casefold() or query in endpoint(p))]
        visible.sort(key=lambda p:(p.name.casefold(),p.address,p.port,p.id))
        wanted = {p.id for p in visible}
        for key in self.items.keys()-wanted:
            self.peers.takeItem(self.peers.row(self.items.pop(key)))
        names = Counter(p.name for p in visible)
        for row, peer in enumerate(visible):
            item = self.items.get(peer.id)
            if item is None:
                item = QListWidgetItem()
                item.setSizeHint(QSize(0,42))
                item.setData(USER,peer.id)
                self.peers.insertItem(row,item)
                self.items[peer.id] = item
            elif self.peers.row(item) != row:
                self.peers.insertItem(row,self.peers.takeItem(self.peers.row(item)))
            status = live[peer.id].status if peer.id in live else "offline"
            data = (peer,status,self.unread.get(peer.id,0),names[peer.name]>1)
            if item.data(USER+1) != data:
                item.setData(USER+1,data)
                item.setText(peer.name)
                item.setToolTip(f"{peer.name} · {endpoint(peer)} · {STATUS[status]}")
        self.highlight()
        total = sum(self.unread.values())
        self.badge.setText(str(total) if total < 100 else "99+")
        self.badge.adjustSize()
        self.badge.move(68-self.badge.width(),self.bell.y()+29)
        self.badge.setVisible(total > 0)

    def highlight(self):
        item = self.items.get(self.selected.id) if self.selected else None
        if self.peers.currentItem() is not item:
            self.peers.setCurrentItem(item)
        if item is None:
            self.peers.clearSelection()

    def _choose_peer(self, item):
        peer = self.known.get(item.data(USER)) if item else None
        if peer:
            self.select_peer(peer)

    def select_peer(self, peer):
        self.highlight()
        if not self.node or self.busy or self.closing:
            return
        self.pending = peer
        self._submit("select",partial(self.node.open_chat,peer),peer)

    def activate_peer(self, peer):
        if self.selected and self.selected.id != peer.id:
            bar = self.scroll.verticalScrollBar()
            self.positions[self.selected.id] = None if bar.maximum()-bar.value() <= 40 else bar.value()
        self.selected = peer
        self.read_offsets.pop(peer.id,None)
        self.entry.setText(self.drafts.get(peer.id,""))
        self.pages.setCurrentWidget(self.scroll)
        if self.render_id != peer.id:
            self.reset_history(peer)
        self.entry.setFocus()

    def connected(self):
        if not self.selected or not self.node:
            return False
        state = self.node.view_state()
        return state["current"] == self.selected.id and self.selected.id in state["connected"]

    def sync_header(self):
        p = self.pending or self.selected
        connected = self.connected()
        ready = connected and not self.busy and not self.closing
        self.head_pic.setVisible(bool(p))
        self.head_name.setText(p.name if p else "Tin nhắn trực tiếp")
        if p:
            self.head_pic.setPixmap(avatar(p.id,p.name,24,self.devicePixelRatioF()))
        if self.pending:
            text = f"Đang kết nối với {self.pending.name}…"
        elif self.starting:
            text = "Đang tham gia mạng…"
        elif connected:
            text = "Sẵn sàng · "+endpoint(self.selected)
        elif self.selected:
            text = "Đã ngắt kết nối — chọn lại để nhắn"
        else:
            text = ""
        self.subtitle.setText(text)
        self.subtitle.setToolTip(text)
        self.entry.setPlaceholderText(f"Nhắn @{self.selected.name}" if connected else "Chọn một người để nhắn tin")
        for w in (self.leave_btn,self.entry,self.upload,self.emoji):
            w.setEnabled(ready)
        self.network_btn.setEnabled(not self.busy and not self.closing)
        self.profile_btn.setEnabled(bool(self.selected))
        self.update_profile()

    def edit_draft(self, text):
        if self.selected:
            self.drafts[self.selected.id] = text
        self.counter.setText(f"{len(text)}/4096" if len(text)>3500 else "")
        self.counter.setVisible(len(text)>3500)

    def valid_message(self, text):
        return bool(self.node and self.node._valid_text(text))

    def send(self):
        if self.busy or not self.connected():
            return
        text = self.entry.text()
        if not text:
            return
        if not self.valid_message(text):
            self.problem("Tin nhắn phải có từ 1 đến 4096 ký tự trên một dòng và chỉ chứa ký tự được hỗ trợ.")
            return
        self._submit("send",partial(self.node.send_message,text),(self.selected.id,text))

    def wave(self):
        if self.connected() and self.valid_message("👋"):
            self._submit("wave",partial(self.node.send_message,"👋"))

    def leave(self):
        if self.connected() and not self.busy:
            self._submit("leave",self.node.leave)

    def popup(self, anchor, entries):
        menu = QMenu(self)
        menu.setAttribute(Qt.WidgetAttribute.WA_DeleteOnClose)
        for title, action in entries:
            a = menu.addAction(title)
            if action:
                a.triggered.connect(lambda checked=False, callback=action: callback())
            else:
                a.setEnabled(False)
        menu.popup(anchor)

    @staticmethod
    def below(w):
        return w.mapToGlobal(QPoint(0,w.height()))

    def notifications(self):
        entries = []
        for key, n in self.unread.items():
            p = self.known.get(key)
            if p:
                entries.append((f"{p.name} · {endpoint(p)} · {n} tin mới",partial(self.select_peer,p)))
            else:
                entries.append((f"Người dùng đang chờ nhận diện · {n} tin mới",None))
        self.popup(self.below(self.bell), entries or [("Không có tin nhắn mới",None)])

    def status_menu(self):
        if not self.node:
            self.settings()
            return
        self.popup(self.below(self.self_pic),[(STATUS[s],partial(self.set_status,s)) for s in ("online","away")])

    def set_status(self, status):
        self._submit("status",partial(self.node.discovery.set_status,status),status)

    def peer_actions(self, peer):
        return [("Đánh dấu đã đọc",partial(self.mark_read,peer)),
                ("Sao chép IP:cổng",partial(QApplication.clipboard().setText,endpoint(peer))),
                ("Rời chat",self.leave if self.selected and self.selected.id==peer.id and self.connected() else None)]

    def mark_read(self, peer):
        self.read_offsets[peer.id] = self.node.view_state()["unread"].get(peer.id,0)
        self._refresh_peers()

    def peer_menu(self, pos):
        item = self.peers.itemAt(pos)
        if item:
            self.popup(self.peers.viewport().mapToGlobal(pos),self.peer_actions(self.known[item.data(USER)]))

    def profile_menu(self):
        if self.selected:
            self.popup(self.below(self.more),self.peer_actions(self.selected)[1:])

    def file_menu(self):
        self.popup(self.below(self.upload),[("Tải lên một tệp",self.pick_file)])

    def pick_file(self):
        dialog = QFileDialog(self,"Tải lên một tệp")
        dialog.setOption(QFileDialog.Option.DontUseNativeDialog)
        dialog.setFileMode(QFileDialog.FileMode.ExistingFile)
        for role, title in (("LookIn","Thư mục"),("FileName","Tên tệp"),("FileType","Loại tệp"),
                            ("Accept","Tải lên"),("Reject","Hủy")):
            dialog.setLabelText(getattr(QFileDialog.DialogLabel,role),title)
        dialog.setNameFilter("Mọi tệp (*)")
        if dialog.exec() and self.connected():
            self.send_file(Path(dialog.selectedFiles()[0]))

    def send_file(self, path):
        if not self.connected() or self.busy or self.closing:
            return
        key = self.selected.id
        self.sent_files.setdefault(path.name,set()).add(key)
        self.activities[key] = "Đang gửi " + path.name
        self._submit("file",partial(self.node.send_path,path),key)

    def dropped_file(self, event):
        urls = event.mimeData().urls()
        if (not self.busy and not self.closing and self.connected() and len(urls)==1
                and urls[0].isLocalFile() and self.pages.geometry().contains(
                    self.pages.parentWidget().mapFrom(self,event.position().toPoint()))):
            path = Path(urls[0].toLocalFile())
            if path.is_file():
                return path
        return None

    def dragEnterEvent(self, event):
        if self.dropped_file(event):
            event.acceptProposedAction()

    def dragMoveEvent(self, event):
        if self.dropped_file(event):
            event.acceptProposedAction()

    def dropEvent(self, event):
        path = self.dropped_file(event)
        if path:
            self.send_file(path)
            event.acceptProposedAction()

    def open_folder(self):
        try:
            path = Path(self.options.downloads).expanduser().resolve()
            path.mkdir(parents=True,exist_ok=True)
            if QDesktopServices.openUrl(QUrl.fromLocalFile(str(path))):
                return
        except OSError:
            pass
        self.problem("Không mở được thư mục nhận file.")

    def emoji_menu(self):
        self.popup(self.below(self.emoji),[(e,partial(self.entry.insert,e)) for e in ("👋","😊","👍","❤️","🎉","😂")])
        self.entry.setFocus()

    def toggle_profile(self):
        self.prefer_profile = self.profile_btn.isChecked()
        self.update_profile()

    def resizeEvent(self, event):
        super().resizeEvent(event)
        wide = self.width() >= 1180
        if hasattr(self,"profile") and self.wide != wide:
            self.wide = wide
            self.update_profile()

    def update_profile(self):
        p = self.selected
        show = bool(p and (self.wide if self.prefer_profile is None else self.prefer_profile))
        self.profile_wrap.setVisible(show)
        self.profile_btn.setChecked(show)
        if not show:
            return
        status = self.live[p.id].status if p.id in self.live else "offline"
        palette = self.banner.palette()
        palette.setColor(self.banner.backgroundRole(),QColor(avatar_color(p.id)))
        self.banner.setPalette(palette)
        self.profile_pic.setPixmap(avatar(p.id,p.name,80,self.devicePixelRatioF(),status,"panel"))
        self.profile_name.setText(p.name)
        self.profile_detail.setText(f"{endpoint(p)} · {STATUS[status]}")
        self.chips.setText(f"LAN     TCP {p.port}")
        self.net_size.setText(f"Cùng mạng LAN • {len(self.live)+1} người trong mạng")
        d = self.first_seen.get(p.id) or datetime.now()
        self.since.setText(f"{d.day} thg {d.month}, {d.year}")
        activity = self.activities.get(p.id,"")
        self.activity.setVisible(bool(activity))
        self.activity_text.setText(activity)

    def show_profile(self):
        if not self.selected:
            return
        p = self.selected
        n = len(self.node.view_state(p.id)["history"])
        status = self.live[p.id].status if p.id in self.live else "offline"
        self.problem(f"{p.name}\nID: {p.id}\nIPv4: {p.address}\nCổng TCP: {p.port}\n"
                     f"Trạng thái: {STATUS[status]}\nSố tin nhắn: {n}","Hồ sơ đầy đủ")


    def reset_history(self, peer):
        while self.lines.count():
            old = self.lines.takeAt(0).widget()
            if old:
                old.hide()
                old.deleteLater()
        self.bubbles.clear()
        self.render_id, self.rendered = peer.id, 0
        self.last_sender = self.last_time = None
        self.restore_pos = self.positions.get(peer.id)
        self.pin_end = self.restore_pos is None
        intro = QWidget()
        pad = layout(intro,margins=(16,12,16,20),spacing=6)
        pic = label()
        pic.setPixmap(avatar(peer.id,peer.name,80,self.devicePixelRatioF()))
        pad.addWidget(pic)
        for value, role in ((peer.name,"name"),(endpoint(peer),"muted"),
                            (f"Đây là phần mở đầu trong lịch sử các tin nhắn trực tiếp của bạn với {peer.name}.","muted")):
            line = label(value,role)
            line.setWordWrap(True)
            pad.addWidget(line)
        self.wave_box = QWidget()
        wave_row = layout(self.wave_box,QHBoxLayout,spacing=8)
        wave_row.addWidget(label("👋","title"))
        self.wave_button = button(f"Vẫy tay tới {peer.name}",self.wave,"primary")
        self.wave_button.setMinimumHeight(40)
        wave_row.addWidget(self.wave_button)
        wave_row.addStretch()
        pad.addWidget(self.wave_box)
        self.lines.addWidget(intro)

    def scroll_range(self, minimum, maximum):
        bar = self.scroll.verticalScrollBar()
        if self.restore_pos is not None:
            bar.setValue(min(maximum,self.restore_pos))
            if maximum >= self.restore_pos:
                self.restore_pos = None
        elif self.pin_end:
            bar.setValue(maximum)

    def _show_history(self):
        if not self.node or not self.selected:
            return
        p = self.selected
        if self.render_id != p.id:
            self.reset_history(p)
        state = self.node.view_state(p.id)
        history, outgoing = state["history"], state["outgoing"]
        times = self.stamps.setdefault(p.id,[])
        if len(times) < len(history):
            times.extend([datetime.now()]*(len(history)-len(times)))
        self.wave_box.setVisible(not history)
        self.wave_button.setEnabled(not self.busy and self.connected())
        if self.rendered >= len(history):
            return
        bar = self.scroll.verticalScrollBar()
        if self.rendered and self.restore_pos is None:
            self.pin_end = bar.maximum()-bar.value() <= 40
        for i in range(self.rendered,min(self.rendered+50,len(history))):
            sender,text = history[i]
            own = outgoing[i]
            stamp = times[i]
            new_day = self.last_time is None or self.last_time.date() != stamp.date()
            if new_day:
                strip = QWidget()
                row = layout(strip,QHBoxLayout,(16,12,16,8),8)
                for part in (None,date_text(stamp),None):
                    if part:
                        row.addWidget(label(part,"section"))
                    else:
                        rule = surface("divider")
                        rule.setFixedHeight(1)
                        row.addWidget(rule,1)
                self.lines.addWidget(strip)
            first = new_day or (own,sender) != self.last_sender or stamp-self.last_time > timedelta(minutes=7)
            self.add_message(p,own,sender,text,stamp,first)
            self.last_sender, self.last_time = (own,sender),stamp
            self.rendered += 1

    def add_message(self, peer, own, sender, text, stamp, first):
        strip = surface("message")
        row = layout(strip,QHBoxLayout,(16,8 if first else 0,16,1),16)
        if first:
            pic = label()
            pic.setFixedSize(40,40)
            key = "local:"+self.node.name if own else peer.id
            pic.setPixmap(avatar(key,sender,40,self.devicePixelRatioF()))
            row.addWidget(pic,0,Qt.AlignmentFlag.AlignTop)
        else:
            row.addSpacing(40)
        content = QWidget()
        content.setMinimumWidth(0)
        column = layout(content)
        if first:
            meta = QWidget()
            top = layout(meta,QHBoxLayout,spacing=8)
            top.addWidget(label("Bạn" if own else sender,"strong"))
            day = "Hôm nay" if stamp.date()==datetime.now().date() else date_text(stamp)
            top.addWidget(label(f"{day} lúc {stamp:%H:%M}","caption"))
            top.addStretch()
            column.addWidget(meta)
        body = MessageBody(text)
        column.addWidget(body)
        row.addWidget(content,1)
        self.bubbles.append(content)
        self.lines.addWidget(strip)

    def handle_log(self, text, thread_id):
        # Raw diagnostics stay in the hidden test log. Only allow file events through
        # the activity parser. Chat output has its own callback on current backends.
        if any(text.startswith(p.name+": ") for p in self.known.values()):
            return
        diagnostic = ("TCP listener failed:", "UDP listener failed:", "UDP broadcast failed:",
                      "Incoming connection failed:", "File transfer failed:", "File confirmed by receiver:")
        if ": " in text and not text.startswith(diagnostic+("Receiving ","Sending ","Saved ")):
            return
        self.log.appendPlainText(text)
        if thread_id is None:
            return
        if text.startswith("Incoming file from ") and text.endswith("."):
            name = text[len("Incoming file from "):-1]
            matches = [p.id for p in self.live.values() if p.name==name]
            self.transfer_threads.pop(thread_id,None)
            if len(matches)==1:
                self.transfer_threads[thread_id] = matches[0]
                self.activities[matches[0]] = "Đang nhận tệp…"
            return
        progress = re.fullmatch(r"(Sending|Receiving) (.+): (\d+)% \(\d+/\d+ bytes\)",text)
        if progress:
            direction,filename,percent = progress.groups()
            if direction=="Sending":
                keys = self.sent_files.get(filename,set())
                if len(keys)==1:
                    self.transfer_threads[thread_id] = next(iter(keys))
            key = self.transfer_threads.get(thread_id)
            if key:
                action = "Đang gửi" if direction=="Sending" else "Đang nhận"
                self.activities[key] = f"{action} {filename} · {percent}%"
            return
        prefix = "File confirmed by receiver: "
        complete = text.startswith(prefix)
        failed = text.startswith(("File transfer failed:", "Incoming connection failed:"))
        if complete or failed or text.startswith("Saved "):
            key = self.transfer_threads.pop(thread_id,None)
            if complete:
                filename = text[len(prefix):]
                if key in self.sent_files.get(filename,()):
                    self.sent_files[filename].discard(key)
            if key:
                self.activities[key] = ("Không thể hoàn tất truyền tệp." if failed else
                                        "Người nhận đã lưu tệp." if complete else
                                        "Đã lưu " + Path(text[6:]).name)
            elif failed and text.startswith("File transfer failed:"):
                self.problem("Không thể gửi tệp. Hãy kiểm tra tệp nguồn và kết nối.")

    def queue_close(self):
        self.close_queued = True
        action = self.node.close if self.node else lambda: None
        self.jobs.put(("close",action,None))

    def closeEvent(self, event):
        if self.closed:
            event.accept()
            return
        event.ignore()
        if not self.closing:
            self.closing = True
            self.setEnabled(False)
            if not self.busy:
                self.queue_close()


def main():
    options = parse_options()
    app = QApplication.instance() or QApplication(sys.argv[:1])
    configure_app(app)
    window = ChatWindow(options)
    window.show()
    QTimer.singleShot(0,window.settings)
    return app.exec()


if __name__ == "__main__":
    sys.exit(main())

