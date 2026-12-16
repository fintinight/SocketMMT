import socket
import threading

from file_transfer import receive_file
from protocol import pack_bye, pack_message, recv_exact, recv_until

MAX_MESSAGE_SIZE = 64 * 1024  # giới hạn 1 tin nhắn, tính bằng byte


# đọc 1 trường header, kết nối đóng giữa chừng thì báo lỗi thay vì trả None
def _read_field(conn):
    value = recv_until(conn)
    if value is None:
        raise ConnectionError("Incomplete header")
    return value


class ChatManager:
    def __init__(self, name, tcp_port, ui):
        self.name = name
        self.tcp_port = tcp_port
        self.ui = ui

        self.lock = threading.Lock()
        self.connections = {}  # peer -> socket dùng để GỬI
        self.peer_socks = {}   # peer -> mọi socket chat còn sống với peer đó
        self.unread_messages = {}  
        self.current_partner = None

        self.server_sock = None
        self.stop_event = threading.Event()

    def start(self):
        self.server_sock = socket.socket(socket.AF_INET, socket.SOCK_STREAM)
        # tái sử dụng lại cổng khi vẫn chờ time wait
        self.server_sock.setsockopt(socket.SOL_SOCKET, socket.SO_REUSEADDR, 1)
        self.server_sock.bind(("", self.tcp_port))
        self.server_sock.listen(10)
        self.server_sock.settimeout(1.0)
        self.stop_event.clear()
        threading.Thread(target=self._acceptor, daemon=True).start()

    def _acceptor(self):
        while not self.stop_event.is_set():
            try:
                conn, _ = self.server_sock.accept() #socket 2 (B -> A)
                conn.settimeout(None)
                threading.Thread(target=self._receiver, args=(conn, None), daemon=True).start()
            except socket.timeout:
                continue
            except OSError:
                break

    def _receiver(self, conn, peer_name):
        try:
            while not self.stop_event.is_set():
                msg_type = recv_until(conn)
                if msg_type is None:
                    break

                if msg_type == "MSG":
                    sender = _read_field(conn)
                    length = int(_read_field(conn))
                    if not 0 <= length <= MAX_MESSAGE_SIZE:
                        raise ValueError("invalid message length")
                    text = recv_exact(conn, length).decode("utf-8")
                    peer_name = sender
                    # không đóng socket "thừa" khi 2 bên /chat cùng lúc, vẫn đọc cả hai
                    with self.lock:
                        self._register(sender, conn)

                    self._on_message(sender, text)

                elif msg_type == "FILE":
                    sender = _read_field(conn)
                    filename = _read_field(conn)
                    file_size = int(_read_field(conn))
                    if file_size < 0:
                        self.ui.print_message(f"[!] Rejected file from {sender}: invalid size {file_size}")
                        break
                    receive_file(conn, sender, filename, file_size, self.ui)
                    break  # Kết nối file chỉ dùng 1 lần

                elif msg_type == "BYE":
                    sender = _read_field(conn)
                    peer_name = sender
                    self.ui.print_message(f"[*] {sender} left the chat.")
                    self._drop_peer(sender)
                    break
        except (ConnectionError, ValueError, UnicodeError, OSError):
            pass
        finally:
            self._cleanup(conn, peer_name)

    def _on_message(self, sender, text):
        with self.lock:
            # người ngưởi có phải là người đang chat hiện tại ko
            is_current = (self.current_partner == sender)
            if not is_current:
                q = self.unread_messages.setdefault(sender, [])
                q.append(text)
                count = len(q)

        if is_current:
            self.ui.print_message(f"[{sender}] {text}")
        else:
            self.ui.print_message(f"[*] New message from {sender} ({count} unread)")

    def _cleanup(self, conn, peer_name):
        try:
            conn.close()
        except OSError:
            pass
        if not peer_name:
            return

        # chỉ coi là mất kết nối khi không còn socket nào tới peer này
        lost_partner = False
        with self.lock:
            socks = self.peer_socks.get(peer_name, set())
            socks.discard(conn)
            if self.connections.get(peer_name) is conn:
                if socks:
                    self.connections[peer_name] = next(iter(socks))
                else:
                    del self.connections[peer_name]
                    if self.current_partner == peer_name:
                        self.current_partner = None
                        lost_partner = True
        if lost_partner:
            self.ui.print_message(f"[!] Connection with {peer_name} closed. Returned to main prompt.")

    # phải giữ self.lock khi gọi
    def _register(self, peer_name, sock):
        self.peer_socks.setdefault(peer_name, set()).add(sock)
        self.connections.setdefault(peer_name, sock)

    # đóng hẳn mọi socket với một peer (khi nhận BYE hoặc /leave)
    def _drop_peer(self, peer_name):
        with self.lock:
            socks = self.peer_socks.pop(peer_name, set())
            self.connections.pop(peer_name, None)
            if self.current_partner == peer_name:
                self.current_partner = None
        for sock in socks:
            self._close(sock)

    @staticmethod
    def _close(sock):
        # shutdown để luồng đang chờ recv() thoát ra ngay, sau đó mới close
        for fn in (lambda: sock.shutdown(socket.SHUT_RDWR), sock.close):
            try:
                fn()
            except OSError:
                pass

    def start_chat(self, target_name, peer_info):
        if target_name == self.name:
            self.ui.print_message("[!] You cannot chat with yourself.")
            return

        with self.lock:
            sock = self.connections.get(target_name)

        if sock is None:
            try:
                sock = socket.socket(socket.AF_INET, socket.SOCK_STREAM)
                sock.settimeout(5.0)
                sock.connect((peer_info["ip"], peer_info["port"]))
                sock.settimeout(None)
            except OSError as e:
                self.ui.print_message(f"[!] Cannot connect to {target_name} ({peer_info['ip']}:{peer_info['port']}): {e}")
                return

            with self.lock:
                self._register(target_name, sock)
            threading.Thread(target=self._receiver, args=(sock, target_name), daemon=True).start()
            self.ui.print_message(f"[*] Connected to {target_name} ({peer_info['ip']}:{peer_info['port']})")

        #khóa để cập nhật list kết nối & xóa tin nhắn chưa đọc
        with self.lock:
            self.current_partner = target_name
            unread = self.unread_messages.pop(target_name, [])

        if unread:
            self.ui.print_message(f"[*] Switched to {target_name} - {len(unread)} unread:")
            for msg in unread:
                self.ui.print_message(f"[{target_name}] {msg}")
        elif sock is not None:
            self.ui.print_message(f"[*] Switched to {target_name}")

    def send_chat_message(self, text):
        with self.lock:
            partner = self.current_partner
            sock = self.connections.get(partner) if partner else None

        if not partner or not sock:
            self.ui.print_message("[!] Not in a chat. Use /chat <name|number> to start chatting.")
            return

        # chặn ngay ở bên gửi, nếu không bên nhận sẽ đóng kết nối
        if len(text.encode("utf-8")) > MAX_MESSAGE_SIZE:
            self.ui.print_message("[!] Message too long, not sent.")
            return

        try:
            sock.sendall(pack_message(self.name, text))
            self.ui.print_message(f"[{self.name}] {text}")
        except OSError as e:
            self.ui.print_message(f"[!] Failed to send message to {partner}: {e}")
            self._cleanup(sock, partner)

    def leave_chat(self):
        with self.lock:
            partner = self.current_partner
            sock = self.connections.get(partner) if partner else None

        if not partner:
            self.ui.print_message("[*] You are not in a chat.")
            return
        if sock:
            try:
                sock.sendall(pack_bye(self.name))
            except OSError:
                pass
        self._drop_peer(partner)
        self.ui.print_message(f"[*] Left chat with {partner}.")

    def stop(self):
        self.stop_event.set()
        if self.server_sock:
            try:
                self.server_sock.close()
            except OSError:
                pass
        with self.lock:
            conns = [s for socks in self.peer_socks.values() for s in socks]
            self.peer_socks.clear()
            self.connections.clear()
            self.current_partner = None
        for sock in conns:
            self._close(sock)