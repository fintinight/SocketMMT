import socket
import threading

from file_transfer import receive_file
from protocol import pack_bye, pack_message, recv_exact, recv_until


class ChatManager:
    def __init__(self, name, tcp_port, ui):
        self.name = name
        self.tcp_port = tcp_port
        self.ui = ui

        self.lock = threading.Lock()
        self.connections = {}      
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
                    sender = recv_until(conn)
                    length = int(recv_until(conn))
                    text = recv_exact(conn, length).decode("utf-8")
                    peer_name = sender

                    replaced_conn = None
                    drop_current = False
                    with self.lock:
                        existing = self.connections.get(sender) # socket 1 (A -> B)
                        # bên gửi kết nối với máy mình lần đầu tiên
                        if existing is None:
                            self.connections[sender] = conn
                        elif existing is not conn:
                            # tie-breaker theo tên để tránh giữ 2 socket khi 2 bên /chat cùng lúc
                            if self.name < sender:
                                drop_current = True
                            else:
                                replaced_conn = existing
                                self.connections[sender] = conn

                    if replaced_conn is not None:
                        try:
                            replaced_conn.close()
                        except OSError:
                            pass

                    self._on_message(sender, text)
                    if drop_current:
                        break

                elif msg_type == "FILE":
                    sender = recv_until(conn)
                    filename = recv_until(conn)
                    file_size = int(recv_until(conn))
                    receive_file(conn, sender, filename, file_size, self.ui)
                    break  # Kết nối file chỉ dùng 1 lần

                elif msg_type == "BYE":
                    sender = recv_until(conn)
                    peer_name = sender
                    self.ui.print_message(f"[*] {sender} left the chat.")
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

        # kết nối đóng có phải là người đang chat ko
        lost_partner = False
        with self.lock:
            if self.connections.get(peer_name) is conn:
                del self.connections[peer_name]
                if self.current_partner == peer_name:
                    self.current_partner = None
                    lost_partner = True
        if lost_partner:
            self.ui.print_message(f"[!] Connection with {peer_name} closed. Returned to main prompt.")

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
                self.connections[target_name] = sock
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

        try:
            sock.sendall(pack_message(self.name, text))
            self.ui.print_message(f"[{self.name}] {text}")
        except OSError as e:
            self.ui.print_message(f"[!] Failed to send message to {partner}: {e}")
            self._cleanup(sock, partner)

    def leave_chat(self):
        with self.lock:
            partner = self.current_partner
            sock = self.connections.pop(partner, None) if partner else None
            self.current_partner = None

        if not partner:
            self.ui.print_message("[*] You are not in a chat.")
            return
        if sock:
            for fn in (lambda: sock.sendall(pack_bye(self.name)), sock.close):
                try:
                    fn()
                except OSError:
                    pass
        self.ui.print_message(f"[*] Left chat with {partner}.")

    def stop(self):
        self.stop_event.set()
        if self.server_sock:
            try:
                self.server_sock.close()
            except OSError:
                pass
        with self.lock:
            conns = list(self.connections.values())
            self.connections.clear()
            self.current_partner = None
        for sock in conns:
            try:
                sock.close()
            except OSError:
                pass
