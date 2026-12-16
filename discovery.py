import socket
import threading
import time

from protocol import (
    UDP_PORT,
    BROADCAST_IP,
    BROADCAST_INTERVAL,
    PEER_TIMEOUT,
    DEFAULT_TCP_PORT,
    BUFFER_SIZE,
    validate_field,
    validate_port,
    validate_status,
    pack_hello,
    pack_goodbye,
    parse_udp_packet
)


def find_free_port(start_port=DEFAULT_TCP_PORT):
    start_port = validate_port(start_port)

    for port in range(start_port, 65536):
        with socket.socket(
            socket.AF_INET, socket.SOCK_STREAM
        ) as sock:
            try:
                sock.bind(("", port))
                return port
            except OSError:
                continue

    raise OSError("No available TCP port")


class Discovery:
    def __init__(
        self, name, tcp_port,
        broadcast_ip=BROADCAST_IP,
        on_event=None
    ):
        self.name = validate_field(name)
        self.tcp_port = validate_port(tcp_port)
        self.broadcast_ip = broadcast_ip

        self.status = "online"
        self.peers = {}
        self.warned = set()  # tên trùng đã cảnh báo rồi
        self.lock = threading.Lock()

        self.running = False
        self.stop_event = threading.Event()

        self.sender_sock = None
        self.listener_sock = None
        self.threads = []

        self.on_event = on_event

    def notify(self, event, name, info=None):
        if self.on_event:
            self.on_event(event, name, info)

    def start(self):
        if self.running:
            return

        self.sender_sock = socket.socket(
            socket.AF_INET, socket.SOCK_DGRAM
        )

        self.sender_sock.setsockopt(
            socket.SOL_SOCKET,
            socket.SO_BROADCAST, 1
        )

        self.listener_sock = socket.socket(
            socket.AF_INET, socket.SOCK_DGRAM
        )

        self.listener_sock.setsockopt(
            socket.SOL_SOCKET,
            socket.SO_REUSEADDR, 1
        )

        # macOS/BSD cần thêm để nhiều instance cùng nghe 1 cổng UDP
        if hasattr(socket, "SO_REUSEPORT"):
            self.listener_sock.setsockopt(
                socket.SOL_SOCKET,
                socket.SO_REUSEPORT, 1
            )

        try:
            self.listener_sock.bind(("", UDP_PORT))
            self.listener_sock.settimeout(1)
        except OSError:
            self.sender_sock.close()
            self.listener_sock.close()
            raise

        self.running = True
        self.stop_event.clear()

        self.threads = [
            threading.Thread(
                target=self.udp_broadcaster,
                daemon=True
            ),
            threading.Thread(
                target=self.udp_listener,
                daemon=True
            ),
            threading.Thread(
                target=self.check_timeout,
                daemon=True
            )
        ]

        for thread in self.threads:
            thread.start()

    def send_hello(self):
        with self.lock:
            if self.status == "offline":
                return

            packet = pack_hello(
                self.name,
                self.tcp_port,
                self.status
            )

            self.sender_sock.sendto(
                packet,
                (self.broadcast_ip, UDP_PORT)
            )

    def send_goodbye(self):
        packet = pack_goodbye(self.name)

        self.sender_sock.sendto(
            packet,
            (self.broadcast_ip, UDP_PORT)
        )

    def udp_broadcaster(self):
        while not self.stop_event.is_set():
            try:
                self.send_hello()
            except OSError:
                pass

            self.stop_event.wait(BROADCAST_INTERVAL)

    def udp_listener(self):
        while not self.stop_event.is_set():
            try:
                data, addr = self.listener_sock.recvfrom(
                    BUFFER_SIZE
                )

                packet = parse_udp_packet(data)

                if packet["name"] == self.name:
                    continue

                if packet["type"] == "HELLO":
                    self.handle_hello(packet, addr[0])

                elif packet["type"] == "GOODBYE":
                    self.remove_peer(
                        packet["name"],
                        "goodbye",
                        addr[0]
                    )

            except socket.timeout:
                continue

            except (ValueError, UnicodeError):
                continue

            except OSError:
                # vd gói quá lớn trên Windows: bỏ qua, chỉ thoát khi đang dừng
                if self.stop_event.wait(0.1):
                    break

    def handle_hello(self, packet, ip):
        name = packet["name"]

        if packet["status"] == "offline":
            self.remove_peer(name, "offline", ip)
            return

        info = {
            "ip": ip,
            "port": packet["port"],
            "status": packet["status"],
            "last_seen": time.monotonic()
        }

        event = None

        with self.lock:
            old = self.peers.get(name)

            if old is None:
                event = "online"

            elif (
                old["ip"] != ip
                or old["port"] != packet["port"]
            ):
                event = "duplicate_name"

            elif old["status"] != packet["status"]:
                event = "status_changed"

            # mỗi (tên, ip, port) trùng chỉ cảnh báo 1 lần, không lặp mỗi 3s
            if event == "duplicate_name":
                key = (name, ip, packet["port"])
                if key in self.warned:
                    event = None
                else:
                    self.warned.add(key)
            else:
                self.peers[name] = info

        if event:
            self.notify(event, name, dict(info))

    def remove_peer(self, name, reason, ip=None):
        with self.lock:
            info = self.peers.get(name)

            if info is None:
                return

            if ip is not None and info["ip"] != ip:
                return

            del self.peers[name]

        self.notify("offline", name, {
            **info,
            "reason": reason
        })

    def check_timeout(self):
        while not self.stop_event.is_set():
            now = time.monotonic()
            expired = []

            with self.lock:
                for name, info in self.peers.items():
                    if now - info["last_seen"] >= PEER_TIMEOUT:
                        expired.append((name, info))

                for name, info in expired:
                    del self.peers[name]

            for name, info in expired:
                self.notify("offline", name, {
                    **info,
                    "reason": "timeout"
                })

            self.stop_event.wait(1)

    def set_status(self, status):
        validate_status(status)

        with self.lock:
            self.status = status

            if not self.running:
                return

            try:
                if status == "offline":
                    self.send_goodbye()
                else:
                    packet = pack_hello(
                        self.name,
                        self.tcp_port,
                        self.status
                    )

                    self.sender_sock.sendto(
                        packet,
                        (self.broadcast_ip, UDP_PORT)
                    )
            except OSError:
                pass

    def get_peers(self):
        with self.lock:
            return {
                name: dict(info)
                for name, info in self.peers.items()
            }

    def get_peer(self, name):
        with self.lock:
            info = self.peers.get(name)

            if info is None:
                return None

            return dict(info)

    def stop(self):
        if not self.running:
            return

        self.stop_event.set()

        with self.lock:
            self.status = "offline"

            try:
                self.send_goodbye()
            except OSError:
                pass

        self.running = False

        self.sender_sock.close()
        self.listener_sock.close()

        for thread in self.threads:
            if thread != threading.current_thread():
                thread.join(timeout=2)