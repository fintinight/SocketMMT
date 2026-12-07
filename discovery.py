"""Periodic UDP presence and expiration of LAN peers."""

from dataclasses import dataclass
import socket
from threading import Event, Lock, Thread
from time import monotonic

from protocol import (
    BROADCAST_INTERVAL, DEFAULT_TCP_PORT, MAX_DATAGRAM, PEER_TIMEOUT,
    ProtocolError, decode, encode, identity, packet, validate_port,
)

INTERVAL = BROADCAST_INTERVAL
EXPIRY = PEER_TIMEOUT


def find_free_port(start_port=DEFAULT_TCP_PORT):
    """Find an available TCP port, preserving the helper introduced on main."""
    start_port = validate_port(start_port)
    for port in range(start_port, 65536):
        with socket.socket(socket.AF_INET, socket.SOCK_STREAM) as sock:
            try:
                sock.bind(("", port))
                return port
            except OSError:
                continue
    raise OSError("No available TCP port")


@dataclass(frozen=True)
class Peer:
    id: str
    name: str
    address: str
    port: int
    status: str
    last_seen: float


class Discovery:
    def __init__(self, peer_id, name, tcp_port, udp_port, bind_ip, broadcast, emit):
        self.peer_id = peer_id
        self.name = name
        self.tcp_port = tcp_port
        self.udp_port = udp_port
        self.bind_ip = bind_ip
        self.broadcast = broadcast
        self.emit = emit
        self._lock = Lock()
        self._status = "online"
        self._peers = {}
        self._stop = Event()
        self._wake = Event()
        self._sockets = []
        self._threads = []

    def start(self):
        receiver = socket.socket(socket.AF_INET, socket.SOCK_DGRAM)
        self._sockets.append(receiver)
        sender = socket.socket(socket.AF_INET, socket.SOCK_DGRAM)
        self._sockets.append(sender)
        if hasattr(socket, "SO_REUSEPORT"):
            receiver.setsockopt(socket.SOL_SOCKET, socket.SO_REUSEPORT, 1)
        receiver.setsockopt(socket.SOL_SOCKET, socket.SO_REUSEADDR, 1)
        receiver.bind(("", self.udp_port))
        receiver.settimeout(0.25)
        sender.setsockopt(socket.SOL_SOCKET, socket.SO_BROADCAST, 1)
        sender.bind((self.bind_ip, 0))
        for target, sock in ((self._listen, receiver), (self._announce, sender)):
            thread = Thread(target=target, args=(sock,), daemon=True)
            thread.start()
            self._threads.append(thread)

    def set_status(self, status):
        if status not in ("online", "away"):
            raise ValueError("Status must be online or away")
        with self._lock:
            self._status = status
        self._wake.set()

    def peers(self):
        with self._lock:
            return sorted(self._peers.values(), key=lambda peer: (peer.name.casefold(), peer.id))

    def get(self, peer_id):
        with self._lock:
            return self._peers.get(peer_id)

    def _announce(self, sender):
        while not self._stop.is_set():
            self._wake.clear()
            with self._lock:
                status = self._status
            presence = packet("presence", id=self.peer_id, name=self.name, port=self.tcp_port, status=status)
            try:
                sender.sendto(encode(presence), (self.broadcast, self.udp_port))
            except OSError as error:
                if not self._stop.is_set():
                    self.emit(f"UDP broadcast failed: {error}")
            self._wake.wait(INTERVAL)

    def _listen(self, receiver):
        while not self._stop.is_set():
            try:
                data, (address, _) = receiver.recvfrom(MAX_DATAGRAM + 1)
            except socket.timeout:
                pass
            except OSError as error:
                # On Windows an oversized datagram can fail recvfrom instead of truncating.
                if getattr(error, "winerror", None) == 10040:
                    self._expire()
                    continue
                if not self._stop.is_set():
                    self.emit(f"UDP listener failed: {error}")
                return
            else:
                self._remember(data, address)
            self._expire()

    def _remember(self, data, address):
        if len(data) > MAX_DATAGRAM:
            return
        try:
            message = decode(data)
            if message.get("type") != "presence":
                return
            peer_id, name = identity(message)
        except ProtocolError:
            return
        port, status = message.get("port"), message.get("status")
        if peer_id == self.peer_id or type(port) is not int or not 1 <= port <= 65535:
            return
        if status not in ("online", "away"):
            return
        with self._lock:
            first_seen = peer_id not in self._peers
            self._peers[peer_id] = Peer(peer_id, name, address, port, status, monotonic())
        if first_seen:
            self.emit(f"{name} is online ({status}).")

    def _expire(self):
        now = monotonic()
        with self._lock:
            expired = [peer for peer in self._peers.values() if now - peer.last_seen >= EXPIRY]
            for peer in expired:
                del self._peers[peer.id]
        for peer in expired:
            self.emit(f"{peer.name} is offline.")

    def close(self):
        self._stop.set()
        self._wake.set()
        for thread in self._threads:
            thread.join(timeout=1)
        for sock in self._sockets:
            sock.close()
