"""Peer lifecycle, TCP chat sessions, and shared conversation state."""

from collections import defaultdict
from dataclasses import dataclass, field
from pathlib import Path
import errno
import socket
from threading import Event, Lock, Thread, current_thread
from time import monotonic
import uuid

from discovery import Discovery, Peer
from file_transfer import receive_file, send_file
from protocol import ProtocolError, identity, packet, recv_frame, send_frame, valid_text, text_error

CONNECT_TIMEOUT = 4
TRANSFER_TIMEOUT = 15


@dataclass
class Session:
    sock: socket.socket
    peer: Peer
    outgoing: bool
    write_lock: Lock = field(default_factory=Lock)


class ChatNode:
    def __init__(self, name, port, udp_port, bind_ip, broadcast, downloads, emit, *, chat_emit=None):
        self.id = uuid.uuid4().hex
        self.name = name
        self.port = port
        self.bind_ip = bind_ip
        self.downloads = Path(downloads)
        self.emit = emit
        self.chat_emit = emit if chat_emit is None else chat_emit
        self.discovery = Discovery(self.id, name, port, udp_port, bind_ip, broadcast, emit)
        self._stopping = Event()
        self._state_lock = Lock()
        self._file_lock = Lock()
        self._resources_lock = Lock()
        self._sockets = set()
        self._workers = set()
        self._sessions = {}
        self._connections = defaultdict(list)
        self._history = defaultdict(list)
        self._directions = defaultdict(list)
        self._unread = defaultdict(list)
        self._current = None
        self._viewed = None

    def start(self):
        listener = socket.socket(socket.AF_INET, socket.SOCK_STREAM)
        self._track(listener)
        port = self.port
        while True:
            try:
                listener.bind((self.bind_ip, port))
                break
            except OSError as exc:
                if exc.errno != errno.EADDRINUSE and getattr(exc, "winerror", None) != 10048:
                    raise
                if port == 65535:
                    raise OSError(errno.EADDRINUSE,
                                  f"No free TCP port from {self.port} through 65535") from exc
                port += 1
        self.port = listener.getsockname()[1]
        self.discovery.tcp_port = self.port
        listener.listen(16)
        listener.settimeout(0.25)
        self.discovery.start()
        self._spawn(self._accept, listener)

    def _track(self, sock):
        with self._resources_lock:
            if self._stopping.is_set():
                sock.close()
                raise OSError("Application is shutting down")
            self._sockets.add(sock)

    def _release(self, sock):
        with self._resources_lock:
            self._sockets.discard(sock)
        try:
            sock.shutdown(socket.SHUT_RDWR)
        except OSError:
            pass
        sock.close()

    def _spawn(self, task, *args):
        def run():
            try:
                task(*args)
            finally:
                with self._resources_lock:
                    self._workers.discard(current_thread())

        with self._resources_lock:
            if self._stopping.is_set():
                raise OSError("Application is shutting down")
            worker = Thread(target=run, daemon=True)
            self._workers.add(worker)
            worker.start()

    def _accept(self, listener):
        while not self._stopping.is_set():
            try:
                sock, address = listener.accept()
            except socket.timeout:
                continue
            except OSError as error:
                if not self._stopping.is_set():
                    self.emit(f"TCP listener failed: {error}")
                return
            try:
                self._track(sock)
                self._spawn(self._receive_connection, sock, address[0])
            except OSError:
                self._release(sock)
                return

    def _hello(self, kind):
        return packet(kind, id=self.id, name=self.name, port=self.port)

    def _peer_from(self, message, address):
        peer_id, name = identity(message)
        port = message.get("port")
        if peer_id == self.id or type(port) is not int or not 1 <= port <= 65535:
            raise ProtocolError("Invalid chat peer")
        return Peer(peer_id, name, address, port, "online", monotonic())

    def _receive_connection(self, sock, address):
        try:
            sock.settimeout(CONNECT_TIMEOUT)
            message = recv_frame(sock)
            identity(message)
            if message["id"] == self.id:
                raise ProtocolError("Connection from self")
            if message.get("type") == "file":
                sock.settimeout(TRANSFER_TIMEOUT)
                self.emit(f"Incoming file from {message['name']}.")
                receive_file(sock, message, self.downloads, self._file_lock, self.emit)
            elif message.get("type") == "chat_open":
                peer = self._peer_from(message, address)
                send_frame(sock, self._hello("chat_ready"))
                sock.settimeout(None)
                session = Session(sock, peer, outgoing=False)
                self._register(session)
                self._receive_chat(session)
            else:
                raise ProtocolError("Unknown connection type")
        except (OSError, ProtocolError) as error:
            if not self._stopping.is_set():
                self.emit(f"Incoming connection failed: {error}")
        finally:
            self._release(sock)

    def _register(self, new):
        peer_id = new.peer.id
        # Prefer the socket dialed by the lower ID for writing. Read every stream
        # until EOF so replacing the preferred writer cannot discard in-flight messages.
        prefer_outgoing = self.id < peer_id
        with self._state_lock:
            self._connections[peer_id].append(new)
            if self._viewed == peer_id:
                self._current = peer_id
                self._unread.pop(peer_id, None)
            old = self._sessions.get(peer_id)
            if old is not None and (old.outgoing == prefer_outgoing or old.outgoing == new.outgoing):
                return old
            else:
                self._sessions[peer_id] = new
                return new

    def _connect(self, peer):
        source = (self.bind_ip, 0)
        sock = socket.create_connection((peer.address, peer.port), CONNECT_TIMEOUT, source_address=source)
        self._track(sock)
        return sock

    def open_chat(self, peer):
        with self._state_lock:
            session = self._sessions.get(peer.id)
        if session is None:
            sock = self._connect(peer)
            try:
                send_frame(sock, self._hello("chat_open"))
                reply = recv_frame(sock)
                remote = self._peer_from(reply, peer.address)
                if reply.get("type") != "chat_ready" or remote.id != peer.id:
                    raise ProtocolError("Peer did not confirm the chat")
                sock.settimeout(None)
                outgoing = Session(sock, remote, outgoing=True)
                self._register(outgoing)
                self._spawn(self._receive_chat, outgoing)
            except (OSError, ProtocolError):
                self._release(sock)
                raise
        with self._state_lock:
            if peer.id not in self._sessions:
                raise OSError("Peer disconnected while opening the chat")
            self._current = peer.id
            unseen = self._unread.pop(peer.id, [])
            self.emit(f"Chatting with {peer.name}.")
            for message in unseen:
                self.chat_emit(f"{peer.name}: {message}")

    def _receive_chat(self, session):
        peer = session.peer
        error_message = ""
        try:
            while not self._stopping.is_set():
                message = recv_frame(session.sock)
                if message is None:
                    break
                body = message.get("text")
                if message.get("type") != "chat_text" or not self._valid_text(body):
                    raise ProtocolError("Invalid chat message")
                with self._state_lock:
                    self._history[peer.id].append((peer.name, body))
                    self._directions[peer.id].append(False)
                    if self._current == peer.id:
                        self.chat_emit(f"{peer.name}: {body}")
                    else:
                        unread = self._unread[peer.id]
                        unread.append(body)
                        self.emit(f"New message from {peer.name} ({len(unread)} unread).")
        except (OSError, ProtocolError) as error:
            error_message = f" ({error})"
        finally:
            self._drop_session(session, error_message)

    def _drop_session(self, session, reason=""):
        peer_id = session.peer.id
        with self._state_lock:
            remaining = [
                connection for connection in self._connections.get(peer_id, [])
                if connection is not session
            ]
            if remaining:
                self._connections[peer_id] = remaining
            else:
                self._connections.pop(peer_id, None)
            if self._sessions.get(peer_id) is session:
                if remaining:
                    self._sessions[peer_id] = remaining[0]
                else:
                    del self._sessions[peer_id]
                    if self._current == peer_id:
                        self._current = None
                    if not self._stopping.is_set():
                        self.emit(f"Chat with {session.peer.name} closed{reason}.")
        self._release(session.sock)

    def _active(self):
        with self._state_lock:
            session = self._sessions.get(self._current)
        if session is None:
            raise ValueError("Choose a peer with /chat first")
        return session

    def set_viewed_peer(self, peer_id):
        """GUI focus, retained across remote disconnect/reconnect; CLI opts out."""
        with self._state_lock:
            self._viewed = peer_id
            if peer_id is not None:
                self._unread.pop(peer_id, None)
                if peer_id in self._sessions:
                    self._current = peer_id

    def view_state(self, peer_id=None, *, start=0, limit=None):
        """Return copies for a GUI without exposing mutable conversation state."""
        with self._state_lock:
            history = self._history.get(peer_id, [])
            end = None if limit is None else start + limit
            return {
                "current": self._current,
                "connected": set(self._sessions),
                "unread": {key: len(value) for key, value in self._unread.items()},
                "history": history[start:end],
                "outgoing": self._directions.get(peer_id, [])[start:end],
                "history_total": len(history),
            }

    @staticmethod
    def _valid_text(message):
        return valid_text(message)

    def send_message(self, text):
        if not self._valid_text(text):
            raise ValueError(text_error(text))
        session = self._active()
        try:
            with session.write_lock:
                send_frame(session.sock, packet("chat_text", text=text))
        except OSError as error:
            self._drop_session(session, f" ({error})")
            raise
        with self._state_lock:
            self._history[session.peer.id].append((self.name, text))
            self._directions[session.peer.id].append(True)

    def leave(self):
        session = self._active()
        with self._state_lock:
            connections = list(self._connections.get(session.peer.id, []))
        for connection in connections:
            self._drop_session(connection)

    def send_path(self, path):
        session = self._active()
        path = Path(path).expanduser()
        if not path.is_file():
            raise FileNotFoundError(f"File not found: {path}")
        self._spawn(self._send_file, session.peer, path)

    def _send_file(self, peer, path):
        sock = None
        try:
            sock = self._connect(peer)
            sock.settimeout(TRANSFER_TIMEOUT)
            send_file(sock, path, self.id, self.name, self.emit)
        except (OSError, ProtocolError) as error:
            if not self._stopping.is_set():
                self.emit(f"File transfer failed: {error}")
        finally:
            if sock is not None:
                self._release(sock)

    def close(self):
        self._stopping.set()
        self.discovery.close()
        with self._resources_lock:
            sockets = list(self._sockets)
            workers = list(self._workers)
        for sock in sockets:
            self._release(sock)
        deadline = monotonic() + 2
        for worker in workers:
            worker.join(timeout=max(0, deadline - monotonic()))
