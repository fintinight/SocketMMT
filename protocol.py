"""Wire format shared by discovery, chat, and file transfers."""

import json
import socket
import struct
import uuid
import unicodedata

VERSION = 1
MAX_FRAME = 64 * 1024
MAX_DATAGRAM = 1024
CHUNK = 64 * 1024
MAX_FILE = 2 * 1024**3
HEADER = struct.Struct("!I")


def text_error(message):
    """Single-line Unicode text, measured in Unicode code points (not UTF-16)."""
    if not isinstance(message, str) or not message:
        return "Message must not be empty"
    if len(message) > 4096:
        return "Message exceeds 4096 code points"
    for char in message:
        if char in "\r\n\u2028\u2029":
            return "Message must be on one line"
        if unicodedata.category(char).startswith('C') and char not in '\t\u200d':
            return "Message contains unsupported control characters"
    return None


def valid_text(message):
    return text_error(message) is None


class ProtocolError(ValueError):
    pass


def encode(packet):
    return json.dumps(packet, ensure_ascii=False, separators=(",", ":")).encode("utf-8")


def decode(data):
    try:
        packet = json.loads(data.decode("utf-8"))
    except (ValueError, RecursionError) as error:
        raise ProtocolError("Invalid UTF-8 JSON") from error
    if not isinstance(packet, dict):
        raise ProtocolError("Expected a JSON object")
    if type(packet.get("v")) is not int or packet["v"] != VERSION:
        raise ProtocolError("Unsupported protocol version")
    return packet


def packet(kind, **fields):
    return {"v": VERSION, "type": kind, **fields}


def recv_exact(sock: socket.socket, length: int, *, allow_eof=False):
    data = bytearray()
    while len(data) < length:
        piece = sock.recv(length - len(data))
        if not piece:
            if allow_eof and not data:
                return None
            raise ProtocolError("Connection closed in the middle of a frame")
        data.extend(piece)
    return bytes(data)


def send_frame(sock: socket.socket, message):
    data = encode(message)
    if len(data) > MAX_FRAME:
        raise ProtocolError("Message is too long")
    sock.sendall(HEADER.pack(len(data)) + data)


def recv_frame(sock: socket.socket):
    header = recv_exact(sock, HEADER.size, allow_eof=True)
    if header is None:
        return None
    (length,) = HEADER.unpack(header)
    if not 0 < length <= MAX_FRAME:
        raise ProtocolError("Invalid frame length")
    return decode(recv_exact(sock, length))


def valid_name(name):
    return (
        isinstance(name, str)
        and 0 < len(name) <= 32
        and name.strip() == name
        and all(char.isprintable() and char not in "\r\n" for char in name)
    )


def valid_id(peer_id):
    if not isinstance(peer_id, str) or len(peer_id) != 32:
        return False
    try:
        return uuid.UUID(hex=peer_id).hex == peer_id
    except ValueError:
        return False


def identity(message):
    if message is None:
        raise ProtocolError("Peer closed before identifying itself")
    peer_id, name = message.get("id"), message.get("name")
    if not valid_id(peer_id) or not valid_name(name):
        raise ProtocolError("Invalid peer identity")
    return peer_id, name
