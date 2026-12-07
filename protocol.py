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
UDP_PORT = 9999
BROADCAST_IP = "255.255.255.255"
BROADCAST_INTERVAL = 3
PEER_TIMEOUT = 10
DEFAULT_TCP_PORT = 5000
BUFFER_SIZE = 4096
MAX_HEADER_FIELD = 1024

VALID_STATUS = ("online", "away", "offline")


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


class IncompleteReadError(ProtocolError, ConnectionError):
    """An interrupted payload in either supported framing format."""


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
    if length < 0:
        raise ValueError("Invalid data length")
    data = bytearray()
    while len(data) < length:
        piece = sock.recv(min(BUFFER_SIZE, length - len(data)))
        if not piece:
            if allow_eof and not data:
                return None
            raise IncompleteReadError("Connection closed in the middle of a frame")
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


# Delimiter-based protocol helpers from main; GUI sessions use JSON frames above.
def validate_field(value):
    if not isinstance(value, str) or not value.strip():
        raise ValueError("Empty or invalid field")

    if "|" in value or "\n" in value or "\r" in value:
        raise ValueError("Invalid character in header")

    if len(value.encode("utf-8")) > MAX_HEADER_FIELD:
        raise ValueError("Header field too long")

    return value


def validate_port(port):
    port = int(port)

    if not 1 <= port <= 65535:
        raise ValueError("Invalid port")

    return port


def validate_status(status):
    if status not in VALID_STATUS:
        raise ValueError("Invalid status")

    return status


# ==================== UDP ====================

def pack_hello(name, port, status):
    validate_field(name)
    port = validate_port(port)
    validate_status(status)

    return f"HELLO|{name}|{port}|{status}".encode("utf-8")


def pack_goodbye(name):
    validate_field(name)

    return f"GOODBYE|{name}".encode("utf-8")


def parse_udp_packet(data):
    parts = data.decode("utf-8").split("|")

    if len(parts) == 4 and parts[0] == "HELLO":
        return {
            "type": "HELLO",
            "name": validate_field(parts[1]),
            "port": validate_port(parts[2]),
            "status": validate_status(parts[3])
        }

    if len(parts) == 2 and parts[0] == "GOODBYE":
        return {
            "type": "GOODBYE",
            "name": validate_field(parts[1])
        }

    raise ValueError("Invalid UDP packet")


# ==================== TCP ====================

def pack_message(sender, text):
    validate_field(sender)

    data = text.encode("utf-8")
    header = f"MSG|{sender}|{len(data)}|"

    return header.encode("utf-8") + data


def pack_file_header(sender, filename, size):
    validate_field(sender)
    validate_field(filename)

    size = int(size)

    if size < 0:
        raise ValueError("Invalid file size")

    return f"FILE|{sender}|{filename}|{size}|".encode("utf-8")


def pack_bye(sender):
    validate_field(sender)

    return f"BYE|{sender}|".encode("utf-8")


# ==================== FRAMING ====================

def recv_until(sock, delimiter=b"|"):
    data = bytearray()

    while True:
        chunk = sock.recv(1)

        if not chunk:
            if data:
                raise ConnectionError("Incomplete header")
            return None

        if chunk == delimiter:
            return data.decode("utf-8")

        data.extend(chunk)

        if len(data) > MAX_HEADER_FIELD:
            raise ValueError("Header field too long")
