UDP_PORT = 9999
BROADCAST_IP = "255.255.255.255"
BROADCAST_INTERVAL = 3
PEER_TIMEOUT = 10
DEFAULT_TCP_PORT = 5000
BUFFER_SIZE = 4096
MAX_HEADER_FIELD = 1024

VALID_STATUS = ("online", "away")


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


def recv_exact(sock, num_bytes):
    if num_bytes < 0:
        raise ValueError("Invalid data length")

    data = bytearray()

    while len(data) < num_bytes:
        chunk = sock.recv(
            min(BUFFER_SIZE, num_bytes - len(data))
        )

        if not chunk:
            raise ConnectionError("Incomplete payload")

        data.extend(chunk)

    return bytes(data)