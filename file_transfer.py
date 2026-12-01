"""Transfer one file per TCP connection."""

from pathlib import Path, PureWindowsPath
import socket
import tempfile

from protocol import CHUNK, MAX_FILE, ProtocolError, packet, recv_frame, send_frame


def clean_filename(name):
    if (
        not isinstance(name, str)
        or not 0 < len(name) <= 180
        or name in (".", "..")
        or name.endswith((" ", "."))
        or PureWindowsPath(name).is_reserved()
        or any(not char.isprintable() or char in '\\/:"<>|?*' for char in name)
    ):
        raise ProtocolError("Invalid file name")
    return name


def progress(emit, action, name, size):
    previous = -25

    def update(count):
        nonlocal previous
        percent = count * 100 // size if size else 100
        if count in (0, size) or percent >= previous + 25:
            emit(f"{action} {name}: {percent}% ({count}/{size} bytes)")
            previous = percent

    return update


def send_file(sock, path: Path, peer_id, name, emit):
    filename = clean_filename(path.name)
    if not path.is_file():
        raise FileNotFoundError(f"File not found: {path}")
    with path.open("rb") as source:
        source.seek(0, 2)
        size = source.tell()
        source.seek(0)
        if size > MAX_FILE:
            raise ProtocolError("File exceeds the 2 GiB limit")
        send_frame(sock, packet("file", id=peer_id, name=name, filename=filename, size=size))
        update = progress(emit, "Sending", filename, size)
        sent = 0
        update(sent)
        while sent < size:
            chunk = source.read(min(CHUNK, size - sent))
            if not chunk:
                raise ProtocolError("Source file shrank while it was being sent")
            sock.sendall(chunk)
            sent += len(chunk)
            update(sent)
        # EOF after the advertised body lets the receiver verify the transfer boundary.
        sock.shutdown(socket.SHUT_WR)
        reply = recv_frame(sock)
        if reply is None or reply.get("type") != "file_ok":
            raise ProtocolError("Receiver did not confirm the saved file")
    emit(f"File confirmed by receiver: {filename}")


def receive_file(sock, message, downloads: Path, file_lock, emit):
    filename = clean_filename(message.get("filename"))
    size = message.get("size")
    if type(size) is not int or not 0 <= size <= MAX_FILE:
        raise ProtocolError("Invalid file size")

    downloads.mkdir(parents=True, exist_ok=True)
    update = progress(emit, "Receiving", filename, size)
    received = 0
    pending = None
    try:
        with tempfile.NamedTemporaryFile(dir=downloads, suffix=".part", delete=False) as target:
            pending = Path(target.name)
            update(received)
            while received < size:
                chunk = sock.recv(min(CHUNK, size - received))
                if not chunk:
                    raise ProtocolError(f"Transfer interrupted after {received}/{size} bytes")
                target.write(chunk)
                received += len(chunk)
                update(received)
            if sock.recv(1):
                raise ProtocolError("Received more bytes than advertised")

        with file_lock:
            final = downloads / filename
            number = 1
            while final.exists() or final.is_symlink():
                final = downloads / f"{Path(filename).stem} ({number}){Path(filename).suffix}"
                number += 1
            pending.rename(final)
            pending = None
    finally:
        if pending is not None:
            pending.unlink(missing_ok=True)

    emit(f"Saved {final}")
    send_frame(sock, packet("file_ok"))
