import os
import socket
import threading

from protocol import BUFFER_SIZE, pack_file_header

DOWNLOAD_DIR = "downloads"

def _format_size(n):
    if n < 1024:
        return f"{n} B"
    if n < 1024 * 1024:
        return f"{n / 1024:.1f} KB"
    return f"{n / (1024 * 1024):.2f} MB"


def _open_unique(filename):
    # lấy tên file hoặc gán bằng tên mặc định
    name = os.path.basename(filename) or "received_file"
    # tách tên và đuôi
    base, ext = os.path.splitext(name)
    # ghép thư mục với file
    path, idx = os.path.join(DOWNLOAD_DIR, name), 1
    while True:
        try:
            # "xb": tạo mới, báo lỗi nếu đã có -> 2 luồng nhận không ghi đè nhau
            return path, open(path, "xb")
        except FileExistsError:
            path = os.path.join(DOWNLOAD_DIR, f"{base} ({idx}){ext}")
            idx += 1


def send_file(sender_name, peer_name, peer_ip, peer_port, filepath, ui):
    # kiểm tra file tòn tại và là ko phải folder
    if not os.path.isfile(filepath):
        ui.print_message(f"[!] File not found: {filepath}")
        return
    threading.Thread(
        target=_send_worker,
        args=(sender_name, peer_name, peer_ip, peer_port, filepath, ui),
        daemon=True,
    ).start()


def _send_worker(sender_name, peer_name, peer_ip, peer_port, filepath, ui):
    filename = os.path.basename(filepath)
    # gặp lỗi trước khi tạo socket thì vẫn có biến để đóng
    sock = None
    try:
        size = os.path.getsize(filepath)
        sock = socket.socket(socket.AF_INET, socket.SOCK_STREAM)
        sock.settimeout(10)
        sock.connect((peer_ip, peer_port))
        sock.settimeout(None)
        sock.sendall(pack_file_header(sender_name, filename, size))

        ui.print_message(f"[*] Sending {filename} ({_format_size(size)}) to {peer_name}...")
        sent, last_pct = 0, 0

        with open(filepath, "rb") as f:
            while sent < size:
                # đọc tối đa BUFFER_SIZE( 4096 byte)
                chunk = f.read(min(BUFFER_SIZE, size - sent))
                if not chunk:
                    break
                sock.sendall(chunk)
                sent += len(chunk)
                if size > 0:
                    pct = int(sent * 100 / size)
                    if pct >= last_pct + 25 and pct < 100:
                        last_pct = (pct // 25) * 25
                        ui.print_message(f"[*] Sending {filename}: {last_pct}%")

        if sent != size:
            raise OSError(f"file changed while sending ({sent}/{size} bytes)")
        ui.print_message(f"[*] Sending {filename}: 100% Done.")
    except (OSError, ValueError) as e:
        ui.print_message(f"[!] File transfer failed ({filename}): {e}")
    finally:
        if sock:
            try:
                sock.close()
            except OSError:
                pass


def receive_file(sock, sender_name, filename, file_size, ui):
    name = os.path.basename(filename)
    dest = None
    received, last_pct, completed = 0, 0, False
    try:
        os.makedirs(DOWNLOAD_DIR, exist_ok=True)
        dest, f = _open_unique(filename)
        with f:
            ui.print_message(f"[*] Receiving {name} ({_format_size(file_size)}) from {sender_name}...")
            # tránh bên gửi file mất mạng
            sock.settimeout(15.0)
            while received < file_size:
                chunk = sock.recv(min(BUFFER_SIZE, file_size - received))
                # nếu mà kết nối bị đóng do mất mạng hoặc bên gửi mất kết nối
                if not chunk:
                    raise ConnectionError("Connection closed early")
                f.write(chunk)
                received += len(chunk)
                # in tiến độ ở các mốc 25/50/75 (100% in sau khi ghi xong)
                pct = received * 100 // file_size
                if pct >= last_pct + 25 and pct < 100:
                    last_pct = (pct // 25) * 25
                    ui.print_message(f"[*] Receiving {name}: {last_pct}%")
        completed = True
        ui.print_message(f"[*] Receiving {name}: 100% Done.")
        ui.print_message(f"[*] File received from {sender_name}: saved to {dest}")
    except (OSError, ConnectionError) as e:
        ui.print_message(f"[!] File transfer interrupted from {sender_name} ({filename}): {e}")
    finally:
        if not completed and dest and os.path.exists(dest):
            try:
                os.remove(dest)
                ui.print_message(f"[*] Deleted incomplete file: {dest}")
            except OSError:
                pass