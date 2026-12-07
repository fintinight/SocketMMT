# SocketMMT
Id student of members: 25120426, 25120433, 25120466.

## Running the merged GUI branch

Run `python GUI.py --name Alice` with the GUI dependencies installed.
For the console client, use
`python lanchat.py --name Alice`. Use different TCP ports when running two peers
on the same machine, for example `--port 5001` and `--port 5002`.

The GUI and console client share the `ChatNode` backend and the `Peer` discovery
API. They exchange versioned JSON UDP presence packets and JSON TCP frames with
a four-byte network-order length prefix; file bytes use a separate connection.
Their default TCP port is 5001 and discovery uses UDP port 9999.

The delimiter-based protocol specification and `pack_*`, `parse_udp_packet`,
`recv_until`, and `find_free_port` helpers from `main` are retained below and in
the code. These helpers do not change the GUI's wire format: a client speaking
only the delimiter-based protocol cannot chat with the JSON GUI client.

Run `python test_protocol.py` for the original framing tests and
`python -m unittest -v test_gui_backend` for compatibility and chat/file-transfer
integration tests. The backend tests use only the Python standard library.

## Network Protocol Specification v1.0

### 1. Network Configuration

| Parameter | Value |
|---|---|
| UDP Port | 9999 |
| Broadcast IP | 255.255.255.255 |
| Broadcast Interval | 3 seconds |
| Peer Timeout | 10 seconds |
| Default TCP Port | 5000 |
| Buffer Size | 4096 bytes |
| Encoding | UTF-8 |

### 2. UDP Discovery Protocol

**HELLO:** Thông báo sự hiện diện và trạng thái của peer.

`HELLO|name|port|status`

Ví dụ: `HELLO|Alice|5000|online`

**GOODBYE:** Thông báo peer rời khỏi mạng.

`GOODBYE|name`

Ví dụ: `GOODBYE|Alice`

Địa chỉ IP của peer được lấy từ địa chỉ nguồn do `recvfrom()` trả về.

Trạng thái hỗ trợ: `online`, `away`, `offline`.

### 3. TCP Protocol

**MSG:** Gửi tin nhắn văn bản.

`MSG|sender|length|payload`

Ví dụ: `MSG|Alice|5|Hello`

**FILE:** Gửi file.

`FILE|sender|filename|size|payload`

Payload chứa dữ liệu nhị phân của file. File được truyền qua kết nối TCP riêng.

**BYE:** Kết thúc phiên trò chuyện.

`BYE|sender|`

### 4. Message Framing

- Header sử dụng ký tự phân cách `|`.
- Độ dài payload được tính bằng byte.
- Sử dụng `recv_until()` để đọc từng trường trong header.
- Sử dụng `recv_exact()` để nhận chính xác số byte của tin nhắn.
- File được nhận theo từng chunk cho đến khi đủ kích thước khai báo.
- Không giả định một lần `recv()` tương ứng với một packet.

### 5. Shared Data Structures

**peers**

```python
peers = {
    "Alice": {
        "ip": "192.168.1.10",
        "port": 5000,
        "status": "online",
        "last_seen": 0.0
    }
}
```

**unread**

```python
unread = {
    "Alice": ["Hello", "Are you there?"]
}
```

**chat_sockets**

```python
chat_sockets = {}
```

Các biến dùng chung giữa nhiều thread phải được bảo vệ bằng `threading.Lock()`.

### 6. Protocol Rules

- Tên người dùng phải duy nhất trong mạng LAN.
- Tên người dùng và tên file không chứa ký tự `|`.
- Payload tin nhắn có thể chứa ký tự `|`.
- TCP port phải nằm trong khoảng 1–65535.
- Kích thước payload không được âm.
- Packet không hợp lệ phải được xử lý an toàn.
- Peer không gửi HELLO trong 10 giây sẽ bị loại khỏi danh sách online.
- Khi chuyển sang offline hoặc thoát chương trình, gửi GOODBYE.

### 7. Module Responsibilities

| Module | Responsibility |
|---|---|
| protocol.py | Packet encoding, decoding and framing |
| discovery.py | UDP discovery, peer list and status |
| chat.py | TCP connection and messaging |
| file_transfer.py | File sending and receiving |
| GUI.py | Graphical user interface |
| lanchat.py | Application entry point |
