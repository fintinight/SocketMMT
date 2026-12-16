# SocketMMT — LAN Chat & File Sharing

> Đồ án lập trình Socket (TCP & UDP) — Ứng dụng nhắn tin và chia sẻ tệp ngang hàng (Peer-to-Peer) trong mạng nội bộ LAN/Wi-Fi, sử dụng trực tiếp Native Socket API của Python.

- **MSSV thành viên nhóm:** `25120426`, `25120433`, `25120466`
- **Giao thức vận chuyển:**
  - **UDP (cổng `9999`):** Phát hiện peer tự động (broadcast mỗi 3 giây), cập nhật trạng thái (`online` / `away`), phát hiện mất kết nối (timeout sau 10 giây hoặc nhận gói `GOODBYE` khi thoát).
  - **TCP (cổng mặc định `5000`, tự dò cổng trống):** Nhắn tin hai chiều tin cậy theo thứ tự, hỗ trợ nhiều peer song song với bộ đếm tin chưa đọc, và truyền tệp nhị phân trên kết nối TCP & luồng riêng (không chặn chat).
- **Giao diện hỗ trợ:** Có cả bản **Console (`lanchat.py` + `console_ui.py`)** và bản **GUI (`GUI.py`)** dùng chung một backend mạng và **tương thích chéo 100%** với nhau.

---

## Mục lục

1. [Cấu trúc dự án & Trách nhiệm các module](#1-cấu-trúc-dự-án--trách-nhiệm-các-module)
2. [Hướng dẫn cài đặt (Installation)](#2-hướng-dẫn-cài-đặt-installation)
3. [Giao diện Console (`console_ui.py` & `lanchat.py`)](#3-giao-diện-console-console_uipy--lanchatpy)
4. [Giao diện Đồ họa (`GUI.py`)](#4-giao-diện-đồ-họa-guipy)
5. [Hướng dẫn kiểm thử (Testing)](#5-hướng-dẫn-kiểm-thử-testing)
6. [Network Protocol Specification v1.0](#6-network-protocol-specification-v10)

---

## 1. Cấu trúc dự án & Trách nhiệm các module

| File / Thư mục | Trách nhiệm chính |
|---|---|
| `protocol.py` | Định nghĩa hằng số mạng, kiểm tra hợp lệ dữ liệu, đóng gói/giải mã gói UDP & TCP và xử lý TCP framing (`recv_until`, `recv_exact`). |
| `discovery.py` | Khám phá peer qua UDP broadcast cổng `9999`, quản lý danh sách `peers`, cập nhật trạng thái (`online` / `away`), kiểm tra timeout 10 giây, cảnh báo trùng tên (chỉ cảnh báo 1 lần/peer qua `warned`) và dò cổng TCP trống (`find_free_port`). |
| `chat_manager.py` | Quản lý TCP server/client, sinh 1 luồng receiver cho mỗi kết nối TCP, gửi/nhận tin nhắn 2 chiều (giới hạn `MAX_MESSAGE_SIZE = 64 KiB`), quản lý đồng thời nhiều socket cùng peer (`peer_socks` + `connections`) khi 2 bên `/chat` cùng lúc, hàng đợi tin chưa đọc (`unread_messages`) và điều phối nhận tệp. |
| `file_transfer.py` | Gửi và nhận tệp nhị phân trên kết nối TCP & luồng riêng (chunk `4096 bytes`), hiển thị tiến độ % ở cả 2 phía gửi & nhận, tạo tệp nguyên tử chống ghi đè & Path Traversal (`_open_unique` với chế độ `"xb"`), kiểm tra đổi kích thước khi gửi và tự xóa tệp nhận dở khi gián đoạn. |
| `console_ui.py` | Lớp `ConsoleUI` đọc bàn phím theo từng ký tự (`msvcrt` trên Windows, `termios`/`tty` trên Linux/macOS), lưu bộ đệm gõ, cắt hiển thị trong 1 dòng theo độ rộng terminal và dùng ANSI `\r\033[K` + `Lock` để tin nhắn đến không làm hỏng dòng đang gõ dở. |
| `lanchat.py` | Điểm vào (entry point) của bản Console (CLI), kiểm tra hợp lệ `--name`, phân tích tham số dòng lệnh và xử lý toàn bộ 8 lệnh chat. |
| `GUI.py` | Giao diện đồ họa CustomTkinter (Messenger Dark) kết nối trực tiếp vào backend dùng chung (`protocol.py`, `discovery.py`, `chat_manager.py`, `file_transfer.py`) thông qua `BackendAdapter` và `_EventUI`. |
| `test_protocol.py` | Bộ unit test tự động cho tầng đóng gói và TCP framing dùng `socket.socketpair()`. |
| `requirements.txt` | Danh sách thư viện ngoài phục vụ cho bản GUI (`customtkinter`, tùy chọn `pillow`). |
| `downloads/` | Thư mục mặc định lưu các tệp nhận được (tự tạo khi nhận tệp). |

---

## 2. Hướng dẫn cài đặt (Installation)

### Yêu cầu hệ thống
- **Python 3.10 trở lên** (đã kiểm thử ổn định trên Python 3.12).
- Hệ điều hành: Windows (khuyến nghị Windows Terminal / PowerShell) hoặc Linux / macOS.
- Kết nối cùng một mạng LAN/Wi-Fi khi chạy giữa 2+ máy tính.

### Cài đặt môi trường

1. **Clone / mở thư mục dự án** và (khuyến nghị) tạo môi trường ảo:
   ```powershell
   # Windows PowerShell
   python -m venv .venv
   .\.venv\Scripts\Activate.ps1
   ```
   ```bash
   # Linux / macOS
   python3 -m venv .venv
   source .venv/bin/activate
   ```

2. **Cài đặt thư viện phụ thuộc:**
   - **Nếu chỉ chạy bản Console (`lanchat.py`):** **Không cần cài thêm gói nào** — bản Console chỉ dùng thư viện chuẩn của Python (`socket`, `threading`, `argparse`, `shutil`, `msvcrt`/`termios`, ...).
   - **Nếu chạy bản GUI (`GUI.py`):** Cài từ `requirements.txt`:
     ```powershell
     pip install -r requirements.txt
     ```
     *(Hoặc cài tối thiểu `pip install customtkinter`; gói `pillow` là tùy chọn để hiển thị emoji màu và xem trước ảnh trong khung chat. Trên Linux Debian/Ubuntu, nếu thiếu Tkinter hãy cài thêm `sudo apt install python3-tk`.)*

3. **Cấu hình Windows Firewall (rất quan trọng khi chạy 2+ máy trên LAN):**
   - Cho phép `python.exe` đi qua Windows Defender Firewall (cả mạng Private và Public), hoặc mở cổng Inbound/Outbound cho **UDP `9999`** và **TCP `5000–5010`**.
   - Tránh dùng Wi-Fi công cộng bật *AP / Client Isolation* (chặn gói broadcast UDP); nếu Wi-Fi trường chặn broadcast, hãy dùng điểm phát sóng di động (Mobile Hotspot) hoặc router LAN riêng.

---

## 3. Giao diện Console (`console_ui.py` & `lanchat.py`)

### 3.1 Cách khởi chạy & Tham số dòng lệnh

```powershell
# Chạy cơ bản trên mạng LAN (tự dò cổng TCP trống từ 5000)
python lanchat.py --name Alice

# Chỉ định rõ cổng TCP bắt đầu
python lanchat.py --name Bob --port 5001

# Chạy thử nhiều cửa sổ trên cùng 1 máy (không cần mạng LAN)
python lanchat.py --name Alice --port 5000 --broadcast 127.255.255.255
```

| Tham số | Mặc định | Mô tả |
|---|---|---|
| `--name` | Hỏi qua `input()` nếu bỏ trống | Tên hiển thị duy nhất của bạn trong mạng LAN (được kiểm tra ngay lúc khởi động bằng `validate_field()` trước khi mở socket). |
| `--port` | `5000` | Cổng TCP bắt đầu; `find_free_port()` sẽ tự tăng nếu cổng này đang bận. |
| `--broadcast` | `255.255.255.255` | Địa chỉ UDP broadcast (dùng `127.255.255.255` khi test nội bộ trên 1 máy). |

> **Lưu ý khởi động:** `lanchat.py` luôn bật `chat_manager.start()` (mở TCP server) trước rồi mới gọi `discovery.start()` (phát `HELLO`), bảo đảm peer khác thấy tên bạn là có thể kết nối TCP ngay lập tức.

### 3.2 Các lệnh hỗ trợ trong Console

Văn bản bình thường sẽ được gửi làm tin nhắn tới đối tác chat hiện tại. Chuỗi bắt đầu bằng `/` là lệnh:

| Lệnh | Mô tả |
|---|---|
| `/list` | Hiển thị danh sách người dùng đang online kèm số thứ tự, tên, `IP:port` và trạng thái (lưu lại snapshot `listed` cho lệnh `/chat <number>`). |
| `/chat <name\|number>` | Mở (hoặc chuyển sang) cuộc trò chuyện TCP theo tên hoặc theo số thứ tự từ lần `/list` gần nhất (tránh chọn nhầm khi có peer vào/ra ở nền); tự hiển thị các tin chưa đọc. |
| `<any text>` | Gửi một dòng tin nhắn tới đối tác đang chat (tối đa `64 KiB` UTF-8). |
| `/send <file>` | Gửi tệp tới đối tác đang chat (hỗ trợ đường dẫn có dấu ngoặc kép; chạy trên luồng và kết nối TCP riêng). |
| `/leave` | Gửi `BYE` và đóng toàn bộ socket chat với đối tác hiện tại, quay về dấu nhắc chính. |
| `/status <online\|away>` | Đổi trạng thái (`online` hoặc `away`) và phát gói `HELLO` qua UDP ngay lập tức (không chờ chu kỳ 3 giây). |
| `/help` | Hiển thị bảng hướng dẫn tất cả các lệnh. |
| `/quit` | Đóng các kết nối TCP, phát UDP `GOODBYE` và thoát chương trình an toàn. |

### 3.3 Cơ chế không vỡ dòng nhập của `console_ui.py`

Đáp ứng yêu cầu mục 4.3 của đề bài (*Typing While Messages Arrive*), `ConsoleUI` mô phỏng vùng lịch sử chat phía trên và dòng nhập liệu cố định ở dưới cùng:

1. **Đọc từng phím bấm (Raw TTY):**
   - Trên **Windows**: dùng `msvcrt.getwch()` và gọi `os.system("")` khi khởi tạo để kích hoạt xử lý mã ANSI trong Windows Console.
   - Trên **Linux / macOS**: dùng `termios` + `tty.setcbreak()` (và tự khôi phục cấu hình terminal cũ trong `finally`).
   - Lưu từng ký tự người dùng gõ vào bộ đệm `self._buffer`; hỗ trợ `Enter`, `Backspace`, `Ctrl+C` (`KeyboardInterrupt` — thoát gọn và gửi `GOODBYE`), `Ctrl+D`/`Ctrl+Z` (`EOFError`), và bỏ qua mã phụ của phím mũi tên/phím chức năng.
2. **Chèn tin nhắn đến không làm mất chữ đang gõ (và chống xuống dòng):**
   - Mọi thao tác in ra `stdout` và cập nhật `self._buffer` đều được bảo vệ bởi `self._lock` (`threading.Lock`) để các luồng nền không bao giờ in đè lên nhau.
   - Khi luồng nhận tin gọi `ui.print_message(msg)` trong lúc người dùng đang gõ (`self._reading == True`), `ConsoleUI` thực hiện 3 bước nguyên tử:
     1. Xóa dòng nhập hiện tại bằng `\r\033[K`.
     2. In `msg + "\n"` vào vị trí đó.
     3. Gọi `_redraw()`: đo độ rộng cột terminal qua `shutil.get_terminal_size().columns - len(self.prompt) - 1` và chỉ hiển thị **phần đuôi vừa 1 dòng** (`"".join(self._buffer)[-max(width, 1):]`) để dòng nhập không bị xuống hàng (vì `\r\033[K` chỉ xóa được 1 dòng), trong khi toàn bộ nội dung đầy đủ vẫn được giữ nguyên trong `self._buffer` và gửi đi khi nhấn `Enter`.
3. **Fallback an toàn:** Nếu chạy trong môi trường không phải TTY (`sys.stdin.isatty() == False`), `ConsoleUI` tự động lùi về `input(self.prompt)`. Để trải nghiệm đầy đủ tính năng không vỡ dòng, hãy chạy `lanchat.py` trong **Windows Terminal / PowerShell / Command Prompt** hoặc terminal hệ thống (tránh cửa sổ output chuyển hướng của IDE).

### 3.4 Ví dụ phiên Console

```text
$ python lanchat.py --name Alice --port 5000
===== LAN CHAT =====
[*] Username: Alice
[*] Listening on TCP port 5000
[*] Broadcasting presence on UDP port 9999
(... bảng lệnh /help được in ngay sau khi khởi động ...)
[+] Bob is online
> /list
===== ONLINE PEERS =====
  1. Bob (192.168.1.12:5000)  online
========================
> /chat Bob
[*] Connected to Bob (192.168.1.12:5000)
[*] Switched to Bob
> Xin chào Bob!
[Alice] Xin chào Bob!
[Bob] Chào Alice, gửi mình file nhé!
> /send slides.pdf
[*] Sending slides.pdf (2.40 MB) to Bob...
[*] Sending slides.pdf: 25%
[*] Sending slides.pdf: 50%
[*] Sending slides.pdf: 75%
[*] Sending slides.pdf: 100% Done.
> /quit
Disconnected.
```

---

## 4. Giao diện Đồ họa (`GUI.py`)

`GUI.py` cung cấp giao diện desktop phong cách Messenger Dark xây dựng bằng **CustomTkinter**, chạy trực tiếp trên backend dùng chung (`protocol.py`, `discovery.py`, `chat_manager.py`, `file_transfer.py`) nên **một máy chạy `GUI.py` và máy kia chạy `lanchat.py` có thể tự phát hiện nhau, nhắn tin và gửi tệp bình thường**.

### 4.1 Cách khởi chạy & Tham số dòng lệnh

```powershell
# Khởi chạy mặc định (mở hộp thoại Cấu hình sau 200ms)
python GUI.py

# Truyền sẵn cấu hình qua dòng lệnh
python GUI.py --name Alice --port 5000 --broadcast 255.255.255.255 --downloads downloads
```

| Tham số | Mặc định | Mô tả |
|---|---|---|
| `--name` | Tên máy tính (đã lọc ký tự cấm, tối đa 32 ký tự) | Tên hiển thị ban đầu trong hộp thoại Cấu hình. |
| `--port` | `5000` | Cổng TCP bắt đầu (tự dò cổng trống qua `find_free_port`). |
| `--broadcast` | `255.255.255.255` | Địa chỉ UDP broadcast. |
| `--downloads` | `downloads` | Thư mục lưu tệp nhận được (đồng bộ vào `file_transfer.DOWNLOAD_DIR`). |

Khi khởi động, `GUI.py` tự động mở hộp thoại **`SettingsDialog`** cho phép chỉnh 4 trường (*Tên hiển thị*, *Cổng TCP bắt đầu*, *Địa chỉ Broadcast*, *Thư mục nhận file*) kèm 2 nút radio cấu hình nhanh (**`Test 1 máy (127.x)`** đặt `127.255.255.255` và **`Mạng LAN / Wi-Fi`** đặt `255.255.255.255`) trước khi lên mạng.

### 4.2 Tính năng chính & Phím tắt

- **Bố cục 3 cột:** Thanh điều hướng (Rail) — Danh sách peer có tìm kiếm, chấm trạng thái, preview tin cuối & badge số tin chưa đọc — Khung chat / Nhật ký hoạt động.
- **Hiển thị hội thoại thông minh:** Gom nhóm tin nhắn liên tiếp trong vòng 5 phút, chèn mốc thời gian sau 15 phút, bảng chọn emoji và nút gửi nhanh `👍`, tự lưu bản nháp riêng cho từng cuộc trò chuyện.
- **Truyền & mở tệp trực quan:** Nút **Gửi File** ngay trên thanh nhập liệu (hoặc `Ctrl+O`), thanh tiến trình gửi/nhận trực tiếp trên khung chat, thẻ tệp có nút **Mở**, menu chuột phải (*Mở tệp*, *Mở thư mục chứa tệp*, *Sao chép tên tệp*), xem trước hình ảnh (`.png`, `.jpg`, `.jpeg`, `.gif`, `.webp`, `.bmp`) và emoji màu khi cài `pillow`.
- **Thông báo:** Toast nổi, cập nhật tiêu đề cửa sổ kèm tổng số tin chưa đọc, phát tiếng bíp & nháy taskbar khi cửa sổ không được focus.
- **Phím tắt:** `Ctrl+K` (tìm peer), `Ctrl+O` (chọn & gửi tệp), `Ctrl+,` (mở lại Cấu hình), `Esc` (đóng hộp thoại / bảng emoji, xóa ô tìm kiếm, hoặc thoát tab Nhật ký hoạt động về khung chat).

### 4.3 Kiến trúc luồng & Ràng buộc dữ liệu riêng của `GUI.py`

- **Cầu nối `BackendAdapter` & `_EventUI`:** Giả lập phương thức `ui.print_message()` để nhận sự kiện từ `ChatManager` và `file_transfer` mà không cần sửa backend dùng chung (`protocol.py`, `discovery.py`, `chat_manager.py`, `file_transfer.py`).
- **Tách luồng an toàn với Tkinter:**
  - Một luồng worker daemon duy nhất (`run_jobs`) lấy và thực thi toàn bộ tác vụ mạng từ hàng đợi `jobs Queue`.
  - Worker, `Discovery.on_event` và `_EventUI` chỉ đẩy sự kiện vào `events Queue` (không chạm trực tiếp widget).
  - Luồng Tk chính chạy vòng `_poll()` chu kỳ **`120 ms`** để đọc tối đa **`200` sự kiện/lượt** (`for _ in range(200)`) từ `events Queue`; khi mở một cuộc trò chuyện, `_show_history()` vẽ dần theo lô **`BATCH = 50` bong bóng tin nhắn/lượt** (giới hạn hiển thị `MAX_RENDERED = 300` tin gần nhất) để không treo giao diện.
- **Ràng buộc dữ liệu bổ sung ở GUI:**
  - Tên người dùng (`valid_username`): độ dài `1–32` ký tự, không có khoảng trắng thừa ở đầu/cuối, không chứa `|`, `[`, `]`, `\r`, `\n`, và không được đặt là `*` hoặc `!`.
  - Tin nhắn (`valid_message_text`): tối đa `4096` ký tự trên 1 dòng (không chứa xuống dòng).
  - Kích thước tệp gửi (`check_file`): tối đa `2 GiB` (`MAX_FILE`).

---

## 5. Hướng dẫn kiểm thử (Testing)

### 5.1 Kiểm thử đơn vị giao thức (Unit Test tự động)

Chạy `test_protocol.py` (dùng `socket.socketpair()`, không cần mở cổng thật):

```powershell
python test_protocol.py
```

Kỳ vọng in `ALL TESTS PASSED` cho đủ **8 kịch bản**:
1. Tin ASCII cơ bản (`"Hello"`).
2. Tiếng Việt UTF-8 nhiều byte (`"Xin chào Việt Nam"`).
3. Nội dung chứa dấu phân cách header (`"Hello|World"`).
4. Ký tự Emoji 4 byte (`"😊"`).
5. Chuỗi rỗng (`""`).
6. Dính gói TCP (`"First"` + `"Second"` gửi liền trong 1 lần `sendall()`).
7. Gói thiếu dữ liệu khi ngắt kết nối sớm (`recv_exact(10)` ném `ConnectionError`).
8. Cắt gói TCP (`b"Hel"` và `b"lo"` gửi tách 2 lần nhưng ghép đủ `b"Hello"`).

### 5.2 Kiểm thử nhiều instance trên 1 máy (Local Loopback Broadcast)

Mở 3 cửa sổ terminal khác nhau trên cùng máy tính (hoặc kết hợp 2 Console + 1 GUI):

```powershell
# Terminal 1 (Console - Alice)
python lanchat.py --name Alice --port 5000 --broadcast 127.255.255.255

# Terminal 2 (Console - Bob)
python lanchat.py --name Bob --port 5001 --broadcast 127.255.255.255

# Terminal 3 (Console hoặc GUI - Charlie)
python lanchat.py --name Charlie --port 5002 --broadcast 127.255.255.255
# Hoặc chạy bản GUI tương thích chéo:
python GUI.py --name Charlie --port 5002 --broadcast 127.255.255.255
```

### 5.3 Kiểm thử thực tế trên 2+ máy cùng mạng LAN / Wi-Fi

1. **Kiểm tra mạng:** Chạy `ipconfig` và `ping <IP_máy_kia>` trên cả hai máy.
2. **Khởi chạy trên 2 máy:** `python lanchat.py --name Alice` (Máy 1) và `python lanchat.py --name Bob` (Máy 2) — dùng broadcast mặc định `255.255.255.255`.
3. **Kiểm tra các kịch bản chức năng & xử lý lỗi:**
   - **Discovery & Status:** Kiểm tra thông báo `[+] ... is online`, `/list`, đổi `/status away` và `/status online`.
   - **Timeout 10s vs. Thoát gọn:**
     - Nhấn `Ctrl+C` hoặc gõ `/quit` sẽ thoát gọn và gửi `GOODBYE` ngay (`offline (goodbye)`).
     - Để kiểm thử **timeout 10 giây** (`offline (timeout)`), hãy đóng cưỡng bức tiến trình peer (đóng cửa sổ terminal hoặc `taskkill /F /PID <pid>`).
   - **Typing-while-receiving:** Gõ dở một câu ở Máy 1 (chưa nhấn Enter), gửi tin từ Máy 2 và xác nhận dòng đang gõ ở Máy 1 được giữ nguyên vẹn.
   - **Truyền tệp song song & Toàn vẹn dữ liệu:** Tạo tệp thử 50 MB và gửi bằng `/send large_demo.bin` trong khi vẫn nhắn tin qua lại:
     ```powershell
     python -c "import os; f=open('large_demo.bin','wb'); [f.write(os.urandom(1048576)) for _ in range(50)]; f.close()"
     Get-FileHash large_demo.bin -Algorithm SHA256
     ```
     So sánh mã SHA-256 trên máy nhận (`Get-FileHash downloads\large_demo.bin -Algorithm SHA256`) để xác nhận toàn vẹn từng byte.
   - **Phân tích gói tin bằng Wireshark:** Bắt gói trên card Wi-Fi/Ethernet với bộ lọc:
     - `udp.port == 9999` — quan sát gói broadcast `HELLO|...` mỗi 3 giây và `GOODBYE|...` khi thoát.
     - `tcp.port == 5000` *(hoặc cổng TCP thực tế in ra lúc khởi động)* — quan sát bắt tay 3 bước TCP (`SYN`, `SYN-ACK`, `ACK`), gói `MSG|...`, và kết nối TCP riêng của `FILE|...`.

---

## 6. Network Protocol Specification v1.0

### 6.1 Network Configuration

| Parameter | Value | Ghi chú |
|---|---|---|
| `UDP_PORT` | `9999` | Cổng cố định phát & nghe UDP Discovery |
| `BROADCAST_IP` | `255.255.255.255` | Có thể đổi sang `127.255.255.255` khi test 1 máy |
| `BROADCAST_INTERVAL` | `3` giây | Chu kỳ gửi gói `HELLO` |
| `PEER_TIMEOUT` | `10` giây | Quá hạn không nhận `HELLO` sẽ loại peer (`time.monotonic()`) |
| `DEFAULT_TCP_PORT` | `5000` | Tự động tìm cổng trống tăng dần qua `find_free_port()` |
| `BUFFER_SIZE` | `4096` bytes | Kích thước khối đọc/ghi socket & chunk truyền tệp |
| `MAX_HEADER_FIELD` | `1024` bytes | Giới hạn độ dài 1 trường header (chống tràn bộ nhớ) |
| `MAX_MESSAGE_SIZE` | `64 KiB` (`65536` bytes) | Giới hạn kích thước 1 tin nhắn UTF-8 (`chat_manager.py`) |
| `DOWNLOAD_DIR` | `downloads` | Thư mục lưu tệp nhận được |
| Encoding | `UTF-8` | Áp dụng cho toàn bộ header và nội dung tin nhắn |

### 6.2 UDP Discovery Protocol

**`HELLO`** — Thông báo sự hiện diện và trạng thái của peer (1 datagram):

```text
HELLO|<name>|<tcp_port>|<status>
```
Ví dụ: `HELLO|Alice|5000|online`

**`GOODBYE`** — Thông báo peer rời khỏi mạng ngay lập tức (gửi trong `Discovery.stop()` khi người dùng `/quit`, nhấn `Ctrl+C` hoặc đóng cửa sổ GUI):

```text
GOODBYE|<name>
```
Ví dụ: `GOODBYE|Alice`

- Địa chỉ IP của peer không gửi trong payload mà lấy trực tiếp từ địa chỉ nguồn `addr[0]` do `recvfrom()` trả về (tránh giả mạo IP và xung đột nhiều card mạng).
- Trạng thái hợp lệ (`VALID_STATUS`): `online`, `away`.

### 6.3 TCP Protocol

So với ví dụ tối giản ở mục 5.2 của đề bài, giao thức bổ sung trường `<sender>` vào đầu mọi frame TCP để kết nối TCP đến (từ cổng tạm ephemeral), kết nối `FILE` dùng một lần và các instance chạy cùng IP tự định danh chính xác:

**`MSG`** — Gửi tin nhắn văn bản:

```text
MSG|<sender>|<byte_length>|<utf-8 payload>
```
Ví dụ: `MSG|Alice|5|Hello`

**`FILE`** — Gửi tệp nhị phân (mở một kết nối TCP riêng, dùng một lần):

```text
FILE|<sender>|<filename>|<size_in_bytes>|<raw file bytes>
```

**`BYE`** — Kết thúc phiên trò chuyện hiện tại:

```text
BYE|<sender>|
```

### 6.4 Message Framing

- Các trường header phân tách bằng ký tự `|`.
- `<byte_length>` và `<size_in_bytes>` luôn tính theo **số byte** (với tin nhắn là `len(text.encode("utf-8"))`), không tính theo số ký tự.
- Dùng `recv_until(sock, b"|")` (và wrapper `_read_field(conn)` trong `chat_manager.py` để bắt lỗi header bị cắt giữa chừng) đọc từng trường header, giới hạn `MAX_HEADER_FIELD = 1024` bytes.
- Dùng `recv_exact(sock, num_bytes)` lặp gọi `sock.recv()` cho tới khi đủ chính xác số byte yêu cầu (xử lý triệt để hiện tượng cắt gói/dính gói của luồng byte TCP).
- Tệp được truyền và ghi ra đĩa theo từng chunk tối đa `4096 bytes` đến khi đủ `<size_in_bytes>`.

### 6.5 Thread Model

Bám sát mục 5.1 của đề bài (bao gồm cập nhật ngày 09/11/2026: *TCP receiver — one per connection*):

| Luồng (Thread) | Thành phần | Chờ đợi (Waits for) | Trách nhiệm |
|---|---|---|---|
| **Main** | `lanchat.py` / `ConsoleUI.read_line()` | Bàn phím | Đọc lệnh (`/list`, `/chat`, `/send`, `/leave`, `/status`, `/help`, `/quit`), gửi tin nhắn |
| **UDP broadcaster** | `Discovery.udp_broadcaster()` | Bộ đếm 3 giây (`stop_event.wait(3)`) | Phát gói `HELLO` định kỳ |
| **UDP listener** | `Discovery.udp_listener()` | Gói UDP (`recvfrom`, timeout 1s) | Giải mã `HELLO`/`GOODBYE`, cập nhật `peers` |
| **Timeout checker** | `Discovery.check_timeout()` | Bộ đếm 1 giây (`stop_event.wait(1)`) | Loại peer quá hạn 10 giây không phản hồi |
| **TCP acceptor** | `ChatManager._acceptor()` | Kết nối mới (`accept`, timeout 1s) | Tạo 1 luồng TCP receiver cho mỗi kết nối đến |
| **TCP receiver (1 / kết nối)** | `ChatManager._receiver()` | Socket của kết nối đó | Xử lý `MSG` (hiển thị / lưu chưa đọc), `FILE` (nhận tệp rồi đóng), hoặc `BYE` |
| **File sender (1 / lượt gửi)** | `file_transfer._send_worker()` | Đọc tệp & gửi TCP | Mở kết nối TCP riêng gửi tệp không chặn luồng chat |

*(Ở bản `GUI.py`, luồng Main là vòng lặp sự kiện Tkinter `_poll()` 120 ms và có thêm 1 luồng worker `run_jobs` điều phối tác vụ mạng qua `jobs`/`events Queue`.)*

### 6.6 Shared Data Structures

Tất cả cấu trúc dữ liệu dùng chung giữa các luồng đều được bảo vệ bằng `threading.Lock()`:

- **`Discovery.peers`** & **`Discovery.warned`** (bảo vệ bởi `Discovery.lock`):
  ```python
  self.peers = {
      "Alice": {
          "ip": "192.168.1.10",
          "port": 5000,
          "status": "online",
          "last_seen": 12345.67  # time.monotonic()
      }
  }
  self.warned = set()  # tập các (name, ip, port) trùng tên đã cảnh báo
  ```
- **`ChatManager.connections`, `ChatManager.peer_socks`, `ChatManager.unread_messages`, `ChatManager.current_partner`** (bảo vệ bởi `ChatManager.lock`):
  ```python
  self.connections = {
      "Alice": <primary_socket>     # socket chính dùng để gửi
  }
  self.peer_socks = {
      "Alice": {<sock_1>, <sock_2>} # toàn bộ socket chat đang sống với peer
  }
  self.unread_messages = {
      "Alice": ["Hello", "Are you there?"]
  }
  self.current_partner = "Alice"    # hoặc None
  ```
- **`ConsoleUI._buffer` & `stdout`** (bảo vệ bởi `ConsoleUI._lock`): Đồng bộ thao tác vẽ lại dòng nhập liệu khi có tin nhắn đến.

### 6.7 Protocol Rules & Error Handling

#### Quy tắc giao thức & Bảo toàn kết nối
- Tên người dùng phải duy nhất trong mạng LAN; nếu nhận `HELLO` trùng tên từ `(ip, port)` khác, hệ thống giữ nguyên peer cũ và chỉ cảnh báo `duplicate_name` **một lần** cho mỗi bộ `(name, ip, port)` (qua `Discovery.warned`) để không lặp mỗi 3 giây.
- UDP listener đặt `SO_REUSEADDR` (và tự động đặt thêm `SO_REUSEPORT` trên hệ điều hành hỗ trợ như macOS/BSD) để cho phép nhiều instance cùng lắng nghe cổng `9999`.
- Các trường header (`name`, `filename`) không được rỗng, không chứa `|`, `\r`, `\n`, và không vượt quá `1024 bytes` UTF-8.
- Nội dung tin nhắn (`payload`) có thể chứa ký tự `|` và tiếng Việt/emoji an toàn, giới hạn tối đa `64 KiB` UTF-8 (kiểm tra ở cả bên gửi và bên nhận).
- Cổng TCP phải nằm trong `1–65535`; kích thước payload/file phải không âm (`>= 0`). Gói UDP sai định dạng hoặc lỗi giải mã UTF-8 bị bỏ qua an toàn.
- **Xử lý khi 2 peer `/chat` nhau cùng lúc:** `ChatManager._register()` lưu mọi socket sống vào `peer_socks[peer]` và chỉ định socket gửi chính trong `connections[peer]` (`setdefault`). Cả hai socket đều được giữ mở để đọc; nếu một socket đóng, `_cleanup()` tự chuyển `connections[peer]` sang socket còn lại trong `peer_socks` và chỉ báo mất kết nối khi không còn socket nào. Khi `/leave` hoặc nhận `BYE`, `_drop_peer()` gọi `shutdown(SHUT_RDWR)` và đóng toàn bộ socket với peer đó.
- **Bảo vệ tệp nhận & Tiến độ 2 chiều:** `file_transfer._open_unique()` dùng `os.path.basename()` chống Path Traversal (`../`) và mở tệp ở chế độ nguyên tử `"xb"` (tự đánh số `(1)`, `(2)` tránh race condition giữa 2 luồng nhận song song). Cả phía gửi và phía nhận đều in tiến độ `25%`, `50%`, `75%`, `100% Done.`; phía gửi kiểm tra nếu tệp bị thay đổi kích thước giữa chừng (`sent != size`).

#### Bảng đối chiếu Xử lý Lỗi (Mục 5.3 của đề bài)

| Tình huống lỗi (Mục 5.3) | Cơ chế xử lý & Thông báo thực tế trong chương trình |
|---|---|
| **Peer đóng kết nối hoặc crash giữa chừng** | Khi nhận `BYE`: in `[*] <sender> left the chat.` và gọi `_drop_peer()`. Khi mất kết nối đột ngột (EOF / `OSError`), `_cleanup()` đóng socket, đặt `current_partner = None` và in `[!] Connection with <peer> closed. Returned to main prompt.` |
| **Kết nối tới người dùng đã offline** | • Nếu peer đã bị xóa khỏi danh sách (`GOODBYE` hoặc quá 10s timeout): `lanchat.py` in `[!] Peer '<arg>' not found or offline.`<br>• Nếu peer vừa crash nhưng chưa quá 10s timeout: `ChatManager.start_chat()` bắt `OSError` khi `connect()` và in `[!] Cannot connect to <name> (<ip>:<port>): <err>` (không crash, giữ nguyên đối tác hiện tại). |
| **Không tìm thấy tệp hoặc truyền tệp bị gián đoạn** | • Tệp không tồn tại: `send_file()` in `[!] File not found: <filepath>`.<br>• Lỗi phía gửi (mất kết nối / tệp bị đổi kích thước): in `[!] File transfer failed (<filename>): <err>`.<br>• Gián đoạn phía nhận (đứt TCP hoặc quá `settimeout(15.0)`): `receive_file()` in `[!] File transfer interrupted from <sender> (<filename>): <err>`, sau đó khối `finally` tự động xóa tệp nhận dở và in `[*] Deleted incomplete file: <dest>`. |
| **Lệnh không hợp lệ hoặc sai cú pháp** | • Lệnh lạ: `[!] Unknown command: <cmd>. Use /help.`<br>• Thiếu tham số: `[!] Usage: /chat <name\|number>`, `[!] Usage: /send <filepath>`, `[!] Usage: /status <online\|away>`.<br>• Trạng thái không hợp lệ: `[!] Invalid status. Choose: online or away.` |
