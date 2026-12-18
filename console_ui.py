import os
import shutil
import sys
import threading

# Trên Windows, dùng msvcrt để lấy handle của cửa sổ Console.
try:
    import msvcrt
    import codecs
    import ctypes
    from ctypes import wintypes
    HAS_MSVCRT = True
except ImportError:
    HAS_MSVCRT = False

# thư viện đọc từng phím bấm trên Linux/ MacOS
try:
    import termios
    import tty
    HAS_TERMIOS = True
except ImportError:
    HAS_TERMIOS = False


class ConsoleUI:
    def __init__(self, prompt="> "):
        self.prompt = prompt
        self._lock = threading.Lock()
        self._buffer = []
        self._reading = False
        if os.name == "nt":
            os.system("")  # hỗ trợ mã xóa dòng ANSI (dùng \033[K) trên Windows CMD

    def _is_raw_tty(self):
        return (HAS_MSVCRT or HAS_TERMIOS) and sys.stdin.isatty()

    def _redraw(self):
        # chỉ hiện phần cuối vừa 1 dòng, vì \r\033[K không xóa được dòng đã bị xuống hàng
        width = shutil.get_terminal_size().columns - len(self.prompt) - 1
        visible = "".join(self._buffer)[-max(width, 1):]
        sys.stdout.write(f"\r\033[K{self.prompt}{visible}")
        sys.stdout.flush()

    def set_prompt(self, prompt):
        with self._lock:
            self.prompt = prompt
            if self._reading:
                self._redraw()

    def print_message(self, message):
        # in thông báo mà không làm hỏng dòng người dùng đang gõ dở
        with self._lock:
            # nếu mà đang gõ và có thể đọc từng phím trong terminal
            if self._reading and self._is_raw_tty():
                sys.stdout.write(f"\r\033[K{message}\n")
                self._redraw()
            else:
                sys.stdout.write(f"{message}\n")
                sys.stdout.flush()

    # đọc 1 phím khi người dùng gõ vào trên linux/ mac
    def _read_key_posix(self):
        ch = sys.stdin.read(1)
        # kiểm tra esc = /x1b
        if ch == "\x1b" and sys.stdin.read(1) == "[":
            sys.stdin.read(1)  # bỏ qua mã phím mũi tên trên Linux/macOS, bỏ ký tự thứ 3 khi gõ esc ( A, B, C, D)
            return ""
        return ch

    def _read_line_windows(self):
        # ReadConsoleW trả thẳng ký tự Unicode nên "à" (\xe0) không bị nhầm với phím đặc biệt
        k32 = ctypes.windll.kernel32
        handle = wintypes.HANDLE(msvcrt.get_osfhandle(sys.stdin.fileno()))
        old_mode = wintypes.DWORD()
        k32.GetConsoleMode(handle, ctypes.byref(old_mode))
        # tắt PROCESSED_INPUT | LINE_INPUT | ECHO_INPUT | VIRTUAL_TERMINAL_INPUT
        k32.SetConsoleMode(handle, old_mode.value & ~0x0207)

        unit, count = ctypes.c_uint16(), wintypes.DWORD()
        decoder = codecs.getincrementaldecoder("utf-16-le")(errors="replace")

        def read_key():
            ok = k32.ReadConsoleW(handle, ctypes.byref(unit), 1, ctypes.byref(count), None)
            if not ok or not count.value:
                raise EOFError
            return decoder.decode(bytes(unit))

        try:
            return self._read_loop(read_key)
        finally:
            k32.SetConsoleMode(handle, old_mode.value)

    def _read_loop(self, get_key):
        while True:
            ch = get_key()
            if not ch:
                continue
            # xử lí các phím đặc biệt bằng cách tạo lỗi để thoát chương trình
            # Ctrl + C
            if ch == "\x03":
                raise KeyboardInterrupt
            # Ctrl + D / Ctrl + Z, mô phỏng hành vi hết luồng nhập của input (End of file)
            if ch in ("\x04", "\x1a"):
                raise EOFError
            # Enter
            if ch in ("\r", "\n"):
                with self._lock:
                    line = "".join(self._buffer)
                    self._buffer.clear()
                    self._reading = False
                    sys.stdout.write("\n")
                    sys.stdout.flush()
                return line
            # backspace (trên Windows / linux/ macos)
            if ch in ("\x08", "\x7f"):
                with self._lock:
                    if self._buffer:
                        self._buffer.pop()
                        self._redraw()
            elif ch.isprintable():
                with self._lock:
                    self._buffer.append(ch)
                    self._redraw()

    def read_line(self):
        if not self._is_raw_tty():
            return input(self.prompt)
        # khóa để bắt đầu thiết lập trạng thái đọc
        with self._lock:
            self._buffer.clear()
            self._reading = True
            self._redraw()

        try:
            if HAS_MSVCRT:
                return self._read_line_windows()

            fd = sys.stdin.fileno()
            old = termios.tcgetattr(fd)
            try:
                tty.setcbreak(fd)
                return self._read_loop(self._read_key_posix)
            finally:
                termios.tcsetattr(fd, termios.TCSADRAIN, old)
        finally:
            with self._lock:
                self._reading = False
