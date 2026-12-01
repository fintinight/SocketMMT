"""Single-line terminal editor whose input survives background notifications."""

import codecs
from contextlib import contextmanager
import os
import shutil
import sys
from threading import Lock
import unicodedata


def cell_width(char):
    if unicodedata.combining(char):
        return 0
    return 2 if unicodedata.east_asian_width(char) in ("W", "F") else 1


@contextmanager
def terminal_keys():
    if os.name == "nt":
        with windows_keys() as read:
            yield read
    else:
        import termios
        import tty

        descriptor = sys.stdin.fileno()
        saved = termios.tcgetattr(descriptor)
        decoder = codecs.getincrementaldecoder(sys.stdin.encoding or "utf-8")(errors="replace")
        tty.setcbreak(descriptor)

        def read():
            while True:
                byte = os.read(descriptor, 1)
                if not byte:
                    raise EOFError
                char = decoder.decode(byte)
                if char:
                    return char

        try:
            yield read
        finally:
            termios.tcsetattr(descriptor, termios.TCSADRAIN, saved)


@contextmanager
def windows_keys():
    import ctypes
    from ctypes import wintypes
    import msvcrt

    api = ctypes.WinDLL("kernel32", use_last_error=True)
    api.GetConsoleMode.argtypes = [wintypes.HANDLE, ctypes.POINTER(wintypes.DWORD)]
    api.SetConsoleMode.argtypes = [wintypes.HANDLE, wintypes.DWORD]
    api.ReadConsoleW.argtypes = [
        wintypes.HANDLE, ctypes.c_void_p, wintypes.DWORD,
        ctypes.POINTER(wintypes.DWORD), ctypes.c_void_p,
    ]
    handle = msvcrt.get_osfhandle(sys.stdin.fileno())
    saved = wintypes.DWORD()
    if not api.GetConsoleMode(handle, ctypes.byref(saved)):
        raise ctypes.WinError(ctypes.get_last_error())
    processed_input, line_input, echo_input = 1, 2, 4
    if not api.SetConsoleMode(handle, saved.value & ~(processed_input | line_input | echo_input)):
        raise ctypes.WinError(ctypes.get_last_error())
    decoder = codecs.getincrementaldecoder("utf-16-le")(errors="replace")

    def read():
        unit = ctypes.c_uint16()
        count = wintypes.DWORD()
        while True:
            if not api.ReadConsoleW(handle, ctypes.byref(unit), 1, ctypes.byref(count), None):
                raise ctypes.WinError(ctypes.get_last_error())
            if not count.value:
                raise EOFError
            char = decoder.decode(unit.value.to_bytes(2, "little"))
            if char:
                return char

    try:
        yield read
    finally:
        api.SetConsoleMode(handle, saved.value)


class Console:
    def __init__(self):
        self._lock = Lock()
        self._interactive = sys.stdin.isatty() and sys.stdout.isatty()
        self._typing = False
        self._buffer = []
        self._visible_width = 0

    def _erase(self):
        # The viewport uses at most columns - 1, so the cursor stays on one row.
        sys.stdout.write("\r" + " " * self._visible_width + "\r")
        self._visible_width = 0

    def _draw(self):
        available = max(8, shutil.get_terminal_size(fallback=(80, 24)).columns - 1)
        limit = available - 4
        chars = []
        width = 0
        for char in reversed(self._buffer):
            width += cell_width(char)
            if width > limit:
                break
            chars.append(char)
        prefix = "> " if len(chars) == len(self._buffer) else "> … "
        text = prefix + "".join(reversed(chars))
        self._visible_width = sum(cell_width(char) for char in text)
        sys.stdout.write(text)

    def emit(self, text):
        with self._lock:
            if self._typing:
                self._erase()
            print(text, flush=False)
            if self._typing:
                self._draw()
            sys.stdout.flush()

    def read(self):
        if not self._interactive:
            return input()
        with self._lock:
            self._buffer = []
            self._typing = True
            self._draw()
            sys.stdout.flush()
        escape = ""
        try:
            with terminal_keys() as key:
                while True:
                    char = key()
                    if char in ("\x03", "\x04", "\x1a"):
                        raise EOFError
                    if char == "\x1b":
                        escape = "start"
                        continue
                    if escape == "start":
                        escape = "sequence" if char in ("[", "O") else ""
                        if escape:
                            continue
                    elif escape == "sequence":
                        if "@" <= char <= "~":
                            escape = ""
                        continue
                    if char in ("\r", "\n"):
                        return "".join(self._buffer)
                    with self._lock:
                        if char in ("\x08", "\x7f"):
                            if self._buffer:
                                self._buffer.pop()
                        elif char.isprintable() and char and len(self._buffer) < 8192:
                            self._buffer.append(char)
                        else:
                            continue
                        self._erase()
                        self._draw()
                        sys.stdout.flush()
        finally:
            with self._lock:
                self._typing = False
                self._visible_width = 0
                print(flush=True)
