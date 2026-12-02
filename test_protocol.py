
import socket
from protocol import *


def test_message(text):
    sender, receiver = socket.socketpair()

    packet = pack_message("Alice", text)
    sender.sendall(packet)

    msg_type = recv_until(receiver)
    name = recv_until(receiver)
    length = int(recv_until(receiver))
    data = recv_exact(receiver, length)

    assert msg_type == "MSG"
    assert name == "Alice"
    assert data.decode("utf-8") == text

    sender.close()
    receiver.close()

    print("PASS:", text)


test_message("Hello")
test_message("Xin chào Việt Nam")
test_message("Hello|World")
test_message("😊")
test_message("")


# Test nhiều packet liên tiếp
sender, receiver = socket.socketpair()

sender.sendall(
    pack_message("Alice", "First") +
    pack_message("Alice", "Second")
)

for expected in ["First", "Second"]:
    assert recv_until(receiver) == "MSG"
    assert recv_until(receiver) == "Alice"

    length = int(recv_until(receiver))
    data = recv_exact(receiver, length)

    assert data.decode("utf-8") == expected

sender.close()
receiver.close()

print("PASS: Multiple packets")


# Test packet bị thiếu dữ liệu
sender, receiver = socket.socketpair()

sender.sendall(b"Hello")
sender.close()

try:
    recv_exact(receiver, 10)
except ConnectionError:
    print("PASS: Incomplete payload")
else:
    raise AssertionError("Expected ConnectionError")
finally:
    receiver.close()


# Test dữ liệu bị chia nhỏ
sender, receiver = socket.socketpair()

sender.sendall(b"Hel")
sender.sendall(b"lo")

assert recv_exact(receiver, 5) == b"Hello"

sender.close()
receiver.close()

print("PASS: Split payload")

print("\nALL TESTS PASSED")
