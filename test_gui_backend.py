"""Compatibility checks for the GUI backend and protocol helpers from main."""

import errno
from pathlib import Path
import socket
from tempfile import TemporaryDirectory
from threading import Event
from time import monotonic, sleep
import unittest
from unittest.mock import call, patch
import uuid

from chat import ChatNode
from discovery import Discovery, Peer, find_free_port
from protocol import (
    ProtocolError, encode, packet, pack_hello, parse_udp_packet,
    recv_exact, recv_frame, send_frame,
)


class FramingCompatibilityTests(unittest.TestCase):
    def socket_pair(self):
        sender, receiver = socket.socketpair()
        self.addCleanup(sender.close)
        self.addCleanup(receiver.close)
        sender.settimeout(3)
        receiver.settimeout(3)
        return sender, receiver

    def test_json_frames_preserve_unicode_and_boundaries(self):
        sender, receiver = self.socket_pair()
        messages = [packet("chat_text", text="Xin chào | 😊"), packet("chat_text", text="Second")]
        for message in messages:
            send_frame(sender, message)
        sender.shutdown(socket.SHUT_WR)
        for message in messages:
            self.assertEqual(recv_frame(receiver), message)
        self.assertIsNone(recv_frame(receiver))

    def test_incomplete_payload_supports_both_error_contracts(self):
        sender, receiver = self.socket_pair()
        sender.sendall(b"partial")
        sender.shutdown(socket.SHUT_WR)
        with self.assertRaises(ConnectionError) as caught:
            recv_exact(receiver, 10)
        self.assertIsInstance(caught.exception, ProtocolError)

    def test_negative_length_is_rejected(self):
        _, receiver = self.socket_pair()
        with self.assertRaises(ValueError):
            recv_exact(receiver, -1)

    def test_main_udp_helpers_remain_available(self):
        self.assertEqual(parse_udp_packet(pack_hello("Alice", 5000, "away")), {
            "type": "HELLO", "name": "Alice", "port": 5000, "status": "away",
        })


class DiscoveryCompatibilityTests(unittest.TestCase):
    def test_gui_peer_api_and_presence_validation(self):
        local_id, remote_id = uuid.uuid4().hex, uuid.uuid4().hex
        discovery = Discovery(local_id, "Alice", 5001, 9999, "127.0.0.1", "127.255.255.255", lambda _: None)
        presence = packet("presence", id=remote_id, name="Bob", port=5002, status="online")
        discovery._remember(encode(presence), "127.0.0.1")
        peer = discovery.get(remote_id)
        self.assertIsInstance(peer, Peer)
        self.assertEqual(discovery.peers(), [peer])
        self.assertEqual((peer.name, peer.address, peer.port), ("Bob", "127.0.0.1", 5002))
        discovery._remember(encode({**presence, "port": 0}), "127.0.0.1")
        discovery._remember(b"invalid datagram", "127.0.0.1")
        self.assertEqual(discovery.get(remote_id), peer)

    def test_free_port_helper_skips_busy_ports(self):
        with patch("discovery.socket.socket") as socket_factory:
            probe = socket_factory.return_value.__enter__.return_value
            probe.bind.side_effect = [OSError("busy"), None]
            self.assertEqual(find_free_port(5000), 5001)
        with self.assertRaises(ValueError):
            find_free_port(0)


class ChatIntegrationTests(unittest.TestCase):
    def wait_for(self, condition):
        deadline = monotonic() + 5
        while monotonic() < deadline:
            if condition():
                return
            sleep(0.01)
        self.fail("Timed out waiting for the peer")

    def test_listener_retries_only_busy_ports_and_advertises_bound_port(self):
        node = ChatNode("Alice", 5001, 9999, "127.0.0.1", "127.255.255.255", ".", lambda _: None)
        with patch("chat.socket.socket") as create, patch.object(node.discovery, "start"), patch.object(node, "_spawn"):
            listener = create.return_value
            listener.bind.side_effect = [OSError(errno.EADDRINUSE, "busy")] * 2 + [None]
            listener.getsockname.return_value = ("127.0.0.1", 5003)
            node.start()
            self.assertEqual(listener.bind.call_args_list,
                             [call(("127.0.0.1", port)) for port in (5001, 5002, 5003)])
            self.assertEqual(node.port, 5003)
            self.assertEqual(node.discovery.tcp_port, 5003)
            listener.bind.reset_mock()
            listener.bind.side_effect = OSError(errno.EADDRNOTAVAIL, "invalid interface")
            with self.assertRaises(OSError) as caught:
                node.start()
            self.assertEqual(caught.exception.errno, errno.EADDRNOTAVAIL)
            listener.bind.assert_called_once()

    def test_two_peers_chat_and_transfer_file(self):
        with TemporaryDirectory() as directory:
            root = Path(directory)
            reservations = [socket.socket(), socket.socket()]
            try:
                for reservation in reservations:
                    reservation.bind(("127.0.0.1", 0))
                ports = [reservation.getsockname()[1] for reservation in reservations]
            finally:
                for reservation in reservations:
                    reservation.close()

            confirmed = Event()
            def emit(message):
                if message.startswith("File confirmed by receiver:"):
                    confirmed.set()

            alice = ChatNode("Alice", ports[0], 9999, "127.0.0.1", "127.255.255.255", root / "alice", emit)
            bob = ChatNode("Bob", ports[1], 9999, "127.0.0.1", "127.255.255.255", root / "bob", lambda _: None)
            try:
                # Exercise real TCP chat/file connections without LAN broadcasts.
                with patch.object(Discovery, "start"):
                    alice.start()
                    bob.start()
                bob_peer = Peer(bob.id, bob.name, "127.0.0.1", bob.port, "online", monotonic())
                alice_peer = Peer(alice.id, alice.name, "127.0.0.1", alice.port, "online", monotonic())
                alice.open_chat(bob_peer)
                bob.open_chat(alice_peer)
                alice.send_message("Xin chào | 😊")
                bob.send_message("Hello Alice")
                self.wait_for(lambda: len(bob.view_state(alice.id)["history"]) == 2)
                self.wait_for(lambda: len(alice.view_state(bob.id)["history"]) == 2)
                self.assertIn(("Alice", "Xin chào | 😊"), bob.view_state(alice.id)["history"])
                self.assertIn(("Bob", "Hello Alice"), alice.view_state(bob.id)["history"])

                source = root / "payload.bin"
                payload = bytes(range(256)) * 300
                source.write_bytes(payload)
                alice.send_path(source)
                self.assertTrue(confirmed.wait(5), "Receiver did not confirm file transfer")
                self.assertEqual((root / "bob" / source.name).read_bytes(), payload)

                alice.leave()
                self.wait_for(lambda: not bob.view_state()["connected"])
            finally:
                alice.close()
                bob.close()


if __name__ == "__main__":
    unittest.main()
