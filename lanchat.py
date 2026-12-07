"""Start one LAN chat peer using only Python's standard library."""

import argparse
from ipaddress import IPv4Address
from pathlib import Path

from chat import ChatNode
from console_ui import Console
from protocol import valid_name

HELP = """Commands
  /list                   List discovered peers
  /chat <name or number>  Select a peer, including any unread messages
  /send <path>            Send a file to the current peer
  /leave                  Close the current conversation
  /status online|away     Update your availability
  /help                   Show commands
  /quit                   Exit
  Any other text          Send a message to the current peer"""


def port_number(value):
    try:
        port = int(value)
    except ValueError as error:
        raise argparse.ArgumentTypeError("Expected a port number") from error
    if not 1 <= port <= 65535:
        raise argparse.ArgumentTypeError("Port must be between 1 and 65535")
    return port


def arguments(argv=None):
    parser = argparse.ArgumentParser(description=__doc__)
    parser.add_argument("--name", required=True, help="display name, at most 32 characters")
    parser.add_argument("--port", type=port_number, default=5001, help="TCP listener port (default: 5001)")
    parser.add_argument("--udp-port", type=port_number, default=9999, help="shared discovery port (default: 9999)")
    parser.add_argument("--bind", type=IPv4Address, default=IPv4Address("0.0.0.0"), help="local IPv4 interface")
    parser.add_argument("--broadcast", type=IPv4Address, default=IPv4Address("255.255.255.255"),
                        help="IPv4 broadcast destination; set the subnet broadcast for a VM")
    parser.add_argument("--downloads", type=Path, default=Path("downloads"), help="destination for received files")
    args = parser.parse_args(argv)
    if not valid_name(args.name):
        parser.error("--name must contain 1 to 32 printable characters with no leading or trailing spaces")
    return args


class CommandLoop:
    def __init__(self, node, console):
        self.node = node
        self.console = console
        self.numbered_peers = []

    def list_peers(self):
        peers = self.node.discovery.peers()
        self.numbered_peers = [peer.id for peer in peers]
        if not peers:
            self.console.emit("No peers discovered yet.")
            return
        lines = [
            f"{index:>2}. {peer.name}  {peer.address}:{peer.port}  [{peer.status}]"
            for index, peer in enumerate(peers, 1)
        ]
        self.console.emit("\n".join(lines))

    def resolve(self, value):
        if not value:
            raise ValueError("Usage: /chat <name or number>")
        if value.isascii() and value.isdecimal():
            number = int(value) if len(value) <= 8 else 0
            if 1 <= number <= len(self.numbered_peers):
                peer = self.node.discovery.get(self.numbered_peers[number - 1])
                if peer is None:
                    raise ValueError("That peer is offline. Run /list again.")
                return peer
        matches = [peer for peer in self.node.discovery.peers() if peer.name.casefold() == value.casefold()]
        if not matches:
            raise ValueError(f"Peer not found: {value}. Run /list to refresh.")
        if len(matches) > 1:
            raise ValueError("Multiple peers have this name. Run /list and use the number.")
        return matches[0]

    def execute(self, line):
        if not line.strip():
            return True
        if not line.startswith("/"):
            self.node.send_message(line)
            return True
        parts = line.split(maxsplit=1)
        command = parts[0].casefold()
        value = parts[1].strip() if len(parts) > 1 else ""
        if command == "/list" and not value:
            self.list_peers()
        elif command == "/chat":
            self.node.open_chat(self.resolve(value))
        elif command == "/send":
            if len(value) >= 2 and value[0] == value[-1] and value[0] in ("'", '"'):
                value = value[1:-1]
            if not value:
                raise ValueError("Usage: /send <path>")
            self.node.send_path(value)
        elif command == "/status":
            self.node.discovery.set_status(value.casefold())
            self.console.emit(f"Your status is {value.casefold()}.")
        elif command == "/leave" and not value:
            self.node.leave()
        elif command == "/help" and not value:
            self.console.emit(HELP)
        elif command == "/quit" and not value:
            return False
        else:
            raise ValueError("Invalid command. Use /help.")
        return True

    def run(self):
        while True:
            try:
                if not self.execute(self.console.read()):
                    return
            except (EOFError, KeyboardInterrupt):
                return
            except (OSError, ValueError) as error:
                self.console.emit(f"Error: {error}")


def main(argv=None):
    args = arguments(argv)
    console = Console()
    node = ChatNode(args.name, args.port, args.udp_port, str(args.bind), str(args.broadcast),
                    args.downloads, console.emit)
    try:
        node.start()
        console.emit(f"{args.name} is listening on TCP {args.bind}:{node.port}. "
                     f"UDP discovery uses port {args.udp_port}. Type /help.")
        CommandLoop(node, console).run()
    except OSError as error:
        console.emit(f"Could not start LAN Chat: {error}")
        return 1
    finally:
        node.close()
    return 0


if __name__ == "__main__":
    raise SystemExit(main())
