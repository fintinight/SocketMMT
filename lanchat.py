import argparse

from chat_manager import ChatManager
from console_ui import ConsoleUI
from discovery import Discovery, find_free_port
from file_transfer import send_file
from protocol import validate_field


def show_peers(discovery, ui):
    peers = discovery.get_peers()

    if not peers:
        ui.print_message("No online peers.")
        return []

    ui.print_message("\n===== ONLINE PEERS =====")
    for index, (name, info) in enumerate(peers.items(), start=1):
        ui.print_message(
            f"  {index}. {name} ({info['ip']}:{info['port']})  {info['status']}"
        )
    ui.print_message("========================")
    return list(peers)


def resolve_peer(discovery, target, listed):
    peers = discovery.get_peers()

    # dùng số để chat
    if target.isdigit():
        idx = int(target)
        # số được tính theo lần /list gần nhất, tránh chọn nhầm khi danh sách thay đổi
        names = listed or list(peers)
        if not 1 <= idx <= len(names):
            return None, None
        target = names[idx - 1]

    # dùng tên để chat
    info = peers.get(target)
    if info is not None:
        return target, info

    return None, None


def show_help(ui):
    ui.print_message("""
Available commands:
  /list                             Show online peers with number, name, IP and status
  /chat <name|number>               Open a chat with the selected user (TCP)
  <any text>                        Send a message to the current chat partner
  /send <file>                      Send a file to the current chat partner
  /leave                            Close the current chat
  /status <online|away>             Change your status (UDP)
  /help                             Show all commands
  /quit                             Exit the program
""")


def main():
    parser = argparse.ArgumentParser(description="LAN Chat & File Sharing")
    parser.add_argument("--name", help="Your display username")
    parser.add_argument("--port", type=int, default=5000, help="Starting TCP port")
    parser.add_argument(
        "--broadcast",
        default="255.255.255.255",
        help="UDP broadcast IP (use 127.255.255.255 for local testing)"
    )

    args = parser.parse_args()

    name = args.name or input("Enter username: ").strip()
    if not name:
        print("Username cannot be empty.")
        return
    try:
        validate_field(name)
    except ValueError as e:
        print(f"Invalid username: {e}")
        return

    port = find_free_port(args.port)
    ui = ConsoleUI(prompt="> ")

    def on_peer_event(event, peer_name, info):
        if event == "online":
            ui.print_message(f"[+] {peer_name} is online")
        elif event == "offline":
            ui.print_message(f"[-] {peer_name} is offline ({info['reason']})")
        elif event == "status_changed":
            ui.print_message(f"[*] {peer_name}: {info['status']}")
        elif event == "duplicate_name":
            ui.print_message(f"[!] Duplicate username: {peer_name}")

    discovery = Discovery(
        name=name,
        tcp_port=port,
        broadcast_ip=args.broadcast,
        on_event=on_peer_event
    )
    chat_manager = ChatManager(name=name, tcp_port=port, ui=ui)

    # bật tpc server chờ kết nối vào trước khi gửi tín hiệu HELLO
    chat_manager.start()
    discovery.start()

    ui.print_message("\n===== LAN CHAT =====")
    ui.print_message(f"[*] Username: {name}")
    ui.print_message(f"[*] Listening on TCP port {port}")
    ui.print_message("[*] Broadcasting presence on UDP port 9999")
    show_help(ui)

    listed = []  # tên theo thứ tự của lần /list gần nhất

    try:
        while True:
            raw_line = ui.read_line()
            line = raw_line.strip()

            if not line:
                continue

            # xử lí commands
            if line.startswith("/"):
                # cắt dấu cách (nếu có) để chia thành 2 phần
                parts = line.split(maxsplit=1)
                cmd = parts[0].lower()
                arg = parts[1].strip() if len(parts) > 1 else ""

                if cmd == "/list":
                    listed = show_peers(discovery, ui)

                elif cmd == "/chat":
                    if not arg:
                        ui.print_message("[!] Usage: /chat <name|number>")
                        continue
                    target_name, peer_info = resolve_peer(discovery, arg, listed)
                    if not target_name:
                        ui.print_message(f"[!] Peer '{arg}' not found or offline.")
                        continue
                    chat_manager.start_chat(target_name, peer_info)

                elif cmd == "/send":
                    filepath = arg.strip().strip('"').strip("'")
                    if not filepath:
                        ui.print_message("[!] Usage: /send <filepath>")
                        continue
                    partner = chat_manager.current_partner
                    if not partner:
                        ui.print_message("[!] Not in a chat. Use /chat <name|number> to connect with the user first.")
                        continue
                    peer_info = discovery.get_peer(partner)
                    if not peer_info:
                        ui.print_message(f"[!] Cannot send file: {partner} is offline.")
                        continue
                    send_file(name, partner, peer_info["ip"], peer_info["port"], filepath, ui)

                elif cmd == "/leave":
                    chat_manager.leave_chat()

                elif cmd == "/status":
                    if not arg:
                        ui.print_message("[!] Usage: /status <online|away>")
                        continue
                    try:
                        discovery.set_status(arg)
                        ui.print_message(f"[*] Status: {arg}")
                    except ValueError:
                        ui.print_message("[!] Invalid status. Choose: online or away.")

                elif cmd == "/help":
                    show_help(ui)

                elif cmd == "/quit":
                    break

                else:
                    ui.print_message(f"[!] Unknown command: {cmd}. Use /help.")

            else:
                # gửi tin nhắn bình thường
                chat_manager.send_chat_message(raw_line)

    except (KeyboardInterrupt, EOFError):
        pass
    finally:
        chat_manager.stop()
        discovery.stop()
        ui.print_message("\nDisconnected.")


if __name__ == "__main__":
    main()