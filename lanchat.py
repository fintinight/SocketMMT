
import argparse

from discovery import Discovery, find_free_port


def on_peer_event(event, name, info):
    if event == "online":
        print(f"\n[+] {name} is online")

    elif event == "offline":
        print(f"\n[-] {name} is offline ({info['reason']})")

    elif event == "status_changed":
        print(f"\n[*] {name}: {info['status']}")

    elif event == "duplicate_name":
        print(f"\n[!] Duplicate username: {name}")


def show_peers(discovery):
    peers = discovery.get_peers()

    if not peers:
        print("No online peers.")
        return

    print("\n===== ONLINE PEERS =====")

    for index, (name, info) in enumerate(
        peers.items(), start=1
    ):
        print(
            f"{index}. {name} | "
            f"{info['ip']}:{info['port']} | "
            f"{info['status']}"
        )

    print("========================")


def show_help():
    print("""
Available commands:

/list             Show online peers
/status online    Set status to online
/status away      Set status to away
/status offline   Set status to offline
/help             Show commands
/quit             Exit program
""")


def main():
    parser = argparse.ArgumentParser()

    parser.add_argument("--name")
    parser.add_argument("--port", type=int, default=5000)
    parser.add_argument(
        "--broadcast",
        default="255.255.255.255"
    )

    args = parser.parse_args()

    name = args.name or input("Enter username: ").strip()
    port = find_free_port(args.port)

    discovery = Discovery(
        name=name,
        tcp_port=port,
        broadcast_ip=args.broadcast,
        on_event=on_peer_event
    )

    discovery.start()

    print("\n===== LAN CHAT =====")
    print(f"Username: {name}")
    print(f"TCP port: {port}")
    print("UDP discovery started.")

    show_help()

    try:
        while True:
            command = input("> ").strip()

            if command == "/list":
                show_peers(discovery)

            elif command.startswith("/status "):
                status = command.split(maxsplit=1)[1]

                try:
                    discovery.set_status(status)
                    print(f"Status: {status}")
                except ValueError:
                    print("Invalid status.")

            elif command == "/help":
                show_help()

            elif command == "/quit":
                break

            else:
                print("Unknown command. Use /help.")

    except (KeyboardInterrupt, EOFError):
        pass

    finally:
        discovery.stop()
        print("\nDisconnected.")


if __name__ == "__main__":
    main()
