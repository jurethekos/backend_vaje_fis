import socket


HEADER_LENGTH = 10
HOST = "127.0.0.1"
PORT = 1240


def encode_tripled_message(message: str) -> bytes:
    data = message.encode("utf-8")
    return data + data + data


def send_message(message: str) -> None:
    payload = encode_tripled_message(message)
    header = f"{len(payload):<{HEADER_LENGTH}}".encode("utf-8")

    with socket.socket(socket.AF_INET, socket.SOCK_STREAM) as sock:
        sock.connect((HOST, PORT))
        sock.sendall(header + payload)

        reply_header = sock.recv(HEADER_LENGTH)
        reply_length = int(reply_header.decode("utf-8").strip())
        reply = sock.recv(reply_length).decode("utf-8")
        print(reply)


def main() -> None:
    while True:
        message = input("Vpisi sporocilo (prazen vnos za konec): ").strip()
        if not message:
            break
        send_message(message)


if __name__ == "__main__":
    main()
