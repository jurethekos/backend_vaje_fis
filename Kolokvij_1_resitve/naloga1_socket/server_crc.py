import socket
from typing import Optional


HEADER_LENGTH = 10
HOST = "0.0.0.0"
PORT = 1240
BUFFER_SIZE = 4096


def recv_exact(sock: socket.socket, size: int) -> bytes:
    chunks = []
    received = 0
    while received < size:
        chunk = sock.recv(min(BUFFER_SIZE, size - received))
        if not chunk:
            raise ConnectionError("Povezava je bila prekinjena med branjem sporocila.")
        chunks.append(chunk)
        received += len(chunk)
    return b"".join(chunks)


def decode_tripled_message(payload: bytes) -> bytes:
    if len(payload) % 3 != 0:
        raise ValueError("Vsebina ni veljavna: dolzina ni deljiva s 3.")

    part_length = len(payload) // 3
    copy_a = payload[:part_length]
    copy_b = payload[part_length : 2 * part_length]
    copy_c = payload[2 * part_length :]

    if copy_a == copy_b or copy_a == copy_c:
        return copy_a
    if copy_b == copy_c:
        return copy_b

    repaired = bytearray()
    for index in range(part_length):
        options = [copy_a[index], copy_b[index], copy_c[index]]
        if options[0] == options[1] or options[0] == options[2]:
            repaired.append(options[0])
        elif options[1] == options[2]:
            repaired.append(options[1])
        else:
            raise ValueError(
                "Ni mogoce enolicno popraviti sporocila. Naloga predpostavlja najvec eno napako."
            )
    return bytes(repaired)


def receive_message(sock: socket.socket) -> Optional[bytes]:
    header = sock.recv(HEADER_LENGTH)
    if not header:
        return None

    payload_length = int(header.decode("utf-8").strip())
    payload = recv_exact(sock, payload_length)
    return decode_tripled_message(payload)


def send_reply(sock: socket.socket, message: str) -> None:
    data = message.encode("utf-8")
    header = f"{len(data):<{HEADER_LENGTH}}".encode("utf-8")
    sock.sendall(header + data)


def main() -> None:
    with socket.socket(socket.AF_INET, socket.SOCK_STREAM) as server_socket:
        server_socket.setsockopt(socket.SOL_SOCKET, socket.SO_REUSEADDR, 1)
        server_socket.bind((HOST, PORT))
        server_socket.listen()

        print(f"Streznik posluša na {HOST}:{PORT}")

        while True:
            client_socket, address = server_socket.accept()
            with client_socket:
                print(f"Povezan odjemalec: {address[0]}:{address[1]}")
                try:
                    message = receive_message(client_socket)
                    if message is None:
                        print("Odjemalec ni poslal sporocila.")
                        continue

                    decoded = message.decode("utf-8")
                    print(f"Obnovljeno sporocilo: {decoded}")
                    send_reply(client_socket, f"OK: {decoded}")
                except Exception as exc:
                    print(f"Napaka pri sprejemu: {exc}")
                    send_reply(client_socket, f"NAPAKA: {exc}")


if __name__ == "__main__":
    main()
