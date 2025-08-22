import socket  # noqa: F401


def main():
    server = socket.create_server(("localhost", 9092))
    conn, addr = server.accept()

    data = conn.recv(1024)

    message_bytes = data[:4]
    corr_byte = data[8:12]
    correlation_id = int.from_bytes(corr_byte, "big")
    print(f"Received request with correlation ID: {correlation_id}")

    conn.sendall(message_bytes + corr_byte)
    conn.close()

if __name__ == "__main__":
    main()
