import socket  # noqa: F401


def main():
    server = socket.create_server(("localhost", 9092))
    conn, addr = server.accept()

    correlation_id = 7
    corr_byte = correlation_id.to_bytes(8, "big")
    conn.send(corr_byte)
    conn.close()

if __name__ == "__main__":
    main()
