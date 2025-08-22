import socket  # noqa: F401


def main():
    server = socket.create_server(("localhost", 9092))
    conn, addr = server.accept()

    data = conn.recv(1024)
    corr_byte = data[8:12]
    conn.send(corr_byte)
    conn.close()

if __name__ == "__main__":
    main()
