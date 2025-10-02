import socket  # noqa: F401

def main():
    server = socket.create_server(("localhost", 9092))
    conn, addr = server.accept()

    data = conn.recv(1024)

    message_bytes = data[:4]
    corr_bytes = data[8:12]
    version_bytes = data[6:8]

    print(f'Received request with correlation ID: {int.from_bytes(corr_bytes, "big")}')
    print(f'Version: {int.from_bytes(version_bytes, "big")}')

    if int.from_bytes(version_bytes, "big") == 4:
        error_code = 0
        api_key = 18
        error_bytes = int.to_bytes(error_code, 2, "big")
        api_key_bytes = int.to_bytes(api_key, 2, "big")
        conn.sendall(message_bytes + corr_bytes + error_bytes + api_key_bytes)

    else:
        error_code = 35
        error_bytes = int.to_bytes(error_code, 2, "big")
        conn.sendall(message_bytes + corr_bytes + error_bytes)
    conn.close()

if __name__ == "__main__":
    main()
