import socket  # noqa: F401

def main():
    server = socket.create_server(("localhost", 9092))
    conn, addr = server.accept()

    data = conn.recv(1024)

    corr_bytes = data[8:12]
    print(f'Received request with correlation ID: {int.from_bytes(corr_bytes, "big")}')

    error_code = 0
    array_length = 1
    api_key = 18
    min_supported_ver = 0
    max_supporter_ver = 4

    error_bytes = int.to_bytes(error_code, 2, "big")
    array_length_bytes = int.to_bytes(array_length, 1, "big")
    api_key_bytes = int.to_bytes(api_key, 2, "big")
    min_supported_ver_bytes = int.to_bytes(min_supported_ver, 2, "big")
    max_supporter_ver_bytes = int.to_bytes(max_supporter_ver, 2, "big")
    
    body = corr_bytes + error_bytes + array_length_bytes +  api_key_bytes + min_supported_ver_bytes + max_supporter_ver_bytes + b'\x00'
    response_message_bytes = int.to_bytes(len(body), 4, "big")
    
    response = response_message_bytes + body
    conn.sendall(response)
    
if __name__ == "__main__":
    main()
