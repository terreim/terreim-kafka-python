import socket  # noqa: F401
import selectors

sel = selectors.DefaultSelector()

def response_message_partition(data):
    corr_bytes = data[8:12]
    topic_length_byte = data[27:28]
    topic_bytes = data[28:31]

    print(f'Received request with correlation ID: {int.from_bytes(corr_bytes, "big")}')

    error_code = 3
    array_length = 1 + 1
    partitions_array_length = 0 + 1
    topic_authorized_operations_bytes = b'\x00\x00\x0d\xf8' 

    tag_buffer_byte = b'\x00'
    cursor_payload = b'' if (cursor_byte := b'\xff') else cursor_byte + tag_buffer_byte

    array_length_byte = int.to_bytes(array_length, 1, "big")
    throttle_time_bytes = int.to_bytes(0, 4, "big")
    error_bytes = int.to_bytes(error_code, 2, "big")
    topic_id_bytes = int.to_bytes(0, 16, "big")
    is_internal_byte = bool.to_bytes(False, 1, "big")
    partition_array_bytes = int.to_bytes(partitions_array_length, 1, "big")

    body = (corr_bytes + tag_buffer_byte + throttle_time_bytes + array_length_byte + error_bytes +
            topic_length_byte + topic_bytes + topic_id_bytes + is_internal_byte + partition_array_bytes +
            topic_authorized_operations_bytes + tag_buffer_byte + cursor_payload)

    response_message_bytes = int.to_bytes(len(body), 4, "big")
    return response_message_bytes + body

def response_message_api_v4(data):
    version_bytes = data[6:8]
    corr_bytes = data[8:12]

    version = int.from_bytes(version_bytes, "big")
    print(f'Received request with correlation ID: {int.from_bytes(corr_bytes, "big")}')

    error_code = 0 if version <= 4 else 35
    array_length = 2 + 1
    api_key = 18
    describe_topic_partitions = 75
    min_supported_ver = 0
    api_key_max_supported_ver = 4
    describe_topic_partitions_max_supported_ver = 0

    error_bytes = int.to_bytes(error_code, 2, "big")
    array_length_bytes = int.to_bytes(array_length, 1, "big")
    api_key_bytes = int.to_bytes(api_key, 2, "big")
    min_supported_ver_bytes = int.to_bytes(min_supported_ver, 2, "big")
    api_key_max_supported_ver_bytes = int.to_bytes(api_key_max_supported_ver, 2, "big")
    describe_topic_partitions_bytes = int.to_bytes(describe_topic_partitions, 2, "big")
    describe_topic_partitions_max_supported_ver_bytes = int.to_bytes(describe_topic_partitions_max_supported_ver, 2, "big")
    throttle_time_bytes = int.to_bytes(0, 4, "big")
    tagged_field_bytes = int.to_bytes(0, 1, "big")

    body = (corr_bytes + error_bytes + array_length_bytes +  
            api_key_bytes + min_supported_ver_bytes + api_key_max_supported_ver_bytes + b'\x00' + 
            describe_topic_partitions_bytes + min_supported_ver_bytes + describe_topic_partitions_max_supported_ver_bytes + b'\x00' +
            throttle_time_bytes + tagged_field_bytes)
    response_message_bytes = int.to_bytes(len(body), 4, "big")

    return response_message_bytes + body

def main():
    server = socket.create_server(("localhost", 9092))
    server.setblocking(False)
    sel.register(server, selectors.EVENT_READ, data=None)

    try:
        while True:
            queued_conns = sel.select(60)

            for key, mask in queued_conns:
                if key.data is None:
                    conn, _ = key.fileobj.accept()
                    conn.setblocking(False)
                    sel.register(conn, selectors.EVENT_READ, data="client_connection")
                else:
                    data = key.fileobj.recv(1024)
                    if data:
                        response = response_message_partition(data)
                        key.fileobj.sendall(response)
                    else:
                        sel.unregister(key.fileobj)
                        key.fileobj.close()
                
    except KeyboardInterrupt:
        print("Caught keyboard interrupt, exiting")
    finally:
        sel.close()

if __name__ == "__main__":
    main()
