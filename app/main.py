import socket  # noqa: F401
import selectors
import uuid
import os

import app.interfaces.kafka_interface as ki
from app.services.request_decoder import Decoder
from app.services.response_encoder import Encoder
from app.services.metadata_parser import MetadataCache

sel = selectors.DefaultSelector()

SUPPORTED_API_VERSIONS = [
    ki.ApiVersion(api_key=18, min_version=0, max_version=4),
    ki.ApiVersion(api_key=75, min_version=0, max_version=0),
]

# def list_all_directories(start_path):
#     print(f"--- Starting directory walk from: {start_path} ---")
#     for root, dirs, files in os.walk(start_path):
#         print(f"Current Path: {root}")
#         print(f"  Subdirectories: {dirs}")
#         print(f"  Files: {files}")
#         print("-" * 20)

def main():
    server = socket.create_server(("localhost", 9092))
    server.setblocking(False)
    sel.register(server, selectors.EVENT_READ, data=None)

    metadata_cache = MetadataCache()

    try:
        while True:
            queued_conns = sel.select(1)

            for key, mask in queued_conns:
                if key.data is None:
                    conn, _ = key.fileobj.accept()
                    conn.setblocking(False)
                    sel.register(conn, selectors.EVENT_READ, data="client_connection")
                else:
                    data = key.fileobj.recv(4096)
                    if data:
                        # print(f"--- RAW REQUEST RECEIVED ({len(data)} bytes) ---\n{data.hex(' ')}\n")
                        try:
                            decoder = Decoder(data)
                            request_object = decoder.decode()
                            
                            response_object = None
                            match request_object.header.api_key:
                                case 18:
                                    response_header = ki.ResponseHeader(correlation_id=request_object.header.correlation_id)
                                    error_code = 0 if request_object.header.api_version <= 4 else 35
                                    
                                    response_object = ki.ApiVersionsResponse(header=response_header,
                                                                             error_code=error_code,
                                                                             api_versions=SUPPORTED_API_VERSIONS,
                                                                             throttle_time=0)
                                    
                                case 75:  
                                    response_header = ki.ResponseHeader(correlation_id=request_object.header.correlation_id)
                                    response_topics = []
                                    
                                    for topic in request_object.topics:
                                        topic_uuid = metadata_cache._find_topic_by_name(topic.topic_name)
    
                                        error_code = 0
                                        partitions = []

                                        if topic_uuid is None:
                                            error_code = 3
                                        else:
                                            response_partition = ki.ResponsePartition(error_code=0,
                                                                                    partition_index=0,
                                                                                    leader_id=0,
                                                                                    leader_epoch=0,
                                                                                    replica_nodes=[],
                                                                                    isr_nodes=[])
                                            partitions = [response_partition]

                                        response_topics.append(ki.ResponseTopic(error_code=error_code,
                                                                                name=topic.topic_name,
                                                                                topic_id=uuid.UUID(topic_uuid) if error_code == 0 else uuid.UUID(int=0),
                                                                                is_internal=False,
                                                                                partitions=partitions,
                                                                                topic_authorized_operations=0b0000110111111000))  
                                    
                                    response_object = ki.DescribeTopicPartitionsResponse(header=response_header,
                                                                                         topics=response_topics,
                                                                                         throttle_time=0,
                                                                                         cursor=request_object.cursor)
                                    
                                case _:
                                    print(f"Unsupported API Key: {request_object.api_key}")

                            if response_object:
                                # print(f"\n--- RESPONSE OBJECT BUILT ---\n{response_object}\n")
                                encoder = Encoder(response_object)
                                response_bytes = encoder.encode()
                                key.fileobj.sendall(response_bytes)
                        except Exception as e:
                            print(f"Error processing request: {e}")
                            sel.unregister(key.fileobj)
                            key.fileobj.close()
                    else:
                        sel.unregister(key.fileobj)
                        key.fileobj.close()
                
    except KeyboardInterrupt:
        print("Caught keyboard interrupt, exiting")
    finally:
        sel.close()

if __name__ == "__main__":
    # list_all_directories("/")
    main()
