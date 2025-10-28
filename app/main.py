import socket  # noqa: F401
import selectors
import uuid
import os

import app.interfaces.kafka_interface as ki
from app.services.request_decoder import Decoder
from app.services.response_encoder import Encoder
from app.services.metadata_parser import MetadataCache, RecordBatchParser

sel = selectors.DefaultSelector()

SUPPORTED_API_VERSIONS = [
    ki.ApiVersion(api_key=0, min_version=0, max_version=11),
    ki.ApiVersion(api_key=1, min_version=0, max_version=16),
    ki.ApiVersion(api_key=18, min_version=0, max_version=4),
    ki.ApiVersion(api_key=75, min_version=0, max_version=0),
]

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
                        print(f"--- RAW REQUEST: ({len(data)} bytes) ---\n{data.hex(' ')}\n")
                        try:
                            decoder = Decoder(data)
                            request_object = decoder.decode()
                            
                            response_object = None
                            match request_object.header.api_key:
                                case 0: 
                                    record_batch_parser = RecordBatchParser(data)
                                    response_header = ki.ResponseHeader(correlation_id=request_object.header.correlation_id)
                                    error_code = 0 if request_object.header.api_version <= 11 else 35
                                    
                                    topic_array = []

                                    for topic in request_object.topic_data:
                                        partitions = []
                                        topic_name = topic.topic_name
                                        cache_topic_uuid = metadata_cache._find_topic_by_name(topic_name)

                                        if cache_topic_uuid is None:
                                            for partition in topic.partitions:
                                                partitions.append(ki.ProducePartitionResponse(partition_id=partition.partition_index,
                                                                                            error_code=3,
                                                                                            base_offset=-1,
                                                                                            log_append_time=-1,
                                                                                            log_start_offset=-1,
                                                                                            errors_array_length=0,
                                                                                            error_message=0))

                                        else:
                                            cache_partitions = metadata_cache._find_partitions_by_uuid(cache_topic_uuid)
                                            for partition in topic.partitions:
                                                partition_exists = any(p.partition_id == partition.partition_index for p in cache_partitions)
                                                if not partition_exists:
                                                    error_code = 3
                                                    base_offset = -1
                                                    log_start_offset = -1
                                                else:
                                                    error_code = 0
                                                    base_offset = 0
                                                    log_start_offset = 0

                                                    log_path = f'/tmp/kraft-combined-logs/{topic_name}-{partition.partition_index}/00000000000000000000.log'

                                                    for record_batch in partition.records:
                                                        batch_bytes = Encoder.encode_record_batch(record_batch)
                                                        print(f"Batch bytes: {batch_bytes}")

                                                        with open(log_path, 'ab') as f:
                                                            f.write(batch_bytes)

                                                partitions.append(ki.ProducePartitionResponse(partition_id=partition.partition_index,
                                                                                            error_code=error_code,
                                                                                            base_offset=base_offset,
                                                                                            log_append_time=-1,
                                                                                            log_start_offset=log_start_offset,
                                                                                            errors_array_length=0,
                                                                                            error_message=0))

                                        topic_array.append(ki.ProduceTopicResponse(topic_name=topic_name,
                                                                                   partitions=partitions))
                                    
                                    response_object = ki.ProduceResponse(header=response_header,
                                                                         topic_array=topic_array,
                                                                         throttle_time=0)

                                case 1:
                                    response_header = ki.ResponseHeader(correlation_id=request_object.header.correlation_id)
                                    error_code = 0 if request_object.header.api_version <= 16 else 35
                                    responses = []

                                    for topic in request_object.topics:
                                        partitions = []
                                        for partition in topic.partitions:
                                            partition_error_code = 0 if metadata_cache._topic_exist(topic.topic_id) else 100
                                            topic_name = metadata_cache._find_topic_name_by_uuid(topic.topic_id)
                                            
                                            batch_data = b''
                                            if topic_name:
                                                log_path = f'/tmp/kraft-combined-logs/{topic_name}-{partition.partition_index}/00000000000000000000.log'
                                                        
                                                try:
                                                    with open(log_path, 'rb') as f:
                                                        batch_data = f.read()
                                                except FileNotFoundError:
                                                    batch_data = b''

                                            partitions.append(ki.ResponseFetchTopicsPartition(partition_index=partition.partition_index,
                                                                                              error_code=partition_error_code,
                                                                                              high_watermark=0,
                                                                                              last_stable_offset=0,
                                                                                              log_start_offset=partition.log_start_offset,
                                                                                              aborted_transactions=[],
                                                                                              preferred_read_replica=-1,
                                                                                              records=batch_data))
                                            
                                        responses.append(ki.ResponseFetchTopics(topic_id=uuid.UUID(topic.topic_id), partitions=partitions))
                                    
                                    response_object = ki.FetchResponse(header=response_header,
                                                                       throttle_time_ms=0,
                                                                       error_code=error_code,
                                                                       session_id=request_object.session_id,
                                                                       responses=responses)
                                    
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
                                        # print(f"Topic ID: {topic_uuid}")
                                        error_code = 0
                                        partitions = []

                                        if topic_uuid is None:
                                            error_code = 3
                                        else:
                                            partitions_info = metadata_cache._find_partitions_by_uuid(topic_uuid)
                                            for index, partition in enumerate(partitions_info):
                                                partitions.append(ki.ResponsePartition(error_code=error_code,
                                                                                       partition_index=index,
                                                                                       leader_id=partition.leader,
                                                                                       leader_epoch=partition.leader_epoch,
                                                                                       replica_nodes=[],
                                                                                       isr_nodes=[]))

                                        response_topics.append(ki.ResponseTopic(error_code=error_code,
                                                                                name=topic.topic_name,
                                                                                topic_id=uuid.UUID(topic_uuid) if error_code == 0 else uuid.UUID(int=0),
                                                                                is_internal=False,
                                                                                partitions=partitions,
                                                                                topic_authorized_operations=0b0000110111111000))  
                                    
                                    response_topics.sort(key=lambda t: t.name) # Why does DescribeTopicPartitions even need to sort alphabetically?
                                    response_object = ki.DescribeTopicPartitionsResponse(header=response_header,
                                                                                         topics=response_topics,
                                                                                         throttle_time=0,
                                                                                         cursor=request_object.cursor)
                                    
                                case _:
                                    print(f"Unsupported API Key: {request_object.api_key}")

                            if response_object:
                                print(f"\n--- RESPONSE OBJECT BUILT ---\n{response_object}\n")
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
    main()
