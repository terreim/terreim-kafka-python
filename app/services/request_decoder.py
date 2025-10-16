import app.interfaces.kafka_interface as ki
from app.helper.helper_functions import Helper

class Decoder(Helper):
    def __init__(self, data: bytes):
        super().__init__(data)
        self.data = data

    def _decode_request_header(self) -> ki.RequestHeader:
        """
        Request Header (v2)
            - API Key -> 2-byte integer
            - API Version -> 2-byte integer
            - Correlation ID -> 4-byte integer
            - Client ID
                - Length -> 2-byte integer
                - Contents -> variable-length string
            - Tag buffer -> single byte 0x00
        """

        api_key = self._read_int16()
        api_version = self._read_int16()
        correlation_id = self._read_int32()
        client_id_length = self._read_int16()
        client_id_contents = self._read_string(client_id_length)

        self.offset += 1

        return ki.RequestHeader(api_key, api_version, correlation_id, client_id_contents)
    
    def _decode_fetch_request(self, header = ki.RequestHeader) -> ki.FetchRequest:
        """
        Fetch Request Body (v16)
            - max_wait_ms => INT32
            - min_bytes => INT32
            - max_bytes => INT32
            - isolation_level => INT8
            - session_id => INT32
            - session_epoch => INT32
            - [topics] 
                - topic_id => UUID
                - [partitions] 
                    - partition => INT32
                    - current_leader_epoch => INT32
                    - fetch_offset => INT64
                    - last_fetched_epoch => INT32
                    - log_start_offset => INT64
                    - partition_max_bytes => INT32
                    - tagged_fields (buffer_tag)
            - [forgotten_topics_data]
                - topic_id => UUID
                - [partitions] => INT32
                - tagged_fields (buffer_tag)
            - rack_id => COMPACT_STRING
        """
        max_wait_ms = self._read_int32()
        min_bytes = self._read_int32()
        max_bytes = self._read_int32()
        isolation_level = self._read_int8()
        session_id = self._read_int32()
        session_epoch = self._read_int32()
        topics_length = self._read_varint() - 1

        topics = []
        for i in range(topics_length):
            topic_id = self._read_uuid()
            partitions_length = self._read_varint() - 1

            partitions = []
            for j in range(partitions_length):
                partition = self._read_int32()
                current_leader_epoch = self._read_int32()
                fetch_offset = self._read_int64()
                last_fetched_epoch = self._read_int32()
                log_start_offset = self._read_int64()
                partition_max_bytes = self._read_int32()
                self.offset += 1

                partitions.append(ki.RequestFetchPartition(partition_index=partition,
                                                           current_leader_epoch=current_leader_epoch,
                                                           fetch_offset=fetch_offset,
                                                           last_fetched_epoch=last_fetched_epoch,
                                                           log_start_offset=log_start_offset,
                                                           partition_max_bytes=partition_max_bytes))
            topics.append(ki.ResponseFetchTopics(topic_id=topic_id,
                                                 partitions=partitions))
        
        forgotten_topics_data_length = self._read_varint() - 1
        forgotten_topics_data = []
        for k in range(forgotten_topics_data_length):
            forgotten_topic_id = self._read_uuid()
            forgotten_partitions_length = self._read_varint() - 1
            forgotten_partitions = self._read_array(forgotten_partitions_length, self._read_int32())
            self.offset += 1

            forgotten_topics_data.append(ki.RequestForgottenTopicsData(topic_id=forgotten_topic_id,
                                                                       partition_index=forgotten_partitions))
        
        rack_id_length = self._read_varint() - 1
        rack_id = self._read_string(rack_id_length)

        fetch_request = ki.FetchRequest(header=header,
                                        max_wait_ms=max_wait_ms,
                                        min_bytes=min_bytes,
                                        max_bytes=max_bytes,
                                        isolation_level=isolation_level,
                                        session_id=session_id,
                                        session_epoch=session_epoch,
                                        topics=topics,
                                        forgotten_topics_data=forgotten_topics_data,
                                        rack_id=rack_id)

        # print(f"Parsed Fetch request: {fetch_request}")
        return fetch_request
    
    def _decode_api_versions_request(self, header = ki.RequestHeader) -> ki.ApiVersionsRequest:
        return ki.ApiVersionsRequest(header=header)
    
    def _decode_describe_topic_partitions_request(self, header = ki.RequestHeader) -> ki.DescribeTopicPartitionsRequest:
        """
        DescribeTopicPartitions Request Body (v0)
            - [Topics Array]
                - Array Length ->  topics array - 1, encoded as an unsigned varint of 1 byte
                - Topic            
                    - Topic Name Length -> topic name + 1, encoded as an unsigned varint of 1 byte
                    - Topic Name -> string encoded in UTF-8 of variable length
                    - Topic Tag Buffer -> single byte 0x00
            - Response Partition Limit -> 4-byte integer
            - Cursor -> nullable field of 1 byte
            - Tag Buffer -> single byte 0x00
        """
        topic_array_length = self._read_varint() - 1 # Because topic_array_length is a varint
        topic_name_array = []

        for _ in range(topic_array_length):
            topic_name_length = self._read_varint() - 1  # -1 to get true name length
            topic_name = self._read_string(topic_name_length)
            self.offset += 1
            topic_name_array.append(ki.RequestTopic(topic_name=topic_name))

        response_partition_limit = self._read_int32()
        cursor = self._read_bytes(1)
        self.offset += 1

        request_partition_return = ki.DescribeTopicPartitionsRequest(header=header,
                                                                    topics=topic_name_array,
                                                                    response_partition_limit=response_partition_limit,
                                                                    cursor=cursor)
                            
        # print(request_partition_return)
        return request_partition_return

    def decode(self):
        self.offset = 4 # 4 bytes of message_size
        header = self._decode_request_header()

        match header.api_key:
            case 1:
                return self._decode_fetch_request(header)
            case 18:
                return self._decode_api_versions_request(header)
            case 75:
                return self._decode_describe_topic_partitions_request(header)
            case _:
                raise ValueError(f"Unknown API Key: {header.api_key}")
