import uuid
import app.interfaces.kafka_interface as ki
from app.helper.helper_functions import Helper

class Encoder(Helper): 
    def __init__(self, data: ki.FetchResponse | ki.ApiVersionsResponse | ki.DescribeTopicPartitionsResponse):
        super().__init__(data)
        self.data = data
        self.tag_buffer = b'\x00'

    def _encode_response_header(self) -> ki.ResponseHeader:
        """
         Response Header (v0)
            - Correlation ID -> 4-byte integer
        """
        encoded_correlation_id = self._encode_int32(self.data.header.correlation_id)
        return ki.ResponseHeader(correlation_id=encoded_correlation_id)

    def _encode_fetch_response(self, header=ki.ResponseHeader) -> ki.FetchResponse:
        """
        Response header (v1)
            - Correlation ID -> 4-byte integer
            - Tag buffer -> single byte 0x00
        Fetch Response (Version: 16)
            throttle_time_ms => INT32
            error_code => INT16
            session_id => INT32
            [responses]
                topic_id => UUID
                [partitions]
                    partition_index => INT32
                    error_code => INT16
                    high_watermark => INT64
                    last_stable_offset => INT64
                    log_start_offset => INT64
                    [aborted_transactions]
                        producer_id => INT64
                        first_offset => INT64
                        _tagged_fields
                    preferred_read_replica => INT32
                    records => COMPACT_RECORDS
                    _tagged_fields 
                _tagged_fields 
            _tagged_fields 
        """
        throttle_time_ms = self._encode_int32(self.data.throttle_time_ms)
        error_code = self._encode_int16(self.data.error_code)
        session_id = self._encode_int32(self.data.session_id)

        responses_length = self._encode_varint(len(self.data.responses) + 1)
        # print(f"Responses length: {len(self.data.responses)}")
        responses = b''
        for response in self.data.responses:
            topic_id = response.topic_id.bytes
            
            partitions_length = self._encode_varint(len(response.partitions) + 1)
            # print(f"Partitions length: {len(response.partitions)}")

            partitions = b''
            for partition in response.partitions:
                partition_index = self._encode_int32(partition.partition_index)
                partition_error_code = self._encode_int16(partition.error_code)
                high_watermark = self._encode_int64(partition.high_watermark)
                last_stable_offset = self._encode_int64(partition.last_stable_offset)
                log_start_offset = self._encode_int64(partition.log_start_offset)
                
                aborted_transactions_length = self._encode_varint(len(partition.aborted_transactions) + 1)
                # print(f"Aborted Transactions length: {len(partition.aborted_transactions)}")

                aborted_transactions = b''
                for transaction in partition.aborted_transactions:
                    producer_id = self._encode_int64(transaction.producer_id)
                    first_offset= self._encode_int64(transaction.first_offset)
                    aborted_transactions += (producer_id + first_offset + self.tag_buffer)

                preferred_read_replica = self._encode_int32(partition.preferred_read_replica)
                
                records_bytes = b''
                for metadata_record in partition.records:
                    records_bytes += metadata_record
                
                records_length = self._encode_varint(len(records_bytes))

                # print(f"Records length: {len(partition.records)}")
                # records = b''
                # for record in partition.records:
                        
                #         frame_version = self._encode_int8(record.base_record.frame_version)
                #         type = self._encode_int8(record.base_record.type)
                #         version = self._encode_int8(record.base_record.version)
                #         partition_id = self._encode_int32(record.partition_id)
                #         partition_topic_id = uuid.UUID(record.topic_uuid).bytes
                        
                #         replica_array_length = self._encode_varint(len(record.replica_array) + 1)
                #         replica_array = b''
                #         for rep_array in record.replica_array:
                #             replica = self._encode_int32(rep_array)
                #             replica_array += replica

                #         in_sync_replica_array_length = self._encode_varint(len(record.in_sync_replica_array) + 1)
                #         in_sync_replica_array = b''
                #         for sync_array in record.in_sync_replica_array:
                #             s_array = self._encode_int32(sync_array)
                #             in_sync_replica_array += s_array
                        
                #         removing_replicas_array_length = self._encode_varint(0 + 1)
                #         adding_replicas_array_length = self._encode_varint(0 + 1)
                #         leader = self._encode_int32(record.leader)
                #         leader_epoch = self._encode_int32(record.leader_epoch)
                #         partition_epoch = self._encode_int32(record.partition_epoch)

                #         directories_array_length = self._encode_varint(len(record.directories_array) + 1)
                #         directories_array = b''
                #         for directory in record.directories_array:
                #             directory_id = uuid.UUID(directory).bytes
                #             directories_array += directory_id

                #         tagged_fields_count = self._encode_varint(record.tagged_fields_count + 1)
                        
                #         records += (frame_version + type + version + partition_id + partition_topic_id + replica_array_length + replica_array + in_sync_replica_array_length + in_sync_replica_array + removing_replicas_array_length + adding_replicas_array_length + leader + leader_epoch + partition_epoch + directories_array_length + directories_array + tagged_fields_count)
                partitions += (partition_index + partition_error_code + high_watermark + last_stable_offset + log_start_offset + aborted_transactions_length + aborted_transactions + preferred_read_replica + records_length + records_bytes + self.tag_buffer)
            responses += (topic_id + partitions_length + partitions + self.tag_buffer)
        body = throttle_time_ms + error_code + session_id + responses_length + responses + self.tag_buffer
        message = header.correlation_id + self.tag_buffer + body
        message_size = len(message)
        fr_response = self._encode_int32(message_size) + message

        return fr_response

    def _encode_api_versions_response(self, header=ki.ResponseHeader):
        """
        Response Header (v0)
            - Correlation ID -> 4-byte integer
        ApiVersions Response Body (v4)
            - Error Code -> 2-byte integer
            - Array Length -> API Versions array + 1, encoded as an unsigned varint of 1 byte
            - [API Versions]
                - API Key -> 2-byte integer
                - Min Supported API Version -> 2-byte integer
                - Max Supported API Version -> 2-byte integer
                - Tag Buffer -> single byte 0x00
            - Throttle Time -> 4-byte integer
            - Tag Buffer -> single byte 0x00
        """
        error_code = self._encode_int16(self.data.error_code)
        array_length = self._encode_varint(len(self.data.api_versions) + 1)
        api_versions_list = b''
        for version in self.data.api_versions:
            api_key = self._encode_int16(version.api_key)
            min_version = self._encode_int16(version.min_version)
            max_version = self._encode_int16(version.max_version)

            api_versions_list += (api_key + min_version + max_version + self.tag_buffer)
        throttle_time = self._encode_int32(self.data.throttle_time)

        body = error_code + array_length + api_versions_list + throttle_time + self.tag_buffer
        message = header.correlation_id + body
        message_size = len(message)
        av_response = self._encode_int32(message_size) + message

        return av_response

    def _encode_describe_topic_partition_response(self, header=ki.ResponseHeader):
        """     
        Response Header (v1)
            - Correlation ID -> 4-byte integer
            - Tag buffer -> single byte 0x00
        DescribeTopicPartitions Response Body (v0)
            - Throttle Time -> 4-byte integer
            - Array Length -> topics array + 1, encoded as an unsigned varint of 1 byte
            - [Topics]
                - Error Code -> 2-byte integer
                - Topic Name        
                    - Length -> topic name + 1, encoded as an unsigned varint of 1 byte
                    - Contents -> string encoded in UTF-8 of variable length
                - Topic ID -> 16-byte UUID
                - Is Internal -> boolean of 1 byte
                - [Partitions Array] -> COMPACT_ARRAY of partitions
                    - Array Length -> length + 1 encoded as an unsigned varint of 1 byte
                    - Partition
                        - Error Code -> 2-byte intege
                        - Partition Index -> 4-byte integer
                        - Leader ID -> 4-byte integer
                        - Leader Epoch -> 4-byte integer
                        - Replica Nodes 
                            - Array Length -> replica nodes array + 1, encoded as an unsigned varint of 1 byte
                            - [Replica Node] -> 4-byte integer
                        - ISR Nodes
                            - Array Length -> ISR nodes array + 1, encoded as an unsigned varint of 1 byte
                            - [ISR Node] -> 4-byte integer
                        - Eligible Leader Replicas
                            - Array Length -> array of eligible leader replica node IDs (int32), encoded in 1 byte
                        - Last Known ELR
                            - Array Length -> array of last known eligible leader replica node IDs (int32), encoded in 1 byte
                        - Offline Replicas
                            - Array Length -> array of offline replica node IDs (int32), encoded in 1 byte
                        - Tag Buffer
                - Topic Authorized Operations -> 4-byte integer (bitfield)
                - Tag Buffer -> single byte 0x00
            - Next Cursor -> nullable field of 1 byte
            - Tag Buffer -> single byte 0x00
        """
        throttle_time = self._encode_int32(self.data.throttle_time)
        topic_array_length = self._encode_varint(len(self.data.topics) + 1)
        topics_list = b''

        for topic in self.data.topics:
            error_code = self._encode_int16(topic.error_code)
            topic_name_length = self._encode_varint(len(topic.name) + 1)
            topic_name = self._encode_string(topic.name)
            topic_id = topic.topic_id.bytes 
            is_internal = self._encode_boolean(topic.is_internal, 1)

            partition_array_length = self._encode_varint(len(topic.partitions) + 1)
            partitions_array = b''
            for partition in topic.partitions:
                partition_error_code = self._encode_int16(partition.error_code)
                partition_index = self._encode_int32(partition.partition_index)
                leader_id = self._encode_int32(partition.leader_id)
                leader_epoch = self._encode_int32(partition.leader_epoch)

                replica_nodes_length = self._encode_varint(len(partition.replica_nodes))
                replica_nodes = b''
                for node in partition.replica_nodes:
                    replica_nodes += self._encode_int32(node)

                isr_nodes_length = self._encode_varint(len(partition.isr_nodes))
                isr_nodes = b''
                for node in partition.isr_nodes:
                    isr_nodes += self._encode_int32(node)

                eligible_leader_replicas_length = self._encode_varint(1)
                last_known_elr_length = self._encode_varint(1)
                offline_replicas_length = self._encode_varint(1)
                partitions_array += (partition_error_code + 
                                     partition_index + 
                                     leader_id + 
                                     leader_epoch + 
                                     replica_nodes_length + 
                                     replica_nodes + 
                                     isr_nodes_length + 
                                     isr_nodes + 
                                     eligible_leader_replicas_length + 
                                     last_known_elr_length + 
                                     offline_replicas_length + 
                                     self.tag_buffer)

            topic_authorized_operations = self._encode_int32(topic.topic_authorized_operations)
            topics_list += (error_code + 
                            topic_name_length + 
                            topic_name + 
                            topic_id + 
                            is_internal + 
                            partition_array_length + 
                            partitions_array + 
                            topic_authorized_operations + 
                            self.tag_buffer)
        
        cursor = self.data.cursor

        body = throttle_time + topic_array_length + topics_list + cursor + self.tag_buffer
        message = header.correlation_id + self.tag_buffer + body
        message_size = len(message)
        dtp_response = self._encode_int32(message_size) + message

        return dtp_response

    def encode(self):
        # self.encode_offset = 4 # 4 bytes of message_size
        response_header = self._encode_response_header()

        if isinstance(self.data, ki.FetchResponse):
            return self._encode_fetch_response(response_header)
        elif isinstance(self.data, ki.ApiVersionsResponse):
            return self._encode_api_versions_response(response_header)
        elif isinstance(self.data, ki.DescribeTopicPartitionsResponse):
            return self._encode_describe_topic_partition_response(response_header)