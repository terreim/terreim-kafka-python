import app.interfaces.metadata_interface as mi
from app.helper.helper_functions import Helper

class RecordBatchParser(Helper):
    def __init__(self, data: bytes, is_metadata: bool = True):
        super().__init__(data)
        self.data = data
        self.is_metadata = is_metadata
        self.record_batches = []

    def _parse_offset_and_length(self) -> mi.BatchIdentifier:
        """
        Record Batch
            - Base Offset -> 8-byte big-endian integer
            - Batch Length ->  4-byte big-endian integer
            - ...
        """
        batch_offset = self._read_int64()
        batch_length = self._read_int32()

        return mi.BatchIdentifier(base_offset=batch_offset, batch_length=batch_length)
    
    def _parse_record_value(self, length) -> mi.ValueFeatureLevelRecord | mi.ValuePartitionRecord | mi.ValueTopicRecord:
        """
        Value
            - Frame Version -> 1-byte big-endian integer
            - Type -> 1-byte big-endian integer
            - Version -> 1-byte big-endian integer
            - Schema
        """
        start_offset = self.offset
        
        frame_version = self._read_int8()
        value_type = self._read_int8()
        value_version = self._read_int8()

        bytes_read = self.offset - start_offset
    
        base_record = mi.BaseValueRecord(frame_version=frame_version, type=value_type, version=value_version)

        # print(f"[VALUE] At offset {self.offset}. Base Record Value: {base_record}")    

        match value_type:
            case 2:
                """
                Schema (Topic Record)                 
                    - Name length -> unsigned variable size integer, length - 1
                    - Topic Name -> variable-length byte string
                    - Topic UUID -> 16-byte raw byte array
                    - Tagged Fields Count -> an unsigned variable size
                """
                name_length = self._read_varint() - 1
                name = self._read_string(name_length)
                topic_uuid = self._read_uuid()
                tagged_fields_count = self._read_varint()
                value_topic_record = mi.ValueTopicRecord(base_record=base_record,
                                           name_length=name_length,
                                           name=name,
                                           topic_uuid=topic_uuid,
                                           tagged_fields_count=tagged_fields_count)
                # print(f" Value Type 2 Found: {value_topic_record}")
                return value_topic_record

            case 3:
                """
                Schema (Partition Record) 
                    - Partition ID -> 4-byte big-endian integer
                    - Topic UUID -> 16-byte raw byte array
                    - Length of replica array -> an unsigned variable size, length - 1
                    - Replica Array -> 4-byte big-endian integers
                    - Length of In Sync Replica array -> an unsigned variable size, length - 1
                    - In Sync Replica Array -> compact array of 4-byte big-endian integers
                    - Length of Removing Replicas array -> an unsigned variable size, length - 1
                    - Length of Adding Replicas array -> an unsigned variable size, length - 1
                    - Leader -> 4-byte big-endian integer
                    - Leader Epoch -> 4-byte big-endian integer
                    - Partition Epoch -> 4-byte big-endian integer
                    - Length of Directories array -> an unsigned variable size, length - 1
                    - Directories Array -> 16-byte raw byte arrays
                    - Tagged Fields Count -> an unsigned variable size
                """
                partition_id = self._read_int32()
                topic_uuid = self._read_uuid()
                replica_array_length = self._read_varint() - 1
                replica_array = self._read_array(replica_array_length, self._read_int32)
                in_sync_replica_array_length = self._read_varint() - 1
                in_sync_replica_array = self._read_array(in_sync_replica_array_length, self._read_int32)
                removing_replicas_array_length = self._read_varint() - 1
                adding_replicas_array_length = self._read_varint() - 1
                leader = self._read_int32()
                leader_epoch = self._read_int32()
                partition_epoch = self._read_int32()
                directories_array_length = self._read_varint() - 1
                directories_array = self._read_array(directories_array_length, self._read_uuid)
                tagged_fields_count = self._read_varint()
                
                value_partition_record = mi.ValuePartitionRecord(base_record=base_record,
                                                partition_id=partition_id,
                                                topic_uuid=topic_uuid,
                                                replica_array=replica_array,
                                                in_sync_replica_array=in_sync_replica_array,
                                                leader=leader,
                                                leader_epoch=leader_epoch,
                                                partition_epoch=partition_epoch,
                                                directories_array=directories_array,
                                                tagged_fields_count=tagged_fields_count)

                # print(f" Value Type 3 Found: {value_partition_record}")
                return value_partition_record
            case 12:
                """
                Schema (Feature Level Record)
                    - Name length -> unsigned variable size integer
                    - Name -> variable-length byte string
                    - Feature Level -> 2-byte big-endian integer
                    - Tagged Fields Count -> an unsigned variable size
                """
                name_length = self._read_varint() - 1
                name = self._read_string(name_length)
                feature_level = self._read_int16()
                tagged_fields_count = self._read_varint()
                feature_level_record = mi.ValueFeatureLevelRecord(base_record=base_record,
                                                  name_length=name_length,
                                                  name=name,
                                                  feature_level=feature_level,
                                                  tagged_fields_count=tagged_fields_count)
                
                # print(f" Value Type 12 Found: {feature_level_record}")
                return feature_level_record
            case _:
                remaining_bytes = length - bytes_read
                if remaining_bytes > 0:
                    self._read_bytes(remaining_bytes)
                return None

    def _parse_record(self) -> mi.Record:
        """
        Record 
            - Length -> signed variable size integer
            - Attributes -> 1-byte big-endian integer
            - Timestamp Delta -> signed variable size integer
            - Offset Delta -> signed variable size integer
            - Key Length -> signed variable size integer, length - 1
            - Key -> nullable 1-byte big-endian integer
            - Value Length -> signed variable size integer, length - 1
            - Value (Record Type)
            - Headers Array Count -> unsigned variable size integer
        """
        record_length = self._read_signed_varint() # 62
        # print(f"  [RECORD] At offset {self.offset}: Reading record of length {record_length}")
    
        attributes = self._read_int8()
        timestamp_delta = self._read_signed_varint()
        offset_delta = self._read_signed_varint()
        
        key_length = self._read_signed_varint()
        # print(f"Key length: {key_length}")
        key = self._read_bytes(key_length) if key_length != -1 else None

        value_length = self._read_signed_varint()
        # print(f"Value length: {value_length}")

        if self.is_metadata:
            value = self._parse_record_value(value_length) if value_length != -1 else None
        else:
            value = self._read_bytes(value_length) if value_length != -1 else None

        headers_count = self._read_varint()
        # Skipping headers parsing for now
        # for _ in range(headers_count):
        #     header_key_length = self._read_varint()
        #     header_key = self._read_string(header_key_length)
        #     header_value_length = self._read_varint()
        #     header_value = self._read_bytes(header_value_length) if header_value_length != -1 else None

        record = mi.Record(attributes=attributes,
                           timestamp_delta=timestamp_delta,
                           offset_delta=offset_delta,
                           key=key,
                           value=value,
                           headers=headers_count)
        # print(f"Record of batch: {record}")
        return record
        
    def _parse_record_batch(self) -> mi.RecordBatch:
        """
        Record Batch
            - ...
            - Partition Leader Epoch -> 4-byte big-endian integer 
            - Magic Byte -> 1-byte big-endian integer
            - CRC -> 4-byte big-endian integer
            - Attributes -> 2-byte big-endian integer
            - Last Offset Delta -> 4-byte big-endian integer
            - Base Timestamp -> 8-byte big-endian integer
            - Max Timestamp -> 8-byte big-endian integer
            - Producer ID -> 8-byte big-endian integer
            - Producer Epoch -> 2-byte big-endian integer
            - Base Sequence -> 4-byte big-endian integer
            - Records Number -> 4-byte big-endian integer
        """
        identifier = self._parse_offset_and_length() # 12
        batch_start_offset = self.offset  # Absolutely forgot to capture the offset.
        batch_end_offset = batch_start_offset + identifier.batch_length  # 12 + 79 = 91
        # print(f"\n[BATCH] At offset {self.offset}: Reading batch of length {identifier.batch_length}")
        # print(f"  Batch should end at offset {batch_end_offset}")
    
        partition_leader_epoch = self._read_int32() # 16
        magic_byte = self._read_int8() # 17
        crc = self._read_int32() # 21
        attributes = self._read_int16() # 23
        last_offset_delta = self._read_int32() # 27
        base_timestamp = self._read_int64() # 35
        max_timestamp = self._read_int64() # 43
        producer_id = self._read_int64() # 51
        producer_epoch = self._read_int16() # 53
        base_sequence = self._read_int32() # 57

        records_num = self._read_int32() # 61
        # print(f"   Number of records to parse in Batch: {records_num}")

        records = []
        for _ in range(records_num):
            records.append(self._parse_record())

        if self.offset != batch_end_offset:
            print(f"Error: Expected end {batch_end_offset}, but at {self.offset}")

        parsed_batch = mi.RecordBatch(identifier=identifier,
                                    partition_leader_epoch=partition_leader_epoch,
                                    magic_byte=magic_byte,
                                    crc=crc,
                                    attributes=attributes,
                                    last_offset_delta=last_offset_delta,
                                    timestamp_start=base_timestamp,
                                    timestamp_end=max_timestamp,
                                    producer_id=producer_id,
                                    producer_epoch=producer_epoch,
                                    base_sequence=base_sequence,
                                    records=records)

        # print(f"Record Batch: {parsed_batch}")
        return parsed_batch

    def _initialize(self) -> list[mi.RecordBatch]:
        while self.offset < len(self.data):
            record_batch = self._parse_record_batch()
            # print(f"[BATCH PARSED] {record_batch}")
            self.record_batches.append(record_batch)
        
        return self.record_batches

class MetadataCache(Helper):
    def __init__(self):
        try:
            with open('/tmp/kraft-combined-logs/__cluster_metadata-0/00000000000000000000.log', 'rb') as f:
                metadata = f.read()
        except FileNotFoundError:
            metadata = b''
        self.cluster_metadata = RecordBatchParser(metadata, is_metadata=True)._initialize()
        # print(f"\n--- METADATA CACHE INITIALIZED ---\n{self.cluster_metadata}\n")

    def _find_topic_by_name(self, requested_topic_name: str) -> str:
        found_topic = None
        for batch in self.cluster_metadata:
            for record in batch.records:
                if isinstance(record.value, mi.ValueTopicRecord):
                    if requested_topic_name == record.value.name:
                        found_topic = record.value

        return found_topic.topic_uuid if found_topic else None
    
    def _find_partitions_by_uuid(self, requested_id) -> list[mi.ValuePartitionRecord]:
        found_partitions = []
        for batch in self.cluster_metadata:
            for record in batch.records:
                if isinstance(record.value, mi.ValuePartitionRecord):
                    if str(requested_id) == str(record.value.topic_uuid):
                        found_partitions.append(record.value)

        return found_partitions if found_partitions else None
    
    def _find_topic_name_by_uuid(self, requested_id) -> str:
        for batch in self.cluster_metadata:
            for record in batch.records:
                if isinstance(record.value, mi.ValueTopicRecord):
                    if str(requested_id) == str(record.value.topic_uuid):
                        return record.value.name
        return None
    
    # If a PartitionRecord exist with that topic_id, then that means a TopicRecord must exist with that topic_id
    def _topic_exist(self, requested_id) -> bool:
        for batch in self.cluster_metadata:
            for record in batch.records:
                if isinstance(record.value, mi.ValueTopicRecord):
                    if str(requested_id) == str(record.value.topic_uuid):
                        return True
        return False
