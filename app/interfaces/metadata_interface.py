from dataclasses import dataclass
from typing import Optional, List
import uuid

# ----- Interface: Metadata Record Value Types -----
@dataclass
class BaseRecord:
    frame_version: int
    type: int
    version: int

@dataclass
class ValueFeatureLevelRecord:
    base_record: BaseRecord
    name_length: int
    name: str
    feature_level: int
    tagged_fields_count: int

@dataclass
class ValueTopicRecord:
    base_record: BaseRecord
    name_length: int
    name: str
    topic_uuid: uuid.UUID
    tagged_fields_count: int

@dataclass
class ValuePartitionRecord:
    base_record: BaseRecord
    partition_id: int
    topic_uuid: uuid.UUID
    replica_array: List[int]
    in_sync_replica_array: List[int]
    leader: int
    leader_epoch: int
    partition_epoch: int
    directories_array: List[uuid.UUID]
    tagged_fields_count: int


# ----- Interface: Cluster Metadata -----
@dataclass
class Record:
    attributes: int
    timestamp_delta: int
    offset_delta: int
    key: Optional[bytes]
    value: any
    headers: int

@dataclass
class BatchIdentifier:
    base_offset: int
    batch_length: int

@dataclass
class RecordBatch:
    identifier: BatchIdentifier
    partition_leader_epoch: int
    magic_byte: int
    crc: int
    attributes: int
    last_offset_delta: int
    base_timestamp: int
    max_timestamp: int
    producer_id: int
    producer_epoch: int
    base_sequence: int
    records_length: int
    record: list[Record]