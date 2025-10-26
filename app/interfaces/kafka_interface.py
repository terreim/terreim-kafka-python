from dataclasses import dataclass
from typing import Optional, List
import uuid
import app.interfaces.metadata_interface as mi

# ----- Interface: Request Header -----
@dataclass
class RequestHeader:
    api_key: int
    api_version: int
    correlation_id: int
    client_id: str

# Interface: Response Header
@dataclass
class ResponseHeader:
    correlation_id: int


# ----- Interfaces: ApiVersions (18) -----
@dataclass
class ApiVersionsRequest:
    header: RequestHeader
    # No more for now

@dataclass
class ApiVersion:
    api_key: int
    min_version: int
    max_version: int

@dataclass
class ApiVersionsResponse:
    header: ResponseHeader
    error_code: int
    api_versions: List[ApiVersion]
    throttle_time: int


# ----- Interfaces: DescribeTopicPartitions (75) -----
@dataclass
class RequestTopic:
    topic_name: str

@dataclass
class DescribeTopicPartitionsRequest:
    header: RequestHeader
    topics: List[RequestTopic]
    response_partition_limit: int
    cursor: Optional[int]

@dataclass
class ResponsePartition:
    error_code: int
    partition_index: int
    leader_id: int
    leader_epoch: int
    replica_nodes: List[int]
    isr_nodes: List[int]

@dataclass
class ResponseTopic:
    error_code: int
    name: str
    topic_id: uuid.UUID
    is_internal: bool
    partitions: List[ResponsePartition]
    topic_authorized_operations: bytes

@dataclass
class DescribeTopicPartitionsResponse:
    header: ResponseHeader
    topics: List[ResponseTopic]
    throttle_time: int
    cursor: Optional[int]


# ----- Interfaces: Fetch (1) -----
@dataclass
class RequestFetchPartition:  
    partition_index: int
    current_leader_epoch: int
    fetch_offset: int
    last_fetched_epoch: int
    log_start_offset: int
    partition_max_bytes: int

@dataclass 
class RequestForgottenTopicsData:
    topic_id: uuid.UUID
    partition_index: list[int]

@dataclass
class RequestTopicsData:
    topic_id: uuid.UUID
    partitions: list[RequestFetchPartition]

@dataclass
class FetchRequest:
    header: RequestHeader
    max_wait_ms: int
    min_bytes: int
    max_bytes: int
    isolation_level: int    
    session_id: int
    session_epoch: int
    topics: list[RequestTopicsData]
    forgotten_topics_data: list[RequestForgottenTopicsData]
    rack_id: str

@dataclass
class ResponseFetchTopicsAbortedTransactions:
    producer_id: int
    first_offset: int

@dataclass
class ResponseFetchTopicsPartition:
    partition_index: int
    error_code: int
    high_watermark: int
    last_stable_offset: int
    log_start_offset: int
    aborted_transactions: list[ResponseFetchTopicsAbortedTransactions]
    preferred_read_replica: int
    records: bytes

@dataclass
class ResponseFetchTopics:
    topic_id: uuid.UUID
    partitions: list[ResponseFetchTopicsPartition]

@dataclass
class FetchResponse:
    header: ResponseHeader
    throttle_time_ms: int
    error_code: int
    session_id: int
    responses: list[ResponseFetchTopics]


# ----- Interfaces: Produce (0) -----
@dataclass
class ProducePartitionRequest:
    partition_index: int
    records: list[mi.RecordBatch]

@dataclass
class ProduceTopicRequest:
    topic_name: str
    partitions: list[ProducePartitionRequest]

@dataclass
class ProduceRequest:
    header: RequestHeader
    transactional_id: Optional[str]
    required_acks: int
    timeout: int
    topic_data: list[ProduceTopicRequest]

@dataclass
class ProducePartitionResponse:
    partition_id: int
    error_code: int
    base_offset: int
    log_append_time: int
    log_start_offset: int
    errors_array_length: int # Assuming no error for now
    error_message: str

@dataclass
class ProduceTopicResponse:
    topic_name: str
    partitions: list[ProducePartitionResponse]

@dataclass
class ProduceResponse:
    header: ResponseHeader
    topic_array: list[ProduceTopicResponse]
    throttle_time: int
