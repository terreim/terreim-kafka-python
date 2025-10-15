from dataclasses import dataclass
from typing import Optional, List
import uuid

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

# ----- Interfaces: Fetch (1) -----  
@dataclass
class FetchRequest:
    header: RequestHeader

@dataclass
class ApiVersion:
    api_key: int
    min_version: int
    max_version: int

@dataclass
class FetchResponse:
    header: ResponseHeader
    error_code: int
    api_versions: List[ApiVersion]
    throttle_time: int


# ----- Interfaces: ApiVersions (18) -----
@dataclass
class ApiVersionsRequest:
    header: RequestHeader
    # No more for now

# @dataclass
# class ApiVersion:
#     api_key: int
#     min_version: int
#     max_version: int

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