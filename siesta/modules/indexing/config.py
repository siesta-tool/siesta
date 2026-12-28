"""Request model of the indexing module."""
from typing import Any, Dict

from pydantic import BaseModel, ConfigDict, Field


class IndexConfig(BaseModel):
    model_config = ConfigDict(extra="allow")
    log_name: str = Field("example_log", description="Name for the log in storage")
    log_path: str = Field("../datasets/test.xes", description="Path to the local log file (XES, CSV or JSON); command line only. API clients upload the file instead")
    storage_namespace: str = Field("siesta", description="Storage namespace / bucket prefix")
    clear_existing: bool = Field(False, description="Delete all stored data of the log before indexing. In API requests, applies only with enable_streaming; for file uploads, it is a form field of the upload")
    enable_streaming: bool = Field(False, description="Start a Kafka streaming collector instead of batch processing")
    kafka_topic: str = Field("example_log", description="Kafka topic to consume in streaming mode; created if missing")
    kafka_starting_offsets: str = Field("earliest", description="Starting offset of the first streaming run of a log: 'earliest' (events already in the topic are also indexed) or 'latest'. Subsequent runs resume from the last checkpoint")
    lookback: str = Field("7d", description="Lookback window for incremental indexing, e.g. '7d', '30d'")
    field_mappings: dict = Field(default_factory=lambda: {
        "xes": {
            "activity": "concept:name",
            "trace_id": "concept:name",
            "position": None,
            "start_timestamp": "time:timestamp",
            "attributes": ["*"],
        },
        "csv": {
            "activity": "activity",
            "trace_id": "trace_id",
            "position": "position",
            "start_timestamp": "timestamp",
            "attributes": ["resource", "cost"],
        },
        "json": {
            "activity": "activity",
            "trace_id": "caseID",
            "position": "position",
            "start_timestamp": "Timestamp",
        },
    }, description="Per-format mapping of Event fields to source column names. Each value is "
                    "either a single source column name (str) or a list of column names, in "
                    "which case they are joined with composite_separator into one value - "
                    "useful when a field (most commonly trace_id) is identified by a "
                    "combination of columns rather than a single one.")
    trace_level_fields: list[str] = Field(default_factory=lambda: ["trace_id"], description="Fields extracted at trace level")
    timestamp_fields: list[str] = Field(default_factory=lambda: ["start_timestamp"], description="Fields to parse as Unix epoch seconds")
    composite_separator: str = Field("::", description="Separator used to join source column values when a field_mappings entry is a list of columns")


DEFAULT_INDEX_CONFIG: Dict[str, Any] = IndexConfig().model_dump()
