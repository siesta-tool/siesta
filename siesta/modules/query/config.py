"""Request models of the query module."""
from typing import Any, Dict

from pydantic import BaseModel, ConfigDict, Field


class QueryMethodInput(BaseModel):
    model_config = ConfigDict(extra="allow")
    pattern: str = Field("", description="Pattern string, e.g. 'A B* C' or 'A[pos=$1]+ B[pos=$1+5]'")
    explore_mode: str = Field("accurate", description="'accurate', 'fast', or 'hybrid'. Used by exploration only")
    explore_k: int = Field(10, description="Candidates for hybrid exploration (0 = fast mode)")


class QueryConfig(BaseModel):
    model_config = ConfigDict(extra="allow")
    log_name: str = Field("example_log", description="Name of the indexed log")
    storage_namespace: str = Field("siesta", description="Storage namespace")
    method: str = Field("statistics", description="'statistics', 'detection', or 'exploration'. Ignored by API endpoints - set automatically.")
    query: QueryMethodInput = Field(default_factory=QueryMethodInput, description="Query-specific parameters")
    support_threshold: float = Field(0.0, description="Minimum support fraction [0,1] for results")


DEFAULT_QUERY_CONFIG: Dict[str, Any] = QueryConfig().model_dump()
