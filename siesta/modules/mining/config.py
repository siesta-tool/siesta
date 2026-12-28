"""Request model of the mining module."""
from typing import Any, Dict, Literal

from pydantic import BaseModel, ConfigDict, Field, field_validator

Category = Literal["positional", "existential", "ordered", "unordered", "negation", "*"]


class MiningConfig(BaseModel):
    model_config = ConfigDict(extra="allow")
    log_name: str = Field("example_log", description="Name of the indexed log")
    storage_namespace: str = Field("siesta", description="Storage namespace")
    categories: list[Category] = Field(["*"], description="Constraint categories: 'positional', 'existential', 'ordered', 'unordered', 'negation', or '*' for all")
    grouping: str = Field("trace", description="Grouping strategy: 'trace' or 'window'")
    window_size: int = Field(30, description="Position-based window size when grouping='window'")
    support_threshold: float = Field(0.0, description="Minimum support fraction [0,1] to retain constraints")
    confidence_threshold: float = Field(0.0, description="Minimum confidence fraction [0,1] to retain constraints")
    interest_threshold: float = Field(0.0, description="Minimum interest fraction [0,1] to retain constraints")
    include_trace_lists: bool = Field(False, description="Append a pipe-delimited trace_ids column per constraint")
    force_recompute: bool = Field(False, description="Remine all traces ignoring previous mining state")
    branching_type: Literal["none", "source", "target"] = Field("none", description="Branching mode: 'none' (off), 'target' (branch over targets per source), or 'source' (branch over sources per target)")
    branching_policy: Literal["and", "or", "xor"] = Field("or", description="Logical relation for merging singular constraints: 'and' (intersection), 'or' (union), or 'xor' (exclusive)")
    branching_bound: int = Field(0, ge=0, description="Maximum number of activities in a branched set; 0 = unbounded (stop on support drop)")
    branching_approach: Literal["auto", "bottomup", "topdown"] = Field("auto", description="Greedy merge direction: 'bottomup', 'topdown', or 'auto' (topdown for OR, bottomup for AND/XOR)")
    output_path: str | None = Field(None, description="Base name of the result CSV, which is stored with the task; directory components "
                                                      "are ignored. On the command line, the result is additionally copied to "
                                                      "<output_path>_<timestamp>.csv")

    @field_validator("branching_type", "branching_policy", "branching_approach", mode="before")
    @classmethod
    def _lower(cls, value: Any) -> Any:
        """Accept the branching options case-insensitively."""
        return value.lower() if isinstance(value, str) else value


DEFAULT_MINING_CONFIG: Dict[str, Any] = MiningConfig().model_dump()
