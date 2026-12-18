"""Request models of the analyser module, one per analysis method."""
from typing import Any, Dict

from pydantic import BaseModel, ConfigDict, Field

from siesta.modules.analyser.attribute_deviations import ALL_STEPS

OUTPUT_PATH = ("Base name of the result file, which is stored with the task; directory components are ignored. "
               "On the command line, the result is additionally copied to <output_path>_<timestamp>.<ext>")


class DirectlyFollowsConfig(BaseModel):
    model_config = ConfigDict(extra="allow")
    log_name: str = Field("example_log", description="Name of the indexed log")
    storage_namespace: str = Field("siesta", description="Storage namespace")
    min_timestamp: str | None = Field(None, description="Lower bound on start_timestamp as ISO 8601 datetime with millisecond precision (e.g. '2024-01-15T10:30:45.123Z')")
    end_time: str | None = Field(None, description="Attribute key for event end timestamp. null = transition time (next_start - start)")
    support_threshold: float | None = Field(None, description="Min support fraction [0,1]; null = no filtering")
    filter_out: bool = Field(False, description="When true, keeps pairs with support ≤ threshold instead")
    include_traces: bool = Field(False, description="Append a trace_ids column listing traces that contain each pair")
    return_csv: bool = Field(False, description="Return a CSV file download instead of a JSON list")
    output_path: str | None = Field(None, description=OUTPUT_PATH)


class LoopDetectionConfig(BaseModel):
    model_config = ConfigDict(extra="allow")
    log_name: str = Field("example_log", description="Name of the indexed log")
    storage_namespace: str = Field("siesta", description="Storage namespace")
    grouping_key: str | list[str] | None = Field(None, description="Attribute key(s) to group by; null = trace_id")
    grouping_value: str | list[str] | dict | None = Field(None, description="Restrict to groups with matching key value(s)")
    min_timestamp: str | None = Field(None, description="Lower bound on start_timestamp as ISO 8601 datetime with millisecond precision (e.g. '2024-01-15T10:30:45.123Z')")
    support_threshold: float | None = Field(None, description="Min support fraction [0,1]; null = no filtering")
    filter_out: bool = Field(False, description="When true, keeps rare loops (support ≤ threshold)")
    top_k: int | None = Field(None, description="Keep only the k most-supported loops; null = all")
    trace_based: bool = Field(False, description="Add trace_ids list to each loop entry (only when grouping by trace_id)")
    max_pattern_length: int | str = Field(8, description="Longest repeated-pattern block to search for: an int length, or \"auto\" to derive clamp(round(avg_group_length / 2), 2, 8) from the data")
    include_repeats: bool = Field(True, description="When false, skip the repeated-pattern search (self-loops and non-self-loops are always detected)")
    with_time_stats: bool = Field(True, description="Include per-pattern occurrence/cost statistics (avg/median events, time, and their share of the group's length/span)")
    with_distribution: bool = Field(False, description="Additionally emit the spread of per-trace time consumed by each pattern (min/p10/p25/p50/p75/p90/max/stddev), in absolute seconds and as a share of the trace; requires with_time_stats")
    output_path: str | None = Field(None, description=OUTPUT_PATH)


class DurationsConfig(BaseModel):
    model_config = ConfigDict(extra="allow")
    log_name: str = Field("example_log", description="Name of the indexed log")
    storage_namespace: str = Field("siesta", description="Storage namespace")
    min_timestamp: str | None = Field(None, description="Lower bound on start_timestamp as ISO 8601 datetime with millisecond precision (e.g. '2024-01-15T10:30:45.123Z')")
    duration_mode: str = Field("activity", description="'activity' (per activity type) or 'group' (per group instance)")
    end_time: str | None = Field(None, description="Attribute key for event end timestamp. null = transition / span time")
    grouping_key: str | list[str] | None = Field(None, description="Attribute key(s) defining groups; null = trace_id")
    grouping_value: str | list[str] | None = Field(None, description="Restrict to groups with matching key value(s)")
    per_group: bool = Field(False, description="Activity mode only: produce one row per (group, activity) instead of globally")
    return_csv: bool = Field(False, description="Return a CSV file download instead of a JSON list")
    output_path: str | None = Field(None, description=OUTPUT_PATH)


class AttributeDeviationsConfig(BaseModel):
    model_config = ConfigDict(extra="allow")
    log_name: str = Field("example_log", description="Name of the indexed log. **Required.**")
    storage_namespace: str = Field("siesta", description="Storage namespace.")
    min_timestamp: str | None = Field(None, description="Lower bound on start_timestamp as ISO 8601 datetime with millisecond precision (e.g. '2024-01-15T10:30:45.123Z')")
    steps: list[int] = Field(
        list(ALL_STEPS),
        description=(
            "Which analysis steps to run. Subset of [0,1,2,3,4]. "
            "0=value frequency (inter+intra-trace), 1=activity×attribute, "
            "2=position-conditioned, 3=n-gram context, 4=value transitions."
        ),
    )
    excluded_attributes: list[str] | None = Field(
        None,
        description="Attribute keys to skip in addition to auto-detected timestamp keys.",
    )
    surprise_threshold: float = Field(
        4.0,
        description="Anomaly threshold for categorical attributes (−log₂ score). Default 4.0 ≈ support ≤ 6.25 %.",
    )
    zscore_threshold: float = Field(
        3.5,
        description="Anomaly threshold for numeric attributes (|robust z-score| via MAD).",
    )
    ngram_n: int = Field(2, description="N-gram length for step 3 (window of activities ending at the event).")
    min_group_size: int = Field(5, description="Minimum observations required to score a group in steps 3 and 4.")
    n_buckets: int = Field(5, description="Number of relative-position buckets for step 2.")
    support_threshold: float | None = Field(
        None,
        description=(
            "Filter output by inter-trace support of the flagged value [0,1]. "
            "null = no filter. Combined with filter_out."
        ),
    )
    filter_out: bool = Field(
        False,
        description="When true, keep deviations where support ≤ threshold (rare values). "
                    "When false (default), keep deviations where support ≥ threshold.",
    )
    on_rare: float | None = Field(
        None,
        ge=0.0,
        le=1.0,
        description=(
            "Support threshold [0,1] used to enable rare-mode. When set, discover ordered constraints "
            "and run deviations only on traces that violate at least one ordered constraint with "
            "support >= on_rare. null disables rare-mode."
        ),
    )
    output_format: str = Field("json", description="Output format: 'json' (default), 'csv', or 'html'.")
    output_path: str | None = Field(None, description=OUTPUT_PATH)


class ComparisonConfig(BaseModel):
    model_config = ConfigDict(extra="allow")
    log_name: str = Field("example_log", description="Name of the indexed log")
    storage_namespace: str = Field("siesta", description="Storage namespace")
    method_params: dict = Field(default_factory=lambda: {"n": 2}, description="Method-specific params. ngrams: {n, vis}. targeted_rules: {target_label, filtering_support}")
    separating_key: str = Field("activity", description="Column or attribute key used to label traces into groups")
    separating_groups: list[list[str]] = Field(default_factory=list, description="Group definitions, e.g. [['fail','error']] splits into listed values vs. all others")
    support_threshold: float = Field(0.0, description="Minimum support fraction [0,1] for results")
    output_path: str | None = Field(None, description=OUTPUT_PATH)


class ProcessModelConfig(BaseModel):
    model_config = ConfigDict(extra="allow")
    log_name: str = Field("example_log", description="Name of the indexed log")
    storage_namespace: str = Field("siesta", description="Storage namespace")
    min_timestamp: str | None = Field(None, description="Lower bound on start_timestamp as ISO 8601 datetime with millisecond precision (e.g. '2024-01-15T10:30:45.123Z')")
    end_time: str | None = Field(None, description="Attribute key for event end timestamp, used only to annotate visualizations with average per-activity durations. null = no duration annotation")
    noise_threshold: float = Field(0.0, description="Fraction of infrequent DFG paths to prune before discovery (0.0 = keep all, 1.0 = keep only the most frequent path)")
    output_format: str = Field("model", description="File returned by the endpoint: 'model' (native file - .xml/.bpmn/.pnml), 'png' (process map image), or 'html' (interactive graph)")
    output_path: str | None = Field(None, description=OUTPUT_PATH)


class BottlenecksConfig(BaseModel):
    model_config = ConfigDict(extra="allow")
    log_name: str = Field("example_log", description="Name of the indexed log")
    storage_namespace: str = Field("siesta", description="Storage namespace")
    min_timestamp: str | None = Field(None, description="Lower bound on start_timestamp as ISO 8601 datetime with millisecond precision (e.g. '2024-01-15T10:30:45.123Z')")
    end_time: str | None = Field(None, description="Attribute key for event end timestamp. null = transition time (next_start - start)")
    grouping_key: str | list[str] | None = Field(None, description="Attribute key(s) defining what counts as 'adjacent' events; null = trace_id")
    grouping_value: str | list[str] | None = Field(None, description="Restrict to groups with matching key value(s)")
    zscore_threshold: float = Field(3.5, description="Robust (MAD-based) z-score threshold above which a pair's average duration is flagged as anomalous relative to the rest of the process (independent of support_threshold/sigma_multiplier/is_bottleneck; kept for backward compatibility)")
    top_k: int | None = Field(None, description="Keep only the k pairs ranked first by order_by; null = all")
    return_csv: bool = Field(False, description="Return a CSV file download instead of a JSON list")
    support_threshold: float = Field(0.0, description="Minimum fraction of groups a pair must occur in to count as 'common'; pairs below this are dropped entirely. Default 0.0 keeps every pair")
    sigma_multiplier: float = Field(3.0, description="How many standard deviations above the mean avg_duration_sec (over the support_threshold-filtered population) a pair must exceed to be flagged is_bottleneck")
    order_by: str = Field("impact_score", description="Column to rank/truncate by: 'impact_score' (default), 'avg_duration_sec', or 'median_duration_sec'")
    output_path: str | None = Field(None, description=OUTPUT_PATH)


class TemporalDeviationsConfig(BaseModel):
    model_config = ConfigDict(extra="allow")
    log_name: str = Field("example_log", description="Name of the indexed log")
    storage_namespace: str = Field("siesta", description="Storage namespace")
    min_timestamp: str | None = Field(None, description="Lower bound on start_timestamp as ISO 8601 datetime with millisecond precision (e.g. '2024-01-15T10:30:45.123Z')")
    separating_key: str = Field("activity", description="Column or attribute key used to label traces into groups (e.g. a 'decision' attribute)")
    separating_groups: list[list[str]] = Field(default_factory=list, description="Group definitions, e.g. [['rejected']] splits into listed values (label 1) vs. all others (label 0)")
    activity_pairs: list[list[str]] | None = Field(None, description="Explicit [source, target] activity pairs to check for duration-based discrimination. null = auto-derive the top max_auto_pairs most frequent pairs")
    max_auto_pairs: int = Field(50, description="Upper bound on auto-derived candidate pairs when activity_pairs is null")
    min_group_size: int = Field(5, description="Minimum combined (count_1 + count_0) required to keep a (pair, threshold) result")
    top_k_per_pair: int | None = Field(None, description="Keep only the k best (by |balance|) thresholds per activity pair; null = keep all decile candidates")
    return_csv: bool = Field(False, description="Return a CSV file download instead of a JSON list")
    output_path: str | None = Field(None, description=OUTPUT_PATH)


def media_type(analyser_config: BaseModel) -> str:
    """Return the media type of the response to a request with the given configuration."""
    if getattr(analyser_config, "return_csv", False):
        return "text/csv"
    output_format = getattr(analyser_config, "output_format", "json")
    return {"csv": "text/csv", "html": "text/html", "png": "image/png",
            "model": "application/octet-stream"}.get(output_format, "application/json")


def example(model: type[BaseModel], summary: str, **values: Any) -> Dict[str, Any]:
    """Build an OpenAPI request example from the model defaults, overridden by ``values``.

    ``output_path`` is omitted, because API results are stored with the task.
    """
    value = {k: v for k, v in model().model_dump().items() if k != "output_path"}
    return {"default": {"summary": summary, "value": {**value, **values}}}
