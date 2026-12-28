"""
The REST API contract: its version and the response bodies of every endpoint.

The contract is published as ``openapi.json`` at the repository root, generated with
``python -m siesta.api.openapi``. Clients such as siesta-ui generate their types from it.

Versioning (semantic, independent of the image version):

- MAJOR: a breaking change, e.g. an endpoint, parameter or response field is removed or
  renamed, a field changes type, or a new required request field is added.
- MINOR: a backwards-compatible addition, e.g. a new endpoint, an optional request field, or a
  new response field.
- PATCH: a change of the documentation only.

Every change to ``openapi.json`` requires a bump of ``API_VERSION``; CI rejects a changed
contract with an unchanged version, and a breaking change without a major bump.

The models below are declarative: they describe the responses in the OpenAPI document and are
checked against real responses by ``tests/test_api_contract.py``, but they do not filter or
validate responses at runtime. They allow additional fields, because clients must ignore fields
they do not know (adding a field is a minor change).
"""
from typing import Any, Dict, List, Literal

from pydantic import BaseModel, ConfigDict, Field

API_VERSION = "1.2.0"

# Headers set by the API.
PID_HEADER = "X-Siesta-PID"                  # Pid of the task executing a request.
API_VERSION_HEADER = "X-Siesta-API-Version"  # API_VERSION; sent with every response.

TaskState = Literal["queued", "running", "completed", "failed", "cancelled", "interrupted"]


class Body(BaseModel):
    """Base of the response bodies: additional fields are allowed."""
    model_config = ConfigDict(extra="allow")


# ----------------------------------------------------------------------
# Common
# ----------------------------------------------------------------------

class ErrorResponse(Body):
    """A failed request. ``code`` repeats the HTTP status; for endpoints executed as tasks, whose
    HTTP status is always 200, it is the only indication of the failure."""
    code: int = Field(description="Status of the failure (400 or higher)")
    message: str = Field(description="Description of the failure")
    details: Any = Field(None, description="Further details, e.g. the invalid settings of /system/update")


class Message(Body):
    """A successful request without further results."""
    code: int = Field(description="200")
    message: str


class HealthResponse(Body):
    status: Literal["ok"]
    message: str
    api_version: str = Field(description="Version of the API contract (semantic versioning)")


# ----------------------------------------------------------------------
# Tasks
# ----------------------------------------------------------------------

class TaskRecord(Body):
    pid: str = Field(description="Process id of the task")
    endpoint: str = Field(description='Request that created the task, e.g. "POST /mining/run", or "CLI <module>"')
    params: Dict[str, Any] = Field(description="Parameters of the request; uploaded files by their file name")
    state: TaskState
    submitted_at: str = Field(description="ISO 8601 timestamp (UTC)")
    started_at: str | None = Field(description="ISO 8601 timestamp (UTC); null while queued")
    finished_at: str | None = Field(description="ISO 8601 timestamp (UTC); null while active")
    cancel_requested: bool
    error: str | None = Field(description="Message of the failure, if the task failed")
    media_type: str | None = Field(description="Media type of the stored result; null if there is none")


class TaskListResponse(Body):
    code: int
    total: int
    tasks: List[TaskRecord] = Field(description="Newest first")


class TaskResponse(TaskRecord):
    code: int


class TaskCancelResponse(Message):
    pid: str


class TaskLogLine(Body):
    time: str = Field(description="ISO 8601 timestamp (UTC)")
    level: Literal["DEBUG", "INFO", "WARNING", "ERROR", "CRITICAL"]
    logger: str = Field(description='Where it was logged, e.g. "siesta.modules.mining.runner"')
    message: str
    exception: str | None = Field(None, description="Traceback of an error")


class TaskLogsResponse(Body):
    code: int
    pid: str
    state: TaskState = Field(description="State of the task: while it is queued or running, more lines may follow")
    lines: List[TaskLogLine] = Field(description="Log lines from line `since` on, oldest first")
    next: int = Field(description="`since` of the next request, to read only the lines that follow")
    more: bool = Field(description="Whether further lines were left out because of `limit`")


class TaskAcceptedResponse(Body):
    """A task accepted for asynchronous execution (request header `Prefer: respond-async`)."""
    code: int = Field(description="202")
    message: str
    pid: str = Field(description="Process id of the task; its result is served by /tasks/retrieve")


# ----------------------------------------------------------------------
# System
# ----------------------------------------------------------------------

class SystemConfigResponse(Body):
    code: int
    config: Dict[str, Any] = Field(description="Effective value of every setting; secrets are masked as ********")


class SettingDescription(Body):
    key: str
    description: str | None
    json_schema: Dict[str, Any] = Field(alias="schema", description="JSON schema of the value")
    default: Any
    value: Any
    source: Literal["default", "env", "base", "override"]
    apply: Literal["live", "storage", "spark", "process"] = Field(
        description="What a change requires: nothing (live), recreating the storage manager or the Spark session, "
                    "or restarting Siesta (process)")
    env: str | None = Field(description="Environment variable that sets the value")
    secret: bool
    locked: bool
    pending_restart: bool


class SystemSchemaResponse(Body):
    code: int
    settings: List[SettingDescription]


class SparkStatus(Body):
    running: bool
    master: str | None = None
    application_id: str | None = None
    ui_url: str | None = None
    version: str | None = None
    driver_memory: str | None = None
    executor_memory: str | None = None
    driver_max_heap_mb: int | None = None
    active_streams: List[str] | None = Field(None, description="Names of the active streaming queries")


class StorageStatus(Body):
    type: str
    manager: str | None


class TaskManagerStatus(Body):
    counts: Dict[TaskState, int] = Field(description="Number of task records in each state")
    running: List[str] = Field(description="Pids of the running tasks of this process")
    max_concurrent: int
    history: int = Field(description="Number of finished tasks that are kept")
    paused: bool = Field(description="Whether task execution is held, e.g. while Spark is recreated")


class FileLocations(Body):
    output_dir: str
    task_dir: str


class SystemStatusResponse(Body):
    code: int
    started_at: str | None
    config_version: int = Field(description="Incremented on every configuration change")
    overrides_file: str
    pending_restart: List[str] = Field(description="Settings that take effect after Siesta is restarted")
    spark: SparkStatus
    storage: StorageStatus
    tasks: TaskManagerStatus | None
    files: FileLocations


class RestartResponse(Body):
    code: int
    restarted: List[Literal["spark", "storage"]]
    cancelled: List[str] = Field(description="Pids of the tasks cancelled to drain the system")


class ConfigChangeResponse(RestartResponse):
    changed: List[str] = Field(description="Settings whose value changed")
    pending_restart: List[str]


# ----------------------------------------------------------------------
# Manager
# ----------------------------------------------------------------------

class NamespaceSummary(Body):
    name: str
    log_count: int
    logs: List[str]


class NamespacesResponse(Body):
    namespace_count: int
    namespaces: List[NamespaceSummary]


class DeleteNamespaceResponse(Body):
    deleted: bool
    storage_namespace: str


class ActivityPair(Body):
    source: str
    target: str


class LogMetadataResponse(Body):
    log_name: str
    storage_namespace: str
    trace_count: int
    event_count: int
    pair_count: int
    first_timestamp: int | None = Field(description="Unix epoch seconds")
    last_timestamp: int | None = Field(description="Unix epoch seconds")
    last_mined_timestamp: int | None = Field(description="Unix epoch seconds")
    activity_alphabet: List[str] | None = Field(None, description="Only with include_alphabet")
    indexed_pairs: List[ActivityPair] | None = Field(None, description="Only with include_indexed_pairs")


class DeleteLogResponse(Body):
    deleted: bool
    log_name: str
    storage_namespace: str


class TablesResponse(Body):
    log_name: str
    storage_namespace: str
    tables: List[str]


class AdHocQueryResponse(Body):
    columns: List[str]
    row_count: int
    rows: List[Dict[str, Any]]
    available_tables: List[str]


# ----------------------------------------------------------------------
# Indexing
# ----------------------------------------------------------------------

class UploadResponse(Message):
    batch: str = Field(description="Name of the stored batch, as listed by /indexing/batches")


class IndexRunResponse(Message):
    batches: List[str] | None = Field(None, description="Batches indexed by this run; absent when streaming")
    time: float | None = Field(None, description="Duration in seconds; absent when streaming")


class PendingBatch(Body):
    batch: str
    uploaded_at: str


class BatchesResponse(Body):
    code: int
    log_name: str
    storage_namespace: str
    batches: List[PendingBatch] = Field(description="In the order in which they will be indexed")


# ----------------------------------------------------------------------
# Generation
# ----------------------------------------------------------------------

class GenerationResponse(Message):
    log_name: str = Field(description="The new log")
    storage_namespace: str
    batch: str = Field(description="Name of the stored file, for /generation/download and /indexing/batches")
    output_format: Literal["csv", "xes", "json"]
    engine: Literal["markov", "process_tree", "variants"] = Field(description="Control-flow model used")
    seed: int = Field(description="Seed of the run; repeat it to generate the same log")
    traces: int = Field(description="Traces in the file, including reference traces")
    new_traces: int = Field(description="Generated traces")
    reference_traces: int = Field(description="Reference traces copied into the file")
    events: int
    variants: int = Field(description="Distinct activity sequences in the file")
    activities: int = Field(description="Distinct activities in the file")
    attributes: Dict[str, int] = Field(description="Number of distinct values of each attribute")
    first_timestamp: str | None = Field(description="ISO 8601 (UTC)")
    last_timestamp: str | None = Field(description="ISO 8601 (UTC)")
    process_tree: str | None = Field(description="Process tree that generated the traces (process_tree engine)")
    evaluation: Dict[str, Any] | None = Field(
        description="With a reference: activity_jsd, directly_follows_jsd, trace_length_ks, duration_ks, "
                    "variant_novelty and variant_coverage of the new traces")
    warnings: List[str] = Field(description="Settings that could not be met exactly")
    indexed: bool = Field(description="Whether the file was indexed by this run")
    index_result: Dict[str, Any] | None = Field(description="Response of the indexing run, if index was set")
    index_config: Dict[str, Any] = Field(description="Request for /indexing/run that indexes the file")
    time: float = Field(description="Duration in seconds")


# ----------------------------------------------------------------------
# Mining
# ----------------------------------------------------------------------

class MiningResponse(Body):
    code: int
    time: float = Field(description="Duration in seconds")
    mined: List[Dict[str, Any]] = Field(description="One row per constraint, with the columns of the result CSV as strings")


# ----------------------------------------------------------------------
# Querying
# ----------------------------------------------------------------------

class PairStatistics(Body):
    source: str
    target: str
    total_duration: float
    total_completions: int
    min_duration: float
    max_duration: float
    sum_squared_duration: float


class StatisticsResponse(Body):
    code: int
    time: float = Field(description="Duration in seconds")
    pairs: List[PairStatistics] = Field(description="The activity pairs of the pattern that occur in the log, "
                                                    "ordered by source and target")


class DetectedTrace(Body):
    trace_id: str
    support: float
    positions: List[int] = Field(description="Positions of the events matched by the pattern")


class DetectionResponse(Body):
    code: int
    total: int
    support: float = Field(description="Fraction of the traces of the log that match the pattern")
    detected: List[DetectedTrace]
    time: float = Field(description="Duration in seconds")


class ExploredActivity(Body):
    next_activity: str
    support: float


class ExplorationResponse(Body):
    code: int
    explored: List[ExploredActivity]
    time: float = Field(description="Duration in seconds")


# ----------------------------------------------------------------------
# Analyser
# ----------------------------------------------------------------------

class RowsResponse(Body):
    """A tabular result; the columns depend on the method and the request."""
    code: int
    data: List[Dict[str, Any]]


class LoopDetectionResponse(Body):
    code: int
    self_loops: List[Dict[str, Any]]
    non_self_loops: List[Dict[str, Any]]
    repeated_patterns: List[Dict[str, Any]]


class AttributeDeviationsResponse(Body):
    code: int
    log_name: str
    total_deviations: int
    deviations: List[Dict[str, Any]]


# ----------------------------------------------------------------------
# Pipelines
# ----------------------------------------------------------------------

NodeState = Literal["pending", "running", "completed", "failed", "skipped", "cancelled"]
RunState = Literal["queued", "running", "completed", "failed", "cancelled", "interrupted"]


class OperatorPort(Body):
    name: str
    types: List[str] = Field(description="Port types the port produces (outputs: one) or accepts (inputs)")
    required: bool
    multiple: bool = Field(description="Whether several edges may end at this input")
    columns: List[str] = Field(description="Known columns of a table output, for bindings; may be empty")
    description: str


class OperatorDescription(Body):
    id: str = Field(description="Operator id used in a node, e.g. 'analyser.bottlenecks'")
    category: Literal["source", "query", "mining", "analyser", "condition", "sink"]
    title: str
    description: str
    inputs: List[OperatorPort]
    outputs: List[OperatorPort]
    params_schema: Dict[str, Any] = Field(description="JSON schema of the node's params")
    bindable: Dict[str, List[str]] = Field(description="Parameters that a binding edge may set, with the accepted shapes")


class OperatorsResponse(Body):
    code: int
    port_types: List[str]
    binding_shapes: Dict[str, List[str]] = Field(description="Binding shapes each port type can produce")
    operators: List[OperatorDescription]
    pipeline_schema: Dict[str, Any] = Field(description="JSON schema of a pipeline definition (nodes, edges, triggers)")


class ValidationIssue(Body):
    code: str = Field(description="Kind of problem, e.g. 'type_mismatch', 'cycle', 'invalid_param'")
    message: str
    node_id: str | None = None
    edge_index: int | None = Field(None, description="Index of the edge in the definition's edges")
    trigger_id: str | None = None
    field: str | None = Field(None, description="Parameter or port concerned")


class PipelineValidationResponse(Body):
    code: int
    valid: bool
    errors: List[ValidationIssue]
    warnings: List[ValidationIssue]
    plan: List[List[str]] = Field(description="Node ids by stage; the nodes of a stage can run concurrently")


class PipelineDefinition(Body):
    id: str
    version: int = Field(description="Incremented on every change; pass it to /pipelines/update")
    name: str
    description: str
    enabled: bool
    concurrency: Literal["skip", "queue"]
    max_parallel: int
    triggers: List[Dict[str, Any]]
    nodes: List[Dict[str, Any]]
    edges: List[Dict[str, Any]]
    ui: Dict[str, Any]
    created_at: str
    updated_at: str


class PipelineRunSummary(Body):
    pid: str
    state: TaskState
    trigger: Dict[str, Any] | None
    submitted_at: str
    started_at: str | None
    finished_at: str | None
    error: str | None


class PipelineResponse(Body):
    code: int
    pipeline: PipelineDefinition
    warnings: List[ValidationIssue]
    last_run: PipelineRunSummary | None = None
    next_fire_at: str | None = Field(None, description="Next time a schedule trigger fires (ISO 8601, UTC)")
    open_alerts: int | None = None


class PipelineSummary(Body):
    id: str
    name: str
    description: str
    enabled: bool
    version: int
    updated_at: str
    trigger_types: List[str]
    last_run: PipelineRunSummary | None
    next_fire_at: str | None
    open_alerts: int


class PipelineListResponse(Body):
    code: int
    total: int
    pipelines: List[PipelineSummary]


class DeletePipelineResponse(Message):
    pipeline_id: str


class NodeRunState(Body):
    operator: str
    label: str | None = None
    state: NodeState
    started_at: str | None = None
    finished_at: str | None = None
    duration: float | None = Field(None, description="Seconds")
    error: str | None = None
    reason: str | None = Field(None, description="Why the node was skipped")
    bindings: Dict[str, Any] | None = Field(None, description="Values set by bindings (previews of long lists)")
    outputs: Dict[str, Any] | None = Field(None, description="Summary of each output: counts and a preview")
    files: Dict[str, List[Dict[str, Any]]] | None = Field(None, description="Stored files of each output")
    summary: Dict[str, Any] | None = Field(None, description="Details of the execution, e.g. a webhook's status")


class PipelineRunResponse(Body):
    code: int
    pipeline_id: str | None
    version: int | None
    name: str
    pid: str | None
    trigger: Dict[str, Any]
    state: RunState
    started_at: str | None
    finished_at: str | None
    plan: List[List[str]]
    warnings: List[ValidationIssue]
    nodes: Dict[str, NodeRunState]
    alerts: List[str] = Field(description="Ids of the alerts raised by the run")
    outputs: List[Dict[str, Any]] = Field(description="Files named by sink.result nodes")
    error: str | None
    time: float | None = Field(description="Duration in seconds")


class PipelineRunsResponse(Body):
    code: int
    total: int
    runs: List[PipelineRunSummary] = Field(description="Newest first")


class PipelineOutputResponse(Body):
    code: int
    pid: str
    node: str
    port: str
    type: str
    data: Any = Field(description="Rows of a table, or the content of a JSON result")


class PipelineAlert(Body):
    alert_id: str
    pipeline_id: str | None
    pipeline_name: str
    node_id: str
    pid: str | None = Field(description="Run that raised the alert last")
    state: Literal["open", "acknowledged"]
    severity: Literal["info", "warning", "critical"]
    message: str
    value: Any
    threshold: Any
    details: Dict[str, Any]
    fired_at: str
    last_fired_at: str
    occurrences: int = Field(description="Runs that raised the alert while it was open")
    acknowledged_at: str | None


class AlertsResponse(Body):
    code: int
    total: int
    alerts: List[PipelineAlert] = Field(description="Most recently fired first")


class AlertResponse(PipelineAlert):
    code: int


class WatchdogTrigger(Body):
    pipeline_id: str
    trigger_id: str
    type: Literal["schedule", "data", "pipeline"]
    pipeline_enabled: bool
    next_fire_at: str | None


class WatchdogStatusResponse(Body):
    code: int
    enabled: bool = Field(description="pipelines_watchdog_enabled")
    running: bool = Field(description="Whether the watchdog runs in this process (API processes only)")
    leader: bool = Field(description="Whether this process is the one that starts runs")
    leader_process: Dict[str, Any] | None
    poll_seconds: int
    queued: List[str] = Field(description="Pipelines with a queued run")
    triggers: List[WatchdogTrigger]
