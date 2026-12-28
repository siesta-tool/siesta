"""
The pipeline definition: nodes, edges, triggers and options.

A pipeline is a directed acyclic graph. Each node applies an operator from the catalog
(``siesta.modules.pipelines.operators``) and each edge is one of:

    data     ``"<node>.<port>"`` -> ``"<node>.<port>"``: the output of one node is an input of
             another.
    binding  ``"<node>.<port>"`` -> ``"<node>.param:<field>"`` with ``bind``: a result sets a
             parameter of a downstream node, e.g. the slowest pairs of ``bottlenecks`` become the
             ``activity_pairs`` of ``temporal_deviations``.
    after    ``"<node>"`` -> ``"<node>"`` with ``kind: "after"``: the second node starts only
             once the first has terminated; no data is passed.

The models below check only the shape of a definition. Its consistency (operators, ports, types,
cycles, parameters) is checked by ``siesta.modules.pipelines.validator``, which reports every
problem with the node or edge it concerns.
"""
from typing import Annotated, Any, Dict, List, Literal, Union

from pydantic import BaseModel, ConfigDict, Field

ID_PATTERN = r"^[A-Za-z0-9_-]{1,64}$"

FilterOp = Literal["eq", "ne", "gt", "ge", "lt", "le", "in", "not_in", "contains", "is_null", "not_null"]
BindShape = Literal["list", "pairs", "value", "rows", "format", "trace_group"]
Aggregate = Literal["first", "count", "sum", "avg", "min", "max"]


class RowFilter(BaseModel):
    """A condition on one column of a table, e.g. ``{"column": "is_bottleneck", "op": "eq", "value": true}``."""
    model_config = ConfigDict(extra="forbid")
    column: str
    op: FilterOp = "eq"
    value: Any = None


class BindSpec(BaseModel):
    """How a result is turned into a parameter value.

    The rows of a table are first filtered (``where``), ordered (``order_by``) and truncated
    (``limit``); ``columns`` selects the columns used. ``as`` then selects the shape:

        list         The values of one column, without duplicates.
        pairs        The values of two columns, as ``[[a, b], ...]``.
        value        One value: ``agg`` of one column (``first`` by default); for a JSON result,
                     the value at ``path``.
        rows         The rows, as a list of objects.
        format       A string: ``template`` with ``{value}`` (the first value) or ``{values}``
                     (all values joined by ``separator``).
        trace_group  The traces of a ``traces`` result, as the target group of a comparison.
    """
    model_config = ConfigDict(extra="forbid", populate_by_name=True)
    as_: BindShape = Field(alias="as")
    where: List[RowFilter] = Field(default_factory=list)
    order_by: str | None = None
    descending: bool = True
    limit: int | None = Field(None, ge=1)
    columns: List[str] = Field(default_factory=list)
    agg: Aggregate = "first"
    path: str | None = Field(None, description="Dot-separated path in a JSON result, e.g. 'support'")
    template: str | None = Field(None, description="For 'format': e.g. '{value} B' or '{values}'")
    separator: str = " "


class EdgeSpec(BaseModel):
    model_config = ConfigDict(extra="forbid", populate_by_name=True)
    from_: str = Field(alias="from", description="'<node>.<port>', or '<node>' for an after edge")
    to: str = Field(description="'<node>.<port>', '<node>.param:<field>' (with bind), or '<node>' for an after edge")
    kind: Literal["data", "after"] = "data"
    bind: BindSpec | None = None


class NodeSpec(BaseModel):
    model_config = ConfigDict(extra="forbid")
    id: str = Field(pattern=ID_PATTERN)
    operator: str = Field(description="Operator id from GET /pipelines/operators, e.g. 'analyser.bottlenecks'")
    params: Dict[str, Any] = Field(default_factory=dict)
    label: str | None = None
    on_error: Literal["fail_run", "continue"] = Field(
        "fail_run", description="fail_run: a failure fails the run; continue: the nodes downstream are skipped "
                                "and the other branches continue")
    on_empty_binding: Literal["skip", "use_default"] = Field(
        "skip", description="When a binding yields no value: skip the node, or run it with the static or "
                            "default value of the parameter")
    ui: Dict[str, Any] = Field(default_factory=dict, description="Opaque layout data of a visual editor")


class ScheduleTrigger(BaseModel):
    model_config = ConfigDict(extra="forbid")
    id: str = Field(pattern=ID_PATTERN)
    type: Literal["schedule"]
    cron: str | None = Field(None, description="Five-field cron expression, evaluated in UTC, e.g. '*/30 * * * *'")
    interval_seconds: int | None = Field(None, ge=10, description="Alternative to cron: run every N seconds")


class DataTrigger(BaseModel):
    model_config = ConfigDict(extra="forbid")
    id: str = Field(pattern=ID_PATTERN)
    type: Literal["data"]
    log_name: str
    storage_namespace: str = "siesta"
    min_new_events: int = Field(1, ge=1, description="Events that must have been added since the last run")
    debounce_seconds: int = Field(0, ge=0, description="Wait until no events have arrived for this long")


class PipelineTrigger(BaseModel):
    model_config = ConfigDict(extra="forbid")
    id: str = Field(pattern=ID_PATTERN)
    type: Literal["pipeline"]
    pipeline_id: str
    on: List[Literal["completed", "failed", "alerted"]] = Field(
        default_factory=lambda: ["completed"],
        description="Run after the other pipeline completed, failed, or raised an alert")


Trigger = Annotated[Union[ScheduleTrigger, DataTrigger, PipelineTrigger], Field(discriminator="type")]


class PipelineSpec(BaseModel):
    """A pipeline definition, as created, updated or run."""
    model_config = ConfigDict(extra="forbid")
    name: str = Field(min_length=1, max_length=200)
    description: str = ""
    enabled: bool = Field(True, description="Whether the watchdog starts the pipeline on its triggers")
    concurrency: Literal["skip", "queue"] = Field(
        "skip", description="When a trigger fires while a run is active: skip it, or queue one run")
    max_parallel: int = Field(4, ge=1, le=32, description="Nodes executed concurrently (also bounded by the system)")
    triggers: List[Trigger] = Field(default_factory=list)
    nodes: List[NodeSpec] = Field(default_factory=list)
    edges: List[EdgeSpec] = Field(default_factory=list)
    ui: Dict[str, Any] = Field(default_factory=dict, description="Opaque state of a visual editor")


class StoredPipeline(PipelineSpec):
    id: str
    version: int
    created_at: str
    updated_at: str


class RunRequest(BaseModel):
    """A run of a stored pipeline (``pipeline_id``) or of a definition that is not stored (``spec``)."""
    model_config = ConfigDict(extra="forbid")
    pipeline_id: str | None = None
    spec: PipelineSpec | None = None


# ----------------------------------------------------------------------
# Parsed edge endpoints
# ----------------------------------------------------------------------

class Endpoint(BaseModel):
    node: str
    port: str | None = None
    param: str | None = None


def parse_endpoint(text: str) -> Endpoint:
    """Parse ``node``, ``node.port`` or ``node.param:field``."""
    node, _, rest = text.partition(".")
    if not rest:
        return Endpoint(node=node)
    if rest.startswith("param:"):
        return Endpoint(node=node, param=rest[len("param:"):])
    return Endpoint(node=node, port=rest)
