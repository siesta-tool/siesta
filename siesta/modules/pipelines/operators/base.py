"""
Base classes of the pipeline operators.

An operator declares its typed input and output ports, its parameters (a pydantic model), which
parameters may be set by a binding and in which shapes, and implements ``run``. Operators are
registered in ``REGISTRY`` with the ``register`` decorator; only registered operators can be used in
a pipeline.
"""
import logging
from dataclasses import dataclass, field
from typing import Any, Callable, ClassVar, Dict, List, Mapping, Tuple, get_args

from pydantic import BaseModel, ConfigDict, create_model

from siesta.modules.pipelines.artifacts import Artifact
from siesta.modules.pipelines.paths import get_path, has_path, set_path  # noqa: F401 (re-exported)

logger = logging.getLogger(__name__)

# Shapes of a binding that each source port type can produce.
SHAPES_BY_TYPE: Dict[str, Tuple[str, ...]] = {
    "table": ("list", "pairs", "value", "rows", "format"),
    "traces": ("trace_group", "list", "value"),
    "json": ("value", "list", "rows", "format"),
}


@dataclass(frozen=True)
class Port:
    name: str
    types: Tuple[str, ...]
    required: bool = True
    multiple: bool = False
    columns: Tuple[str, ...] = ()   # Known columns of a table output, for validating bindings.
    description: str = ""

    def describe(self) -> Dict[str, Any]:
        return {"name": self.name, "types": list(self.types), "required": self.required, "multiple": self.multiple,
                "columns": list(self.columns), "description": self.description}


@dataclass
class NodeContext:
    """What a node receives when it runs.

    Attributes:
        node_id: The id of the node in the pipeline.
        params: The validated parameters, with bindings applied.
        inputs: The artifacts on the input ports. A ``multiple`` port holds a list.
        sources: For each input port, the ``"<node>.<port>"`` each artifact comes from.
        pipeline: ``{"id", "name", "pid"}`` of the run.
        state: The state the node committed in the last successful run (read-only).
        new_state: The state to commit if this run succeeds.
        extras: Values set by bindings that are not parameters, e.g. ``target_traces``.
        summary: Information about the execution shown in the run status (e.g. a webhook's status).
        result_files: Files a sink declares as named results of the run.
        raise_alert: Persists an alert and returns its record.
    """
    node_id: str
    params: Dict[str, Any]
    inputs: Dict[str, Any]
    pipeline: Dict[str, Any]
    sources: Dict[str, List[str]] = field(default_factory=dict)
    state: Mapping[str, Any] = field(default_factory=dict)
    new_state: Dict[str, Any] = field(default_factory=dict)
    extras: Dict[str, Any] = field(default_factory=dict)
    summary: Dict[str, Any] = field(default_factory=dict)
    result_files: List[Dict[str, Any]] = field(default_factory=list)
    raise_alert: Callable[..., Dict[str, Any]] | None = None

    def input(self, port: str) -> Any:
        return self.inputs.get(port)


class Operator:
    """An operator of the catalog."""

    id: ClassVar[str]
    category: ClassVar[str]
    title: ClassVar[str]
    description: ClassVar[str] = ""
    inputs: ClassVar[Tuple[Port, ...]] = ()
    outputs: ClassVar[Tuple[Port, ...]] = ()
    Params: ClassVar[type[BaseModel]]
    bindable: ClassVar[Dict[str, Tuple[str, ...]]] = {}   # Parameter (dot path) -> accepted shapes.

    def run(self, ctx: NodeContext) -> Dict[str, Artifact]:
        raise NotImplementedError

    @classmethod
    def input_port(cls, name: str) -> Port | None:
        return next((p for p in cls.inputs if p.name == name), None)

    @classmethod
    def output_port(cls, name: str) -> Port | None:
        return next((p for p in cls.outputs if p.name == name), None)

    @classmethod
    def apply_binding(cls, params: Dict[str, Any], extras: Dict[str, Any], field_path: str, shape: str, value: Any) -> None:
        """Set a bound value. Operators override this for parameters that need conversion."""
        set_path(params, field_path, value)

    @classmethod
    def describe(cls) -> Dict[str, Any]:
        return {
            "id": cls.id, "category": cls.category, "title": cls.title, "description": cls.description.strip(),
            "inputs": [p.describe() for p in cls.inputs], "outputs": [p.describe() for p in cls.outputs],
            "params_schema": cls.Params.model_json_schema(),
            "bindable": {k: list(v) for k, v in cls.bindable.items()},
        }


REGISTRY: Dict[str, type[Operator]] = {}


def register(cls: type[Operator]) -> type[Operator]:
    REGISTRY[cls.id] = cls
    return cls


# ----------------------------------------------------------------------
# Helpers
# ----------------------------------------------------------------------

def derive_params(model: type[BaseModel], name: str, exclude: Tuple[str, ...]) -> type[BaseModel]:
    """Derive the parameter model of an operator from a request model, without the given fields.

    The fields keep their types, defaults and descriptions, so that the operator stays in step
    with the endpoint. Unknown parameters are rejected.
    """
    fields = {key: (info.annotation, info) for key, info in model.model_fields.items() if key not in exclude}
    return create_model(name, __config__=ConfigDict(extra="forbid"), **fields)


def field_exists(model: type[BaseModel], path: str) -> bool:
    """Return whether a dot path names a field of a (nested) pydantic model."""
    current: Any = model
    for key in path.split("."):
        fields = getattr(current, "model_fields", None)
        if not fields or key not in fields:
            return False
        annotation = fields[key].annotation
        current = next((c for c in (annotation, *get_args(annotation))
                        if isinstance(c, type) and issubclass(c, BaseModel)), None)
    return True
