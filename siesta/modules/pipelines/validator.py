"""
Validation of pipeline definitions.

Every problem is reported with the node, edge, trigger and parameter it concerns, so that a
visual editor can mark them. Errors make a definition unusable; warnings point out definitions
that are valid but probably not intended. The same validation is applied when a pipeline is
created, updated and run.
"""
from collections import defaultdict
from dataclasses import dataclass, field
from typing import Any, Callable, Dict, Iterable, List, Tuple

from pydantic import ValidationError

from siesta.modules.pipelines.artifacts import CONSTRAINTS, PASSTHROUGH
from siesta.modules.pipelines.operators import REGISTRY, Operator
from siesta.modules.pipelines.operators.base import SHAPES_BY_TYPE, field_exists, has_path
from siesta.modules.pipelines.spec import Endpoint, PipelineSpec, ScheduleTrigger, DataTrigger, PipelineTrigger, parse_endpoint

MAX_NODES = 50


@dataclass
class Issue:
    code: str
    message: str
    node_id: str | None = None
    edge_index: int | None = None
    trigger_id: str | None = None
    field: str | None = None

    def as_dict(self) -> Dict[str, Any]:
        return {k: v for k, v in self.__dict__.items() if v is not None}


@dataclass
class ParsedEdge:
    index: int
    kind: str              # data | binding | after
    source: Endpoint
    target: Endpoint
    bind: Any = None
    source_type: str | None = None


@dataclass
class Report:
    errors: List[Issue] = field(default_factory=list)
    warnings: List[Issue] = field(default_factory=list)
    plan: List[List[str]] = field(default_factory=list)
    edges: List[ParsedEdge] = field(default_factory=list)  # The valid edges, for the engine.

    @property
    def valid(self) -> bool:
        return not self.errors

    def error(self, code: str, message: str, **where: Any) -> None:
        self.errors.append(Issue(code, message, **where))

    def warn(self, code: str, message: str, **where: Any) -> None:
        self.warnings.append(Issue(code, message, **where))

    def as_dict(self) -> Dict[str, Any]:
        return {"valid": self.valid, "errors": [i.as_dict() for i in self.errors],
                "warnings": [i.as_dict() for i in self.warnings], "plan": self.plan}

    def summary(self) -> str:
        return "; ".join(
            (f"[{i.node_id}] " if i.node_id else f"[edge {i.edge_index}] " if i.edge_index is not None
             else f"[trigger {i.trigger_id}] " if i.trigger_id else "") + i.message
            for i in self.errors)


# Triggers of the stored pipelines, for detecting cycles of pipeline triggers: pipeline id -> ids of
# the pipelines whose completion triggers it.
TriggerGraph = Callable[[], Dict[str, List[str]]]


def validate(spec: PipelineSpec, pipeline_id: str | None = None, trigger_graph: TriggerGraph | None = None) -> Report:
    """Validate a pipeline definition.

    Args:
        spec: The definition.
        pipeline_id: Its id, if it is (to be) stored; needed to detect trigger cycles.
        trigger_graph: Returns the pipeline triggers of the stored pipelines.
    """
    report = Report()
    nodes = _check_nodes(spec, report)
    edges = _check_edges(spec, nodes, report)
    _check_inputs(nodes, edges, report)
    report.plan = _plan(spec, edges, report)
    _check_semantics(spec, nodes, edges, report)
    _check_triggers(spec, pipeline_id, trigger_graph, report)
    report.edges = edges
    return report


# ----------------------------------------------------------------------
# Nodes and parameters
# ----------------------------------------------------------------------

def _check_nodes(spec: PipelineSpec, report: Report) -> Dict[str, type[Operator]]:
    if not spec.nodes:
        report.error("no_nodes", "The pipeline has no nodes")
    if len(spec.nodes) > MAX_NODES:
        report.error("too_many_nodes", f"A pipeline has at most {MAX_NODES} nodes")
    nodes: Dict[str, type[Operator]] = {}
    for node in spec.nodes:
        if node.id in nodes:
            report.error("duplicate_node", f"Node id '{node.id}' is used more than once", node_id=node.id)
            continue
        operator = REGISTRY.get(node.operator)
        if operator is None:
            report.error("unknown_operator", f"Unknown operator '{node.operator}'", node_id=node.id)
            continue
        nodes[node.id] = operator
    bound = _bound_fields(spec)
    for node in spec.nodes:
        operator = nodes.get(node.id)
        if operator is None:
            continue
        try:
            operator.Params.model_validate(node.params)
        except ValidationError as e:
            for err in e.errors():
                path = ".".join(str(p) for p in err["loc"])
                if err["type"] == "missing" and any(path == b or path.startswith(b + ".") for b in bound[node.id]):
                    continue  # Set by a binding.
                report.error("invalid_param", f"{path}: {err['msg']}", node_id=node.id, field=path)
    return nodes


def _bound_fields(spec: PipelineSpec) -> Dict[str, set]:
    bound: Dict[str, set] = defaultdict(set)
    for edge in spec.edges:
        target = parse_endpoint(edge.to)
        if target.param:
            bound[target.node].add(target.param)
    return bound


# ----------------------------------------------------------------------
# Edges
# ----------------------------------------------------------------------

def _check_edges(spec: PipelineSpec, nodes: Dict[str, type[Operator]], report: Report) -> List[ParsedEdge]:
    edges: List[ParsedEdge] = []
    params_of = {n.id: n.params for n in spec.nodes}
    for i, edge in enumerate(spec.edges):
        source, target = parse_endpoint(edge.from_), parse_endpoint(edge.to)
        missing = [e.node for e in (source, target) if e.node not in nodes]
        if missing:
            report.error("unknown_node", f"Edge refers to unknown node(s): {', '.join(missing)}", edge_index=i)
            continue
        if source.node == target.node:
            report.error("self_edge", "An edge cannot connect a node to itself", edge_index=i, node_id=source.node)
            continue

        if edge.kind == "after":
            if source.port or target.port or target.param or edge.bind:
                report.error("invalid_after_edge", "An 'after' edge connects two nodes: {'from': 'a', 'to': 'b', "
                                                   "'kind': 'after'}", edge_index=i)
                continue
            edges.append(ParsedEdge(i, "after", source, target))
            continue

        if not source.port:
            report.error("missing_port", f"Name the output port: '{source.node}.<port>'", edge_index=i, node_id=source.node)
            continue
        out_port = nodes[source.node].output_port(source.port)
        if out_port is None:
            outputs = ", ".join(p.name for p in nodes[source.node].outputs) or "none"
            report.error("unknown_port", f"'{source.node}' has no output '{source.port}' (outputs: {outputs})",
                         edge_index=i, node_id=source.node)
            continue
        source_type = out_port.types[0]

        if target.param is not None:
            parsed = _check_binding(i, edge, source, target, source_type, nodes, params_of, report)
            if parsed:
                edges.append(parsed)
            continue
        if edge.bind is not None:
            report.error("unexpected_bind", "'bind' applies only to edges to a parameter ('<node>.param:<field>')",
                         edge_index=i)
            continue
        if not target.port:
            report.error("missing_port", f"Name the input port: '{target.node}.<port>'", edge_index=i, node_id=target.node)
            continue
        in_port = nodes[target.node].input_port(target.port)
        if in_port is None:
            inputs = ", ".join(p.name for p in nodes[target.node].inputs) or "none"
            report.error("unknown_port", f"'{target.node}' has no input '{target.port}' (inputs: {inputs})",
                         edge_index=i, node_id=target.node)
            continue
        edges.append(ParsedEdge(i, "data", source, target, source_type=source_type))

    # Passthrough outputs (e.g. the 'pass' of a condition) carry the type of the node's input.
    _resolve_passthrough(edges, nodes)
    rejected = set()
    for edge in edges:
        if edge.kind == "binding" and edge.source_type == PASSTHROUGH:
            report.error("unresolved_type", "Bind from the condition's input instead of its 'pass' output",
                         edge_index=edge.index)
            rejected.add(edge.index)
        if edge.kind != "data":
            continue
        in_port = nodes[edge.target.node].input_port(edge.target.port)
        if edge.source_type == PASSTHROUGH:
            report.error("unresolved_type", f"The type of '{edge.source.node}.{edge.source.port}' is unknown until "
                                            f"the node's input is connected", edge_index=edge.index)
            rejected.add(edge.index)
        elif edge.source_type not in in_port.types:
            report.error("type_mismatch", f"'{edge.source.node}.{edge.source.port}' produces '{edge.source_type}', but "
                                          f"'{edge.target.node}.{edge.target.port}' accepts {', '.join(in_port.types)}",
                         edge_index=edge.index)
            rejected.add(edge.index)
    edges = [e for e in edges if e.index not in rejected]

    # Fan-in: one edge per input port unless it accepts several; one binding per parameter.
    incoming: Dict[Tuple[str, str], List[int]] = defaultdict(list)
    for edge in edges:
        if edge.kind == "data":
            incoming[(edge.target.node, "port:" + edge.target.port)].append(edge.index)
        elif edge.kind == "binding":
            incoming[(edge.target.node, "param:" + edge.target.param)].append(edge.index)
    for (node_id, key), indices in incoming.items():
        kind, name = key.split(":", 1)
        if len(indices) < 2:
            continue
        if kind == "port" and nodes[node_id].input_port(name).multiple:
            continue
        report.error("fan_in", f"{'Input' if kind == 'port' else 'Parameter'} '{name}' of '{node_id}' has "
                               f"{len(indices)} incoming edges; it accepts one", node_id=node_id, field=name)
    return edges


def _check_binding(i, edge, source, target, source_type, nodes, params_of, report) -> ParsedEdge | None:
    operator = nodes[target.node]
    if edge.bind is None:
        report.error("missing_bind", "An edge to a parameter needs 'bind' (e.g. {'as': 'list', 'columns': ['source']})",
                     edge_index=i)
        return None
    shapes = operator.bindable.get(target.param)
    if shapes is None:
        if not field_exists(operator.Params, target.param):
            report.error("unknown_param", f"'{target.node}' has no parameter '{target.param}'", edge_index=i,
                         node_id=target.node, field=target.param)
        else:
            bindable = ", ".join(operator.bindable) or "none"
            report.error("not_bindable", f"Parameter '{target.param}' of '{target.node}' cannot be bound "
                                         f"(bindable: {bindable})", edge_index=i, node_id=target.node, field=target.param)
        return None
    shape = edge.bind.as_
    if shape not in shapes:
        report.error("bind_shape", f"Parameter '{target.param}' accepts the shapes {', '.join(shapes)}, not '{shape}'",
                     edge_index=i, node_id=target.node, field=target.param)
        return None
    if source_type != PASSTHROUGH:
        producible = SHAPES_BY_TYPE.get(source_type, ())
        if shape not in producible:
            report.error("bind_source", f"A '{source_type}' result cannot be bound as '{shape}'"
                                        + (f" (possible: {', '.join(producible)})" if producible else ""), edge_index=i)
            return None
        out_port = nodes[source.node].output_port(source.port)
        if out_port.columns:
            used = list(edge.bind.columns) + [f.column for f in edge.bind.where] + \
                   ([edge.bind.order_by] if edge.bind.order_by else [])
            unknown = [c for c in used if c not in out_port.columns]
            if unknown:
                report.warn("unknown_column", f"Column(s) {', '.join(unknown)} are not among the known columns of "
                                              f"'{source.node}.{source.port}': {', '.join(out_port.columns)}",
                            edge_index=i)
        if shape == "pairs" and len(edge.bind.columns) != 2:
            report.error("bind_columns", "'pairs' needs exactly two columns", edge_index=i)
            return None
    if has_path(params_of.get(target.node, {}), target.param):
        report.warn("bound_and_set", f"Parameter '{target.param}' is set and bound; the bound value is used",
                    node_id=target.node, field=target.param)
    return ParsedEdge(i, "binding", source, target, bind=edge.bind, source_type=source_type)


def _resolve_passthrough(edges: List[ParsedEdge], nodes: Dict[str, type[Operator]]) -> None:
    input_type: Dict[str, str] = {}
    for _ in range(len(nodes) + 1):  # Passthrough nodes may be chained.
        changed = False
        for edge in edges:
            if edge.kind == "data" and nodes[edge.target.node].output_port("pass") is not None \
                    and edge.source_type != PASSTHROUGH and input_type.get(edge.target.node) != edge.source_type:
                input_type[edge.target.node] = edge.source_type
                changed = True
        for edge in edges:
            if edge.source_type == PASSTHROUGH and edge.source.node in input_type:
                edge.source_type = input_type[edge.source.node]
                changed = True
        if not changed:
            break


def _check_inputs(nodes: Dict[str, type[Operator]], edges: List[ParsedEdge], report: Report) -> None:
    connected = {(e.target.node, e.target.port) for e in edges if e.kind == "data"}
    for node_id, operator in nodes.items():
        for port in operator.inputs:
            if port.required and (node_id, port.name) not in connected:
                report.error("missing_input", f"Input '{port.name}' of '{node_id}' is not connected", node_id=node_id,
                             field=port.name)


def _plan(spec: PipelineSpec, edges: List[ParsedEdge], report: Report) -> List[List[str]]:
    """Group the nodes into stages: a node is in the stage after its last predecessor.

    Nodes of the same stage can run concurrently. Reports cycles.
    """
    ids = [n.id for n in spec.nodes if n.operator in REGISTRY]
    ids = list(dict.fromkeys(ids))
    preds = dependencies(ids, edges)
    stage: Dict[str, int] = {}
    remaining = set(ids)
    while remaining:
        ready = [n for n in ids if n in remaining and all(p in stage for p in preds[n])]
        if not ready:
            # Drop the nodes that merely follow a cycle: what remains lies on one.
            on_cycle = set(remaining)
            while True:
                tails = {n for n in on_cycle if not any(n in preds[m] for m in on_cycle)}
                if not tails:
                    break
                on_cycle -= tails
            cycle = sorted(on_cycle)
            report.error("cycle", f"The edges form a cycle among: {', '.join(cycle)}", node_id=cycle[0])
            return []
        for n in ready:
            stage[n] = 1 + max((stage[p] for p in preds[n]), default=-1)
            remaining.discard(n)
    plan: List[List[str]] = [[] for _ in range(max(stage.values(), default=-1) + 1)]
    for n in ids:
        plan[stage[n]].append(n)
    return plan


def dependencies(ids: Iterable[str], edges: List[ParsedEdge]) -> Dict[str, set]:
    """The predecessors of each node, over data, binding and after edges."""
    preds: Dict[str, set] = {n: set() for n in ids}
    for edge in edges:
        if edge.target.node in preds and edge.source.node in preds:
            preds[edge.target.node].add(edge.source.node)
    return preds


# ----------------------------------------------------------------------
# Rules about the methods
# ----------------------------------------------------------------------

def _check_semantics(spec: PipelineSpec, nodes: Dict[str, type[Operator]], edges: List[ParsedEdge], report: Report) -> None:
    specs = {n.id: n for n in spec.nodes}
    if not any(op.id == "source.log" for op in nodes.values()):
        report.error("no_source", "The pipeline has no 'source.log' node")
    if nodes and not any(op.category in ("sink", "condition") for op in nodes.values()):
        report.warn("no_sink", "The pipeline has no sink or condition; its results are only kept with the run")

    log_source = {e.target.node: e.source.node for e in edges if e.kind == "data" and e.target.port == "log"}

    def log_of(node_id: str) -> Tuple[str, str] | None:
        source = log_source.get(node_id)
        if source is None or source not in specs:
            return None
        params = specs[source].params
        return params.get("storage_namespace", "siesta"), params.get("log_name")

    # At most one incremental mining run per log: two would update the same stored constraints.
    mining: Dict[Tuple[str, str], List[str]] = defaultdict(list)
    for node_id, op in nodes.items():
        if op.id == "mining.run" and log_of(node_id):
            mining[log_of(node_id)].append(node_id)
    for log, node_ids in mining.items():
        if len(node_ids) > 1:
            report.error("duplicate_mining", f"Log '{log[1]}' is mined by {', '.join(node_ids)}; mine it once and "
                                             f"connect its 'constraints' to the methods that need them",
                         node_id=node_ids[1])

    # The constraints a method reuses must be the ordered constraints of the same log.
    constraints_in = {e.target.node: e for e in edges if e.kind == "data" and e.source_type == CONSTRAINTS}
    for node_id, edge in constraints_in.items():
        miner = specs.get(edge.source.node)
        categories = (miner.params.get("categories") if miner else None) or ["*"]
        if "*" not in categories and "ordered" not in categories:
            report.error("constraints_category", f"'{edge.source.node}' does not mine the 'ordered' constraints that "
                                                 f"'{node_id}' needs; add 'ordered' to its categories",
                         node_id=node_id, edge_index=edge.index)
        if log_of(node_id) and log_of(edge.source.node) and log_of(node_id) != log_of(edge.source.node):
            report.error("constraints_log", f"'{edge.source.node}' mines another log than the one '{node_id}' analyses",
                         node_id=node_id, edge_index=edge.index)
    for node_id, op in nodes.items():
        on_rare = specs[node_id].params.get("on_rare")
        if op.id in ("analyser.rare_rules", "analyser.targeted_rules") or (op.id == "analyser.attribute_deviations" and on_rare is not None):
            if node_id not in constraints_in:
                report.warn("remines_log", f"'{node_id}' discovers the ordered constraints of all traces again in every "
                                           f"run; connect the 'constraints' of a 'mining.run' node to reuse the "
                                           f"incrementally mined ones", node_id=node_id)
        if op.id == "analyser.attribute_deviations" and on_rare is None and node_id in constraints_in:
            report.warn("unused_constraints", f"'{node_id}' uses constraints only with 'on_rare'", node_id=node_id)


# ----------------------------------------------------------------------
# Triggers
# ----------------------------------------------------------------------

def _check_triggers(spec: PipelineSpec, pipeline_id: str | None, trigger_graph: TriggerGraph | None, report: Report) -> None:
    seen = set()
    sources = {(n.params.get("storage_namespace", "siesta"), n.params.get("log_name"))
               for n in spec.nodes if n.operator == "source.log"}
    for trigger in spec.triggers:
        if trigger.id in seen:
            report.error("duplicate_trigger", f"Trigger id '{trigger.id}' is used more than once", trigger_id=trigger.id)
        seen.add(trigger.id)
        if isinstance(trigger, ScheduleTrigger):
            if (trigger.cron is None) == (trigger.interval_seconds is None):
                report.error("schedule", "Give either 'cron' or 'interval_seconds'", trigger_id=trigger.id)
            elif trigger.cron is not None and not _valid_cron(trigger.cron):
                report.error("cron", f"Invalid cron expression '{trigger.cron}'", trigger_id=trigger.id)
        elif isinstance(trigger, DataTrigger):
            if (trigger.storage_namespace, trigger.log_name) not in sources:
                report.warn("data_trigger_log", f"Log '{trigger.log_name}' is not analysed by this pipeline",
                            trigger_id=trigger.id)
        elif isinstance(trigger, PipelineTrigger):
            if pipeline_id is not None and trigger.pipeline_id == pipeline_id:
                report.error("trigger_cycle", "A pipeline cannot be triggered by itself", trigger_id=trigger.id)

    if pipeline_id is None or trigger_graph is None:
        return
    graph = {k: list(v) for k, v in trigger_graph().items()}
    graph[pipeline_id] = [t.pipeline_id for t in spec.triggers if isinstance(t, PipelineTrigger)]
    known = set(graph) | {p for v in graph.values() for p in v}
    for trigger in spec.triggers:
        if isinstance(trigger, PipelineTrigger) and trigger.pipeline_id not in graph:
            report.warn("unknown_pipeline", f"Pipeline '{trigger.pipeline_id}' does not exist", trigger_id=trigger.id)
    # A cycle through this pipeline: following "is triggered by" edges leads back to it.
    stack, visited = list(graph.get(pipeline_id, [])), set()
    while stack:
        current = stack.pop()
        if current == pipeline_id:
            report.error("trigger_cycle", "The pipeline triggers form a cycle: this pipeline would trigger itself")
            return
        if current in visited or current not in known:
            continue
        visited.add(current)
        stack.extend(graph.get(current, []))


def _valid_cron(expression: str) -> bool:
    try:
        from croniter import croniter
    except ImportError:  # Validated when the watchdog evaluates it.
        return len(expression.split()) == 5
    return croniter.is_valid(expression) and len(expression.split()) == 5
