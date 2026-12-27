"""
Condition operators: the watchdog's checks on the results of a pipeline.

A condition evaluates its input and *fires* when the check holds. Its ``pass`` output re-emits
the input only when it fired, and its ``alert`` output carries the alert it raised; the nodes
downstream of an output that is not produced are skipped, so that conditions can gate branches
(e.g. call a webhook only when a bottleneck appears).

With ``notify: on_change`` an alert is raised only when the condition starts to hold, i.e. it did
not hold in the last successful run; ``pass`` reflects the condition in every run.
"""
import operator
from typing import Any, Dict, List, Literal

import pandas as pd
from pydantic import BaseModel, ConfigDict, Field

from siesta.modules.pipelines.artifacts import (
    ALERTS, JSON, PASSTHROUGH, TABLE, TRACES, Alerts, JsonDoc, Table, Traces, json_safe, records,
)
from siesta.modules.pipelines.bindings import EmptyBinding, aggregate, filter_rows
from siesta.modules.pipelines.operators.base import NodeContext, Operator, Port, get_path, register
from siesta.modules.pipelines.spec import RowFilter

Severity = Literal["info", "warning", "critical"]

_COMPARE = {">": operator.gt, ">=": operator.ge, "<": operator.lt, "<=": operator.le,
            "==": operator.eq, "!=": operator.ne}


class Metric(BaseModel):
    """A number computed from a result: ``agg`` of ``column`` over the rows that satisfy
    ``where`` (tables), or the value at ``path`` (JSON results). ``count`` counts rows."""
    model_config = ConfigDict(extra="forbid")
    agg: Literal["count", "sum", "avg", "min", "max", "first"] = "count"
    column: str | None = None
    path: str | None = Field(None, description="Dot-separated path in a JSON result, e.g. 'support'")
    where: List[RowFilter] = Field(default_factory=list)


def evaluate_metric(metric: Metric, artifact: Any) -> tuple[Any, pd.DataFrame | None]:
    """Return the value of a metric and the rows it was computed from (tables only).

    The value is ``None`` if it is undefined, e.g. the maximum of no rows.
    """
    if isinstance(artifact, Traces):
        return len(artifact.trace_ids), None
    if isinstance(artifact, JsonDoc):
        value = get_path(artifact.body, metric.path) if metric.path else None
        if isinstance(value, list):
            if metric.agg == "count":
                return len(value), None
            try:
                return aggregate(pd.DataFrame({"v": value}), metric.agg, "v"), None
            except EmptyBinding:
                return None, None
        return json_safe(value), None
    if isinstance(artifact, Table):
        rows = filter_rows(artifact.df, metric.where)
        try:
            return aggregate(rows, metric.agg, metric.column), rows
        except EmptyBinding:
            return None, rows
    raise ValueError(f"A condition cannot evaluate a {artifact.type} result")


def render(template: str, values: Dict[str, Any]) -> str:
    """Fill ``{name}`` placeholders; unknown placeholders are left as they are."""
    class Missing(dict):
        def __missing__(self, key):
            return "{" + key + "}"
    try:
        return template.format_map(Missing(values))
    except (ValueError, IndexError):
        return template


class ThresholdParams(BaseModel):
    model_config = ConfigDict(extra="forbid")
    metric: Metric = Field(default_factory=Metric)
    op: Literal[">", ">=", "<", "<=", "==", "!="] = ">="
    value: float = Field(1, description="Threshold the metric is compared with")
    severity: Severity = "warning"
    notify: Literal["every_run", "on_change"] = "on_change"
    message: str | None = Field(None, description="Alert text; placeholders {value}, {threshold}, {op}, {node}, {pipeline}")
    sample_rows: int = Field(10, ge=0, le=100, description="Rows of the input included in the alert")


@register
class ThresholdCondition(Operator):
    id = "condition.threshold"
    category = "condition"
    title = "Threshold"
    description = ("Fires when a metric of the input compares with a threshold, e.g. 'at least one row with "
                   "is_bottleneck = true' or 'support < 0.8'.")
    inputs = (Port("input", (TABLE, JSON, TRACES)),)
    outputs = (Port("alert", (ALERTS,), description="Produced when an alert is raised"),
               Port("pass", (PASSTHROUGH,), description="The input, produced only when the condition holds"))
    Params = ThresholdParams

    def run(self, ctx: NodeContext):
        params = ThresholdParams.model_validate(ctx.params)
        artifact = ctx.input("input")
        value, rows = evaluate_metric(params.metric, artifact)
        fired = value is not None and _compare(value, params.op, params.value)
        previously = bool(ctx.state.get("fired", False))
        ctx.new_state["fired"] = fired

        outputs: Dict[str, Any] = {}
        if fired:
            outputs["pass"] = artifact
        if fired and (params.notify == "every_run" or not previously):
            values = {"value": value, "threshold": params.value, "op": params.op, "node": ctx.node_id,
                      "pipeline": ctx.pipeline.get("name")}
            message = render(params.message or "{node}: {value} {op} {threshold}", values)
            sample = records(rows.head(params.sample_rows)) if rows is not None and params.sample_rows else []
            alert = ctx.raise_alert(severity=params.severity, message=message, value=value, threshold=params.value,
                                    details={"condition": f"{params.metric.agg} {params.op} {params.value}",
                                             "rows": sample})
            outputs["alert"] = _alerts(alert)
        return outputs


class ChangeParams(BaseModel):
    model_config = ConfigDict(extra="forbid")
    mode: Literal["rows", "metric"] = Field(
        "rows", description="rows: rows that appear or disappear (by key_columns); metric: relative change of a metric")
    key_columns: List[str] = Field(default_factory=list, description="Columns identifying a row; empty = all columns")
    where: List[RowFilter] = Field(default_factory=list, description="Rows mode: only rows that satisfy these filters")
    fire_on: Literal["new", "removed", "any"] = "new"
    metric: Metric = Field(default_factory=Metric)
    delta_pct: float = Field(10.0, ge=0, description="Metric mode: minimum relative change, in percent")
    direction: Literal["increase", "decrease", "any"] = "any"
    severity: Severity = "warning"
    message: str | None = Field(None, description="Alert text; placeholders {new}, {removed}, {value}, {previous}, "
                                                  "{delta_pct}, {node}, {pipeline}")
    sample_rows: int = Field(10, ge=0, le=100)
    max_keys: int = Field(10000, ge=1, description="Rows mode: most row keys remembered between runs")


@register
class ChangeCondition(Operator):
    id = "condition.change"
    category = "condition"
    title = "Change since last run"
    description = ("Compares the input with the same node's input in the last successful run: rows that appeared "
                   "or disappeared (e.g. a new bottleneck pair), or a relative change of a metric (e.g. support "
                   "dropped by 10%). The first run records the baseline and does not fire.")
    inputs = (Port("input", (TABLE,)),)
    outputs = (Port("alert", (ALERTS,)), Port("pass", (PASSTHROUGH,)),
               Port("changes", (TABLE,), columns=("_change",), description="Rows mode: the rows that changed"))
    Params = ChangeParams

    def run(self, ctx: NodeContext):
        params = ChangeParams.model_validate(ctx.params)
        table: Table = ctx.input("input")
        if params.mode == "metric":
            return self._metric(ctx, params, table)
        return self._rows(ctx, params, table)

    def _rows(self, ctx: NodeContext, params: ChangeParams, table: Table):
        df = filter_rows(table.df, params.where)
        columns = params.key_columns or [str(c) for c in df.columns]
        missing = [c for c in columns if c not in df.columns]
        if missing:
            raise ValueError(f"Columns {missing} do not exist; available: {', '.join(map(str, df.columns))}")
        keys = [tuple(str(v) for v in row) for row in df[columns].itertuples(index=False)] if len(df) else []
        current = set(keys)
        ctx.new_state["keys"] = sorted(list(k) for k in current)[:params.max_keys]
        ctx.new_state["columns"] = columns
        stored = ctx.state.get("keys")
        if stored is None or ctx.state.get("columns") != columns:
            return {}  # Baseline.
        previous = {tuple(k) for k in stored}
        new, removed = current - previous, previous - current
        fired = {"new": bool(new), "removed": bool(removed), "any": bool(new or removed)}[params.fire_on]
        if not fired:
            return {}

        changed = df[[k in new for k in keys]].copy() if new else df.head(0).copy()
        changed["_change"] = "new"
        gone = pd.DataFrame([dict(zip(columns, k)) for k in sorted(removed)], columns=columns)
        gone["_change"] = "removed"
        changes = pd.concat([changed, gone], ignore_index=True) if len(gone) else changed
        values = {"new": len(new), "removed": len(removed), "node": ctx.node_id, "pipeline": ctx.pipeline.get("name")}
        message = render(params.message or "{node}: {new} new and {removed} removed row(s)", values)
        alert = ctx.raise_alert(severity=params.severity, message=message, value=len(new) + len(removed), threshold=None,
                                details={"new": len(new), "removed": len(removed),
                                         "rows": records(changes.head(params.sample_rows))})
        return {"alert": _alerts(alert), "pass": table, "changes": Table(changes.reset_index(drop=True))}

    def _metric(self, ctx: NodeContext, params: ChangeParams, table: Table):
        value, _ = evaluate_metric(params.metric, table)
        ctx.new_state["value"] = value
        previous = ctx.state.get("value")
        if value is None or previous is None:
            return {}
        if previous == 0:
            delta = float("inf") if value != 0 else 0.0
        else:
            delta = (float(value) - float(previous)) / abs(float(previous)) * 100
        fired = {"increase": delta >= params.delta_pct, "decrease": -delta >= params.delta_pct,
                 "any": abs(delta) >= params.delta_pct}[params.direction]
        if not fired:
            return {}
        values = {"value": value, "previous": previous, "delta_pct": round(delta, 2) if delta != float("inf") else "inf",
                  "node": ctx.node_id, "pipeline": ctx.pipeline.get("name")}
        message = render(params.message or "{node}: {previous} -> {value} ({delta_pct}%)", values)
        alert = ctx.raise_alert(severity=params.severity, message=message, value=value, threshold=params.delta_pct,
                                details={"previous": previous, "delta_pct": values["delta_pct"]})
        return {"alert": _alerts(alert), "pass": table}


def _compare(value: Any, op: str, threshold: float) -> bool:
    try:
        return bool(_COMPARE[op](float(value), float(threshold)))
    except (TypeError, ValueError):
        return False


def _alerts(alert: Dict[str, Any]) -> Alerts:
    return Alerts([alert])
