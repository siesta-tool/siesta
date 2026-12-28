"""
Operators that apply Siesta's methods to a stored log: the log source, the queries, incremental
mining and the analyser methods.

The operators are thin adapters over the existing entry points (``Querying._query``,
``MiningRun`` and ``AnalysisRun.compute``), so that a node computes exactly what the
corresponding endpoint computes. Their parameters are derived from the request models of the
endpoints; the log is given by the ``log`` input instead of ``log_name`` and
``storage_namespace``.
"""
import logging
from typing import Any, Callable, Dict, Tuple

import pandas as pd
from pydantic import BaseModel, ConfigDict, Field

from siesta.core.taskManager import log_lock
from siesta.modules.pipelines.artifacts import (
    CONSTRAINTS, JSON, LOG, MODEL, TABLE, TRACES, ConstraintsRef, JsonDoc, LogRef, Model, Table, Traces,
)
from siesta.modules.pipelines.operators.base import NodeContext, Operator, Port, derive_params, register

logger = logging.getLogger(__name__)

LOG_FIELDS = ("log_name", "storage_namespace")
LOG_PORT = Port("log", (LOG,), description="The stored log to analyse")


def _log_config(ctx: NodeContext) -> Dict[str, Any]:
    log: LogRef = ctx.input("log")
    return {"log_name": log.metadata.log_name, "storage_namespace": log.metadata.storage_namespace}


def _read_csv(path: Any) -> pd.DataFrame:
    try:
        return pd.read_csv(path)
    except pd.errors.EmptyDataError:
        return pd.DataFrame()


# ----------------------------------------------------------------------
# Source
# ----------------------------------------------------------------------

class SourceLogParams(BaseModel):
    model_config = ConfigDict(extra="forbid")
    log_name: str = Field(description="Name of the indexed log")
    storage_namespace: str = Field("siesta", description="Storage namespace")


@register
class SourceLog(Operator):
    id = "source.log"
    category = "source"
    title = "Log"
    description = "An indexed log. Connect its `log` output to the methods that analyse it."
    outputs = (Port("log", (LOG,)),)
    Params = SourceLogParams

    def run(self, ctx: NodeContext):
        from siesta.core.config import get_system_config
        from siesta.core.storageFactory import get_storage_manager
        from siesta.model.StorageModel import MetaData
        storage = get_storage_manager()
        if not storage.log_exists(ctx.params):
            raise ValueError(f"Log '{ctx.params['log_name']}' does not exist in storage. Run indexing first.")
        metadata = storage.read_metadata_table(MetaData(
            storage_namespace=ctx.params["storage_namespace"], log_name=ctx.params["log_name"],
            storage_type=get_system_config()["storage_type"]))
        return {"log": LogRef(metadata)}


# ----------------------------------------------------------------------
# Queries
# ----------------------------------------------------------------------

def _query_operator(method: str, title: str, description: str, outputs: Tuple[Port, ...],
                    outputs_of: Callable[[Dict[str, Any]], Dict[str, Any]]) -> type[Operator]:
    """Create the operator of a query method; ``outputs_of`` turns the response body into artifacts."""
    from siesta.modules.querying.config import QueryConfig

    class QueryOperator(Operator):
        id = f"query.{method}"
        category = "query"
        inputs = (LOG_PORT,)
        Params = derive_params(QueryConfig, f"Query{method.title()}Params", (*LOG_FIELDS, "method"))
        bindable = {"query.pattern": ("format", "value"), "support_threshold": ("value",)}

        def run(self, ctx: NodeContext):
            from siesta.modules.querying.main import Querying
            result = Querying()._query(method, {**ctx.params, **_log_config(ctx)})
            if isinstance(result, dict) and result.get("code", 200) >= 400:
                raise ValueError(result.get("message"))
            return outputs_of(result)

    QueryOperator.title, QueryOperator.description, QueryOperator.outputs = title, description, outputs
    QueryOperator.__name__ = f"Query_{method}"
    return QueryOperator


def _detection_outputs(result: Dict[str, Any]) -> Dict[str, Any]:
    detected = result.get("detected", [])
    return {
        "traces": Traces([d["trace_id"] for d in detected], result.get("support")),
        "table": Table.from_rows(detected),
        "json": JsonDoc({k: result.get(k) for k in ("total", "support", "time")}),
    }


register(_query_operator(
    "detection", "Pattern detection",
    "The traces that match a SeQL pattern, with the matched positions and the pattern's support. "
    "`traces` can define the target group of a comparison (binding shape `trace_group`).",
    (Port("traces", (TRACES,)), Port("table", (TABLE,), columns=("trace_id", "support", "positions")),
     Port("json", (JSON,), description="total, support, time")),
    _detection_outputs,
))
register(_query_operator(
    "statistics", "Pattern statistics",
    "The stored completions and durations of the consecutive activity pairs of a pattern.",
    (Port("table", (TABLE,), columns=("source", "target", "total_duration", "total_completions", "min_duration",
                                      "max_duration", "sum_squared_duration")),),
    lambda result: {"table": Table.from_rows(result.get("pairs"))},
))
register(_query_operator(
    "exploration", "Pattern exploration",
    "The most likely activities that continue a pattern, ranked by support.",
    (Port("table", (TABLE,), columns=("next_activity", "support")),),
    lambda result: {"table": Table.from_rows(result.get("explored"))},
))


# ----------------------------------------------------------------------
# Mining
# ----------------------------------------------------------------------

def _mining_params() -> type[BaseModel]:
    from siesta.modules.mining.config import MiningConfig
    return derive_params(MiningConfig, "MiningParams", (*LOG_FIELDS, "output_path"))


@register
class MiningRunOperator(Operator):
    id = "mining.run"
    category = "mining"
    title = "Constraint mining"
    description = (
        "Incremental Declare mining, as `/mining/run`: only the traces that received events since the last "
        "mining run are mined, and the stored constraints of the log are updated. `constraints` lets "
        "`rare_rules`, `targeted_rules` and `attribute_deviations` (`on_rare`) reuse them instead of mining "
        "the whole log again; `table` holds the scored constraints."
    )
    inputs = (LOG_PORT,)
    outputs = (
        Port("constraints", (CONSTRAINTS,), description="The stored constraints of the log, up to date"),
        Port("table", (TABLE,), columns=("category", "template", "source", "target", "occurrences", "support",
                                         "confidence", "interest", "trace_ids")),
    )
    Params = _mining_params()
    bindable = {"support_threshold": ("value",), "confidence_threshold": ("value",), "interest_threshold": ("value",)}

    def run(self, ctx: NodeContext):
        from siesta.modules.mining.config import MiningConfig
        from siesta.modules.mining.main import Mining
        from siesta.modules.mining.runner import CATEGORIES, MiningRun
        module = Mining()
        config = module.merge_config(MiningConfig, {**ctx.params, **_log_config(ctx), "output_path": ctx.node_id})
        module.require_log(config)
        with log_lock(config["storage_namespace"], config["log_name"]):
            mining = MiningRun(module, config)
            path = mining.mine()
        ctx.summary.update({"mined_traces": mining.mined_traces, "trace_count": mining.metadata.trace_count})
        selected = config["categories"]
        categories = [c for c in CATEGORIES if c in selected or "*" in selected]
        return {"constraints": ConstraintsRef(ctx.input("log").metadata, categories), "table": Table(_read_csv(path))}


# ----------------------------------------------------------------------
# Analyser
# ----------------------------------------------------------------------

# Parameters of the analyser methods that a binding may set, and the shapes they accept.
_ANALYSER_BINDABLE: Dict[str, Tuple[str, ...]] = {
    "support_threshold": ("value",),
    "grouping_value": ("list", "value"),
    "activity_pairs": ("pairs",),
    "separating_groups": ("list", "trace_group"),
    "excluded_attributes": ("list",),
    "noise_threshold": ("value",),
    "min_timestamp": ("value", "format"),
    "top_k": ("value",),
    "top_k_per_pair": ("value",),
    "zscore_threshold": ("value",),
    "surprise_threshold": ("value",),
}

_TABLE_OUTPUT = {
    "directly_follows": ("source", "target", "support", "avg_duration_sec", "min_duration_sec", "max_duration_sec",
                         "trace_ids"),
    "durations": (),
    "bottlenecks": ("source", "target", "avg_duration_sec", "median_duration_sec", "min_duration_sec",
                    "max_duration_sec", "occurrence_count", "support", "zscore", "impact_score", "flagged",
                    "bottleneck_cutoff_sec", "is_bottleneck"),
    "temporal_deviations": ("source", "target", "threshold_sec", "count_1", "count_0", "balance", "confidence_1",
                            "confidence_0", "support_1", "support_0", "support", "direction", "rule"),
    "ngrams": (),
    "rare_rules": ("source", "target", "template", "trace_ids"),
    "targeted_rules": (),
}

_TITLES = {
    "directly_follows": "Directly-follows pairs", "loop_detection": "Loop detection", "durations": "Durations",
    "attribute_deviations": "Attribute deviations", "ngrams": "N-gram comparison", "rare_rules": "Rare rules",
    "targeted_rules": "Targeted rules", "dfg_model": "DFG model", "bpmn": "BPMN model", "petri_net": "Petri net",
    "bottlenecks": "Bottlenecks", "temporal_deviations": "Temporal deviations",
}

# Methods that use the ordered constraints of the log and can reuse those of a mining node.
_USES_CONSTRAINTS = ("rare_rules", "targeted_rules", "attribute_deviations")


def _analyser_outputs(method: str) -> Tuple[Port, ...]:
    if method == "loop_detection":
        return (Port("self_loops", (TABLE,)), Port("non_self_loops", (TABLE,)), Port("repeated_patterns", (TABLE,)),
                Port("json", (JSON,), description="total_groups and grouping_key"))
    if method == "attribute_deviations":
        return (Port("table", (TABLE,)), Port("json", (JSON,), description="log_name, total_deviations, deviations"))
    if method in ("dfg_model", "bpmn", "petri_net"):
        return (Port("model", (MODEL,)),)
    return (Port("table", (TABLE,), columns=_TABLE_OUTPUT.get(method, ())),)


def _analyser_operator(method: str, config_model: type[BaseModel], doc: str) -> type[Operator]:
    params = derive_params(config_model, f"{''.join(p.title() for p in method.split('_'))}Params",
                           (*LOG_FIELDS, "return_csv", "output_format", "output_path"))
    inputs = [LOG_PORT]
    if method in _USES_CONSTRAINTS:
        inputs.append(Port("constraints", (CONSTRAINTS,), required=False,
                           description="Constraints of a `mining.run` node on the same log, reused instead of "
                                       "mining the whole log again"))

    class AnalyserOperator(Operator):
        id = f"analyser.{method}"
        category = "analyser"
        title = _TITLES.get(method, method)
        description = doc
        Params = params
        bindable = {k: v for k, v in _ANALYSER_BINDABLE.items() if k in params.model_fields}

        @classmethod
        def apply_binding(cls, params, extras, field_path, shape, value):
            if field_path == "separating_groups" and shape == "trace_group":
                extras["target_traces"] = value
            elif field_path == "separating_groups" and shape == "list":
                params[field_path] = [value]
            elif field_path == "grouping_value" and shape == "list" and len(value) == 1:
                params[field_path] = value[0]
            else:
                super().apply_binding(params, extras, field_path, shape, value)

        def run(self, ctx: NodeContext):
            from siesta.core.sparkManager import get_spark_session
            from siesta.modules.analyser.main import METHODS, Analyser
            from siesta.modules.analyser.runner import AnalysisRun
            module = Analyser()
            config = module.merge_config(METHODS[method], {**ctx.params, **_log_config(ctx), "output_path": ctx.node_id})
            module.require_log(config)
            target = ctx.extras.get("target_traces")
            target_df = None
            if target is not None:
                target_df = get_spark_session().createDataFrame([(str(t),) for t in target], "trace_id string")
            run = AnalysisRun(module, config, api=True, use_stored_constraints=ctx.input("constraints") is not None,
                              target_traces=target_df)
            return _artifacts(method, run.compute(method))

    AnalyserOperator.inputs = tuple(inputs)
    AnalyserOperator.outputs = _analyser_outputs(method)
    AnalyserOperator.__name__ = f"Analyser_{method}"
    return AnalyserOperator


def _artifacts(method: str, result: Any) -> Dict[str, Any]:
    from siesta.modules.analyser.runner import (
        AnalysisRun, DeviationsResult, JsonResult, ModelResult, RulesResult, TableResult,
    )
    match result:
        case TableResult(rows=rows, path=path):
            if path is not None:
                return {"table": Table(_read_csv(path))}
            return {"table": Table(rows if isinstance(rows, pd.DataFrame) else pd.DataFrame(rows))}
        case RulesResult(rules=rules):
            return {"table": Table.from_rows(rules)}
        case JsonResult(body=body):  # loop_detection
            lists = ("self_loops", "non_self_loops", "repeated_patterns")
            return {**{key: Table.from_rows(body.get(key)) for key in lists},
                    "json": JsonDoc({k: v for k, v in body.items() if k not in (*lists, "code")})}
        case DeviationsResult(records=recs, log_name=log_name):
            return {"table": Table.from_rows(AnalysisRun.deviation_rows(recs)),
                    "json": JsonDoc({"log_name": log_name, "total_deviations": len(recs), "deviations": recs})}
        case ModelResult():
            return {"model": Model(result.model, result.png, result.html, result.algo)}
    raise TypeError(f"Unexpected result of {method}: {type(result).__name__}")


def _register_analyser_operators() -> None:
    from siesta.modules.analyser.main import METHODS, Analyser
    for method, config_model in METHODS.items():
        endpoint = getattr(Analyser, f"api_{method}", None)
        doc = (endpoint.__doc__ or "").strip().split("\n\n")[0] if endpoint else ""
        register(_analyser_operator(method, config_model, " ".join(doc.split())))


_register_analyser_operators()
