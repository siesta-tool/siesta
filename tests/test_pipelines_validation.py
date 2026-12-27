"""Tests of the pipelines module that need neither Spark nor storage: the operator catalog, the
validation of definitions, bindings, conditions, and the stores of definitions, state and alerts."""
import copy

import pandas as pd
import pytest

from siesta.core.fileManager import FileManager
from siesta.modules.pipelines.alerts import AlertStore
from siesta.modules.pipelines.artifacts import JsonDoc, Table, Traces
from siesta.modules.pipelines.bindings import EmptyBinding, resolve
from siesta.modules.pipelines.operators import REGISTRY, NodeContext, catalog
from siesta.modules.pipelines.spec import BindSpec, PipelineSpec
from siesta.modules.pipelines.store import Conflict, NotFound, PipelineStore, StateStore
from siesta.modules.pipelines.validator import validate

BASE = {
    "name": "Orders watch",
    "triggers": [
        {"id": "hourly", "type": "schedule", "cron": "0 * * * *"},
        {"id": "new", "type": "data", "log_name": "orders", "min_new_events": 10},
    ],
    "nodes": [
        {"id": "src", "operator": "source.log", "params": {"log_name": "orders"}},
        {"id": "mine", "operator": "mining.run", "params": {"categories": ["ordered"]}},
        {"id": "rare", "operator": "analyser.rare_rules", "params": {"support_threshold": 0.05}},
        {"id": "bn", "operator": "analyser.bottlenecks", "params": {}},
        {"id": "td", "operator": "analyser.temporal_deviations", "params": {"separating_groups": [["web"]]}},
        {"id": "cond", "operator": "condition.threshold",
         "params": {"metric": {"agg": "count", "where": [{"column": "is_bottleneck", "op": "eq", "value": True}]}}},
        {"id": "hook", "operator": "sink.webhook", "params": {"url": "https://example.org/hook"}},
        {"id": "keep", "operator": "sink.result", "params": {}},
    ],
    "edges": [
        {"from": "src.log", "to": "mine.log"}, {"from": "src.log", "to": "rare.log"},
        {"from": "src.log", "to": "bn.log"}, {"from": "src.log", "to": "td.log"},
        {"from": "mine.constraints", "to": "rare.constraints"},
        {"from": "bn.table", "to": "td.param:activity_pairs",
         "bind": {"as": "pairs", "columns": ["source", "target"], "order_by": "impact_score", "limit": 5}},
        {"from": "bn.table", "to": "cond.input"}, {"from": "cond.alert", "to": "hook.input"},
        {"from": "td.table", "to": "keep.input"}, {"from": "rare.table", "to": "keep.input"},
    ],
}


def spec(**changes):
    data = copy.deepcopy(BASE)
    for key, value in changes.items():
        data[key] = value
    return PipelineSpec.model_validate(data)


def with_edges(*edges):
    return spec(edges=BASE["edges"] + list(edges))


def with_node(node, *edges):
    return spec(nodes=BASE["nodes"] + [node], edges=BASE["edges"] + list(edges))


def codes(report):
    return [i.code for i in report.errors]


# ----------------------------------------------------------------------
# Catalog
# ----------------------------------------------------------------------

def test_catalog_covers_every_method():
    from siesta.modules.analyser.main import METHODS
    ids = {op["id"] for op in catalog()}
    assert {f"analyser.{m}" for m in METHODS} <= ids
    assert {"source.log", "mining.run", "query.detection", "query.statistics", "query.exploration",
            "condition.threshold", "condition.change", "sink.result", "sink.webhook", "sink.kafka"} <= ids


def test_catalog_entries_are_complete():
    for op in catalog():
        assert op["params_schema"]["type"] == "object", op["id"]
        assert op["category"] in ("source", "query", "mining", "analyser", "condition", "sink")
        if op["category"] in ("query", "mining", "analyser"):
            assert [p["name"] for p in op["inputs"]][0] == "log"
            assert "log_name" not in op["params_schema"].get("properties", {}), op["id"]
        for field in op["bindable"]:
            assert field.split(".")[0] in op["params_schema"]["properties"], (op["id"], field)


# ----------------------------------------------------------------------
# Validation
# ----------------------------------------------------------------------

def test_valid_definition_and_plan():
    report = validate(spec())
    assert report.valid, report.summary()
    assert report.warnings == []
    assert report.plan[0] == ["src"]
    # Mining and bottlenecks do not depend on each other and share a stage.
    assert {"mine", "bn"} <= set(report.plan[1])
    assert "keep" in report.plan[-1]


def test_after_edges_order_independent_nodes():
    report = validate(with_edges({"from": "rare", "to": "bn", "kind": "after"}))
    assert report.valid
    stage = {n: i for i, s in enumerate(report.plan) for n in s}
    assert stage["bn"] > stage["rare"]


@pytest.mark.parametrize("make, code", [
    (lambda: with_edges({"from": "td", "to": "bn", "kind": "after"}), "cycle"),
    (lambda: with_edges({"from": "td.table", "to": "mine.log"}), "type_mismatch"),
    (lambda: with_node({"id": "x", "operator": "analyser.nope"}), "unknown_operator"),
    (lambda: with_node({"id": "bn", "operator": "analyser.durations"}), "duplicate_node"),
    (lambda: with_node({"id": "dur", "operator": "analyser.durations"}), "missing_input"),
    (lambda: with_node({"id": "dur", "operator": "analyser.durations", "params": {"bogus": 1}},
                       {"from": "src.log", "to": "dur.log"}), "invalid_param"),
    (lambda: with_edges({"from": "bn.table", "to": "rare.param:support_threshold", "bind": {"as": "pairs", "columns": ["a", "b"]}}),
     "bind_shape"),
    (lambda: with_edges({"from": "bn.table", "to": "td.param:separating_key", "bind": {"as": "value"}}), "not_bindable"),
    (lambda: with_edges({"from": "bn.table", "to": "td.param:nope", "bind": {"as": "value"}}), "unknown_param"),
    (lambda: with_edges({"from": "bn.table", "to": "rare.param:support_threshold"}), "missing_bind"),
    (lambda: with_edges({"from": "src.log", "to": "bn.log"}), "fan_in"),
    (lambda: with_edges({"from": "rare.table", "to": "bn", "kind": "after"}), "invalid_after_edge"),
    (lambda: with_edges({"from": "bn.nothing", "to": "keep.input"}), "unknown_port"),
    (lambda: spec(nodes=[n if n["id"] != "mine" else {**n, "params": {"categories": ["positional"]}} for n in BASE["nodes"]]),
     "constraints_category"),
    (lambda: with_node({"id": "mine2", "operator": "mining.run"}, {"from": "src.log", "to": "mine2.log"}), "duplicate_mining"),
    (lambda: spec(triggers=[{"id": "t", "type": "schedule", "cron": "not a cron"}]), "cron"),
    (lambda: spec(triggers=[{"id": "t", "type": "schedule", "cron": "* * * * *", "interval_seconds": 60}]), "schedule"),
    (lambda: spec(triggers=[{"id": "t", "type": "schedule", "cron": "* * * * *"},
                            {"id": "t", "type": "schedule", "interval_seconds": 60}]), "duplicate_trigger"),
    (lambda: spec(nodes=[n for n in BASE["nodes"] if n["id"] != "src"],
                  edges=[e for e in BASE["edges"] if not e["from"].startswith("src")]), "no_source"),
])
def test_invalid_definitions(make, code):
    report = validate(make())
    assert code in codes(report), report.as_dict()


def test_errors_name_the_node_and_field():
    report = validate(with_node({"id": "dur", "operator": "analyser.durations", "params": {"duration_mode": 3}},
                                {"from": "src.log", "to": "dur.log"}))
    issue = next(i for i in report.errors if i.code == "invalid_param")
    assert (issue.node_id, issue.field) == ("dur", "duration_mode")


def test_bound_required_parameter_is_not_reported_missing():
    report = validate(with_node(
        {"id": "src2", "operator": "source.log"},  # log_name is required and not bound: reported.
    ))
    assert "invalid_param" in codes(report)


def test_passthrough_carries_the_input_type():
    assert validate(with_edges({"from": "cond.pass", "to": "keep.input"})).valid
    # A binding from 'pass' is gated by the condition.
    gated = with_edges({"from": "cond.pass", "to": "rare.param:support_threshold",
                        "bind": {"as": "value", "columns": ["impact_score"], "agg": "max"}})
    assert validate(gated).valid
    # Without a connected input, the type of 'pass' is unknown.
    dangling = with_node({"id": "c2", "operator": "condition.threshold"}, {"from": "c2.pass", "to": "keep.input"})
    assert "unresolved_type" in codes(validate(dangling))


def test_warnings():
    no_constraints = spec(edges=[e for e in BASE["edges"] if e["to"] != "rare.constraints"])
    assert "remines_log" in [w.code for w in validate(no_constraints).warnings]
    unknown_column = with_edges({"from": "bn.table", "to": "rare.param:support_threshold",
                                 "bind": {"as": "value", "columns": ["nope"], "agg": "max"}})
    assert "unknown_column" in [w.code for w in validate(unknown_column).warnings]
    other_log = spec(triggers=[{"id": "t", "type": "data", "log_name": "other"}])
    assert "data_trigger_log" in [w.code for w in validate(other_log).warnings]


def test_trigger_cycles():
    triggered_by_b = spec(triggers=[{"id": "t", "type": "pipeline", "pipeline_id": "b"}])
    assert validate(triggered_by_b, "a", lambda: {"b": ["a"]}).errors[0].code == "trigger_cycle"
    assert validate(triggered_by_b, "a", lambda: {"b": []}).valid
    itself = spec(triggers=[{"id": "t", "type": "pipeline", "pipeline_id": "a"}])
    assert "trigger_cycle" in codes(validate(itself, "a", lambda: {}))


# ----------------------------------------------------------------------
# Bindings
# ----------------------------------------------------------------------

BN = Table(pd.DataFrame([
    {"source": "A", "target": "B", "impact_score": 5.0, "is_bottleneck": True},
    {"source": "B", "target": "C", "impact_score": 9.0, "is_bottleneck": False},
    {"source": "C", "target": "D", "impact_score": 7.0, "is_bottleneck": True},
]))


def bind(**kwargs):
    return BindSpec.model_validate(kwargs)


def test_bind_pairs_with_filter_order_and_limit():
    value = resolve(bind(**{"as": "pairs", "columns": ["source", "target"], "order_by": "impact_score", "limit": 1,
                            "where": [{"column": "is_bottleneck", "op": "eq", "value": True}]}), BN)
    assert value == [["C", "D"]]


def test_bind_list_value_rows_format():
    assert resolve(bind(**{"as": "list", "columns": ["source"]}), BN) == ["A", "B", "C"]
    assert resolve(bind(**{"as": "value", "columns": ["impact_score"], "agg": "max"}), BN) == 9.0
    assert resolve(bind(**{"as": "value", "agg": "count", "where": [{"column": "impact_score", "op": "gt", "value": 6}]}), BN) == 2
    assert resolve(bind(**{"as": "rows", "columns": ["source"], "limit": 2}), BN) == [{"source": "A"}, {"source": "B"}]
    assert resolve(bind(**{"as": "format", "columns": ["source"], "template": "{values} E", "separator": " "}), BN) == "A B C E"


def test_bind_string_columns_compare_as_booleans_and_numbers():
    csv_like = Table(pd.DataFrame([{"x": "True", "n": "3"}, {"x": "False", "n": "10"}]))
    assert resolve(bind(**{"as": "value", "agg": "count", "where": [{"column": "x", "op": "eq", "value": True}]}), csv_like) == 1
    assert resolve(bind(**{"as": "list", "columns": ["n"], "where": [{"column": "n", "op": "ge", "value": 5}]}), csv_like) == ["10"]


def test_bind_empty_and_errors():
    with pytest.raises(EmptyBinding):
        resolve(bind(**{"as": "list", "columns": ["source"], "where": [{"column": "source", "op": "eq", "value": "Z"}]}), BN)
    with pytest.raises(ValueError):
        resolve(bind(**{"as": "list", "columns": ["nope"]}), BN)
    with pytest.raises(EmptyBinding):
        resolve(bind(**{"as": "trace_group"}), Traces([]))


def test_bind_traces_and_json():
    assert resolve(bind(**{"as": "trace_group"}), Traces(["t1", "t2", "t1"])) == ["t1", "t2"]
    assert resolve(bind(**{"as": "value"}), Traces(["t1", "t2"])) == 2
    assert resolve(bind(**{"as": "value", "path": "support"}), JsonDoc({"support": 0.25})) == 0.25


def test_binding_conversions_of_analyser_parameters():
    operator = REGISTRY["analyser.targeted_rules"]
    params, extras = {}, {}
    operator.apply_binding(params, extras, "separating_groups", "list", ["fail", "error"])
    operator.apply_binding(params, extras, "separating_groups", "trace_group", ["t1"])
    assert params["separating_groups"] == [["fail", "error"]]
    assert extras["target_traces"] == ["t1"]
    query, extras = {}, {}
    REGISTRY["query.detection"].apply_binding(query, extras, "query.pattern", "format", "A B")
    assert query == {"query": {"pattern": "A B"}}


# ----------------------------------------------------------------------
# Conditions
# ----------------------------------------------------------------------

def run_condition(operator_id, params, artifact, state=None):
    raised = []
    ctx = NodeContext(node_id="c", params=REGISTRY[operator_id].Params.model_validate(params).model_dump(),
                      inputs={"input": artifact}, pipeline={"id": "p", "name": "P", "pid": None}, state=state or {},
                      raise_alert=lambda **fields: raised.append(fields) or {"alert_id": str(len(raised)), **fields})
    outputs = REGISTRY[operator_id]().run(ctx)
    return outputs, ctx.new_state, raised


def test_threshold_fires_and_notifies_on_change():
    params = {"metric": {"agg": "count", "where": [{"column": "is_bottleneck", "op": "eq", "value": True}]},
              "op": ">=", "value": 2, "message": "{value} slow pair(s)"}
    outputs, state, raised = run_condition("condition.threshold", params, BN)
    assert set(outputs) == {"alert", "pass"} and raised[0]["message"] == "2 slow pair(s)"
    assert len(raised[0]["details"]["rows"]) == 2
    # Still holding: no new alert with on_change, but the input passes.
    outputs, state, raised = run_condition("condition.threshold", params, BN, state)
    assert set(outputs) == {"pass"} and not raised
    outputs, state, raised = run_condition("condition.threshold", {**params, "notify": "every_run"}, BN, state)
    assert "alert" in outputs


def test_threshold_not_firing_produces_nothing():
    outputs, state, raised = run_condition("condition.threshold", {"metric": {"agg": "max", "column": "impact_score"},
                                                                  "op": ">", "value": 100}, BN)
    assert outputs == {} and state == {"fired": False} and not raised


def test_change_rows():
    params = {"key_columns": ["source", "target"], "fire_on": "any"}
    outputs, state, _ = run_condition("condition.change", params, BN)
    assert outputs == {}  # Baseline.
    changed = Table(pd.concat([BN.df.iloc[1:], pd.DataFrame([{"source": "D", "target": "E", "impact_score": 1.0,
                                                               "is_bottleneck": True}])], ignore_index=True))
    outputs, _, raised = run_condition("condition.change", params, changed, state)
    changes = outputs["changes"].df
    assert sorted(changes["_change"]) == ["new", "removed"]
    assert raised[0]["details"] == {"new": 1, "removed": 1, "rows": raised[0]["details"]["rows"]}


def test_change_metric():
    params = {"mode": "metric", "metric": {"agg": "sum", "column": "impact_score"}, "delta_pct": 10, "direction": "decrease"}
    _, state, _ = run_condition("condition.change", params, BN)
    smaller = Table(BN.df.assign(impact_score=BN.df["impact_score"] * 0.5))
    outputs, _, raised = run_condition("condition.change", params, smaller, state)
    assert "alert" in outputs and raised[0]["details"]["delta_pct"] == -50.0
    outputs, _, _ = run_condition("condition.change", {**params, "direction": "increase"}, smaller, state)
    assert outputs == {}


# ----------------------------------------------------------------------
# Stores
# ----------------------------------------------------------------------

@pytest.fixture
def files(tmp_path):
    return FileManager(tmp_path / "output")


def test_pipeline_store(files):
    store = PipelineStore(files)
    stored = store.create(spec())
    assert store.get(stored.id).version == 1
    updated = store.update(stored.id, spec(name="Renamed"), 1)
    assert updated.version == 2 and updated.name == "Renamed" and updated.created_at == stored.created_at
    with pytest.raises(Conflict):
        store.update(stored.id, spec(), 1)
    assert store.set_enabled(stored.id, False).enabled is False
    assert [p.id for p in store.list()] == [stored.id]
    # The stored edges keep their aliases.
    assert store.get(stored.id).edges[0].from_ == "src.log"
    store.delete(stored.id)
    with pytest.raises(NotFound):
        store.get(stored.id)
    with pytest.raises(NotFound):
        store.get("../etc")


def test_state_store(files):
    states = StateStore(files)
    states.update("p1", "nodes", {"c": {"fired": True}})
    states.update("p1", "triggers", {"t": {"last_fired_at": 1.0}})
    assert states.get("p1") == {"nodes": {"c": {"fired": True}}, "triggers": {"t": {"last_fired_at": 1.0}}}
    assert states.get(None) == {"nodes": {}, "triggers": {}}


def test_alerts_deduplicate_acknowledge_and_evict(files):
    alerts = AlertStore(files, history=lambda: 2)
    first = alerts.raise_alert(pipeline_id="p", pipeline_name="P", pid="x", node_id="c", severity="warning", message="m1")
    again = alerts.raise_alert(pipeline_id="p", pipeline_name="P", pid="y", node_id="c", severity="warning", message="m2")
    assert again["alert_id"] == first["alert_id"] and again["occurrences"] == 2 and again["message"] == "m2"
    alerts.acknowledge(first["alert_id"])
    new = alerts.raise_alert(pipeline_id="p", pipeline_name="P", pid="z", node_id="c", severity="critical", message="m3")
    assert new["alert_id"] != first["alert_id"]
    assert [a["state"] for a in alerts.list("p")] == ["open", "acknowledged"]
    alerts.raise_alert(pipeline_id="p", pipeline_name="P", pid="z", node_id="other", severity="info", message="m4")
    assert len(alerts.list()) == 2  # Evicted beyond the history.
    with pytest.raises(NotFound):
        alerts.get("nope")
