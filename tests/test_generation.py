"""
Tests of synthetic log generation (POST /generation/run, GET /generation/download).

The unit tests need neither Spark nor storage. The integration tests learn from a reference log
with known structure, which is written here, and require MinIO at localhost:9000:

    traces: A B (C | D) E, with C three times as frequent as D; E optionally repeated
    resource: one set of values per activity (A -> a1/a2, B -> b1, C -> c1/c2/c3, ...)
    region: a trace-level attribute (constant within each trace)
    time: 60-600 s between consecutive events
"""
import random
from collections import Counter
from datetime import datetime, timedelta, timezone

import numpy as np
import pandas as pd
import pytest
from pydantic import ValidationError

from siesta.modules.generation import constraints, engines, synthesis
from siesta.modules.generation.config import DeclareConstraint, GenerationConfig

NAMESPACE = "siesta-test"
REFERENCE = "test_generation_reference"
UPLOADED = "test_generation_uploaded"
TARGETS = ["test_generation_markov", "test_generation_tree", "test_generation_spec", "test_generation_exists"]
RESOURCES = {"A": ["a1", "a2"], "B": ["b1"], "C": ["c1", "c2", "c3"], "D": ["d1"], "E": ["e1", "e2"]}
MAPPING = {"trace_id": "trace_id", "activity": "activity", "start_timestamp": "timestamp", "attributes": ["*"]}


def _cfg(**kwargs):
    return GenerationConfig.model_validate({"log_name": "unit", "specification": {}, "seed": 1, **kwargs})


# ----------------------------------------------------------------------
# Unit tests
# ----------------------------------------------------------------------

@pytest.mark.parametrize("template, source, target, n, trace, expected", [
    ("init", "A", None, 1, ("A", "B"), True),
    ("init", "B", None, 1, ("A", "B"), False),
    ("end", "B", None, 1, ("A", "B"), True),
    ("existence", "A", None, 2, ("A", "B", "A"), True),
    ("existence", "A", None, 2, ("A", "B"), False),
    ("absence", "C", None, 1, ("A", "B"), True),
    ("absence", "A", None, 2, ("A", "A"), False),
    ("exactly", "A", None, 2, ("A", "B", "A"), True),
    ("response", "A", "B", 1, ("A", "C", "B"), True),
    ("response", "A", "B", 1, ("A", "B", "A"), False),
    ("precedence", "A", "B", 1, ("C", "B"), False),
    ("precedence", "A", "B", 1, ("A", "C", "B", "B"), True),
    ("succession", "A", "B", 1, ("A", "B"), True),
    ("alternate_response", "A", "B", 1, ("A", "A", "B"), False),
    ("alternate_precedence", "A", "B", 1, ("A", "B", "B"), False),
    ("chain_response", "A", "B", 1, ("A", "C", "B"), False),
    ("chain_precedence", "A", "B", 1, ("C", "A", "B"), True),
    ("chain_succession", "A", "B", 1, ("A", "B", "B"), False),
    ("coexistence", "A", "B", 1, ("C",), True),
    ("not_coexistence", "A", "B", 1, ("A", "B"), False),
    ("choice", "A", "B", 1, ("C",), False),
    ("exclusive_choice", "A", "B", 1, ("A", "B"), False),
    ("not_succession", "A", "B", 1, ("B", "A"), True),
    ("not_chain_succession", "A", "B", 1, ("A", "C", "B"), True),
    ("responded_existence", "A", "B", 1, ("B", "A"), True),
])
def test_constraint_templates(template, source, target, n, trace, expected):
    check = constraints.checker([DeclareConstraint(template=template, source=source, target=target, n=n)])
    assert check(trace) is expected


def test_markov_engine_follows_observed_transitions():
    traces = [("A", "B", "C"), ("A", "D")]
    transitions = {}
    for t in traces:
        padded = (engines.START,) * 2 + t + (engines.END,)
        for i in range(2, len(padded)):
            transitions.setdefault(padded[i - 2:i], {}).setdefault(padded[i], 0)
            transitions[padded[i - 2:i]][padded[i]] += 1
    engine = engines.MarkovEngine(transitions, order=2, max_length=10)
    r = random.Random(0)
    assert {engine.sample(r) for _ in range(200)} == set(traces)


def test_tree_probabilities_are_estimated_from_frequencies():
    choice = engines.parse_tree("X('a', 'b')")
    engines.estimate_probabilities(choice, {"a": 75, "b": 25}, 100)
    assert choice.weights == pytest.approx([0.75, 0.25])

    optional = engines.parse_tree("->('a', X('b', tau))")
    engines.estimate_probabilities(optional, {"a": 100, "b": 40}, 100)
    assert optional.children[1].weights == pytest.approx([0.4, 0.6])

    # 100 traces with 200 executions of the body: one repetition on average, so p = 0.5.
    loop = engines.parse_tree("*('a', tau)")
    engines.estimate_probabilities(loop, {"a": 200}, 100)
    assert loop.repeat == pytest.approx(0.5)
    r = random.Random(0)
    lengths = [len(engines.ProcessTreeEngine(loop, 1000).sample(r)) for _ in range(20000)]
    assert np.mean(lengths) == pytest.approx(2.0, rel=0.05)

    # A silent body, as the Inductive Miner discovers for "zero or more a": 50 a in 100 traces.
    optional_loop = engines.parse_tree("*(tau, 'a')")
    engines.estimate_probabilities(optional_loop, {"a": 50}, 100)
    lengths = [len(engines.ProcessTreeEngine(optional_loop, 1000).sample(r)) for _ in range(20000)]
    assert np.mean(lengths) == pytest.approx(0.5, rel=0.05)


def test_random_tree_uses_every_activity_once():
    activities = [f"act{i}" for i in range(30)]
    tree = engines.random_tree(activities, _cfg().specification.structure, random.Random(3))
    assert sorted(tree.leaves()) == sorted(activities)


def test_exact_number_of_variants():
    tree = engines.parse_tree("->('a', *(X('b', 'c', 'd'), tau), 'e')")
    engines.random_probabilities(tree, random.Random(0), 0.5)
    for distribution in ("model", "uniform", "zipf"):
        cfg = _cfg(num_traces=500, num_variants=25, variant_distribution=distribution)
        traces = synthesis.draw_traces(engines.ProcessTreeEngine(tree, 50), cfg, 500,
                                       synthesis.acceptor(cfg, lambda t: True), random.Random(1), [])
        assert len(traces) == 500 and len(set(traces)) == 25


def test_constraints_and_lengths_are_enforced():
    tree = engines.parse_tree("->('a', *(X('b', 'c'), tau))")
    engines.random_probabilities(tree, random.Random(0), 0.6)
    cfg = _cfg(num_traces=300, min_trace_length=3, max_trace_length=6,
               constraints=[{"template": "not_coexistence", "source": "b", "target": "c"}])
    check = constraints.checker(cfg.constraints)
    traces = synthesis.draw_traces(engines.ProcessTreeEngine(tree, 50), cfg, 300,
                                   synthesis.acceptor(cfg, check), random.Random(2), [])
    assert all(3 <= len(t) <= 6 and check(t) for t in traces)


def test_unsatisfiable_constraints_are_reported():
    tree = engines.parse_tree("->('a', 'b')")
    cfg = _cfg(num_traces=10, max_attempts=5, constraints=[{"template": "init", "source": "b"}])
    with pytest.raises(synthesis.Unsatisfiable):
        synthesis.draw_traces(engines.ProcessTreeEngine(tree, 5), cfg, 10,
                              synthesis.acceptor(cfg, constraints.checker(cfg.constraints)), random.Random(0), [])


@pytest.mark.parametrize("timestamps, check", [
    ({"mode": "fixed", "step": 30}, lambda gaps, spans: set(gaps) == {30}),
    ({"mode": "range", "min_duration": 100, "max_duration": 200}, lambda gaps, spans: gaps.min() >= 100 and gaps.max() <= 200),
    ({"mode": "normalized", "trace_duration": 1000}, lambda gaps, spans: set(spans) == {1000}),
])
def test_timestamp_modes(timestamps, check):
    cfg = _cfg(num_traces=50, timestamps={**timestamps, "start_time": "2026-01-01T00:00:00Z", "arrival": "uniform"})
    traces = [("a", "b", "c", "d")] * 50
    events = synthesis.build_events(traces, cfg, None, {}, np.random.default_rng(0), [])
    inner = events["position"] > 0
    gaps = events["timestamp"].diff()[inner].to_numpy()
    spans = events.groupby("trace_id")["timestamp"].agg(lambda s: s.max() - s.min()).to_numpy()
    assert check(gaps, spans)
    assert events["timestamp"].min() == int(datetime(2026, 1, 1, tzinfo=timezone.utc).timestamp())


def test_specified_attributes():
    cfg = _cfg(attributes=[
        {"name": "channel", "level": "trace", "values": ["web", "phone"], "weights": [9, 1]},
        {"name": "resource", "cardinality": 10, "per_activity_cardinality": 2},
        {"name": "cost", "type": "numeric", "min": 1, "max": 5, "decimals": 0, "activities": ["b"]},
    ])
    rng = np.random.default_rng(0)
    models = synthesis.attribute_models(cfg, None, ["a", "b", "c"], rng, [])
    events = synthesis.build_events([("a", "b", "c")] * 2000, cfg, None, models, rng, [])
    assert (events.groupby("trace_id")["channel"].nunique() == 1).all()
    assert events.drop_duplicates("trace_id")["channel"].value_counts(normalize=True)["web"] == pytest.approx(0.9, abs=0.03)
    assert (events.groupby("activity")["resource"].nunique() <= 2).all()
    assert events["resource"].nunique() <= 10
    costs = events.loc[events["activity"] == "b", "cost"]
    assert costs.notna().all() and costs.between(1, 5).all() and events.loc[events["activity"] != "b", "cost"].isna().all()


@pytest.mark.parametrize("config, message", [
    ({"specification": {}, "reference": {"log_name": "x"}}, "exactly one"),
    ({}, "exactly one"),
    ({"specification": {}, "timestamps": {"mode": "empirical"}}, "need a reference"),
    ({"specification": {}, "engine": "markov"}, "needs a reference"),
    ({"reference": {"log_name": "unit"}}, "must differ"),
    ({"specification": {}, "count_reference": True}, "include_reference"),
    ({"specification": {}, "constraints": [{"template": "response", "source": "a"}]}, "needs target"),
])
def test_invalid_configs(config, message):
    with pytest.raises(ValidationError, match=message):
        GenerationConfig.model_validate({"log_name": "unit", **config})


# ----------------------------------------------------------------------
# Integration tests
# ----------------------------------------------------------------------

def _reference_csv(path, traces=300, seed=0):
    """Write the reference log described in the module docstring."""
    r = random.Random(seed)
    rows = []
    start = datetime(2025, 1, 1, tzinfo=timezone.utc)
    for i in range(traces):
        sequence = ["A", "B", "C" if r.random() < 0.75 else "D", "E"]
        while r.random() < 0.3:
            sequence.append("E")
        region = r.choice(["north", "south", "east"])
        moment = start + timedelta(hours=i)
        for activity in sequence:
            rows.append({"trace_id": f"case{i}", "activity": activity, "timestamp": moment.strftime("%Y-%m-%dT%H:%M:%SZ"),
                         "resource": r.choice(RESOURCES[activity]), "region": region})
            moment += timedelta(seconds=r.randint(60, 600))
    pd.DataFrame(rows).to_csv(path, index=False)
    return path


@pytest.fixture(scope="module")
def generation(siesta_app, tmp_path_factory):
    """Index the reference log, upload a copy without indexing it, and return the module."""
    from siesta.core.storageFactory import get_storage_manager
    from siesta.model.StorageModel import MetaData
    from siesta.modules.generation.main import Generation
    from siesta.modules.indexing.main import Indexing

    storage = get_storage_manager()
    storage.ensure_namespace(NAMESPACE)
    for log in [REFERENCE, UPLOADED, *TARGETS]:
        storage.delete_log(MetaData(NAMESPACE, log_name=log))

    path = _reference_csv(tmp_path_factory.mktemp("generation") / "reference.csv")
    run = Indexing().runner({"log_name": REFERENCE, "storage_namespace": NAMESPACE, "log_path": str(path),
                             "field_mappings": {"csv": MAPPING}})
    storage.initialize_db(run.config)
    run.begin_builders()
    storage.upload_file({"log_name": UPLOADED, "storage_namespace": NAMESPACE}, str(path), "1_reference.csv")
    return Generation()


def _events(log):
    from siesta.core.storageFactory import get_storage_manager
    from siesta.model.StorageModel import MetaData
    df = get_storage_manager().read_sequence_table(MetaData(NAMESPACE, log_name=log)).toPandas()
    df["resource"] = df["attributes"].map(lambda a: a.get("resource"))
    df["region"] = df["attributes"].map(lambda a: a.get("region"))
    return df.sort_values(["trace_id", "position"])


def _variants(events):
    return events.groupby("trace_id")["activity"].agg(tuple)


def test_generate_from_indexed_log(generation):
    result = generation.generate({
        "log_name": TARGETS[0], "storage_namespace": NAMESPACE, "seed": 5,
        "reference": {"log_name": REFERENCE, "storage_namespace": NAMESPACE},
        "engine": "markov", "markov_order": 2, "num_traces": 400, "index": True,
    })
    assert result["code"] == 200 and result["indexed"], result
    assert result["new_traces"] == 400 and result["engine"] == "markov"
    assert result["evaluation"]["activity_jsd"] < 0.05

    events = _events(TARGETS[0])
    assert events["trace_id"].nunique() == 400
    for variant in _variants(events):
        assert variant[:2] == ("A", "B") and variant[2] in ("C", "D") and set(variant[3:]) == {"E"}
    # Attributes keep their dependence on the activity, and the trace-level attribute is constant.
    for activity, values in events.groupby("activity")["resource"]:
        assert set(values) <= set(RESOURCES[activity])
    assert (events.groupby("trace_id")["region"].nunique() == 1).all()
    gaps = events.groupby("trace_id")["start_timestamp"].diff().dropna()
    assert gaps.between(55, 605).all()
    share_c = (events["activity"] == "C").sum() / 400
    assert share_c == pytest.approx(0.75, abs=0.08)


def test_generate_from_uploaded_file(generation):
    result = generation.generate({
        "log_name": TARGETS[1], "storage_namespace": NAMESPACE, "seed": 9,
        "reference": {"log_name": UPLOADED, "storage_namespace": NAMESPACE, "source": "uploaded",
                      "field_mappings": {"csv": MAPPING}, "sampling_ratio": 0.5},
        "engine": "process_tree", "num_traces": 200, "num_variants": 4, "include_reference": True,
        "timestamps": {"mode": "range", "min_duration": 10, "max_duration": 20},
        "keep_attributes": ["resource"], "output_format": "xes", "index": True,
    })
    assert result["code"] == 200 and result["indexed"], result
    assert result["process_tree"] and result["reference_traces"] > 0
    events = _events(TARGETS[1])
    assert events["trace_id"].nunique() == 200 + result["reference_traces"]
    new = events[events["trace_id"].str.startswith("syn_")]
    assert _variants(new).nunique() == 4
    assert new.groupby("trace_id")["start_timestamp"].diff().dropna().between(10, 20).all()
    assert new["region"].isna().all()


def test_generate_from_specification_and_download(generation):
    from siesta.modules.indexing.config import IndexConfig
    from siesta.modules.indexing.runner import IndexRun

    result = generation.generate({
        "log_name": TARGETS[2], "storage_namespace": NAMESPACE, "seed": 3,
        "specification": {"process_tree": "->('register', *('check', tau), X('approve', 'reject', tau), 'notify')",
                          "structure": {"loop_probability": 0.5}},
        "num_traces": 150, "max_trace_length": 6, "output_format": "json",
        "constraints": [{"template": "existence", "source": "check", "n": 2},
                        {"template": "choice", "source": "approve", "target": "reject"}],
        "attributes": [{"name": "channel", "level": "trace", "cardinality": 3}],
    })
    assert result["code"] == 200 and not result["indexed"], result
    assert result["activities"] <= 5 and result["attributes"]["channel"] <= 3

    response = generation.download(log_name=TARGETS[2], storage_namespace=NAMESPACE, batch=result["batch"])
    downloaded = pd.read_json(response.path, lines=True)
    assert len(downloaded) == result["events"] and downloaded["trace_id"].nunique() == 150

    # The file waits like an uploaded file, and the returned configuration indexes it.
    IndexRun(IndexConfig.model_validate(result["index_config"]).model_dump()).run_batches()
    events = _events(TARGETS[2])
    assert events["trace_id"].nunique() == 150
    check = constraints.checker([DeclareConstraint(template="existence", source="check", n=2),
                                 DeclareConstraint(template="choice", source="approve", target="reject")])
    assert all(check(v) and len(v) <= 6 for v in _variants(events))


def test_existing_log_is_kept_unless_overwritten(generation):
    request = {"log_name": TARGETS[3], "storage_namespace": NAMESPACE, "specification": {}, "num_traces": 5}
    assert generation.generate(request)["code"] == 200
    refused = generation.generate(request)
    assert refused["code"] == 400 and "already exists" in refused["message"]
    assert generation.generate({**request, "overwrite": True})["code"] == 200
    from siesta.core.storageFactory import get_storage_manager
    from siesta.model.StorageModel import MetaData
    assert len(get_storage_manager().list_batches(MetaData(NAMESPACE, log_name=TARGETS[3]))) == 1


def test_reproducible_with_seed(generation):
    request = {"log_name": TARGETS[3], "storage_namespace": NAMESPACE, "overwrite": True, "seed": 11,
               "reference": {"log_name": REFERENCE, "storage_namespace": NAMESPACE}, "num_traces": 50}
    logs = []
    for _ in range(2):
        assert generation.generate(request)["code"] == 200
        logs.append(pd.read_csv(generation.download(log_name=TARGETS[3], storage_namespace=NAMESPACE).path))
    pd.testing.assert_frame_equal(logs[0], logs[1])
