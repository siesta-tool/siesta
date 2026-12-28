"""Integration tests of pipeline runs through the API. Requires MinIO at localhost:9000.

The log is datasets/test.csv:

    trace_1: A 09:00 -> B 09:05 -> C 09:10
    trace_2: A 10:00 -> C 10:07
    trace_3: B 11:00 -> C 11:03 -> D 11:15
    trace_4: A 12:00 -> D 12:20
"""
import http.server
import json
import os
import socket
import threading
import time

import pytest
from fastapi.testclient import TestClient

from tests.conftest import TEST_NAMESPACE

LOG_NAME = "test_pipelines"
LOG = {"log_name": LOG_NAME, "storage_namespace": TEST_NAMESPACE}
SRC = {"id": "src", "operator": "source.log", "params": LOG}


@pytest.fixture(scope="module")
def client(siesta_app):
    from siesta.api.router import create_app
    from siesta.core.config import get_system_config
    from siesta.core.storageFactory import get_storage_manager
    from siesta.modules.indexing.main import Indexing

    config = {
        **LOG, "clear_existing": True, "enable_streaming": False, "lookback": "7d",
        "log_path": os.path.join(os.path.dirname(__file__), "..", "datasets", "test.csv"),
        "field_mappings": {"csv": {"trace_id": "trace_id", "activity": "activity", "position": "position",
                                   "start_timestamp": "timestamp", "attributes": ["resource", "role", "cost", "lifecycle"]}},
        "trace_level_fields": ["trace_id"], "timestamp_fields": ["start_timestamp"],
    }
    run = Indexing().runner(config)
    get_storage_manager().initialize_db(run.config)
    run.begin_builders()
    return TestClient(create_app(get_system_config(), siesta_app.get_registered_routes()))


def run(client, nodes, edges, **options):
    response = client.post("/pipelines/run", json={"spec": {"name": "test", "nodes": [SRC, *nodes], "edges": edges, **options}})
    assert response.status_code == 200, response.text
    return response.json()


def rows(client, result, node, port="table"):
    response = client.get("/pipelines/output", params={"pid": result["pid"], "node": node, "port": port, "as_json": True})
    assert response.status_code == 200, response.text
    return response.json()["data"]


def canonical(items):
    return sorted(json.dumps(item, sort_keys=True, default=str) for item in items)


# ----------------------------------------------------------------------
# Equivalence with the endpoints
# ----------------------------------------------------------------------

@pytest.mark.parametrize("method, params", [
    ("directly_follows", {}),
    ("durations", {"duration_mode": "group"}),
    ("bottlenecks", {}),
    ("temporal_deviations", {"separating_groups": [["D"]]}),
])
def test_analyser_nodes_match_the_endpoints(client, method, params):
    result = run(client, [{"id": "m", "operator": f"analyser.{method}", "params": params}],
                 [{"from": "src.log", "to": "m.log"}])
    assert result["state"] == "completed", result
    expected = client.post(f"/analyser/{method}", json={**LOG, **params}).json()["data"]
    assert canonical(rows(client, result, "m")) == canonical(expected)


def test_loop_detection_and_queries(client):
    result = run(client, [
        {"id": "loops", "operator": "analyser.loop_detection"},
        {"id": "det", "operator": "query.detection", "params": {"query": {"pattern": "A C"}}},
        {"id": "stats", "operator": "query.statistics", "params": {"query": {"pattern": "A C"}}},
    ], [{"from": "src.log", "to": "loops.log"}, {"from": "src.log", "to": "det.log"}, {"from": "src.log", "to": "stats.log"}])
    assert result["state"] == "completed", result
    detected = client.post("/querying/detection", json={**LOG, "query": {"pattern": "A C"}}).json()
    assert sorted(result["nodes"]["det"]["outputs"]["traces"]["preview"]) == sorted(d["trace_id"] for d in detected["detected"])
    assert result["nodes"]["det"]["outputs"]["traces"]["support"] == detected["support"]
    assert result["nodes"]["loops"]["outputs"]["json"]["preview"]["total_groups"] == 4
    assert result["nodes"]["stats"]["outputs"]["table"]["rows"] == len(
        client.post("/querying/statistics", json={**LOG, "query": {"pattern": "A C"}}).json()["pairs"])


# ----------------------------------------------------------------------
# Incremental mining reused by the rules
# ----------------------------------------------------------------------

def test_rules_reuse_incrementally_mined_constraints(client, monkeypatch):
    import siesta.modules.analyser.runner as analyser_runner
    import siesta.modules.mining.runner as mine_runner

    expected = client.post("/analyser/rare_rules", json={**LOG, "support_threshold": 0.5}).json()["data"]

    mined_traces = []
    original = mine_runner.discover_ordered

    def counting(evolved_df, metadata):
        mined_traces.append(evolved_df.select("trace_id").distinct().count())
        return original(evolved_df, metadata)

    def must_not_rediscover(*_):
        raise AssertionError("the rules must reuse the mined constraints")

    monkeypatch.setattr(mine_runner, "discover_ordered", counting)
    monkeypatch.setattr(analyser_runner, "discover_ordered", must_not_rediscover)
    nodes = [{"id": "mine", "operator": "mining.run", "params": {"categories": ["ordered"], "force_recompute": True}},
             {"id": "rare", "operator": "analyser.rare_rules", "params": {"support_threshold": 0.5}}]
    edges = [{"from": "src.log", "to": "mine.log"}, {"from": "src.log", "to": "rare.log"},
             {"from": "mine.constraints", "to": "rare.constraints"}]
    result = run(client, nodes, edges)
    assert result["state"] == "completed", result
    assert "remines_log" not in {w["code"] for w in result["warnings"]}
    got = rows(client, result, "rare")
    assert canonical({k: r[k] for k in ("source", "target", "template")} for r in got) == \
        canonical({k: r[k] for k in ("source", "target", "template")} for r in expected)

    # Without new events, a further run mines no trace: mining stays incremental.
    nodes[0]["params"]["force_recompute"] = False
    again = run(client, nodes, edges)
    assert again["state"] == "completed"
    assert mined_traces == [4, 0]
    assert result["nodes"]["mine"]["summary"] == {"mined_traces": 4, "trace_count": 4}
    assert again["nodes"]["mine"]["summary"] == {"mined_traces": 0, "trace_count": 4}


# ----------------------------------------------------------------------
# Bindings, conditions, gating and failures
# ----------------------------------------------------------------------

def test_binding_condition_alert_and_result(client):
    nodes = [
        {"id": "bn", "operator": "analyser.bottlenecks"},
        {"id": "td", "operator": "analyser.temporal_deviations", "params": {"separating_groups": [["D"]]}},
        {"id": "many", "operator": "condition.threshold", "params": {
            "metric": {"agg": "count"}, "op": ">=", "value": 1, "severity": "critical", "message": "{value} pairs"}},
        {"id": "keep", "operator": "sink.result", "params": {"name": "findings"}},
    ]
    edges = [{"from": "src.log", "to": "bn.log"}, {"from": "src.log", "to": "td.log"},
             {"from": "bn.table", "to": "td.param:activity_pairs",
              "bind": {"as": "pairs", "columns": ["source", "target"], "order_by": "avg_duration_sec", "limit": 2}},
             {"from": "bn.table", "to": "many.input"},
             {"from": "td.table", "to": "keep.input"}, {"from": "many.alert", "to": "keep.input"}]
    result = run(client, nodes, edges)
    assert result["state"] == "completed", result
    bound = result["nodes"]["td"]["bindings"]["activity_pairs"]
    assert len(bound) == 2 and all(len(pair) == 2 for pair in bound)
    assert {(r["source"], r["target"]) for r in rows(client, result, "td")} <= {tuple(p) for p in bound}
    assert len(result["alerts"]) == 1
    alert = client.get("/pipelines/alerts", params={"state": "open"}).json()["alerts"]
    assert any(a["alert_id"] == result["alerts"][0] and a["severity"] == "critical" for a in alert)
    assert {o["name"] for o in result["outputs"]} == {"findings_1", "findings_2"}


def test_detected_traces_as_target_group(client):
    nodes = [{"id": "det", "operator": "query.detection", "params": {"query": {"pattern": "A C"}}},
             {"id": "tr", "operator": "analyser.targeted_rules", "params": {"support_threshold": 0.5}}]
    edges = [{"from": "src.log", "to": "det.log"}, {"from": "src.log", "to": "tr.log"},
             {"from": "det.traces", "to": "tr.param:separating_groups", "bind": {"as": "trace_group"}}]
    result = run(client, nodes, edges)
    assert result["state"] == "completed", result
    traces = result["nodes"]["det"]["outputs"]["traces"]["preview"]
    expected = client.post("/analyser/targeted_rules", json={
        **LOG, "support_threshold": 0.5, "separating_key": "trace_id", "separating_groups": [traces]}).json()["data"]
    assert canonical(r["source"] + r["target"] for r in rows(client, result, "tr")) == \
        canonical(r["source"] + r["target"] for r in expected)


def test_empty_binding_and_unfired_condition_skip_downstream(client):
    nodes = [
        {"id": "bn", "operator": "analyser.bottlenecks"},
        {"id": "td", "operator": "analyser.temporal_deviations"},
        {"id": "never", "operator": "condition.threshold", "params": {"metric": {"agg": "count"}, "op": ">", "value": 1000}},
        {"id": "hook", "operator": "sink.webhook", "params": {"url": "http://127.0.0.1:9/unreachable"}},
        {"id": "keep", "operator": "sink.result"},
    ]
    edges = [{"from": "src.log", "to": "bn.log"}, {"from": "src.log", "to": "td.log"},
             {"from": "bn.table", "to": "td.param:activity_pairs",
              "bind": {"as": "pairs", "columns": ["source", "target"], "where": [{"column": "source", "op": "eq", "value": "Z"}]}},
             {"from": "bn.table", "to": "never.input"}, {"from": "never.alert", "to": "hook.input"},
             {"from": "td.table", "to": "keep.input"}]
    result = run(client, nodes, edges)
    states = {n: r["state"] for n, r in result["nodes"].items()}
    assert result["state"] == "completed"
    assert states == {"src": "completed", "bn": "completed", "td": "skipped", "never": "completed",
                      "hook": "skipped", "keep": "skipped"}
    assert "binding" in result["nodes"]["td"]["reason"]


@pytest.mark.parametrize("on_error, run_state, other", [("continue", "completed", "completed"), ("fail_run", "failed", None)])
def test_failures(client, on_error, run_state, other):
    nodes = [{"id": "missing", "operator": "source.log", "params": {"log_name": "no_such_log", "storage_namespace": TEST_NAMESPACE},
              "on_error": on_error},
             {"id": "dfm", "operator": "analyser.directly_follows"},
             {"id": "dfa", "operator": "analyser.directly_follows", "params": {"support_threshold": 0.1}}]
    edges = [{"from": "missing.log", "to": "dfm.log"}, {"from": "src.log", "to": "dfa.log"},
             {"from": "missing", "to": "dfa", "kind": "after"}]
    result = run(client, nodes, edges)
    assert result["state"] == run_state, result
    assert result["nodes"]["missing"]["state"] == "failed" and "no_such_log" in result["nodes"]["missing"]["error"]
    assert result["nodes"]["dfm"]["state"] == "skipped"
    if other:
        assert result["nodes"]["dfa"]["state"] == other
    else:
        assert result["code"] == 500 and result["nodes"]["dfa"]["state"] == "skipped"


def test_independent_branches_run_concurrently(client):
    methods = ["durations", "directly_follows", "loop_detection"]
    result = run(client, [{"id": m, "operator": f"analyser.{m}"} for m in methods],
                 [{"from": "src.log", "to": f"{m}.log"} for m in methods], max_parallel=4)
    assert result["plan"] == [["src"], methods]
    nodes = [result["nodes"][m] for m in methods]
    assert max(n["started_at"] for n in nodes) < min(n["finished_at"] for n in nodes)


def test_webhook_sink_receives_the_alert(client):
    received = []

    class Handler(http.server.BaseHTTPRequestHandler):
        def do_POST(self):
            received.append(json.loads(self.rfile.read(int(self.headers["Content-Length"]))))
            self.send_response(204)
            self.end_headers()

        def log_message(self, *_):
            pass

    server = http.server.HTTPServer(("127.0.0.1", 0), Handler)
    threading.Thread(target=server.serve_forever, daemon=True).start()
    try:
        result = run(client, [
            {"id": "df", "operator": "analyser.directly_follows"},
            {"id": "any", "operator": "condition.threshold", "params": {"metric": {"agg": "count"}, "notify": "every_run"}},
            {"id": "hook", "operator": "sink.webhook", "params": {"url": f"http://127.0.0.1:{server.server_port}/hook"}},
        ], [{"from": "src.log", "to": "df.log"}, {"from": "df.table", "to": "any.input"}, {"from": "any.alert", "to": "hook.input"}])
    finally:
        server.shutdown()
    assert result["state"] == "completed", result
    assert result["nodes"]["hook"]["summary"]["status"] == 204
    assert received[0]["node"] == "hook" and received[0]["items"][0]["type"] == "alerts"
    assert received[0]["items"][0]["from"] == "any.alert"


def test_kafka_sink(client):
    try:
        socket.create_connection(("localhost", 9092), timeout=1).close()
    except OSError:
        pytest.skip("Kafka is not running at localhost:9092")
    from confluent_kafka import Consumer

    topic = f"siesta-pipeline-test-{int(time.time())}"
    result = run(client, [{"id": "df", "operator": "analyser.directly_follows"},
                          {"id": "out", "operator": "sink.kafka", "params": {
                              "topic": topic, "bootstrap_servers": "localhost:9092", "key_column": "source"}}],
                 [{"from": "src.log", "to": "df.log"}, {"from": "df.table", "to": "out.input"}])
    assert result["state"] == "completed", result
    expected = rows(client, result, "df")
    assert result["nodes"]["out"]["summary"]["published"] == len(expected)

    consumer = Consumer({"bootstrap.servers": "localhost:9092", "group.id": topic, "auto.offset.reset": "earliest"})
    consumer.subscribe([topic])
    messages, deadline = [], time.time() + 30
    try:
        while len(messages) < len(expected) and time.time() < deadline:
            message = consumer.poll(1)
            if message is not None and message.error() is None:
                messages.append(message)
    finally:
        consumer.close()
    bodies = [json.loads(m.value()) for m in messages]
    assert len(bodies) == len(expected)
    assert {(b["data"]["source"], b["data"]["target"]) for b in bodies} == {(r["source"], r["target"]) for r in expected}
    assert all(m.key().decode() == b["data"]["source"] for m, b in zip(messages, bodies))


def test_cancellation(client):
    from siesta.api.contract import PID_HEADER
    nodes = [{"id": f"m{i}", "operator": "analyser.petri_net", "params": {"noise_threshold": i / 10}} for i in range(6)]
    edges = [{"from": "src.log", "to": f"m{i}.log"} for i in range(6)] + \
            [{"from": f"m{i}", "to": f"m{i + 1}", "kind": "after"} for i in range(5)]
    response = client.post("/pipelines/run", json={"spec": {"name": "slow", "nodes": [SRC, *nodes], "edges": edges}},
                           headers={"Prefer": "respond-async"})
    pid = response.headers[PID_HEADER]
    for _ in range(200):
        status = client.get("/pipelines/run_status", params={"pid": pid}).json()
        if status.get("nodes", {}).get("m0", {}).get("state") in ("running", "completed"):
            break
        time.sleep(0.1)
    assert client.post("/tasks/cancel", params={"pid": pid}).status_code == 200
    client.get("/tasks/retrieve", params={"pid": pid, "wait": True})
    assert client.get("/tasks/inspect", params={"pid": pid}).json()["state"] == "cancelled"
    status = client.get("/pipelines/run_status", params={"pid": pid}).json()
    assert status["state"] == "cancelled"
    assert status["nodes"]["m5"]["state"] in ("skipped", "cancelled")


# ----------------------------------------------------------------------
# Stored pipelines
# ----------------------------------------------------------------------

def test_stored_pipeline_lifecycle(client):
    spec = {"name": "lifecycle", "nodes": [SRC, {"id": "df", "operator": "analyser.directly_follows"},
                                           {"id": "any", "operator": "condition.threshold",
                                            "params": {"metric": {"agg": "count"}, "notify": "on_change"}}],
            "edges": [{"from": "src.log", "to": "df.log"}, {"from": "df.table", "to": "any.input"}],
            "triggers": [{"id": "hourly", "type": "schedule", "cron": "0 * * * *"}]}
    invalid = client.post("/pipelines/create", json={**spec, "edges": []})
    assert invalid.status_code == 400 and invalid.json()["details"]["errors"]

    created = client.post("/pipelines/create", json=spec).json()
    pipeline_id = created["pipeline"]["id"]
    assert created["pipeline"]["version"] == 1 and created["next_fire_at"]
    assert client.put("/pipelines/update", params={"pipeline_id": pipeline_id, "version": 7}, json=spec).status_code == 409
    updated = client.put("/pipelines/update", params={"pipeline_id": pipeline_id, "version": 1},
                         json={**spec, "description": "changed"}).json()
    assert updated["pipeline"]["version"] == 2
    assert client.post("/pipelines/set_enabled", params={"pipeline_id": pipeline_id, "enabled": False}).json()["pipeline"]["enabled"] is False

    first = client.post("/pipelines/run", json={"pipeline_id": pipeline_id}).json()
    second = client.post("/pipelines/run", json={"pipeline_id": pipeline_id}).json()
    assert first["state"] == second["state"] == "completed"
    assert len(first["alerts"]) == 1 and second["alerts"] == []   # on_change: the condition still holds.

    runs = client.get("/pipelines/runs", params={"pipeline_id": pipeline_id}).json()["runs"]
    assert [r["pid"] for r in runs][:2] == [second["pid"], first["pid"]]
    listed = next(p for p in client.get("/pipelines/list").json()["pipelines"] if p["id"] == pipeline_id)
    assert listed["last_run"]["pid"] == second["pid"] and listed["open_alerts"] == 1
    assert client.get("/pipelines/run_status", params={"pid": first["pid"]}).json()["nodes"]["any"]["state"] == "completed"

    alert_id = first["alerts"][0]
    assert client.post("/pipelines/acknowledge_alert", params={"alert_id": alert_id}).json()["state"] == "acknowledged"
    assert client.delete("/pipelines/delete", params={"pipeline_id": pipeline_id}).status_code == 200
    assert client.get("/pipelines/inspect", params={"pipeline_id": pipeline_id}).status_code == 404


# ----------------------------------------------------------------------
# Supports under a method's own restriction
# ----------------------------------------------------------------------

@pytest.mark.parametrize("min_timestamp", ["2025-01-01T10:30:00", "2025-01-01T10:30:00.000Z"])
def test_support_counts_the_traces_left_by_min_timestamp(client, min_timestamp):
    # The tests run Spark in UTC, so both leave trace_3 and trace_4.
    restricted = {**LOG, "min_timestamp": min_timestamp}
    pairs = client.post("/analyser/directly_follows", json=restricted).json()["data"]
    assert {(p["source"], p["target"]) for p in pairs} == {("B", "C"), ("C", "D"), ("A", "D")}
    assert {float(p["support"]) for p in pairs} == {0.5}
    bottlenecks = client.post("/analyser/bottlenecks", json=restricted).json()["data"]
    assert {float(b["support"]) for b in bottlenecks} == {0.5}
    unrestricted = client.post("/analyser/directly_follows", json=LOG).json()["data"]
    assert float(next(p for p in unrestricted if (p["source"], p["target"]) == ("B", "C"))["support"]) == 0.5
    assert float(next(p for p in unrestricted if (p["source"], p["target"]) == ("A", "D"))["support"]) == 0.25
