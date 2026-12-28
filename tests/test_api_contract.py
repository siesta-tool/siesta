"""Tests of the API contract: the committed openapi.json, and real responses against it.

The first tests need neither Spark nor storage. ``TestConformance`` runs every endpoint against
a small log (MinIO is required, as for the other integration tests) and validates each response
strictly against the model declared for its status, so that the published contract cannot
drift from the actual responses.
"""
import json
from pathlib import Path

import pytest
from fastapi.routing import APIRoute
from fastapi.testclient import TestClient
from pydantic import TypeAdapter

from siesta.api import openapi
from siesta.api.contract import API_VERSION, API_VERSION_HEADER, PID_HEADER
from siesta.api.router import create_app

SPEC = json.loads(openapi.SPEC_PATH.read_text())
OPERATIONS = sorted(op["operationId"] for path in SPEC["paths"].values() for op in path.values())
DATASET = Path(__file__).resolve().parents[1] / "datasets" / "test.csv"


def test_committed_spec_is_up_to_date():
    assert openapi.render(openapi.build_spec()) == openapi.SPEC_PATH.read_text(), \
        "openapi.json is out of date: run python -m siesta.api.openapi"


def test_spec_version_is_the_api_version():
    assert SPEC["info"]["version"] == API_VERSION


def test_every_operation_is_described():
    for path, methods in SPEC["paths"].items():
        for method, op in methods.items():
            tag = op["tags"][0]
            if tag != "health":
                assert op["operationId"] == f"{tag}_{path.rsplit('/', 1)[1]}", path
            content = op["responses"]["200"]["content"]
            if path == "/tasks/retrieve":  # Returns the response of any other endpoint.
                continue
            schema = content["application/json"]["schema"]
            assert schema, f"{method.upper()} {path} has no response schema"
            # A task endpoint without a `response` model is described by its failures only.
            only_errors = schema == {"$ref": "#/components/schemas/ErrorResponse"}
            assert not only_errors or len(content) > 1, \
                f"{method.upper()} {path}: declare `response` (or `media_types`) in its route options"


def test_task_endpoints_declare_the_pid_header():
    for path, methods in SPEC["paths"].items():
        for op in methods.values():
            ok = op["responses"]["200"]
            if "Returned immediately with the task pid" in ok["description"]:
                assert PID_HEADER in ok["headers"], path


def test_version_header_and_health():
    response = TestClient(create_app({}, {})).get("/health")
    assert response.headers[API_VERSION_HEADER] == API_VERSION
    assert response.json() == {"status": "ok", "message": "Siesta API is healthy.", "api_version": API_VERSION}


def test_cors():
    client = TestClient(create_app({"cors_origins": ["http://ui.example"]}, {}))
    response = client.get("/health", headers={"Origin": "http://ui.example"})
    assert response.headers["access-control-allow-origin"] == "http://ui.example"
    exposed = response.headers["access-control-expose-headers"]
    assert PID_HEADER in exposed and API_VERSION_HEADER in exposed and "Location" in exposed

    preflight = client.options("/health", headers={
        "Origin": "http://ui.example", "Access-Control-Request-Method": "POST",
        "Access-Control-Request-Headers": "prefer, content-type",
    })
    assert preflight.status_code == 200

    assert "access-control-allow-origin" not in client.get("/health", headers={"Origin": "http://other.example"}).headers
    assert "access-control-allow-origin" not in TestClient(create_app({}, {})).get(
        "/health", headers={"Origin": "http://ui.example"}).headers


def test_cors_origins_from_the_environment(monkeypatch):
    from siesta.core.config import SystemConfig, build_config
    monkeypatch.setenv("SIESTA_CORS_ORIGINS", "http://a.example, http://b.example")
    assert build_config({}, {}).cors_origins == ["http://a.example", "http://b.example"]
    assert SystemConfig(cors_origins=["*"]).cors_origins == ["*"]


@pytest.mark.parametrize("old, new, changed, ok", [
    ("1.0.0", "1.0.0", False, True),
    ("1.0.0", "1.1.0", False, False),  # Version raised without a change.
    ("1.0.0", "1.0.0", True, False),   # Change without a new version.
    ("1.2.0", "1.1.9", True, False),
    ("1.9.0", "1.10.0", True, True),
    ("1.0.0", "2.0.0", True, True),
])
def test_version_problem(old, new, changed, ok):
    base = {"info": {"version": old}, "paths": {}}
    spec = {"info": {"version": new}, "paths": {"/x": {}} if changed else {}}
    assert (openapi.version_problem(base, spec) is None) == ok


CONTRACT_NAMESPACE = "siesta-contract"
CONTRACT_LOG = "contract_log"
LOG = {"log_name": CONTRACT_LOG, "storage_namespace": CONTRACT_NAMESPACE}


@pytest.fixture(scope="module")
def exchanges(siesta_app):
    """Call every endpoint once or more, and record the responses by operation id."""
    from siesta.core.config import get_system_config

    app = create_app(get_system_config(), siesta_app.get_registered_routes())
    routes = {route.operation_id: route for route in app.routes if isinstance(route, APIRoute)}
    recorded = {}
    client = TestClient(app)

    def call(op, method, path, expect=200, **kwargs):
        response = client.request(method, path, **kwargs)
        recorded.setdefault(op, []).append(response)
        assert response.status_code == expect, f"{op}: {response.status_code} {response.text[:500]}"
        if response.headers["content-type"].startswith("application/json"):
            body = response.json()
            assert expect != 200 or not (isinstance(body, dict) and body.get("code", 200) >= 400), f"{op} failed: {body}"
            return body
        return response

    call("health", "GET", "/health")

    # System: requests that change nothing, so that other tests are not affected.
    config = call("system_config", "GET", "/system/config")["config"]
    call("system_schema", "GET", "/system/schema")
    call("system_status", "GET", "/system/status")
    call("system_update", "PUT", "/system/update", json={"max_concurrent_tasks": config["max_concurrent_tasks"]})
    call("system_reset", "DELETE", "/system/reset", params={"keys": ["no_such_setting"]})
    call("system_restart", "POST", "/system/restart", params={"component": "storage"})

    # Indexing.
    def upload(clear):
        with open(DATASET, "rb") as f:
            return call("indexing_upload", "POST", "/indexing/upload", files={"log_file": ("test.csv", f, "text/csv")},
                        data={**LOG, "clear_existing": str(clear).lower()})
    upload(True)
    call("indexing_batches", "GET", "/indexing/batches", params=LOG)
    call("indexing_run", "POST", "/indexing/run", json={**LOG, "field_mappings": {"csv": {
        "trace_id": "trace_id", "activity": "activity", "position": "position", "start_timestamp": "timestamp",
        "attributes": ["resource", "role", "cost", "lifecycle"],
    }}})
    batch = upload(False)["batch"]
    call("indexing_delete_batch", "DELETE", "/indexing/delete_batch", params={**LOG, "batch": batch})

    # Manager.
    call("manager_namespaces", "GET", "/manager/namespaces")
    call("manager_log_metadata", "GET", "/manager/log_metadata",
         params={**LOG, "include_alphabet": True, "include_indexed_pairs": True})
    tables = call("manager_tables", "GET", "/manager/tables", params=LOG)["tables"]
    call("manager_query", "POST", "/manager/query", json={**LOG, "sql": f"SELECT * FROM {tables[0]}", "row_limit": 5})

    # Mining, querying and analysis.
    call("mining_run", "POST", "/mining/run", json=LOG)
    accepted = call("mining_run", "POST", "/mining/run", expect=202, json=LOG, headers={"Prefer": "respond-async"})
    call("tasks_retrieve", "GET", "/tasks/retrieve", params={"pid": accepted["pid"], "wait": True})
    for method in ("statistics", "detection", "exploration"):
        call(f"querying_{method}", "POST", f"/querying/{method}", json={**LOG, "query": {"pattern": "A C"}})
    for method, extra in [
        ("directly_follows", {}), ("loop_detection", {}), ("durations", {}), ("attribute_deviations", {}),
        ("ngrams", {}), ("rare_rules", {}), ("targeted_rules", {"separating_groups": [["D"]], "method_params": {"target_label": 1}}),
        ("dfg_model", {}), ("bpmn", {"output_format": "png"}), ("petri_net", {"output_format": "html"}),
        ("bottlenecks", {}), ("temporal_deviations", {}),
    ]:
        call(f"analyser_{method}", "POST", f"/analyser/{method}", json={**LOG, **extra})
    call("analyser_directly_follows", "POST", "/analyser/directly_follows", json={**LOG, "return_csv": True})

    # Pipelines: a stored pipeline, run, inspected and removed.
    call("pipelines_operators", "GET", "/pipelines/operators")
    spec = {"name": "contract", "nodes": [
        {"id": "src", "operator": "source.log", "params": LOG},
        {"id": "df", "operator": "analyser.directly_follows"},
        {"id": "any", "operator": "condition.threshold", "params": {"metric": {"agg": "count"}}},
        {"id": "model", "operator": "analyser.dfg_model"},
    ], "edges": [{"from": "src.log", "to": "df.log"}, {"from": "df.table", "to": "any.input"},
                 {"from": "src.log", "to": "model.log"}],
        "triggers": [{"id": "hourly", "type": "schedule", "cron": "0 * * * *"}]}
    call("pipelines_validate", "POST", "/pipelines/validate", json=spec)
    call("pipelines_validate", "POST", "/pipelines/validate", json={**spec, "edges": []})
    call("pipelines_create", "POST", "/pipelines/create", expect=400, json={**spec, "edges": []})
    pipeline_id = call("pipelines_create", "POST", "/pipelines/create", json=spec)["pipeline"]["id"]
    call("pipelines_update", "PUT", "/pipelines/update", params={"pipeline_id": pipeline_id, "version": 1},
         json={**spec, "description": "changed"})
    call("pipelines_update", "PUT", "/pipelines/update", expect=409, params={"pipeline_id": pipeline_id, "version": 1},
         json=spec)
    call("pipelines_update", "PUT", "/pipelines/update", expect=404, params={"pipeline_id": "missing", "version": 1},
         json=spec)
    call("pipelines_update", "PUT", "/pipelines/update", expect=400, params={"pipeline_id": pipeline_id, "version": 2},
         json={**spec, "edges": []})
    call("pipelines_set_enabled", "POST", "/pipelines/set_enabled", params={"pipeline_id": pipeline_id, "enabled": False})
    call("pipelines_set_enabled", "POST", "/pipelines/set_enabled", expect=404,
         params={"pipeline_id": "missing", "enabled": False})
    run = call("pipelines_run", "POST", "/pipelines/run", json={"pipeline_id": pipeline_id})
    call("pipelines_run", "POST", "/pipelines/run", json={"spec": spec})
    accepted = call("pipelines_run", "POST", "/pipelines/run", expect=202, json={"pipeline_id": pipeline_id},
                    headers={"Prefer": "respond-async"})
    call("tasks_retrieve", "GET", "/tasks/retrieve", params={"pid": accepted["pid"], "wait": True})
    call("pipelines_runs", "GET", "/pipelines/runs", params={"pipeline_id": pipeline_id})
    call("pipelines_run_status", "GET", "/pipelines/run_status", params={"pid": run["pid"]})
    call("pipelines_run_status", "GET", "/pipelines/run_status", expect=404, params={"pid": "no-such-run"})
    output = {"pid": run["pid"], "node": "df", "port": "table"}
    call("pipelines_output", "GET", "/pipelines/output", params=output)
    call("pipelines_output", "GET", "/pipelines/output", params={**output, "as_json": True})
    call("pipelines_output", "GET", "/pipelines/output", params={**output, "node": "any", "port": "alert"})
    call("pipelines_output", "GET", "/pipelines/output", params={**output, "node": "model", "port": "model"})
    call("pipelines_output", "GET", "/pipelines/output", expect=404, params={**output, "node": "missing"})
    call("pipelines_list", "GET", "/pipelines/list")
    call("pipelines_inspect", "GET", "/pipelines/inspect", params={"pipeline_id": pipeline_id})
    alerts = call("pipelines_alerts", "GET", "/pipelines/alerts", params={"pipeline_id": pipeline_id})["alerts"]
    call("pipelines_acknowledge_alert", "POST", "/pipelines/acknowledge_alert", params={"alert_id": alerts[0]["alert_id"]})
    call("pipelines_acknowledge_alert", "POST", "/pipelines/acknowledge_alert", expect=404, params={"alert_id": "missing"})
    call("pipelines_watchdog", "GET", "/pipelines/watchdog")
    call("pipelines_delete", "DELETE", "/pipelines/delete", params={"pipeline_id": pipeline_id})
    call("pipelines_delete", "DELETE", "/pipelines/delete", expect=404, params={"pipeline_id": pipeline_id})
    call("pipelines_inspect", "GET", "/pipelines/inspect", expect=404, params={"pipeline_id": pipeline_id})

    # Generation: a log learnt from the contract log, then downloaded.
    generated = {"log_name": "contract_generated", "storage_namespace": CONTRACT_NAMESPACE}
    batch = call("generation_run", "POST", "/generation/run", json={
        **generated, "reference": LOG, "num_traces": 20, "seed": 1, "index": True})["batch"]
    call("generation_download", "GET", "/generation/download", params={**generated, "batch": batch})
    call("manager_delete_log", "DELETE", "/manager/delete_log", params=generated)

    # Tasks.
    pid = recorded["mining_run"][0].headers[PID_HEADER]
    call("tasks_list", "GET", "/tasks/list")
    call("tasks_inspect", "GET", "/tasks/inspect", params={"pid": pid})
    call("tasks_inspect", "GET", "/tasks/inspect", expect=404, params={"pid": "no-such-task"})
    call("tasks_logs", "GET", "/tasks/logs", params={"pid": pid})
    call("tasks_logs", "GET", "/tasks/logs", params={"pid": pid, "since": 1, "limit": 1})
    call("tasks_logs", "GET", "/tasks/logs", expect=404, params={"pid": "no-such-task"})
    call("tasks_retrieve", "GET", "/tasks/retrieve", params={"pid": pid, "wait": True})
    call("tasks_cancel", "POST", "/tasks/cancel", expect=409, params={"pid": pid})

    # Clean up.
    call("manager_delete_log", "DELETE", "/manager/delete_log", params=LOG)
    call("manager_delete_namespace", "DELETE", "/manager/delete_namespace",
         params={"storage_namespace": CONTRACT_NAMESPACE})

    return {"routes": routes, "recorded": recorded}


class TestConformance:
    @pytest.mark.parametrize("operation", OPERATIONS)
    def test_responses_match_the_contract(self, exchanges, operation):
        responses = exchanges["recorded"].get(operation)
        assert responses, f"{operation} is not exercised by the conformance scenario"
        declared = exchanges["routes"][operation].responses
        for response in responses:
            status = response.status_code
            assert status in declared, f"{operation}: status {status} is not declared"
            media = response.headers["content-type"].split(";")[0]
            content = SPEC["paths"][response.request.url.path][response.request.method.lower()]["responses"][str(status)]["content"]
            assert media in content, f"{operation}: media type {media} is not declared"
            model = declared[status].get("model")
            if media == "application/json" and model is not None:
                TypeAdapter(model).validate_json(response.content, strict=True)
            if status == 200 and "headers" in declared[status]:
                assert PID_HEADER in response.headers
            assert response.headers[API_VERSION_HEADER] == API_VERSION
