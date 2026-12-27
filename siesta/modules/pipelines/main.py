"""
Pipelines module: analytical pipelines and the watchdog that runs them.

A pipeline is a graph of operators from a fixed catalog: log sources, Siesta's methods, conditions
and sinks (``siesta.modules.pipelines.operators``). Methods run on stored logs; their results feed
conditions and sinks, set parameters of later methods (bindings), and gate or order later nodes.
Pipelines are stored, validated, run as tasks (``siesta.modules.pipelines.engine``) and started
by the watchdog on their triggers (``siesta.modules.pipelines.watchdog``). Conditions raise
alerts (``siesta.modules.pipelines.alerts``).

The API is designed for a visual editor: ``operators`` describes every operator with its ports
and parameter schema, ``validate`` reports problems per node and edge, nodes keep an opaque
``ui`` object, and ``run_status`` reports the progress of each node.
"""
import json
import logging
from pathlib import Path
from typing import Annotated, Any, Dict, List

from fastapi import Body, Query
from fastapi.responses import FileResponse, JSONResponse

from siesta.api.contract import (
    AlertResponse, AlertsResponse, DeletePipelineResponse, OperatorsResponse, PipelineListResponse,
    PipelineOutputResponse, PipelineResponse, PipelineRunResponse, PipelineRunsResponse, PipelineValidationResponse,
    WatchdogStatusResponse,
)
from siesta.core.interfaces import SiestaModule
from siesta.core.taskManager import ACTIVE_STATES, get_task_manager
from siesta.modules.pipelines.alerts import AlertStore
from siesta.modules.pipelines.artifacts import PORT_TYPES
from siesta.modules.pipelines.engine import RUN_RECORD, PipelineRun
from siesta.modules.pipelines.operators import catalog
from siesta.modules.pipelines.operators.base import SHAPES_BY_TYPE
from siesta.modules.pipelines.spec import PipelineSpec, RunRequest, StoredPipeline
from siesta.modules.pipelines.store import Conflict, NotFound, PipelineStore, StateStore, spec_of, valid_id
from siesta.modules.pipelines.validator import validate
from siesta.modules.pipelines.watchdog import Watchdog

logger = logging.getLogger(__name__)

_EXAMPLE = {
    "name": "Orders watch",
    "description": "Reuse incremental mining for rare rules, watch bottlenecks and test them for temporal deviations",
    "triggers": [
        {"id": "hourly", "type": "schedule", "cron": "0 * * * *"},
        {"id": "new_events", "type": "data", "log_name": "orders", "min_new_events": 100, "debounce_seconds": 60},
    ],
    "nodes": [
        {"id": "src", "operator": "source.log", "params": {"log_name": "orders"}, "ui": {"x": 40, "y": 160}},
        {"id": "mine", "operator": "mining.run", "params": {"categories": ["ordered"]}, "ui": {"x": 260, "y": 40}},
        {"id": "rare", "operator": "analyser.rare_rules", "params": {"support_threshold": 0.05}, "ui": {"x": 480, "y": 40}},
        {"id": "bn", "operator": "analyser.bottlenecks", "params": {"support_threshold": 0.1}, "ui": {"x": 260, "y": 220}},
        {"id": "td", "operator": "analyser.temporal_deviations",
         "params": {"separating_key": "channel", "separating_groups": [["web"]]}, "ui": {"x": 480, "y": 300}},
        {"id": "slow", "operator": "condition.threshold", "ui": {"x": 480, "y": 200},
         "params": {"metric": {"agg": "count", "where": [{"column": "is_bottleneck", "op": "eq", "value": True}]},
                    "op": ">=", "value": 1, "severity": "warning", "message": "{value} bottleneck(s) in orders"}},
        {"id": "keep", "operator": "sink.result", "params": {"name": "insights"}, "ui": {"x": 700, "y": 160}},
    ],
    "edges": [
        {"from": "src.log", "to": "mine.log"}, {"from": "src.log", "to": "rare.log"},
        {"from": "src.log", "to": "bn.log"}, {"from": "src.log", "to": "td.log"},
        {"from": "mine.constraints", "to": "rare.constraints"},
        {"from": "bn.table", "to": "td.param:activity_pairs",
         "bind": {"as": "pairs", "columns": ["source", "target"], "order_by": "impact_score", "limit": 10}},
        {"from": "bn.table", "to": "slow.input"},
        {"from": "rare.table", "to": "keep.input"}, {"from": "td.table", "to": "keep.input"},
        {"from": "slow.alert", "to": "keep.input"},
    ],
}

_MEDIA_TYPES = {".csv": "text/csv", ".png": "image/png", ".html": "text/html", ".json": "application/json"}


def _error(code: int, message: str, details: Any = None) -> JSONResponse:
    body = {"code": code, "message": message}
    if details is not None:
        body["details"] = details
    return JSONResponse(body, status_code=code)


class Pipelines(SiestaModule):
    """Analytical pipelines and the watchdog."""

    name = "pipelines"
    version = "1.0.0"
    route_prefix = "pipelines"

    def startup(self):
        self.store = PipelineStore(self.files)
        self.states = StateStore(self.files)
        self.alerts = AlertStore(self.files, lambda: int(self.system_config.get("alert_history", 1000)))
        self.watchdog = Watchdog(
            self.store, self.states, submit=self.submit_triggered, active=self.has_active_run,
            read_event_count=self._event_count, lock_dir=self.files.pipelines_dir,
            settings=lambda: (bool(self.system_config.get("pipelines_watchdog_enabled", True)),
                              int(self.system_config.get("watchdog_poll_seconds", 30))),
        )
        logger.info("Pipelines startup complete.")

    def serve(self):
        self.watchdog.start()

    def register_routes(self) -> SiestaModule.ApiRoutes | None:
        not_found = {404: "There is no such pipeline"}
        return {
            "operators": ("GET", self.api_operators, {"task": False, "response": OperatorsResponse}),
            "validate": ("POST", self.api_validate, {"task": False, "response": PipelineValidationResponse}),
            "create": ("POST", self.api_create, {"task": False, "response": PipelineResponse,
                                                 "errors": {400: "The definition is invalid; `details` lists the problems"}}),
            "update": ("PUT", self.api_update, {"task": False, "response": PipelineResponse, "errors": {
                **not_found, 400: "The definition is invalid; `details` lists the problems",
                409: "The pipeline was changed in the meantime (version mismatch)"}}),
            "set_enabled": ("POST", self.api_set_enabled, {"task": False, "response": PipelineResponse,
                                                           "errors": not_found}),
            "delete": ("DELETE", self.api_delete, {"task": False, "response": DeletePipelineResponse,
                                                   "errors": not_found}),
            "list": ("GET", self.api_list, {"task": False, "response": PipelineListResponse}),
            "inspect": ("GET", self.api_inspect, {"task": False, "response": PipelineResponse, "errors": not_found}),
            "run": ("POST", self.api_run, {"response": PipelineRunResponse}),
            "runs": ("GET", self.api_runs, {"task": False, "response": PipelineRunsResponse}),
            "run_status": ("GET", self.api_run_status, {"task": False, "response": PipelineRunResponse, "errors": {
                404: "There is no such pipeline run"}}),
            "output": ("GET", self.api_output, {
                "task": False, "response": PipelineOutputResponse,
                "media_types": ("text/csv", "image/png", "text/html", "application/octet-stream"),
                "errors": {404: "There is no such run, node or output"}}),
            "alerts": ("GET", self.api_alerts, {"task": False, "response": AlertsResponse}),
            "acknowledge_alert": ("POST", self.api_acknowledge_alert, {"task": False, "response": AlertResponse,
                                                                       "errors": {404: "There is no such alert"}}),
            "watchdog": ("GET", self.api_watchdog, {"task": False, "response": WatchdogStatusResponse}),
        }

    # ------------------------------------------------------------------
    # Runs
    # ------------------------------------------------------------------

    def run_spec(self, spec: PipelineSpec, pipeline_id: str | None = None, version: int | None = None,
                 trigger: Dict[str, Any] | None = None) -> Dict[str, Any]:
        """Run a definition in the current task and return the response body."""
        return PipelineRun(
            spec, files=self.files, states=self.states, alerts=self.alerts, pipeline_id=pipeline_id, version=version,
            trigger=trigger, max_parallel_nodes=int(self.system_config.get("pipeline_max_parallel_nodes", 4)),
        ).execute()

    def submit_triggered(self, pipeline: StoredPipeline, trigger: Dict[str, Any]) -> str:
        """Start a run of a stored pipeline as a task (used by the watchdog)."""
        def run():
            current = self.store.get(pipeline.id)  # The latest version, also if it changed meanwhile.
            return self.run_spec(spec_of(current), current.id, current.version, trigger)
        return get_task_manager().submit(f"WATCHDOG {pipeline.id}", run,
                                         {"pipeline_id": pipeline.id, "version": pipeline.version, "trigger": trigger})

    @staticmethod
    def _pipeline_of(record: Dict[str, Any]) -> str | None:
        params = record.get("params") or {}
        request = params.get("run_request") if isinstance(params.get("run_request"), dict) else {}
        return params.get("pipeline_id") or request.get("pipeline_id")

    def _runs(self, pipeline_id: str | None = None) -> List[Dict[str, Any]]:
        runs = []
        for record in get_task_manager().list():
            if not (record["endpoint"].startswith("WATCHDOG ") or record["endpoint"] == "POST /pipelines/run"
                    or record["endpoint"] == "CLI pipelines"):
                continue
            if pipeline_id is not None and self._pipeline_of(record) != pipeline_id:
                continue
            runs.append({"pid": record["pid"], "state": record["state"],
                         "trigger": (record["params"] or {}).get("trigger") or {"type": "manual"},
                         "submitted_at": record["submitted_at"], "started_at": record["started_at"],
                         "finished_at": record["finished_at"], "error": record["error"],
                         "pipeline_id": self._pipeline_of(record)})
        return runs

    def has_active_run(self, pipeline_id: str) -> bool:
        return any(run["state"] in ACTIVE_STATES for run in self._runs(pipeline_id))

    def _event_count(self, storage_namespace: str, log_name: str) -> int | None:
        try:
            config = {"storage_namespace": storage_namespace, "log_name": log_name}
            if not self.storage.log_exists(config):
                return None
            return int(self.load_metadata(config).event_count or 0)
        except Exception as e:
            logger.warning(f"Watchdog: cannot read the metadata of log '{log_name}': {e}")
            return None

    # ------------------------------------------------------------------
    # Definitions
    # ------------------------------------------------------------------

    def _described(self, stored: StoredPipeline, runs: List[Dict[str, Any]] | None = None) -> Dict[str, Any]:
        runs = self._runs(stored.id) if runs is None else [r for r in runs if r["pipeline_id"] == stored.id]
        report = validate(spec_of(stored), stored.id, self.store.trigger_graph)
        return {
            "pipeline": stored.model_dump(mode="json", by_alias=True),
            "warnings": [w.as_dict() for w in report.warnings] + [e.as_dict() for e in report.errors],
            "last_run": _public_run(runs[0]) if runs else None,
            "next_fire_at": self.watchdog.next_fire_of(stored) if stored.enabled else None,
            "open_alerts": len(self.alerts.list(stored.id, "open")),
        }

    def api_operators(self) -> Any:
        """Describe the operators that pipelines are built from.

        For each operator: its category (`source`, `query`, `mining`, `analyser`, `condition`, `sink`),
        typed input and output ports, the JSON schema of its `params`, and the parameters that a binding
        edge may set. `binding_shapes` lists the shapes of a binding that each port type can produce, and
        `pipeline_schema` is the JSON schema of a pipeline definition.
        """
        return {"code": 200, "port_types": list(PORT_TYPES),
                "binding_shapes": {k: list(v) for k, v in SHAPES_BY_TYPE.items()},
                "operators": catalog(), "pipeline_schema": PipelineSpec.model_json_schema(by_alias=True)}

    def api_validate(self, spec: Annotated[PipelineSpec, Body(openapi_examples={
            "example": {"summary": "A pipeline with mining, analyses, a binding and a condition", "value": _EXAMPLE}})],
            pipeline_id: str | None = Query(None, description="Id of the stored pipeline the definition is for, "
                                                                "to check cycles of pipeline triggers")) -> Any:
        """Check a pipeline definition without storing it.

        Reports every problem with the node (`node_id`), edge (`edge_index`), trigger (`trigger_id`) and
        parameter or port (`field`) it concerns. `plan` groups the nodes into stages; the nodes of a stage
        can run concurrently.

        **Definition:**
        - `nodes`: `{id, operator, params, on_error, on_empty_binding, label, ui}`; operators from `operators`.
        - `edges`: `{"from": "a.table", "to": "b.input"}` (data), `{"from": "a.table", "to": "b.param:activity_pairs",
          "bind": {...}}` (binding), or `{"from": "a", "to": "b", "kind": "after"}` (ordering only).
        - `triggers`: `schedule` (`cron` or `interval_seconds`), `data` (`log_name`, `min_new_events`,
          `debounce_seconds`), `pipeline` (`pipeline_id`, `on`).
        """
        report = validate(spec, pipeline_id, self.store.trigger_graph)
        return {"code": 200, **report.as_dict()}

    def api_create(self, spec: Annotated[PipelineSpec, Body(openapi_examples={
            "example": {"summary": "A pipeline with mining, analyses, a binding and a condition", "value": _EXAMPLE}})]) -> Any:
        """Store a pipeline. It is validated first; an invalid definition is rejected with the problems in
        `details` (see `validate`). Enabled pipelines are started by the watchdog on their triggers.
        """
        import uuid
        pipeline_id = uuid.uuid4().hex[:16]
        report = validate(spec, pipeline_id, self.store.trigger_graph)
        if not report.valid:
            return _error(400, f"Invalid pipeline: {report.summary()}", report.as_dict())
        stored = self.store.create(spec, pipeline_id)
        return {"code": 200, **self._described(stored, [])}

    def api_update(self, spec: PipelineSpec,
                   pipeline_id: str = Query(..., description="Id of the pipeline"),
                   version: int = Query(..., description="Version the change is based on, as returned by inspect")) -> Any:
        """Replace the definition of a pipeline.

        The change is rejected with 409 if the pipeline was changed since `version` was read; read it
        again and reapply the change. Runs that have started keep their definition.
        """
        try:
            self.store.get(pipeline_id)
            report = validate(spec, pipeline_id, self.store.trigger_graph)
            if not report.valid:
                return _error(400, f"Invalid pipeline: {report.summary()}", report.as_dict())
            stored = self.store.update(pipeline_id, spec, version)
        except NotFound as e:
            return _error(404, str(e))
        except Conflict as e:
            return _error(409, str(e))
        return {"code": 200, **self._described(stored)}

    def api_set_enabled(self, pipeline_id: str = Query(..., description="Id of the pipeline"),
                        enabled: bool = Query(..., description="Whether the watchdog starts the pipeline")) -> Any:
        """Enable or disable the triggers of a pipeline. It can still be run with `run`."""
        try:
            stored = self.store.set_enabled(pipeline_id, enabled)
        except NotFound as e:
            return _error(404, str(e))
        return {"code": 200, **self._described(stored)}

    def api_delete(self, pipeline_id: str = Query(..., description="Id of the pipeline")) -> Any:
        """Delete a pipeline and its state. Its runs and alerts are kept until they are evicted."""
        try:
            self.store.delete(pipeline_id)
        except NotFound as e:
            return _error(404, str(e))
        self.states.delete(pipeline_id)
        return {"code": 200, "message": f"Pipeline {pipeline_id} deleted.", "pipeline_id": pipeline_id}

    def api_list(self) -> Any:
        """List the stored pipelines with their last run, next scheduled run and number of open alerts."""
        runs = self._runs()
        pipelines = []
        for stored in self.store.list():
            own = [r for r in runs if r["pipeline_id"] == stored.id]
            pipelines.append({
                "id": stored.id, "name": stored.name, "description": stored.description, "enabled": stored.enabled,
                "version": stored.version, "updated_at": stored.updated_at,
                "trigger_types": sorted({t.type for t in stored.triggers}),
                "last_run": _public_run(own[0]) if own else None,
                "next_fire_at": self.watchdog.next_fire_of(stored) if stored.enabled else None,
                "open_alerts": len(self.alerts.list(stored.id, "open")),
            })
        return {"code": 200, "total": len(pipelines), "pipelines": pipelines}

    def api_inspect(self, pipeline_id: str = Query(..., description="Id of the pipeline")) -> Any:
        """Show a pipeline: its definition, validation warnings, last run, next scheduled run and open alerts."""
        try:
            stored = self.store.get(pipeline_id)
        except NotFound as e:
            return _error(404, str(e))
        return {"code": 200, **self._described(stored)}

    # ------------------------------------------------------------------
    # Runs
    # ------------------------------------------------------------------

    def api_run(self, run_request: Annotated[RunRequest, Body(openapi_examples={
            "stored": {"summary": "Run a stored pipeline", "value": {"pipeline_id": "0123456789abcdef"}},
            "adhoc": {"summary": "Run a definition without storing it", "value": {"spec": _EXAMPLE}}})]) -> Any:
        """Run a stored pipeline (`pipeline_id`), or a definition without storing it (`spec`), e.g. to try it
        out in an editor.

        Independent branches run concurrently. The response lists the state of every node, the summaries
        of its outputs, the alerts raised and the named results. `run_status` shows the progress while the
        run is active, and `output` serves the outputs. Conditions of a definition that is not stored
        have no memory between runs.
        """
        if (run_request.pipeline_id is None) == (run_request.spec is None):
            return {"code": 400, "message": "Give either pipeline_id or spec."}
        if run_request.spec is not None:
            return self.run_spec(run_request.spec)
        try:
            stored = self.store.get(run_request.pipeline_id)
        except NotFound as e:
            return {"code": 404, "message": str(e)}
        return self.run_spec(spec_of(stored), stored.id, stored.version, {"type": "manual"})

    def api_runs(self, pipeline_id: str | None = Query(None, description="Only runs of this pipeline")) -> Any:
        """List pipeline runs, newest first: manual runs and those started by the watchdog."""
        runs = [_public_run(r) for r in self._runs(pipeline_id)]
        return {"code": 200, "total": len(runs), "runs": runs}

    def _run_record(self, pid: str) -> Dict[str, Any] | None:
        if not valid_id(pid):
            return None
        path = self.files.results_dir / pid / f"{RUN_RECORD}.json"
        try:
            return json.loads(path.read_text())
        except (OSError, ValueError):
            return None

    def api_run_status(self, pid: str = Query(..., description="Pid of the run")) -> Any:
        """Show the progress of a run: the state, timings, bindings, outputs and errors of every node.

        Poll it while the run is active to animate an editor; it is also available after the run.
        """
        record = self._run_record(pid)
        task = get_task_manager().get(pid) if valid_id(pid) else None
        if record is None:
            if task is None or self._pipeline_of(task) is None and task["endpoint"] != "POST /pipelines/run":
                return _error(404, f"There is no pipeline run {pid}.")
            params = task.get("params") or {}
            record = {"pipeline_id": self._pipeline_of(task), "version": params.get("version"), "name": "",
                      "pid": pid, "trigger": params.get("trigger") or {"type": "manual"}, "started_at": task["started_at"],
                      "finished_at": task["finished_at"], "plan": [], "warnings": [], "nodes": {}, "alerts": [],
                      "outputs": [], "error": task["error"], "time": None}
            state = task["state"]
        else:
            state = record["state"]
            if task is not None and task["state"] not in ACTIVE_STATES and state == "running":
                state = task["state"]  # The process stopped during the run.
        return {"code": 200, **record, "state": state}

    def api_output(self, pid: str = Query(..., description="Pid of the run"),
                   node: str = Query(..., description="Node id"),
                   port: str = Query(..., description="Output port of the node, e.g. 'table'"),
                   file: int = Query(0, ge=0, description="Index of the file, for outputs stored as several files "
                                                          "(a model: native file, PNG, HTML)"),
                   as_json: bool = Query(False, description="Return a table as JSON rows instead of CSV")) -> Any:
        """Serve an output of a node of a run: a table as CSV (or JSON rows with `as_json`), a JSON result,
        or a model file."""
        record = self._run_record(pid)
        node_record = (record or {}).get("nodes", {}).get(node)
        stored = ((node_record or {}).get("files") or {}).get(port) or []
        if not stored or file >= len(stored):
            return _error(404, f"Run {pid} has no stored output '{node}.{port}'.")
        entry = stored[file]
        path = Path(entry["path"])
        if not path.is_file() or (self.files.results_dir / pid) not in path.parents:
            return _error(404, f"The output '{node}.{port}' of run {pid} was deleted.")
        artifact_type = (node_record.get("outputs") or {}).get(port, {}).get("type", "")
        if entry["media_type"] == "application/json":
            return {"code": 200, "pid": pid, "node": node, "port": port, "type": artifact_type,
                    "data": json.loads(path.read_text())}
        if as_json and entry["media_type"] == "text/csv":
            return {"code": 200, "pid": pid, "node": node, "port": port, "type": artifact_type,
                    "data": self.files.read_csv(path) if path.stat().st_size else []}
        return FileResponse(path, media_type=entry["media_type"], filename=path.name)

    # ------------------------------------------------------------------
    # Alerts and watchdog
    # ------------------------------------------------------------------

    def api_alerts(self, pipeline_id: str | None = Query(None, description="Only alerts of this pipeline"),
                   state: str | None = Query(None, pattern="^(open|acknowledged)$", description="open or acknowledged"),
                   since: str | None = Query(None, description="Only alerts fired at or after this ISO 8601 time")) -> Any:
        """List the alerts raised by the conditions of pipelines, most recently fired first.

        While an alert is open, the same condition raising again increments its `occurrences`.
        """
        alerts = self.alerts.list(pipeline_id, state, since)
        return {"code": 200, "total": len(alerts), "alerts": alerts}

    def api_acknowledge_alert(self, alert_id: str = Query(..., description="Id of the alert")) -> Any:
        """Acknowledge (close) an alert. When its condition raises again, a new alert is created."""
        try:
            return {"code": 200, **self.alerts.acknowledge(alert_id)}
        except NotFound as e:
            return _error(404, str(e))

    def api_watchdog(self) -> Any:
        """Show the watchdog: whether it is enabled and runs in this process, and the next time each schedule
        trigger fires."""
        return {"code": 200, **self.watchdog.status(self.store.list())}

    # ------------------------------------------------------------------
    # Command line
    # ------------------------------------------------------------------

    def cli_run(self, args: Any, **kwargs: Any) -> Any:
        """Run the pipeline definition given by ``--pipeline_config``, or the stored pipeline it names
        (``{"pipeline_id": ...}``). The watchdog does not run on the command line."""
        config = self.cli_config(args, "pipeline_config")
        if "pipeline_id" in config and "nodes" not in config:
            stored = self.store.get(config["pipeline_id"])
            result = self.run_spec(spec_of(stored), stored.id, stored.version, {"type": "manual"})
        else:
            result = self.run_spec(PipelineSpec.model_validate(config))
        logger.info(json.dumps({k: result.get(k) for k in ("state", "error", "alerts", "time")}, default=str))
        for node_id, node in (result.get("nodes") or {}).items():
            logger.info(f"  {node_id}: {node['state']}" + (f" ({node.get('error') or node.get('reason')})"
                                                            if node['state'] in ("failed", "skipped") else ""))
        return result


def _public_run(run: Dict[str, Any]) -> Dict[str, Any]:
    return {k: v for k, v in run.items() if k != "pipeline_id"}
