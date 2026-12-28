"""
Execution of a pipeline run.

A run is one task (see ``siesta.core.taskManager``): it is cancelled with ``/tasks/cancel`` and
counts as one task against ``max_concurrent_tasks``. Within the task, a node starts as soon as all
its predecessors have terminated, on up to ``min(max_parallel, pipeline_max_parallel_nodes)``
worker threads, so that independent branches run concurrently. The workers inherit the task's
Spark job group, so that cancelling the task cancels their Spark jobs.

A node is skipped if a required input is not available (its producer failed, was skipped, or did
not produce that output, as a condition that did not fire), or if a binding yields no value and the
node's ``on_empty_binding`` is ``skip``. A node that fails fails the run if its ``on_error`` is
``fail_run`` (the nodes not yet started are then skipped); with ``continue`` only the nodes that
depend on it are skipped.

The progress of the run is written to ``pipeline_run.json`` in the result folder of the task after
every change, and served by ``GET /pipelines/run_status``. Every output of every node is stored in
the same folder. The state of the conditions is committed only if the run succeeds.
"""
import copy
import logging
import queue
import threading
import time
from typing import Any, Dict, List

from pydantic import ValidationError

from siesta.core import events
from siesta.core.taskManager import TaskCancelled, bound_to, check_cancelled, current_task
from siesta.modules.pipelines.artifacts import json_safe
from siesta.modules.pipelines.bindings import EmptyBinding, resolve
from siesta.modules.pipelines.operators import REGISTRY, NodeContext
from siesta.modules.pipelines.spec import PipelineSpec
from siesta.modules.pipelines.store import _write_json, now
from siesta.modules.pipelines.validator import dependencies, validate

logger = logging.getLogger(__name__)

TERMINAL = ("completed", "failed", "skipped", "cancelled")
RUN_RECORD = "pipeline_run"


def _thread(target, *args) -> threading.Thread:
    """A worker thread that inherits the Spark job group of the calling thread, if Spark runs."""
    from pyspark import SparkContext
    if SparkContext._active_spark_context is not None:
        from pyspark import InheritableThread
        return InheritableThread(target, args=args, daemon=True)
    return threading.Thread(target=target, args=args, daemon=True)


class PipelineRun:
    """One run of a pipeline definition.

    Args:
        spec: The definition; a copy is used, so that later changes do not affect the run.
        files: The file manager.
        states: The state store (``siesta.modules.pipelines.store.StateStore``).
        alerts: The alert store.
        pipeline_id: The id of the stored pipeline; ``None`` for a definition that is not stored,
            whose conditions then have no state between runs.
        version: The version of the stored pipeline.
        trigger: What started the run, e.g. ``{"type": "manual"}``.
        max_parallel_nodes: The system-wide bound on concurrently running nodes.
    """

    def __init__(self, spec: PipelineSpec, *, files: Any, states: Any, alerts: Any, pipeline_id: str | None = None,
                 version: int | None = None, trigger: Dict[str, Any] | None = None, max_parallel_nodes: int = 4):
        self.spec = spec.model_copy(deep=True)
        self.files, self.states, self.alerts = files, states, alerts
        self.pipeline_id, self.version = pipeline_id, version
        self.trigger = trigger or {"type": "manual"}
        self.max_workers = max(1, min(self.spec.max_parallel, max_parallel_nodes))
        self._lock = threading.Lock()
        self.raised: List[Dict[str, Any]] = []

    # ------------------------------------------------------------------
    # Run
    # ------------------------------------------------------------------

    def execute(self) -> Dict[str, Any]:
        """Run the pipeline in the current task and return the response body.

        Raises:
            TaskCancelled: If the task was cancelled.
        """
        started = time.time()
        report = validate(self.spec, self.pipeline_id)
        if not report.valid:
            return {"code": 400, "message": f"Invalid pipeline: {report.summary()}", "details": report.as_dict()}

        task = current_task()
        self.task = task
        self.pid = task.pid if task is not None else None
        self.nodes = {n.id: n for n in self.spec.nodes}
        self.order = [n.id for n in self.spec.nodes]
        self.edges = report.edges
        self.preds = dependencies(self.order, self.edges)
        self.state = self.states.get(self.pipeline_id)
        self.outputs: Dict[str, Dict[str, Any]] = {}
        self.contexts: Dict[str, NodeContext] = {}
        self.record = {
            "pipeline_id": self.pipeline_id, "version": self.version, "name": self.spec.name, "pid": self.pid,
            "trigger": self.trigger, "state": "running", "started_at": now(), "finished_at": None,
            "plan": report.plan, "warnings": [w.as_dict() for w in report.warnings],
            "nodes": {n.id: {"operator": n.operator, "label": n.label, "state": "pending"} for n in self.spec.nodes},
            "alerts": [], "outputs": [], "error": None, "time": None,
        }
        self._save()

        failure = self._schedule()
        cancelled = task is not None and task.cancel_requested
        state = "cancelled" if cancelled else "failed" if failure else "completed"
        if state == "completed":
            self._commit_state()
        self.record.update(state=state, finished_at=now(), time=time.time() - started, error=failure,
                           alerts=[a["alert_id"] for a in self.raised])
        self._save()
        events.publish("pipeline.finished", {"pipeline_id": self.pipeline_id, "pid": self.pid, "state": state,
                                             "alerted": bool(self.raised)})
        if cancelled:
            raise TaskCancelled(f"Task {self.pid} was cancelled.")
        body = {"code": 200 if state == "completed" else 500, **self.record}
        if failure:
            body["message"] = failure
        return body

    def _schedule(self) -> str | None:
        """Run the nodes in dependency order. Returns the error that failed the run, if any."""
        done: queue.Queue = queue.Queue()
        pending = list(self.order)
        running = 0
        failure: str | None = None
        while pending or running:
            stop = failure is not None or (self.task is not None and self.task.cancel_requested)
            progressed = True
            while progressed and not stop:
                progressed = False
                for node_id in list(pending):
                    if running >= self.max_workers:
                        break
                    if not all(self._node(p)["state"] in TERMINAL for p in self.preds[node_id]):
                        continue
                    pending.remove(node_id)
                    progressed = True
                    ctx = self._prepare(node_id)
                    if ctx is None:
                        failure = failure or self._failure_of(node_id)
                        continue
                    self._set(node_id, state="running", started_at=now())
                    _thread(self._work, node_id, ctx, done).start()
                    running += 1
                stop = failure is not None
            if stop:
                for node_id in pending:
                    self._set(node_id, state="skipped", reason="the run was stopped" if failure is None
                              else "the run failed before the node started")
                pending = []
            if not running:
                break
            try:
                node_id, outputs, error = done.get(timeout=0.5)
            except queue.Empty:
                continue
            running -= 1
            self._finish(node_id, outputs, error)
            failure = failure or self._failure_of(node_id)
        return failure

    def _failure_of(self, node_id: str) -> str | None:
        node = self._node(node_id)
        if node["state"] == "failed" and self.nodes[node_id].on_error == "fail_run":
            return f"Node '{node_id}' failed: {node.get('error')}"
        return None

    # ------------------------------------------------------------------
    # Nodes
    # ------------------------------------------------------------------

    def _prepare(self, node_id: str) -> NodeContext | None:
        """Gather the inputs and bindings of a node. Returns ``None`` if it is skipped or fails."""
        spec = self.nodes[node_id]
        operator = REGISTRY[spec.operator]
        inputs: Dict[str, Any] = {}
        sources: Dict[str, List[str]] = {}
        for port in operator.inputs:
            artifacts, origins = [], []
            for edge in self.edges:
                if edge.kind == "data" and edge.target.node == node_id and edge.target.port == port.name:
                    artifact = self.outputs.get(edge.source.node, {}).get(edge.source.port)
                    if artifact is not None:
                        artifacts.append(artifact)
                        origins.append(f"{edge.source.node}.{edge.source.port}")
            if port.multiple:
                if artifacts:
                    inputs[port.name], sources[port.name] = artifacts, origins
            elif artifacts:
                inputs[port.name], sources[port.name] = artifacts[0], origins
            if port.required and not artifacts:
                self._set(node_id, state="skipped", reason=f"input '{port.name}' is not available")
                return None

        params = copy.deepcopy(spec.params)
        extras: Dict[str, Any] = {}
        bound: Dict[str, Any] = {}
        for edge in self.edges:
            if edge.kind != "binding" or edge.target.node != node_id:
                continue
            artifact = self.outputs.get(edge.source.node, {}).get(edge.source.port)
            try:
                if artifact is None:
                    raise EmptyBinding(f"'{edge.source.node}.{edge.source.port}' is not available")
                value = resolve(edge.bind, artifact)
            except EmptyBinding as e:
                if spec.on_empty_binding == "skip":
                    self._set(node_id, state="skipped", reason=f"binding of '{edge.target.param}' is empty: {e}")
                    return None
                continue
            except ValueError as e:
                self._set(node_id, state="failed", finished_at=now(), error=f"binding of '{edge.target.param}': {e}")
                return None
            operator.apply_binding(params, extras, edge.target.param, edge.bind.as_, value)
            bound[edge.target.param] = _preview(value)
        try:
            params = operator.Params.model_validate(params).model_dump(mode="json")
        except ValidationError as e:
            self._set(node_id, state="failed", finished_at=now(), error=f"invalid parameters: {e}", bindings=bound)
            return None

        def raise_alert(**fields: Any) -> Dict[str, Any]:
            alert = self.alerts.raise_alert(pipeline_id=self.pipeline_id, pipeline_name=self.spec.name, pid=self.pid,
                                            node_id=node_id, **fields)
            with self._lock:
                self.raised.append(alert)
            return alert

        ctx = NodeContext(node_id=node_id, params=params, inputs=inputs, sources=sources, extras=extras,
                          pipeline={"id": self.pipeline_id, "name": self.spec.name, "pid": self.pid},
                          state=copy.deepcopy(self.state["nodes"].get(node_id, {})), raise_alert=raise_alert)
        if bound:
            self._set(node_id, bindings=bound)
        self.contexts[node_id] = ctx
        return ctx

    def _work(self, node_id: str, ctx: NodeContext, done: queue.Queue) -> None:
        """Run a node in a worker thread and report its outputs or error."""
        with bound_to(self.task):
            try:
                check_cancelled()
                operator = REGISTRY[self.nodes[node_id].operator]()
                outputs = {port: artifact for port, artifact in (operator.run(ctx) or {}).items() if artifact is not None}
                files = {port: artifact.persist(self.files, f"{node_id}.{port}") for port, artifact in outputs.items()}
                done.put((node_id, (outputs, files), None))
            except BaseException as e:  # Reported to the scheduling thread.
                if self._cancelled(e):
                    logger.info(f"Pipeline node '{node_id}' cancelled.")
                elif not isinstance(e, ValueError):
                    logger.exception(f"Pipeline node '{node_id}' failed.")
                done.put((node_id, None, e))

    def _finish(self, node_id: str, outputs: Any, error: BaseException | None) -> None:
        ctx = self.contexts[node_id]
        fields: Dict[str, Any] = {"finished_at": now(), "summary": json_safe(ctx.summary)}
        started = self._node(node_id).get("started_at")
        if error is not None:
            self._set(node_id, state="cancelled" if self._cancelled(error) else "failed", error=_message(error), **fields)
        else:
            artifacts, files = outputs
            self.outputs[node_id] = artifacts
            self._set(node_id, state="completed", outputs={p: json_safe(a.summary()) for p, a in artifacts.items()},
                      files={p: f for p, f in files.items() if f}, **fields)
            self.record["outputs"].extend(ctx.result_files)
        if started:
            self._node(node_id)["duration"] = _seconds_between(started, fields["finished_at"])
        self._save()

    def _cancelled(self, error: BaseException) -> bool:
        """Whether a node failed because its run was cancelled (Spark then fails the node's job)."""
        return isinstance(error, TaskCancelled) or (self.task is not None and self.task.cancel_requested)

    def _commit_state(self) -> None:
        updates = {node_id: ctx.new_state for node_id, ctx in self.contexts.items()
                   if ctx.new_state and self._node(node_id)["state"] == "completed"}
        if self.pipeline_id and updates:
            self.states.update(self.pipeline_id, "nodes", json_safe(updates))

    # ------------------------------------------------------------------
    # Run record
    # ------------------------------------------------------------------

    def _node(self, node_id: str) -> Dict[str, Any]:
        return self.record["nodes"][node_id]

    def _set(self, node_id: str, **fields: Any) -> None:
        self._node(node_id).update(fields)
        self._save()

    def _save(self) -> None:
        if self.pid is None:
            return
        _write_json(self.files.output_path(RUN_RECORD, ".json"), json_safe(self.record))


def _preview(value: Any, limit: int = 20) -> Any:
    if isinstance(value, list) and len(value) > limit:
        return [*value[:limit], f"... ({len(value)} values)"]
    return json_safe(value)


def _message(error: BaseException) -> str:
    from siesta.core.taskManager import _describe_error
    return _describe_error(error)[1]


def _seconds_between(start: str, end: str) -> float:
    from datetime import datetime
    return (datetime.fromisoformat(end) - datetime.fromisoformat(start)).total_seconds()
