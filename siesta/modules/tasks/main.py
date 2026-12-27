"""
Tasks module: inspection, retrieval and cancellation of tasks through the API and the command
line.
"""
import argparse
import json
import logging
from typing import Any

from fastapi import Query
from fastapi.responses import FileResponse, JSONResponse

from siesta.api.contract import TaskCancelResponse, TaskListResponse, TaskResponse, TaskState
from siesta.core.interfaces import SiestaModule
from siesta.core.taskManager import ACTIVE_STATES, get_task_manager

logger = logging.getLogger(__name__)


class Tasks(SiestaModule):
    """Inspection and control of the tasks that execute the requests of other modules."""

    name = "tasks"
    version = "1.0.0"
    route_prefix = "tasks"
    cli_as_task = False
    needs_spark = False

    def startup(self):
        logger.info("Tasks startup complete.")

    def register_routes(self) -> SiestaModule.ApiRoutes | None:
        return {
            "list": ("GET", self.api_list, {"task": False, "response": TaskListResponse}),
            "inspect": ("GET", self.api_inspect, {"task": False, "response": TaskResponse,
                                                  "errors": {404: "There is no such task"}}),
            "retrieve": ("GET", self.api_retrieve, {"task": False, "errors": {
                202: "The task is queued or running", 404: "There is no such task",
                409: "The task was cancelled or interrupted and has no result",
                410: "The result of the task was deleted",
            }}),
            "cancel": ("POST", self.api_cancel, {"task": False, "response": TaskCancelResponse, "errors": {
                404: "There is no such task", 409: "The task has finished, or runs in another Siesta process",
            }}),
        }

    # ------------------------------------------------------------------
    # API endpoints
    # ------------------------------------------------------------------

    def api_list(
        self,
        state: TaskState | None = Query(None, description="Only tasks in this state"),
    ) -> Any:
        """List all tasks, newest first, with their endpoint, parameters and state.

        A task is one request to any other endpoint, or one command-line run. Its pid is in the
        `X-Siesta-PID` header of the response. The most recent finished tasks are kept, also
        when Siesta is restarted (`task_history` in the system configuration, default 200).

        **States:** `queued` (waiting for other tasks), `running`, `completed`, `failed`,
        `cancelled`, and `interrupted` (Siesta was stopped before the task had finished).

        **Query params:**
        - `state` *(str, optional)* - only list tasks in this state.
        """
        tasks = [_public(record) for record in get_task_manager().list(state)]
        return {"code": 200, "total": len(tasks), "tasks": tasks}

    def api_inspect(self, pid: str = Query(..., description="Process id of the task")) -> Any:
        """Show the state of one task, its request, its timestamps and its error, if it failed.

        **Query params:**
        - `pid` *(str)* - process id of the task. **Required.**
        """
        record = get_task_manager().get(pid)
        if record is None:
            return _unknown(pid)
        return {"code": 200, **_public(record)}

    async def api_retrieve(
        self,
        pid: str = Query(..., description="Process id of the task"),
        wait: bool = Query(False, description="Wait until the task has finished"),
    ) -> Any:
        """Return the response of a task, exactly as its own request would have received it.

        Can be called any number of times. Answers with HTTP status 202 while the task is
        queued or running, and 409 if it was cancelled or interrupted.

        **Query params:**
        - `pid` *(str)* - process id of the task. **Required.**
        - `wait` *(bool, default: `false`)* - keep the request open until the task has finished.
        """
        manager = get_task_manager()
        record = manager.get(pid)
        if record is not None and wait:
            record = await manager.wait(pid)
        return _unknown(pid) if record is None else manager.response(record)

    def api_cancel(self, pid: str = Query(..., description="Process id of the task")) -> Any:
        """Ask a queued or running task to stop.

        Spark jobs are stopped at once, other work at the next Spark job. Indexing undoes the batch
        it was working on. A task that still manages to finish is listed as `completed`.

        **Query params:**
        - `pid` *(str)* - process id of the task. **Required.**
        """
        manager = get_task_manager()
        if manager.cancel(pid):
            return {"code": 200, "message": f"Cancellation of task {pid} requested.", "pid": pid}
        record = manager.get(pid)
        if record is None:
            return _unknown(pid)
        if record["state"] in ACTIVE_STATES:
            message = f"Task {pid} runs in another Siesta process. Stop that process to end it."
        else:
            message = f"Task {pid} is already {record['state']}."
        return JSONResponse({"code": 409, "message": message}, status_code=409)

    # ------------------------------------------------------------------
    # Command-line interface
    # ------------------------------------------------------------------

    def cli_run(self, args: Any, **kwargs: Any) -> Any:
        """List tasks, or inspect or retrieve the result of a single task."""
        parser = argparse.ArgumentParser(description="Siesta Tasks module")
        action = parser.add_mutually_exclusive_group(required=True)
        action.add_argument("--list", action="store_true", help="List all tasks")
        action.add_argument("--inspect", metavar="PID", help="Show one task")
        action.add_argument("--retrieve", metavar="PID", help="Print the result of a task, or the path of its result file")
        parsed_args, _ = parser.parse_known_args(args)

        manager = get_task_manager()
        if parsed_args.list:
            for record in manager.list():
                print(record["pid"], record["submitted_at"], f"{record['state']:<11}", record["endpoint"],
                      json.dumps(record["params"]))
            return

        pid = parsed_args.inspect or parsed_args.retrieve
        record = manager.get(pid)
        if record is None:
            print(f"There is no task {pid}.")
        elif parsed_args.inspect:
            print(json.dumps(_public(record), indent=2))
        else:
            response = manager.response(record)
            if not isinstance(response, FileResponse):
                print(json.loads(response.body)["message"])
            elif response.media_type == "application/json":
                with open(response.path) as f:
                    print(f.read())
            else:
                print(response.path)


def _public(record: dict) -> dict:
    """Return a task record without internal details (owning process and result location)."""
    result = record["result"]
    return {
        **{key: value for key, value in record.items() if key not in ("process", "result")},
        "media_type": result["media_type"] if result else None,
    }


def _unknown(pid: str) -> JSONResponse:
    """Return the 404 response for an unknown task."""
    return JSONResponse({"code": 404, "message": f"There is no task {pid}."}, status_code=404)
