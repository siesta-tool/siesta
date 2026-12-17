"""
Runs requests as tasks that do not depend on the connection, or the terminal, they came from.

Each task has a pid. Its record (<pid>.json) and its result (<pid>.result) are kept in the
`task_dir` folder, so that other Siesta processes, and later runs, can read them too.
"""
import asyncio
import fcntl
import inspect
import json
import logging
import os
import signal
import tempfile
import threading
import uuid
from concurrent.futures import Future
from contextlib import contextmanager
from datetime import datetime, timezone
from pathlib import Path
from typing import Any, Callable, Dict, Iterator

from fastapi import HTTPException
from fastapi.encoders import jsonable_encoder
from fastapi.responses import FileResponse, JSONResponse, Response
from pydantic import BaseModel
from starlette.concurrency import run_in_threadpool

import siesta.core.sparkManager as SparkManager

logger = logging.getLogger(__name__)

ACTIVE_STATES = ("queued", "running")
STATES = ACTIVE_STATES + ("completed", "failed", "cancelled", "interrupted")

_POLL_SECONDS = 0.5
_JOB_GROUP_PROPERTY = "spark.jobGroup.id"


class TaskCancelled(Exception):
    """Raised inside a task that was asked to stop."""


class Task:
    """A task of this process that has not finished yet."""

    def __init__(self, endpoint: str, params: Dict[str, Any], process: str):
        self.cancel_requested = False
        self.started = False
        self.done: Future = Future()
        self.done.set_running_or_notify_cancel()  # whoever waits for it cannot cancel it
        self.record: Dict[str, Any] = {
            "pid": uuid.uuid4().hex,
            "endpoint": endpoint,
            "params": params,
            "state": "queued",
            "submitted_at": _now(),
            "started_at": None,
            "finished_at": None,
            "cancel_requested": False,
            "error": None,
            "result": None,
            "process": process,
        }

    @property
    def pid(self) -> str:
        return self.record["pid"]


class TaskManager:

    def __init__(self, config: Dict[str, Any]):
        self.dir = _writable_dir(config.get("task_dir", "output/tasks"))
        self.history = int(config.get("task_history", 200))
        self._slots = threading.Semaphore(int(config.get("max_concurrent_tasks", 16)))
        self._live: Dict[str, Task] = {}
        self._lock = threading.RLock()
        self._hold_process_lock()
        self._clean_up_after_dead_processes()

    # ------------------------------------------------------------------
    # Running tasks
    # ------------------------------------------------------------------

    def submit(self, endpoint: str, func: Callable[[], Any], params: Dict[str, Any]) -> str:
        """Run func in the background and return the pid of its task."""
        task = self._register(endpoint, params)

        def run():
            _current.task = task
            try:
                with waiting_for(self._slots):
                    self._execute(task, func)
            except TaskCancelled:  # while it was still waiting for a slot
                self._finish(task, "cancelled")

        threading.Thread(target=run, name=f"task-{task.pid}", daemon=True).start()
        return task.pid

    def run_inline(self, endpoint: str, func: Callable[[], Any], params: Dict[str, Any]) -> Any:
        """Run func in the main thread, recorded as a task; returns and raises what func does."""
        # PySpark's handler for Ctrl+C calls Spark on the connection that it has just interrupted,
        # which raises some other error. Spark ends with this process anyway.
        signal.signal(signal.SIGINT, signal.default_int_handler)
        task = self._register(endpoint, params)
        logger.info(f"Running as task {task.pid}.")
        _current.task = task
        try:
            return self._execute(task, func, reraise=True)
        finally:
            _current.task = None

    def _register(self, endpoint: str, params: Dict[str, Any]) -> Task:
        task = Task(endpoint, params, self._process)
        with self._lock:
            self._live[task.pid] = task
            self._save(task.record)
        return task

    def _execute(self, task: Task, func: Callable[[], Any], reraise: bool = False) -> Any:
        with self._lock:
            task.started = True
            self._update(task, state="running", started_at=_now())
        try:
            check_cancelled()
            if SparkManager.spark_session is not None:
                SparkManager.spark_session.sparkContext.setJobGroup(
                    task.pid, task.record["endpoint"], interruptOnCancel=True
                )
            result = func()
            if inspect.isawaitable(result):
                result = asyncio.run(_await(result))
            stored = self._store_result(task.pid, result)
            code = result.get("code") if isinstance(result, dict) else None
            if not (isinstance(code, int) and code >= 400):
                self._finish(task, "completed", result=stored)
            elif task.cancel_requested:  # the endpoint turned the cancellation into an error response
                self._finish(task, "cancelled")
            else:
                self._finish(task, "failed", result=stored, error=str(result.get("message") or result.get("error")))
            return result
        except BaseException as e:
            if task.cancel_requested:
                logger.info(f"Task {task.pid} ({task.record['endpoint']}) was cancelled.")
                self._finish(task, "cancelled")
            elif isinstance(e, KeyboardInterrupt):
                self._finish(task, "interrupted")
            else:
                if not reraise:
                    logger.exception(f"Task {task.pid} ({task.record['endpoint']}) failed.")
                status, message = _describe_error(e)
                error_body = JSONResponse({"code": status, "message": message}, status_code=status)
                self._finish(task, "failed", result=self._store_result(task.pid, error_body), error=message)
            if reraise:
                raise
        finally:
            if task.record["state"] != "completed" and not reraise:
                release_spark_memory()  # func did not get to release what it had cached

    def _finish(self, task: Task, state: str, **fields) -> None:
        try:
            with self._lock:
                self._update(task, state=state, finished_at=_now(), **fields)
                del self._live[task.pid]
            self._evict()
        finally:
            if not task.done.done():
                task.done.set_result(None)

    def _store_result(self, pid: str, result: Any) -> Dict[str, Any]:
        """Keep the response that belongs to a result on disk; returns where and what it is."""
        if isinstance(result, FileResponse):
            return {"path": os.path.abspath(result.path), "media_type": result.media_type,
                    "filename": result.filename, "status_code": result.status_code}
        if not isinstance(result, Response):
            result = JSONResponse(jsonable_encoder(result))

        path = self.dir / f"{pid}.result"
        with open(path, "wb") as f:
            if hasattr(result, "body_iterator"):
                async def drain():
                    async for chunk in result.body_iterator:
                        f.write(chunk.encode(result.charset) if isinstance(chunk, str) else chunk)
                asyncio.run(drain())
            else:
                f.write(result.body)
        return {"path": str(path), "media_type": result.media_type, "filename": None,
                "status_code": result.status_code}

    def other_tasks_running(self) -> bool:
        task = current_task()
        return any(other.started and other is not task for other in self._live.values())

    # ------------------------------------------------------------------
    # Managing tasks
    # ------------------------------------------------------------------

    def list(self, state: str | None = None) -> list[Dict[str, Any]]:
        """Records of all tasks, newest first."""
        records = [self.get(path.stem) for path in self.dir.glob("*.json")]
        return sorted(
            (r for r in records if r is not None and state in (None, r["state"])),
            key=lambda r: r["submitted_at"], reverse=True,
        )

    def get(self, pid: str) -> Dict[str, Any] | None:
        """Record of a task, None if there is no such task."""
        with self._lock:
            if pid in self._live:
                return dict(self._live[pid].record)
        record = self._load(pid)
        if record and record["state"] in ACTIVE_STATES and not self._is_alive(record["process"]):
            record = self._load(pid)  # it may have finished just before its process ended
            if record and record["state"] in ACTIVE_STATES:
                record["state"] = "interrupted"
                self._save(record)
        return record

    def cancel(self, pid: str) -> bool:
        """Ask a task to stop. Returns False if it is not an unfinished task of this process."""
        with self._lock:
            task = self._live.get(pid)
            if task is None:
                return False
            task.cancel_requested = True
            self._update(task, cancel_requested=True)
        if SparkManager.spark_session is not None:
            # Also refuses the jobs that the task has yet to start; PySpark does not offer this
            SparkManager.spark_session.sparkContext._jsc.sc().cancelJobGroupAndFutureJobs(pid)
        return True

    async def wait(self, pid: str) -> Dict[str, Any] | None:
        """Wait until a task has finished and return its record."""
        task = self._live.get(pid)
        if task is not None:
            await asyncio.shield(asyncio.wrap_future(task.done))
        while True:
            record = await run_in_threadpool(self.get, pid)
            if record is None or record["state"] not in ACTIVE_STATES:
                return record
            await asyncio.sleep(1)  # a task of another process

    def response(self, record: Dict[str, Any]) -> Response:
        """The response of a finished task, or one that says why there is none."""
        pid, state, result = record["pid"], record["state"], record["result"]
        if state in ACTIVE_STATES:
            return _message(202, f"Task {pid} is {state}.")
        if result is None:
            return _message(409, f"Task {pid} was {state}.")
        if not os.path.isfile(result["path"]):
            return _message(410, f"The result file of task {pid} was deleted.")
        return FileResponse(result["path"], status_code=result["status_code"],
                            media_type=result["media_type"], filename=result["filename"])

    # ------------------------------------------------------------------
    # Records on disk
    # ------------------------------------------------------------------

    def _update(self, task: Task, **fields) -> None:
        task.record.update(fields)
        self._save(task.record)

    def _save(self, record: Dict[str, Any]) -> None:
        # Replaced in one go, so that nobody reads half a record
        tmp = self.dir / f"{record['pid']}.{uuid.uuid4().hex}.tmp"
        tmp.write_text(json.dumps(record, indent=2))
        os.replace(tmp, self.dir / f"{record['pid']}.json")

    def _load(self, pid: str) -> Dict[str, Any] | None:
        if not pid.isalnum():  # pids come from requests: never leave the folder
            return None
        try:
            return json.loads((self.dir / f"{pid}.json").read_text())
        except FileNotFoundError:
            return None

    def _evict(self) -> None:
        finished = [r for r in self.list() if r["state"] not in ACTIVE_STATES]
        for record in finished[self.history:]:
            (self.dir / f"{record['pid']}.json").unlink(missing_ok=True)
            (self.dir / f"{record['pid']}.result").unlink(missing_ok=True)

    # A process holds a lock on its own file for as long as it lives. However it ends, the
    # system releases the lock, which tells others that its unfinished tasks were interrupted.

    def _hold_process_lock(self) -> None:
        self._process = uuid.uuid4().hex
        path = self.dir / f"{self._process}.lock"
        tmp = path.with_suffix(".tmp")
        self._process_lock = open(tmp, "w")
        fcntl.flock(self._process_lock, fcntl.LOCK_EX)
        os.rename(tmp, path)  # only visible once it is locked

    def _is_alive(self, process: str) -> bool:
        try:
            with open(self.dir / f"{process}.lock") as f:
                fcntl.flock(f, fcntl.LOCK_SH | fcntl.LOCK_NB)
                return False
        except FileNotFoundError:
            return False
        except BlockingIOError:
            return True

    def _clean_up_after_dead_processes(self) -> None:
        self.list()  # marks their unfinished tasks
        for path in self.dir.glob("*.lock"):
            if not self._is_alive(path.stem):
                path.unlink(missing_ok=True)


# ----------------------------------------------------------------------
# For code that runs inside a task. Outside of one, these have no effect.
# ----------------------------------------------------------------------

_current = threading.local()
_log_locks: Dict[tuple[str, str], threading.RLock] = {}


def current_task() -> Task | None:
    return getattr(_current, "task", None)


def check_cancelled() -> None:
    """Stop here if the current task was cancelled. Spark jobs stop by themselves."""
    task = current_task()
    if task is not None and task.cancel_requested:
        raise TaskCancelled(f"Task {task.pid} was cancelled.")


@contextmanager
def uncancellable() -> Iterator[None]:
    """Spark jobs inside this block finish even if the current task is cancelled."""
    if current_task() is None or SparkManager.spark_session is None:
        yield
        return
    spark_context = SparkManager.spark_session.sparkContext
    group = spark_context.getLocalProperty(_JOB_GROUP_PROPERTY)
    spark_context.setLocalProperty(_JOB_GROUP_PROPERTY, None)
    try:
        yield
    finally:
        spark_context.setLocalProperty(_JOB_GROUP_PROPERTY, group)


@contextmanager
def waiting_for(lock: Any) -> Iterator[None]:
    """Like `with lock`, but a task can be cancelled while it waits, and is shown as queued."""
    if not lock.acquire(blocking=False):
        task, manager = current_task(), _manager
        if task is None or manager is None:
            lock.acquire()
        else:
            state = task.record["state"]
            manager._update(task, state="queued")
            while not lock.acquire(timeout=_POLL_SECONDS):
                check_cancelled()
            manager._update(task, state=state)
    try:
        yield
    finally:
        lock.release()


def log_lock(storage_namespace: str, log_name: str):
    """Held while the stored tables of a log are changed: `with log_lock(namespace, log): ...`"""
    return waiting_for(_log_locks.setdefault((storage_namespace, log_name), threading.RLock()))


def release_spark_memory() -> None:
    """
    Release all cached data, unless another task or a stream is running.

    Spark's cache is shared. Data that a task loses while it is updating tables would be
    computed again from the updated tables, which gives a different result.
    """
    if SparkManager.spark_session is None:
        return
    if _manager is None:
        SparkManager.cleanup()
        return
    with _manager._lock:  # no task starts in the meantime
        if not _manager.other_tasks_running() and not SparkManager.spark_session.streams.active:
            SparkManager.cleanup()


# ----------------------------------------------------------------------
# Setup and helpers
# ----------------------------------------------------------------------

_manager: TaskManager | None = None


def startup(config: Dict[str, Any]) -> TaskManager:
    global _manager
    _manager = TaskManager(config)
    return _manager


def get_task_manager() -> TaskManager:
    if _manager is None:
        raise RuntimeError("TaskManager not initialized. Call startup() first.")
    return _manager


def describe_params(params: Dict[str, Any]) -> Dict[str, Any]:
    """Request parameters in a form that can be stored; uploaded files are reduced to their names."""
    def describe(value: Any) -> Any:
        if isinstance(value, BaseModel):
            return value.model_dump(mode="json")
        if hasattr(value, "filename"):  # an UploadFile
            return value.filename
        if isinstance(value, (list, tuple)):
            return [describe(v) for v in value]
        if value is None or isinstance(value, (str, int, float, bool, dict)):
            return jsonable_encoder(value)
        return str(value)

    return {name: describe(value) for name, value in params.items()}


def _now() -> str:
    return datetime.now(timezone.utc).isoformat(timespec="microseconds")


async def _await(awaitable: Any) -> Any:
    return await awaitable


def _message(code: int, message: str) -> JSONResponse:
    return JSONResponse({"code": code, "message": message}, status_code=code)


def _describe_error(error: BaseException) -> tuple[int, str]:
    if isinstance(error, HTTPException):
        return error.status_code, str(error.detail)
    lines = []
    for line in str(error).splitlines():
        if line.startswith("\tat "):  # the rest is the stack trace of a Java error
            break
        lines.append(line)
    return 500, "\n".join(lines).strip() or type(error).__name__


def _writable_dir(configured: str) -> Path:
    path = Path(configured).absolute()
    try:
        path.mkdir(parents=True, exist_ok=True)
        with tempfile.TemporaryFile(dir=path):
            return path
    except OSError as e:
        fallback = Path(tempfile.mkdtemp(prefix="siesta_tasks_"))
        logger.warning(f"Cannot write to task_dir '{path}' ({e}). Tasks are kept in {fallback}, "
                       "where the next run of Siesta will not find them.")
        return fallback
