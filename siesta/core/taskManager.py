"""
Asynchronous execution of requests as tasks.

A task runs independently of the HTTP connection or terminal session that submitted it. Each
task is identified by a pid. Its record (``<pid>.json``), its stored response (``<pid>.result``)
and its log (``<pid>.log``, see ``siesta.core.taskLogs``) are kept in ``task_dir``, where they
are also accessible to other Siesta processes and to subsequent runs.

The number of concurrently running tasks is bounded. Further tasks remain queued until a slot
becomes available. Execution can be paused, for example while the system manager recreates the
Spark session.
"""
import asyncio
import fcntl
import inspect
import json
import logging
import os
import signal
import threading
import uuid
from concurrent.futures import Future
from contextlib import contextmanager
from pathlib import Path
from datetime import datetime, timezone
from typing import Any, Callable, Dict, Iterator

from fastapi import HTTPException
from fastapi.encoders import jsonable_encoder
from fastapi.responses import FileResponse, JSONResponse, Response
from pydantic import BaseModel
from starlette.concurrency import run_in_threadpool

import siesta.core.sparkManager as SparkManager
from siesta.core.fileManager import FileManager

logger = logging.getLogger(__name__)

ACTIVE_STATES = ("queued", "running")
STATES = ACTIVE_STATES + ("completed", "failed", "cancelled", "interrupted")

_POLL_SECONDS = 0.5
_JOB_GROUP_PROPERTY = "spark.jobGroup.id"


class TaskCancelled(Exception):
    """Raised within a task when its cancellation has been requested."""


class Task:
    """An unfinished task of the current process.

    Attributes:
        cancel_requested: Whether cancellation has been requested.
        started: Whether the task has acquired a slot and begun execution.
        done: A future that is resolved when the task terminates.
        record: The persisted task record.
    """

    def __init__(self, endpoint: str, params: Dict[str, Any], process: str):
        self.cancel_requested = False
        self.started = False
        self.done: Future = Future()
        # Mark the future as running so that waiters cannot cancel it.
        self.done.set_running_or_notify_cancel()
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
    """Submits, executes, records and cancels tasks.

    Records of tasks from all processes sharing ``task_dir`` are visible through ``list`` and
    ``get``; only tasks of the current process can be cancelled.
    """

    def __init__(self, config: Dict[str, Any], files: FileManager | None = None):
        self.files = files or FileManager.from_config(config)
        self.dir = self.files.task_dir
        self.history = int(config.get("task_history", 200))
        self._slots = _Slots(int(config.get("max_concurrent_tasks", 16)))
        self._live: Dict[str, Task] = {}
        self._lock = threading.RLock()
        self._hold_process_lock()
        self._clean_up_after_dead_processes()

    # ------------------------------------------------------------------
    # Execution
    # ------------------------------------------------------------------

    def submit(self, endpoint: str, func: Callable[[], Any], params: Dict[str, Any]) -> str:
        """Run a function as a background task.

        Args:
            endpoint: The name of the endpoint, stored in the task record.
            func: The function to run. It may return an awaitable.
            params: The request parameters, stored in the task record.

        Returns:
            The pid of the task.
        """
        task = self._register(endpoint, params)

        def run():
            _current.task = task
            try:
                with waiting_for(self._slots):
                    self._execute(task, func)
            except TaskCancelled:  # Cancelled while waiting for a slot.
                self._finish(task, "cancelled")

        threading.Thread(target=run, name=f"task-{task.pid}", daemon=True).start()
        return task.pid

    def run_inline(self, endpoint: str, func: Callable[[], Any], params: Dict[str, Any]) -> Any:
        """Run a function in the calling thread and record it as a task.

        Used by the command-line interface. Concurrency limits do not apply.

        Returns:
            The return value of ``func``. Exceptions raised by ``func`` are propagated.
        """
        # PySpark's SIGINT handler issues a call over the gateway connection it has just
        # interrupted, which masks the KeyboardInterrupt with an unrelated error. The default
        # handler is restored; Spark terminates with the process in any case.
        signal.signal(signal.SIGINT, signal.default_int_handler)
        task = self._register(endpoint, params)
        logger.info(f"Running as task {task.pid}.")
        _current.task = task
        try:
            return self._execute(task, func, reraise=True)
        finally:
            _current.task = None

    def _register(self, endpoint: str, params: Dict[str, Any]) -> Task:
        """Create a task, track it as live and persist its initial record."""
        task = Task(endpoint, params, self._process)
        with self._lock:
            self._live[task.pid] = task
            self._save(task.record)
        return task

    def _execute(self, task: Task, func: Callable[[], Any], reraise: bool = False) -> Any:
        """Run a task and record its outcome.

        Spark jobs started by the task are assigned to a job group named after its pid, so that
        they can be cancelled with it. A result whose ``code`` is 400 or above is recorded as a
        failure. The task's scratch files are removed when it terminates.

        Args:
            task: The task to run.
            func: The function that implements it.
            reraise: Whether to propagate exceptions raised by ``func``.
        """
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
            elif task.cancel_requested:  # The endpoint converted the cancellation into an error response.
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
                release_spark_memory()  # The function may not have released its cached data.
            self.files.remove_scratch(task.pid)

    def _finish(self, task: Task, state: str, **fields) -> None:
        """Record the final state of a task, stop tracking it and evict old records."""
        try:
            with self._lock:
                self._update(task, state=state, finished_at=_now(), **fields)
                del self._live[task.pid]
            self._evict()
        finally:
            if not task.done.done():
                task.done.set_result(None)

    def _store_result(self, pid: str, result: Any) -> Dict[str, Any]:
        """Persist the HTTP response corresponding to a task result.

        File responses are referenced in place; other results are serialised to
        ``<pid>.result``.

        Returns:
            The path, media type, file name and status code needed to serve the response.
        """
        if isinstance(result, FileResponse):
            return {"path": os.path.abspath(result.path), "media_type": result.media_type,
                    "filename": result.filename, "status_code": result.status_code}
        if not isinstance(result, Response):
            # A returned error body ({"code": 4xx/5xx, ...}) is served with that status when retrieved.
            code = result.get("code") if isinstance(result, dict) else None
            status = code if isinstance(code, int) and 400 <= code < 600 else 200
            result = JSONResponse(jsonable_encoder(result), status_code=status)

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
        """Return whether a task other than the current one is executing in this process."""
        task = current_task()
        return any(other.started and other is not task for other in self._live.values())

    # ------------------------------------------------------------------
    # Runtime settings and execution control
    # ------------------------------------------------------------------

    def set_max_concurrent(self, limit: int) -> None:
        """Change the maximum number of concurrently running tasks.

        Running tasks are not affected. Queued tasks start once fewer than ``limit`` tasks are
        running.
        """
        self._slots.resize(int(limit))

    def set_history(self, history: int) -> None:
        """Change the number of finished task records retained, evicting any excess immediately."""
        self.history = int(history)
        self._evict()

    def pause(self) -> None:
        """Prevent further tasks from starting. They remain queued until ``resume`` is called."""
        self._slots.hold()

    def resume(self) -> None:
        """Allow queued tasks to start again after ``pause``."""
        self._slots.let_go()

    def wait_idle(self, timeout: float | None = None) -> bool:
        """Wait until no task of this process is running.

        Returns:
            ``True`` if the process became idle, ``False`` if the timeout expired first.
        """
        return self._slots.wait_idle(timeout)

    def running(self) -> list[str]:
        """Return the pids of the tasks of this process that are currently executing."""
        with self._lock:
            return [pid for pid, task in self._live.items() if task.started]

    def counts(self) -> Dict[str, int]:
        """Return the number of task records in each state, across all processes."""
        counts = dict.fromkeys(STATES, 0)
        for record in self.list():
            counts[record["state"]] += 1
        return counts

    # ------------------------------------------------------------------
    # Task records
    # ------------------------------------------------------------------

    def list(self, state: str | None = None) -> list[Dict[str, Any]]:
        """Return the records of all tasks, most recently submitted first.

        Args:
            state: If given, only records in this state are returned.
        """
        records = [self.get(path.stem) for path in self.dir.glob("*.json")]
        return sorted(
            (r for r in records if r is not None and state in (None, r["state"])),
            key=lambda r: r["submitted_at"], reverse=True,
        )

    def get(self, pid: str) -> Dict[str, Any] | None:
        """Return the record of a task, or ``None`` if it does not exist.

        An unfinished task whose owning process has terminated is marked as ``interrupted``.
        """
        with self._lock:
            if pid in self._live:
                return dict(self._live[pid].record)
        record = self._load(pid)
        if record and record["state"] in ACTIVE_STATES and not self._is_alive(record["process"]):
            record = self._load(pid)  # Re-read: the task may have finished just before its process ended.
            if record and record["state"] in ACTIVE_STATES:
                record["state"] = "interrupted"
                self._save(record)
        return record

    def cancel(self, pid: str) -> bool:
        """Request the cancellation of a task.

        Returns:
            ``False`` if the pid does not identify an unfinished task of this process.
        """
        with self._lock:
            task = self._live.get(pid)
            if task is None:
                return False
            task.cancel_requested = True
            self._update(task, cancel_requested=True)
        if SparkManager.spark_session is not None:
            # Unlike the PySpark API, this also cancels jobs the group submits afterwards.
            SparkManager.spark_session.sparkContext._jsc.sc().cancelJobGroupAndFutureJobs(pid)
        return True

    async def wait(self, pid: str) -> Dict[str, Any] | None:
        """Wait until a task has terminated and return its record.

        Tasks of other processes are polled through their records.
        """
        task = self._live.get(pid)
        if task is not None:
            await asyncio.shield(asyncio.wrap_future(task.done))
        while True:
            record = await run_in_threadpool(self.get, pid)
            if record is None or record["state"] not in ACTIVE_STATES:
                return record
            await asyncio.sleep(1)  # Task of another process: poll its record.

    def response(self, record: Dict[str, Any]) -> Response:
        """Build the HTTP response for a task record.

        Returns:
            The stored response of a finished task; 202 if the task is still active; 409 if it
            produced no result; or 410 if its result file has been deleted.
        """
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
    # Persistence
    # ------------------------------------------------------------------

    def _update(self, task: Task, **fields) -> None:
        """Update the record of a live task and persist it."""
        task.record.update(fields)
        self._save(task.record)

    def _save(self, record: Dict[str, Any]) -> None:
        # Written to a temporary file and renamed, so that readers never observe a partial record.
        tmp = self.dir / f"{record['pid']}.{uuid.uuid4().hex}.tmp"
        tmp.write_text(json.dumps(record, indent=2))
        os.replace(tmp, self.dir / f"{record['pid']}.json")

    def _load(self, pid: str) -> Dict[str, Any] | None:
        if not pid.isalnum():  # Pids originate from requests; reject any that could form a path.
            return None
        try:
            return json.loads((self.dir / f"{pid}.json").read_text())
        except FileNotFoundError:
            return None

    def log_path(self, pid: str) -> Path:
        """The log file of a task: one JSON object per line (see ``siesta.core.taskLogs``)."""
        return self.dir / f"{pid}.log"

    def read_log(self, pid: str, since: int = 0, limit: int = 1000) -> Dict[str, Any] | None:
        """Read the log of a task from line ``since`` on.

        Args:
            pid: The task.
            since: The number of lines already read.
            limit: The most lines to return.

        Returns:
            ``{"pid", "state", "lines", "next", "more"}``, where ``next`` is the ``since`` of the
            following read and ``more`` tells whether further lines were left out because of
            ``limit``; or ``None`` if there is no such task.
        """
        record = self.get(pid)
        if record is None:
            return None
        lines: list[Dict[str, Any]] = []
        position, more = 0, False
        try:
            with open(self.log_path(pid)) as f:
                for line in f:
                    if not line.endswith("\n"):
                        break  # A line being written.
                    if position >= since:
                        if len(lines) == limit:
                            more = True
                            break
                        lines.append(json.loads(line))
                    position += 1
        except FileNotFoundError:
            pass
        return {"pid": pid, "state": record["state"], "lines": lines, "next": since + len(lines), "more": more}

    def _evict(self) -> None:
        """Delete the oldest finished tasks beyond ``history``, with their results and files."""
        finished = [r for r in self.list() if r["state"] not in ACTIVE_STATES]
        for record in finished[self.history:]:
            (self.dir / f"{record['pid']}.json").unlink(missing_ok=True)
            (self.dir / f"{record['pid']}.result").unlink(missing_ok=True)
            self.log_path(record["pid"]).unlink(missing_ok=True)
            self.files.remove_task(record["pid"])

    # Each process holds an exclusive lock on its own lock file for its entire lifetime. The
    # operating system releases the lock however the process terminates, which allows other
    # processes to detect that its unfinished tasks were interrupted.

    def _hold_process_lock(self) -> None:
        self._process = uuid.uuid4().hex
        path = self.dir / f"{self._process}.lock"
        tmp = path.with_suffix(".tmp")
        self._process_lock = open(tmp, "w")
        fcntl.flock(self._process_lock, fcntl.LOCK_EX)
        os.rename(tmp, path)  # Published only once locked, so it is never observed unlocked.

    def _is_alive(self, process: str) -> bool:
        """Return whether the process with the given id still holds its lock."""
        try:
            with open(self.dir / f"{process}.lock") as f:
                fcntl.flock(f, fcntl.LOCK_SH | fcntl.LOCK_NB)
                return False
        except FileNotFoundError:
            return False
        except BlockingIOError:
            return True

    def _clean_up_after_dead_processes(self) -> None:
        """Mark the unfinished tasks of terminated processes and remove their lock files."""
        self.list()  # Reading the records marks orphaned tasks as interrupted.
        for path in self.dir.glob("*.lock"):
            if not self._is_alive(path.stem):
                path.unlink(missing_ok=True)


class _Slots:
    """A counting semaphore with an adjustable limit and a hold state.

    While held, no slot can be acquired, regardless of availability. The interface of
    ``acquire`` and ``release`` matches ``threading.Semaphore``.
    """

    def __init__(self, limit: int):
        self._condition = threading.Condition()
        self.limit = limit
        self.in_use = 0
        self.held = False

    def _free(self) -> bool:
        return not self.held and self.in_use < self.limit

    def acquire(self, blocking: bool = True, timeout: float | None = None) -> bool:
        with self._condition:
            if not self._condition.wait_for(self._free, timeout if blocking else 0):
                return False
            self.in_use += 1
            return True

    def release(self) -> None:
        with self._condition:
            self.in_use -= 1
            self._condition.notify_all()

    def resize(self, limit: int) -> None:
        with self._condition:
            self.limit = limit
            self._condition.notify_all()

    def hold(self) -> None:
        with self._condition:
            self.held = True

    def let_go(self) -> None:
        with self._condition:
            self.held = False
            self._condition.notify_all()

    def wait_idle(self, timeout: float | None = None) -> bool:
        with self._condition:
            return self._condition.wait_for(lambda: self.in_use == 0, timeout)


# ----------------------------------------------------------------------
# Utilities for code executed within a task. Outside a task, they have no effect.
# ----------------------------------------------------------------------

_current = threading.local()
_log_locks: Dict[tuple[str, str], threading.RLock] = {}


def current_task() -> Task | None:
    """Return the task executing in the current thread, or ``None``."""
    return getattr(_current, "task", None)


@contextmanager
def bound_to(task: Task | None) -> Iterator[None]:
    """Execute the block as part of ``task``, typically in a worker thread started by the task.

    Within the block, ``current_task`` returns ``task``, so that ``check_cancelled`` and
    ``waiting_for`` behave as in the task's own thread. Spark jobs are assigned to the task's job
    group if the thread is a ``pyspark.InheritableThread`` started from the task's thread, or if
    the job group is set explicitly.
    """
    previous = current_task()
    _current.task = task
    try:
        yield
    finally:
        _current.task = previous


def check_cancelled() -> None:
    """Raise ``TaskCancelled`` if cancellation of the current task has been requested.

    Spark jobs of a cancelled task are interrupted by Spark; this check is needed only at points
    where the task executes Python code.
    """
    task = current_task()
    if task is not None and task.cancel_requested:
        raise TaskCancelled(f"Task {task.pid} was cancelled.")


@contextmanager
def uncancellable() -> Iterator[None]:
    """Exempt the Spark jobs started within the block from task cancellation.

    Used for operations that must not be interrupted halfway, such as writes to stored tables.
    """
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
    """Acquire a lock, allowing the current task to be cancelled while it waits.

    While waiting, the task is recorded as ``queued``; its previous state is restored once the
    lock is acquired.
    """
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
    """Return a lock that serialises modifications of the stored tables of a log.

    Usage: ``with log_lock(namespace, log_name): ...``
    """
    return waiting_for(_log_locks.setdefault((storage_namespace, log_name), threading.RLock()))


def release_spark_memory() -> None:
    """Release all cached Spark data, unless another task or a streaming query is running.

    The Spark cache is shared across tasks. If data cached by a running task were evicted while
    that task updates the underlying tables, it would be recomputed from the updated tables and
    yield inconsistent results.
    """
    if SparkManager.spark_session is None:
        return
    if _manager is None:
        SparkManager.cleanup()
        return
    with _manager._lock:  # Prevents a task from starting between the check and the cleanup.
        if not _manager.other_tasks_running() and not SparkManager.spark_session.streams.active:
            SparkManager.cleanup()


# ----------------------------------------------------------------------
# Setup and helpers
# ----------------------------------------------------------------------

_manager: TaskManager | None = None


def startup(config: Dict[str, Any], files: FileManager | None = None) -> TaskManager:
    """Create and install the process-wide task manager."""
    global _manager
    _manager = TaskManager(config, files)
    return _manager


def get_task_manager() -> TaskManager:
    """Return the process-wide task manager.

    Raises:
        RuntimeError: If the task manager has not been started.
    """
    if _manager is None:
        raise RuntimeError("TaskManager not initialized. Call startup() first.")
    return _manager


def describe_params(params: Dict[str, Any]) -> Dict[str, Any]:
    """Convert request parameters into a JSON-serialisable form for the task record.

    Uploaded files are represented by their file names.
    """
    def describe(value: Any) -> Any:
        if isinstance(value, BaseModel):
            return value.model_dump(mode="json")
        if hasattr(value, "filename"):  # UploadFile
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
    """Return the HTTP status and message to report for an exception raised by a task."""
    if isinstance(error, HTTPException):
        return error.status_code, str(error.detail)
    lines = []
    for line in str(error).splitlines():
        if line.startswith("\tat "):  # Omit the Java stack trace of errors raised through Py4J.
            break
        lines.append(line)
    return 500, "\n".join(lines).strip() or type(error).__name__

