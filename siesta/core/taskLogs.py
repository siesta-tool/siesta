"""
Task-aware logging.

Modules log with the standard ``logging`` module. ``configure`` makes those logs task-aware:

- Every log record carries the pid of the task running in the thread that created it (``task``,
  or ``None``) and its first 8 characters (``task_label``, or ``"-"``). The console format shows
  the label, so that the lines of concurrent tasks can be told apart.
- The records of each task are also appended to its log, ``<task_dir>/<pid>.log``: one JSON
  object per line, with ``time``, ``level``, ``logger``, ``message`` and, for errors,
  ``exception``. The log is served by ``/tasks/logs`` and deleted with the task. It is capped at
  ``MAX_LOG_BYTES``.

A thread belongs to a task if the task manager runs the task in it, or if it is bound to the task
(``siesta.core.taskManager.bound_to``), as are the worker threads of a pipeline run. Records of
other threads, such as those of streaming queries, which outlive the request that started them,
only go to the console. Spark's own (JVM) logs are not included.
"""
import json
import logging
import threading
from datetime import datetime, timezone

from siesta.core.taskManager import current_task, get_task_manager

CONSOLE_FORMAT = "%(asctime)s %(levelname)s [%(task_label)s] %(name)s: %(message)s"
MAX_LOG_BYTES = 5 * 1024 * 1024

_configured = False


def configure(level: int = logging.INFO) -> None:
    """Make logging task-aware; see the module documentation. Further calls do nothing."""
    global _configured
    if _configured:
        return
    _configured = True
    make_record = logging.getLogRecordFactory()

    def task_record(*args, **kwargs) -> logging.LogRecord:
        record = make_record(*args, **kwargs)
        task = current_task()
        record.task = task.pid if task else None
        record.task_label = task.pid[:8] if task else "-"
        return record

    logging.setLogRecordFactory(task_record)
    logging.basicConfig(level=level, format=CONSOLE_FORMAT)
    root = logging.getLogger()
    if not any(isinstance(handler, TaskLogHandler) for handler in root.handlers):
        root.addHandler(TaskLogHandler())


class TaskLogHandler(logging.Handler):
    """Appends the records of each task to the task's log."""

    def __init__(self, max_bytes: int = MAX_LOG_BYTES):
        super().__init__()
        self.max_bytes = max_bytes
        self._write_lock = threading.Lock()
        self._truncated: set[str] = set()  # Tasks whose log is full. A task runs in one process.

    def emit(self, record: logging.LogRecord) -> None:
        pid = getattr(record, "task", None)
        if pid is None:
            return
        try:
            entry = {
                "time": datetime.fromtimestamp(record.created, timezone.utc).isoformat(),
                "level": record.levelname,
                "logger": record.name,
                "message": record.getMessage(),
            }
            if record.exc_info:
                entry["exception"] = logging.Formatter().formatException(record.exc_info)
            line = json.dumps(entry, default=str) + "\n"
            path = get_task_manager().log_path(pid)
            with self._write_lock:
                if pid in self._truncated:
                    return
                with open(path, "a") as f:
                    if f.tell() + len(line) > self.max_bytes:  # Say once that the log ends here.
                        self._truncated.add(pid)
                        entry = {**entry, "level": "WARNING", "logger": __name__,
                                 "message": f"The log of this task is truncated at {self.max_bytes} bytes."}
                        entry.pop("exception", None)
                        line = json.dumps(entry) + "\n"
                    f.write(line)
        except Exception:
            self.handleError(record)
