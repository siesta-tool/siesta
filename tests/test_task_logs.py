"""Tests for task-aware logging (siesta.core.taskLogs) and the task logs (/tasks/logs)."""
import logging
import threading

import pytest
from fastapi.testclient import TestClient

import siesta.core.taskLogs as taskLogs
import siesta.core.taskManager as TaskManager
from siesta.api.router import create_app
from siesta.modules.tasks.main import Tasks

logger = logging.getLogger("siesta.test.tasklogs")


@pytest.fixture
def manager(tmp_path, monkeypatch):
    """A task manager in tmp_path, with task-aware logging.

    Logging is configured once per process; if the application was started earlier in the test
    session, it is configured already. Otherwise it is configured here and undone at teardown.
    """
    monkeypatch.setattr(TaskManager, "_manager", None)
    manager = TaskManager.startup({"task_dir": str(tmp_path / "tasks"), "task_history": 2})
    if taskLogs._configured:
        yield manager
        return
    factory, root = logging.getLogRecordFactory(), logging.getLogger()
    handlers, level = list(root.handlers), root.level
    taskLogs.configure()
    yield manager
    logging.setLogRecordFactory(factory)
    root.handlers[:] = handlers
    root.setLevel(level)
    taskLogs._configured = False


def run(manager, func):
    """Run a function as a task and return its pid."""
    pid = manager.submit("TEST", func, {})
    record = manager.get(pid)
    while record["state"] in TaskManager.ACTIVE_STATES:
        threading.Event().wait(0.02)
        record = manager.get(pid)
    return pid


def test_a_task_logs_to_its_own_log(manager):
    def work():
        logger.info("first")
        logger.warning("second %s", 2)
        raise ValueError("broken")

    other = run(manager, lambda: logger.info("of another task"))
    pid = run(manager, work)
    logger.info("outside any task")

    log = manager.read_log(pid)
    assert log["state"] == "failed"
    assert [(l["level"], l["logger"], l["message"]) for l in log["lines"][:2]] == [
        ("INFO", "siesta.test.tasklogs", "first"), ("WARNING", "siesta.test.tasklogs", "second 2")]
    failure = log["lines"][-1]
    assert failure["level"] == "ERROR" and "ValueError: broken" in failure["exception"]
    assert all("another" not in l["message"] and "outside" not in l["message"] for l in log["lines"])
    assert [l["message"] for l in manager.read_log(other)["lines"]] == ["of another task"]


def test_reading_in_parts(manager):
    pid = run(manager, lambda: [logger.info(f"line {i}") for i in range(5)])
    first = manager.read_log(pid, limit=2)
    assert [l["message"] for l in first["lines"]] == ["line 0", "line 1"] and first["more"] and first["next"] == 2
    rest = manager.read_log(pid, since=first["next"], limit=100)
    assert [l["message"] for l in rest["lines"]][:3] == ["line 2", "line 3", "line 4"] and not rest["more"]
    assert manager.read_log(pid, since=rest["next"])["lines"] == []
    assert manager.read_log("nosuchtask") is None


def test_threads_bound_to_a_task_log_to_it(manager):
    def work():
        task = TaskManager.current_task()

        def bound():
            with TaskManager.bound_to(task):
                logger.info("from a bound worker")

        workers = [threading.Thread(target=bound), threading.Thread(target=lambda: logger.info("from an unbound one"))]
        for worker in workers:
            worker.start()
        for worker in workers:
            worker.join()

    pid = run(manager, work)
    assert [l["message"] for l in manager.read_log(pid)["lines"]] == ["from a bound worker"]


def test_configuring_again_adds_no_handler(manager):
    factory = logging.getLogRecordFactory()
    taskLogs._configured = False
    try:
        taskLogs.configure()
    finally:
        logging.setLogRecordFactory(factory)  # Undo the second wrapping of the factory.
        taskLogs._configured = True
    assert sum(isinstance(h, taskLogs.TaskLogHandler) for h in logging.getLogger().handlers) == 1
    pid = run(manager, lambda: logger.info("once"))
    assert [l["message"] for l in manager.read_log(pid)["lines"]] == ["once"]


def test_records_carry_the_task(manager):
    seen = []

    class Collect(logging.Handler):
        def emit(self, record):
            seen.append((record.task, record.task_label))

    handler = Collect()
    logger.addHandler(handler)
    try:
        logger.info("outside")
        pid = run(manager, lambda: logger.info("inside"))
    finally:
        logger.removeHandler(handler)
    assert seen == [(None, "-"), (pid, pid[:8])]


def test_the_log_is_capped(manager, monkeypatch):
    handler = next(h for h in logging.getLogger().handlers if isinstance(h, taskLogs.TaskLogHandler))
    monkeypatch.setattr(handler, "max_bytes", 600)
    pid = run(manager, lambda: [logger.info("x" * 100) for _ in range(20)])
    lines = manager.read_log(pid)["lines"]
    assert 2 <= len(lines) <= 6
    assert "truncated" in lines[-1]["message"] and sum("truncated" in l["message"] for l in lines) == 1
    assert manager.log_path(pid).stat().st_size <= 600 + 200


def test_the_log_is_deleted_with_the_task(manager):
    first = run(manager, lambda: logger.info("old"))
    assert manager.log_path(first).exists()
    for _ in range(2):  # task_history is 2.
        run(manager, lambda: logger.info("new"))
    assert not manager.log_path(first).exists() and manager.get(first) is None


def test_endpoint_and_command_line(manager, capsys):
    pid = run(manager, lambda: logger.info("hello"))
    client = TestClient(create_app({}, {"tasks": Tasks().register_routes()}))
    body = client.get("/tasks/logs", params={"pid": pid}).json()
    assert body["code"] == 200 and body["state"] == "completed" and body["lines"][0]["message"] == "hello"
    assert client.get("/tasks/logs", params={"pid": pid, "since": body["next"]}).json()["lines"] == []
    assert client.get("/tasks/logs", params={"pid": "nosuchtask"}).status_code == 404
    Tasks().cli_run(["--logs", pid])
    assert "INFO     siesta.test.tasklogs: hello" in capsys.readouterr().out
