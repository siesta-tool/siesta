"""
Tests for siesta.core.fileManager and for the removal of task files by the task manager.

These tests do not require Spark.
"""
import json

import pandas as pd
import pytest

import siesta.core.taskManager as TaskManager
from siesta.core.fileManager import FileManager, safe_name


@pytest.fixture
def manager(tmp_path, monkeypatch):
    files = FileManager(tmp_path / "out")
    manager = TaskManager.TaskManager({"task_history": 2}, files)
    monkeypatch.setattr(TaskManager, "_manager", manager)
    return manager


def _wait(manager, pid):
    import time
    deadline = time.time() + 10
    while manager.get(pid)["state"] in TaskManager.ACTIVE_STATES:
        assert time.time() < deadline
        time.sleep(0.02)
    return manager.get(pid)


@pytest.mark.parametrize("name, expected", [
    ("output/example_log", "example_log"),
    ("../../etc/passwd", "passwd"),
    ("/abs/path/my log.csv", "my_log.csv"),
    ("..", "result"),
    ("", "result"),
    (None, "result"),
])
def test_names_stay_inside(name, expected):
    assert safe_name(name) == expected


def test_folders(tmp_path):
    files = FileManager(tmp_path / "out")
    assert files.task_dir == (tmp_path / "out" / "tasks").absolute()
    assert files.output_path("x/../../y", ".csv") == files.results_dir / "untracked" / "y.csv"
    with pytest.raises(ValueError):
        files.task_folder("../escape")


def test_task_dir_of_old_configurations(tmp_path):
    files = FileManager.from_config({"task_dir": str(tmp_path / "records")})
    assert (files.root, files.task_dir) == (tmp_path, tmp_path / "records")


def test_writers(tmp_path):
    files = FileManager(tmp_path)
    rows = [{"a": 1, "b": "x"}, {"a": 2, "c": True}]
    assert files.read_csv(files.write_csv(rows, "rows")) == [
        {"a": "1", "b": "x", "c": ""}, {"a": "2", "b": "", "c": "True"}]
    assert files.write_csv([], "empty").read_text() == ""
    assert files.read_csv(files.write_csv(pd.DataFrame({"n": [1, 2]}), "pandas")) == [{"n": "1"}, {"n": "2"}]
    assert json.loads(files.write_json({"k": [1]}, "data").read_text()) == {"k": [1]}
    assert files.write_text("<p>", "page", ".html").suffix == ".html"
    assert files.copy_in(tmp_path / "missing", "copy", ".txt") is None
    exported = files.export(files.write_text("x", "e", ".txt"), str(tmp_path / "export" / "result"))
    assert exported.parent == tmp_path / "export" and exported.name.startswith("result_") and exported.suffix == ".txt"
    log = files.log_path("/var/log/ttq.csv")
    assert log == files.logs_dir / "ttq.csv"
    files.append_csv(log, ["a"], [1])
    files.append_csv(log, ["a"], [2])
    assert log.read_text().split() == ["a", "1", "2"]
    assert files.file_response(files.output_path("rows", ".csv")).media_type == "text/csv"


def test_task_files_are_kept_with_the_task(manager):
    files = manager.files
    scratch = []

    def work():
        scratch.append(files.temp_path(".tmp"))
        scratch[0].write_text("temporary")
        return files.file_response(files.write_csv([{"a": 1}], "output/my_result"))

    pid = manager.submit("work", work, {})
    record = _wait(manager, pid)
    assert record["state"] == "completed"
    assert record["result"]["path"] == str(files.results_dir / pid / "my_result.csv")
    assert not scratch[0].exists()  # deleted when the task ended

    # The folder is removed when the task record is evicted, i.e. once task_history (2) newer
    # tasks have finished.
    for _ in range(2):
        _wait(manager, manager.submit("other", lambda: {"code": 200}, {}))
    assert manager.get(pid) is None
    assert not (files.results_dir / pid).exists()
