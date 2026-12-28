"""
Tests for siesta.core.systemManager and the system module.

These tests do not require Spark. The system manager is started without Spark, so changes to
Spark or storage settings still drain the tasks, but no component is recreated.
"""
import json
import threading
import time

import pytest
from fastapi.testclient import TestClient
from pydantic import BaseModel

import siesta.core.config as Config
import siesta.core.fileManager as FileManager
import siesta.core.systemManager as SystemManager
import siesta.core.taskManager as TaskManager
from siesta.api.router import create_app
from siesta.core.interfaces import SiestaModule
from siesta.core.systemManager import MASK, ConfigError
from siesta.modules.system.main import TOKEN_HEADER, System


@pytest.fixture(autouse=True)
def isolated(monkeypatch):
    """Restore the process-wide configuration, file manager and system manager after each test."""
    for module, name in [(Config, "_config"), (FileManager, "_files"), (TaskManager, "_manager"),
                         (SystemManager, "_system")]:
        monkeypatch.setattr(module, name, getattr(module, name))
    for key in ("SPARK_DRIVER_MEMORY", "SIESTA_ADMIN_TOKEN", "SIESTA_OVERRIDES", "SPARK_MASTER"):
        monkeypatch.delenv(key, raising=False)


@pytest.fixture
def start(tmp_path):
    def start(**base):
        system = SystemManager.SystemManager({"output_dir": str(tmp_path / "out"), **base})
        SystemManager.set_system_manager(system)
        system.startup(with_spark=False)
        return system
    return start


def _until(condition, timeout=10):
    deadline = time.time() + timeout
    while not condition():
        assert time.time() < deadline, "timed out"
        time.sleep(0.02)


def _blocking_task(system, name="blocking"):
    gate = threading.Event()
    pid = system.tasks.submit(name, lambda: (gate.wait(30), TaskManager.check_cancelled(), {"code": 200})[2], {})
    _until(lambda: system.tasks.get(pid)["state"] == "running")
    return pid, gate


def _state(system, pid):
    return system.tasks.get(pid)["state"]


def test_layers(start, tmp_path, monkeypatch):
    monkeypatch.setenv("SPARK_DRIVER_MEMORY", "3g")
    system = start()
    assert (system.config()["spark_driver_memory"], system.source("spark_driver_memory")) == ("3g", "env")

    system = start(spark_driver_memory="5g")
    assert (system.config()["spark_driver_memory"], system.source("spark_driver_memory")) == ("5g", "base")

    system.update({"spark_driver_memory": "6g"})
    system = start(spark_driver_memory="5g")  # as after a restart
    assert (system.config()["spark_driver_memory"], system.source("spark_driver_memory")) == ("6g", "override")
    assert Config.get_system_config()["spark_driver_memory"] == "6g"
    assert system.source("task_history") == "default"
    assert json.loads((tmp_path / "out" / "system" / "overrides.json").read_text()) == {"spark_driver_memory": "6g"}

    system.reset()
    assert system.config()["spark_driver_memory"] == "5g"
    assert json.loads((tmp_path / "out" / "system" / "overrides.json").read_text()) == {}


def test_unknown_keys_of_old_files_are_kept(start):
    assert start(**{"App Name": "Siesta Framework"}).config()["App Name"] == "Siesta Framework"


def test_invalid_overrides_file_is_ignored(start, tmp_path):
    path = tmp_path / "out" / "system" / "overrides.json"
    path.parent.mkdir(parents=True)
    path.write_text(json.dumps({"max_concurrent_tasks": "many"}))
    assert start().config()["max_concurrent_tasks"] == 16


def test_secrets_are_masked(start):
    system = start(s3_secret_key="very-secret")
    assert system.config()["s3_secret_key"] == MASK
    assert system.config(masked=False)["s3_secret_key"] == "very-secret"
    assert {s["key"]: s["value"] for s in system.schema()}["s3_secret_key"] == MASK
    # The output of config() can be submitted back unchanged, including masked secrets.
    assert system.update(system.config())["changed"] == []
    assert system.config(masked=False)["s3_secret_key"] == "very-secret"


def test_invalid_and_locked_changes(start):
    system = start(locked_keys=["storage_type"])
    with pytest.raises(ConfigError) as e:
        system.update({"max_concurrent_tasks": 0})
    assert e.value.status == 422
    for key in ("storage_type", "locked_keys", "overrides_path"):
        with pytest.raises(ConfigError) as e:
            system.update({key: "x"})
        assert e.value.status == 403
    assert system.overrides == {}


def test_schema(start):
    settings = {s["key"]: s for s in start(locked_keys=["s3_endpoint"]).schema()}
    assert settings["spark_executor_memory"]["apply"] == "spark"
    assert settings["max_concurrent_tasks"]["apply"] == "live"
    assert settings["max_concurrent_tasks"]["schema"]["type"] == "integer"
    assert settings["spark_driver_memory"]["env"] == "SPARK_DRIVER_MEMORY"
    assert settings["s3_endpoint"]["locked"] and not settings["s3_region"]["locked"]


def test_process_settings_wait_for_a_restart(start):
    system = start()
    result = system.update({"api": {"host": "127.0.0.1", "port": 9000}})
    assert result["pending_restart"] == ["api"] == system.status()["pending_restart"]
    system.reset(["api"])
    assert system.pending_restart() == []


def test_live_settings(start):
    system = start(max_concurrent_tasks=1, task_history=5)
    first, gate = _blocking_task(system, "first")
    second = system.tasks.submit("second", lambda: {"code": 200}, {})
    time.sleep(0.3)
    assert _state(system, second) == "queued"

    result = system.update({"max_concurrent_tasks": 2})
    assert result["restarted"] == [] and result["changed"] == ["max_concurrent_tasks"]
    _until(lambda: _state(system, second) == "completed")
    gate.set()
    _until(lambda: _state(system, first) == "completed")

    system.update({"task_history": 1})
    assert [r["pid"] for r in system.tasks.list()] == [second]


def test_module_defaults(start):
    class Request(BaseModel):
        log_name: str = "example_log"
        support_threshold: float = 0.0
        storage_namespace: str = "siesta"

    class Mining(SiestaModule):
        pass

    start(module_defaults={"*": {"storage_namespace": "prod", "unrelated": 1},
                           "miner": {"support_threshold": 0.3}})   # A former module name, moved to "mining".
    assert Mining().merge_config(Request, Request()) == {
        "log_name": "example_log", "support_threshold": 0.3, "storage_namespace": "prod"}
    assert Mining().merge_config(Request, Request(support_threshold=0.0))["support_threshold"] == 0.0
    assert Mining().merge_config(Request, {"log_name": "x"})["support_threshold"] == 0.3


class TestDrain:

    def test_waits_for_running_tasks(self, start):
        system = start()
        running, gate = _blocking_task(system)
        results = []
        change = threading.Thread(target=lambda: results.append(system.update({"s3_region": "eu-west-1"})))
        change.start()
        _until(lambda: system.tasks._slots.held)
        later = system.tasks.submit("later", lambda: {"code": 200}, {})
        time.sleep(0.3)
        assert (_state(system, later), results) == ("queued", [])

        gate.set()
        change.join(10)
        assert results[0]["changed"] == ["s3_region"] and results[0]["cancelled"] == []
        _until(lambda: _state(system, later) == "completed")
        assert _state(system, running) == "completed"
        assert not system.tasks._slots.held

    def test_gives_up_after_the_timeout(self, start):
        system = start()
        running, gate = _blocking_task(system)
        with pytest.raises(ConfigError) as e:
            system.update({"s3_region": "eu-west-1"}, timeout=0.2)
        assert (e.value.status, e.value.details) == (409, [running])
        assert system.config()["s3_region"] == "us-east-1" and system.overrides == {}
        assert not system.tasks._slots.held
        after = system.tasks.submit("next", lambda: 1, {})
        _until(lambda: _state(system, after) == "completed")
        gate.set()

    def test_force_cancels_running_tasks(self, start):
        system = start()
        running, gate = _blocking_task(system)
        threading.Timer(0.3, gate.set).start()  # The task observes the cancellation once it resumes.
        result = system.update({"s3_region": "eu-west-1"}, force=True)
        assert result["cancelled"] == [running]
        assert _state(system, running) == "cancelled"

    def test_restart(self, start):
        system = start()
        assert system.restart("storage") == {"restarted": [], "cancelled": []}
        with pytest.raises(ConfigError):
            system.restart("everything")


class TestApi:

    @pytest.fixture
    def client(self, start):
        def client(**base):
            start(**base)
            return TestClient(create_app({}, {"system": System().register_routes()}))
        return client

    def test_read_and_change(self, client):
        api = client()
        assert api.get("/system/config").json()["config"]["s3_secret_key"] == MASK
        assert api.put("/system/update", json={"max_concurrent_tasks": 4}).json()["changed"] == ["max_concurrent_tasks"]
        assert api.get("/system/status").json()["tasks"]["max_concurrent"] == 4
        assert api.put("/system/update", json={"max_concurrent_tasks": -1}).status_code == 422
        assert api.delete("/system/reset", params={"keys": ["max_concurrent_tasks"]}).json()["changed"] == ["max_concurrent_tasks"]
        assert api.post("/system/restart", params={"component": "storage"}).status_code == 200
        settings = api.get("/system/schema").json()["settings"]
        assert {"key", "apply", "source", "locked"} <= settings[0].keys()

    def test_admin_token(self, client):
        api = client(admin_token="letmein")
        assert api.get("/system/config").json()["config"]["admin_token"] == MASK
        assert api.put("/system/update", json={"task_history": 5}).status_code == 401
        assert api.put("/system/update", json={"task_history": 5}, headers={TOKEN_HEADER: "wrong"}).status_code == 401
        assert api.put("/system/update", json={"task_history": 5}, headers={TOKEN_HEADER: "letmein"}).status_code == 200
