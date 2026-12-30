"""The MCP server (github.com/siesta-tool/siesta-mcp) against the real API: router, task manager
and tasks module.

Stand-in query and manager modules replace the ones that need Spark, so these tests check the
task protocol between the two (``Prefer: respond-async``, ``/tasks/logs``, ``/tasks/retrieve``,
``/tasks/cancel``) as Siesta actually implements it. Skipped unless siesta-mcp is installed
(``pip install siesta-mcp``); CI runs them against its latest release.
"""
import socket
import threading
import time

import pytest

pytest.importorskip("siesta_mcp")

import anyio  # noqa: E402
import uvicorn  # noqa: E402
from fastapi import Body  # noqa: E402
from mcp import Client  # noqa: E402

import siesta.core.taskManager as TaskManager  # noqa: E402
from siesta.api.router import create_app  # noqa: E402
from siesta.core.interfaces import SiestaModule  # noqa: E402
from siesta.modules.tasks.main import Tasks  # noqa: E402
from siesta_mcp.server import build_server  # noqa: E402
from siesta_mcp.settings import Settings  # noqa: E402


class StandInQuerying(SiestaModule):
    """Answers detection requests; requests for the log 'slow' wait until the gate opens."""
    name = "querying"

    def __init__(self):
        self.gate = threading.Event()

    def register_routes(self):
        return {"detection": ("POST", self.detection)}

    def detection(self, config: dict = Body(...)):
        if config["log_name"] == "missing":
            return {"code": 400, "message": "Log 'missing' does not exist in storage. Run indexing first."}
        if config["log_name"] == "slow":
            while not self.gate.wait(0.02):
                TaskManager.check_cancelled()
        return {"code": 200, "total": 1, "support": 0.5, "time": 0.0,
                "detected": [{"trace_id": "o1", "support": 1.0, "positions": [1, 2]}]}


class StandInManager(SiestaModule):
    name = "manager"

    def register_routes(self):
        return {"namespaces": ("GET", lambda: {"namespace_count": 1, "namespaces": [
            {"name": "siesta", "log_count": 1, "logs": ["orders"]}]}, {"task": False})}


@pytest.fixture
def siesta_url(tmp_path, monkeypatch):
    monkeypatch.setattr(TaskManager, "_manager", None)
    TaskManager.startup({"task_dir": str(tmp_path / "tasks")})
    querying = StandInQuerying()
    app = create_app({}, {"querying": querying.register_routes(), "manager": StandInManager().register_routes(),
                          "tasks": Tasks().register_routes()})
    with socket.socket() as s:
        s.bind(("127.0.0.1", 0))
        port = s.getsockname()[1]
    server = uvicorn.Server(uvicorn.Config(app, host="127.0.0.1", port=port, log_level="warning"))
    thread = threading.Thread(target=server.run, daemon=True)
    thread.start()
    deadline = time.time() + 10
    while not server.started:
        assert time.time() < deadline
        time.sleep(0.02)
    yield f"http://127.0.0.1:{port}", querying
    querying.gate.set()
    server.should_exit = True
    thread.join(10)


def run(coroutine):
    return anyio.run(coroutine)


def connect(url: str, **settings) -> Client:
    return Client(build_server(Settings(url=url, poll_seconds=0.02, **settings)))


def test_a_tool_runs_its_request_as_a_siesta_task(siesta_url):
    url, _ = siesta_url

    async def scenario():
        async with connect(url) as client:
            logs = await client.call_tool("siesta_list_logs", {})
            detected = await client.call_tool("siesta_detect_pattern", {"log_name": "orders", "pattern": "a b"})
            return logs.structured_content, detected.structured_content

    logs, detected = run(scenario)
    assert logs["namespaces"] == [{"namespace": "siesta", "logs": ["orders"]}]
    assert detected["matching_traces"] == 1 and detected["traces"][0]["trace_id"] == "o1"
    [record] = TaskManager.get_task_manager().list()
    assert record["endpoint"] == "POST /querying/detection" and record["state"] == "completed"


def test_a_failure_in_the_response_body_is_a_tool_error(siesta_url):
    url, _ = siesta_url

    async def scenario():
        async with connect(url) as client:
            return await client.call_tool("siesta_detect_pattern", {"log_name": "missing", "pattern": "a"})

    result = run(scenario)
    assert result.is_error and "Log 'missing' does not exist" in result.content[0].text


def test_a_long_task_is_followed_by_its_pid(siesta_url):
    url, querying = siesta_url

    async def scenario():
        async with connect(url, wait_seconds=0.2) as client:
            started = await client.call_tool("siesta_detect_pattern", {"log_name": "slow", "pattern": "a"})
            querying.gate.set()
            checked = await client.call_tool("siesta_check_task", {"pid": started.structured_content["pid"],
                                                                   "wait_seconds": 10})
            return started.structured_content, checked.structured_content

    started, checked = run(scenario)
    assert started["status"] == "pending" and started["state"] == "running"
    assert checked["status"] == "completed" and checked["result"]["total"] == 1


def test_cancelling_the_tool_call_cancels_the_task(siesta_url):
    url, _ = siesta_url

    async def scenario():
        async with connect(url) as client:
            with anyio.move_on_after(0.5):
                await client.call_tool("siesta_detect_pattern", {"log_name": "slow", "pattern": "a"})
            await anyio.sleep(0.5)

    run(scenario)
    [record] = TaskManager.get_task_manager().list()
    assert record["state"] == "cancelled"
