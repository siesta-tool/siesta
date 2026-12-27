"""Tests for requests executed as tasks (siesta.core.taskManager, siesta.api.router).

A real server is used, since a test client conceals when response headers are sent and when a
client disconnects. Only TestSpark requires Spark and MinIO at localhost:9000 (see conftest).
"""
import json
import os
import signal
import socket
import subprocess
import sys
import textwrap
import threading
import time

import pytest
import requests
import uvicorn
from fastapi import Body, Form, HTTPException, UploadFile
from fastapi.responses import FileResponse, StreamingResponse
from pydantic import BaseModel

import siesta.core.taskManager as TaskManager
from siesta.api.router import PID_HEADER, create_app
from siesta.core.interfaces import SiestaModule
from siesta.modules.tasks.main import Tasks

ROOT = os.path.dirname(os.path.dirname(os.path.abspath(__file__)))


class Config(BaseModel):
    name: str = "default"


class Demo(SiestaModule):
    """Demo module whose endpoints block until the test opens the corresponding gate."""

    name = "demo"

    def __init__(self):
        self.gates = {name: threading.Event() for name in ("a", "b", "c")}
        self.calls = []
        self.tmp_path = None

    def register_routes(self):
        return {
            "wait": ("POST", self.wait),
            "upload": ("POST", self.upload),
            "fail": ("GET", self.fail),
            "reject": ("GET", self.reject),
            "http_error": ("GET", self.http_error),
            "file": ("GET", self.file, {"media_type": lambda: "image/png"}),
            "stream": ("GET", self.stream),
            "locked": ("GET", self.locked),
            "coroutine": ("GET", self.coroutine),
            "plain": ("GET", self.plain, {"task": False}),
        }

    def wait(self, config: Config = Body(...)):
        """Documentation of wait."""
        self.calls.append(config.name)
        while not self.gates[config.name].wait(0.05):
            TaskManager.check_cancelled()
        return {"code": 200, "name": config.name}

    def upload(self, file: UploadFile, gate: str = Form("a")):
        self.gates[gate].wait(10)
        return {"size": len(file.file.read()), "name": file.filename}

    def fail(self):
        raise ValueError("went wrong\n\tat java.stack.Trace")

    def reject(self):
        return {"code": 400, "message": "not like this"}

    def http_error(self):
        raise HTTPException(418, "teapot")

    def file(self):
        path = self.tmp_path / "image.png"
        path.write_bytes(b"\x89PNG")
        return FileResponse(path, media_type="image/png", filename="image.png")

    def stream(self):
        return StreamingResponse((f"part{i} " for i in range(3)), media_type="text/plain")

    def locked(self):
        with TaskManager.log_lock("ns", "log"):
            self.gates["a"].wait(10)
            return {"code": 200}

    async def coroutine(self):
        return {"code": 200}

    def plain(self):
        return {"plain": True}


@pytest.fixture
def serve(tmp_path, monkeypatch):
    """Return a function that starts an API server with the demo and tasks modules.

    The function accepts the task manager configuration as keyword arguments and returns
    (url, demo). All servers are stopped, and all gates opened, at teardown.
    """
    servers = []

    def start(**config):
        monkeypatch.setattr(TaskManager, "_manager", None)
        TaskManager.startup({"task_dir": str(tmp_path / "tasks"), **config})
        demo = Demo()
        demo.tmp_path = tmp_path
        app = create_app({}, {"demo": demo.register_routes(), "tasks": Tasks().register_routes()})
        with socket.socket() as s:
            s.bind(("127.0.0.1", 0))
            port = s.getsockname()[1]
        server = uvicorn.Server(uvicorn.Config(app, host="127.0.0.1", port=port, log_level="warning"))
        thread = threading.Thread(target=server.run, daemon=True)
        thread.start()
        _until(lambda: server.started)
        servers.append((server, thread, demo))
        return f"http://127.0.0.1:{port}", demo

    yield start
    for server, thread, demo in servers:
        for gate in demo.gates.values():
            gate.set()
        server.should_exit = True
        thread.join(10)


def _until(condition, timeout=10):
    """Poll until the condition holds, failing the test after the timeout."""
    deadline = time.time() + timeout
    while not condition():
        assert time.time() < deadline, "timed out"
        time.sleep(0.02)


def _start(url, name):
    """Send a request that blocks on the given gate.

    Returns:
        A tuple (response, pid). The response is streamed, so only its headers have been
        received when this function returns.
    """
    response = requests.post(f"{url}/demo/wait", json={"name": name}, stream=True, timeout=5)
    return response, response.headers[PID_HEADER]


def _state(url, pid):
    """Return the state of a task."""
    return requests.get(f"{url}/tasks/inspect", params={"pid": pid}).json()["state"]


def _retrieve(url, pid, **params):
    """Request the result of a task."""
    return requests.get(f"{url}/tasks/retrieve", params={"pid": pid, **params})


class TestRequest:
    """Execution of endpoint requests as tasks."""

    def test_pid_is_sent_before_the_result(self, serve):
        """The pid header is sent while the task runs; the result follows on completion."""
        url, demo = serve()
        response, pid = _start(url, "a")
        assert _state(url, pid) == "running"
        demo.gates["a"].set()
        assert response.json() == {"code": 200, "name": "a"}
        assert _state(url, pid) == "completed"
        assert _retrieve(url, pid).json() == {"code": 200, "name": "a"}

    def test_result_survives_a_disconnect(self, serve):
        """A task continues after its client disconnects, and its result remains retrievable."""
        url, demo = serve()
        response, pid = _start(url, "a")
        response.close()
        assert _retrieve(url, pid).status_code == 202
        time.sleep(0.3)
        assert _state(url, pid) == "running"
        threading.Timer(0.3, demo.gates["a"].set).start()
        assert _retrieve(url, pid, wait=True).json() == {"code": 200, "name": "a"}

    def test_upload_survives_a_disconnect(self, serve):
        """An uploaded file remains readable by the task after the client disconnects."""
        url, demo = serve()
        content = b"x" * (3 << 20)  # Large enough to be spooled to disk rather than kept in memory.
        response = requests.post(f"{url}/demo/upload", files={"file": ("log.csv", content)}, stream=True)
        pid = response.headers[PID_HEADER]
        response.close()
        time.sleep(0.3)
        demo.gates["a"].set()
        assert _retrieve(url, pid, wait=True).json() == {"size": len(content), "name": "log.csv"}
        task = requests.get(f"{url}/tasks/inspect", params={"pid": pid}).json()
        assert task["params"] == {"file": "log.csv", "gate": "a"}

    def test_parallel_requests(self, serve):
        url, demo = serve()
        first, _ = _start(url, "a")
        second, _ = _start(url, "b")
        _until(lambda: len(demo.calls) == 2)
        demo.gates["a"].set()
        demo.gates["b"].set()
        assert first.json()["name"] == "a"
        assert second.json()["name"] == "b"

    def test_invalid_request_gets_no_task(self, serve):
        """A request that fails validation is rejected with 422 and no task is created."""
        url, _ = serve()
        response = requests.post(f"{url}/demo/wait", json={"name": []})
        assert response.status_code == 422
        assert PID_HEADER not in response.headers
        assert requests.get(f"{url}/tasks/list").json()["total"] == 0

    def test_plain_route(self, serve):
        """A route registered with task=False is not executed as a task."""
        url, _ = serve()
        response = requests.get(f"{url}/demo/plain")
        assert response.json() == {"plain": True}
        assert PID_HEADER not in response.headers

    @pytest.mark.parametrize("endpoint, status, body", [
        ("fail", 500, {"code": 500, "message": "went wrong"}),
        ("http_error", 418, {"code": 418, "message": "teapot"}),
        ("reject", 400, {"code": 400, "message": "not like this"}),
    ])
    def test_errors(self, serve, endpoint, status, body):
        """Errors are returned with the same status when retrieved, and the task is marked as failed."""
        url, _ = serve()
        response = requests.get(f"{url}/demo/{endpoint}")
        pid = response.headers[PID_HEADER]
        assert response.json() == body
        retrieved = _retrieve(url, pid)
        assert (retrieved.status_code, retrieved.json()) == (status, body)
        task = requests.get(f"{url}/tasks/inspect", params={"pid": pid}).json()
        assert (task["state"], task["error"]) == ("failed", body["message"])

    def test_respond_async(self, serve):
        """With Prefer: respond-async, a task endpoint answers 202 at once, and the result is retrieved."""
        url, demo = serve()
        response = requests.post(f"{url}/demo/wait", json={"name": "a"}, headers={"Prefer": "respond-async"}, timeout=5)
        pid = response.headers[PID_HEADER]
        assert response.status_code == 202
        assert response.json() == {"code": 202, "message": f"Task {pid} accepted.", "pid": pid}
        assert response.headers["Location"] == f"/tasks/retrieve?pid={pid}"
        assert response.headers["Preference-Applied"] == "respond-async"
        assert requests.get(f"{url}{response.headers['Location']}").status_code == 202  # Still running.
        demo.gates["a"].set()
        assert _retrieve(url, pid, wait=True).json() == {"code": 200, "name": "a"}

    @pytest.mark.parametrize("endpoint, status, media", [
        ("file", 200, "image/png"),
        ("fail", 500, "application/json"),
        ("reject", 400, "application/json"),
        ("http_error", 418, "application/json"),
    ])
    def test_respond_async_reports_the_actual_outcome(self, serve, endpoint, status, media):
        """The retrieved result of an asynchronous request has the status and media type of its outcome."""
        url, _ = serve()
        response = requests.get(f"{url}/demo/{endpoint}", headers={"Prefer": "wait=5, respond-async"})
        assert response.status_code == 202
        retrieved = _retrieve(url, response.headers[PID_HEADER], wait=True)
        assert (retrieved.status_code, retrieved.headers["content-type"].split(";")[0]) == (status, media)

    def test_file_and_streamed_results(self, serve):
        """File and streaming responses are stored and returned unchanged when retrieved."""
        url, _ = serve()
        response = requests.get(f"{url}/demo/file")
        assert (response.content, response.headers["content-type"]) == (b"\x89PNG", "image/png")
        retrieved = _retrieve(url, response.headers[PID_HEADER])
        assert (retrieved.content, retrieved.headers["content-type"]) == (b"\x89PNG", "image/png")
        assert "image.png" in retrieved.headers["content-disposition"]

        response = requests.get(f"{url}/demo/stream")
        assert response.text == _retrieve(url, response.headers[PID_HEADER]).text == "part0 part1 part2 "

    def test_coroutine_endpoint(self, serve):
        url, _ = serve()
        assert requests.get(f"{url}/demo/coroutine").json() == {"code": 200}

    def test_documentation_is_that_of_the_endpoint(self, serve):
        """The OpenAPI operation carries the docstring and request schema of the endpoint."""
        url, _ = serve()
        operation = requests.get(f"{url}/openapi.json").json()["paths"]["/demo/wait"]["post"]
        assert operation["description"] == "Documentation of wait."
        assert operation["requestBody"]["content"]["application/json"]["schema"]["$ref"].endswith("/Config")


class TestManagement:
    """Listing, inspection and cancellation of tasks."""

    def test_list_and_inspect(self, serve):
        """Tasks are listed most recent first and can be filtered by a valid state."""
        url, demo = serve()
        _, first = _start(url, "a")
        _, second = _start(url, "b")
        demo.gates["a"].set()
        _until(lambda: _state(url, first) == "completed")

        tasks = requests.get(f"{url}/tasks/list").json()["tasks"]
        assert [t["pid"] for t in tasks] == [second, first]
        assert tasks[0]["endpoint"] == "POST /demo/wait"
        assert tasks[0]["params"] == {"config": {"name": "b"}}
        running = requests.get(f"{url}/tasks/list", params={"state": "running"}).json()["tasks"]
        assert [t["pid"] for t in running] == [second]
        assert requests.get(f"{url}/tasks/list", params={"state": "nonsense"}).status_code == 422

    def test_cancel_running(self, serve):
        """Cancelling a running task answers its request with 409; cancelling it again fails."""
        url, _ = serve()
        response, pid = _start(url, "a")
        assert requests.post(f"{url}/tasks/cancel", params={"pid": pid}).status_code == 200
        assert response.json()["code"] == 409
        assert _state(url, pid) == "cancelled"
        assert _retrieve(url, pid).status_code == 409
        assert requests.post(f"{url}/tasks/cancel", params={"pid": pid}).status_code == 409

    def test_queue_and_cancel_queued(self, serve):
        """Tasks beyond the concurrency limit are queued, and a cancelled queued task never runs."""
        url, demo = serve(max_concurrent_tasks=1)
        _, first = _start(url, "a")
        _until(lambda: demo.calls == ["a"])
        second_response, second = _start(url, "b")
        third_response, third = _start(url, "c")
        assert _state(url, second) == _state(url, third) == "queued"

        requests.post(f"{url}/tasks/cancel", params={"pid": second})
        assert second_response.json()["code"] == 409
        demo.gates["a"].set()
        demo.gates["c"].set()
        assert third_response.json()["name"] == "c"
        assert demo.calls == ["a", "c"]

    def test_waiting_for_a_log(self, serve):
        """Tasks waiting for the lock of a log are reported as queued and can be cancelled."""
        url, demo = serve()
        pids = []
        for _ in range(3):
            pids.append(requests.get(f"{url}/demo/locked", stream=True).headers[PID_HEADER])
            _until(lambda: _state(url, pids[0]) == "running")
        _until(lambda: [_state(url, pid) for pid in pids] == ["running", "queued", "queued"])
        requests.post(f"{url}/tasks/cancel", params={"pid": pids[1]})
        _until(lambda: _state(url, pids[1]) == "cancelled")
        demo.gates["a"].set()
        assert _retrieve(url, pids[2], wait=True).json() == {"code": 200}

    @pytest.mark.parametrize("pid", ["unknown", "../tasks/x", ""])
    def test_unknown_pid(self, serve, pid):
        url, _ = serve()
        assert requests.get(f"{url}/tasks/inspect", params={"pid": pid}).status_code == 404
        assert _retrieve(url, pid).status_code == 404
        assert requests.post(f"{url}/tasks/cancel", params={"pid": pid}).status_code == 404

    def test_oldest_finished_tasks_are_dropped(self, serve, tmp_path):
        """Only the configured number of finished tasks and their results is retained.

        Running tasks are not counted towards the limit and are never dropped.
        """
        url, demo = serve(task_history=2)
        _, running = _start(url, "a")
        pids = [requests.get(f"{url}/demo/reject").headers[PID_HEADER] for _ in range(4)]
        _until(lambda: requests.get(f"{url}/tasks/list").json()["total"] == 3)
        kept = [t["pid"] for t in requests.get(f"{url}/tasks/list").json()["tasks"]]
        assert kept == [pids[3], pids[2], running]
        assert len(list((tmp_path / "tasks").glob("*.result"))) == 2


class TestOtherProcesses:
    """Tasks of another Siesta process that has stopped or is running concurrently."""

    @pytest.fixture
    def other_process(self, tmp_path):
        """Return a function that starts a process with one completed and one running task.

    The function returns (process, completed pid, running pid). All started processes
    are killed at teardown.
    """
        processes = []

        def start():
            code = textwrap.dedent("""
                import signal, sys, time
                from siesta.core.taskManager import TaskManager
                manager = TaskManager({"task_dir": sys.argv[1]})
                done = manager.submit("done", lambda: {"answer": 42}, {})
                while manager.get(done)["state"] != "completed": time.sleep(0.01)
                print(done, flush=True)
                signal.signal(signal.SIGINT, lambda *args: 1 / 0)  # PySpark's handler fails too
                manager.run_inline("running", lambda: (print(list(manager._live)[0], flush=True), time.sleep(60)), {})
            """)
            process = subprocess.Popen(
                [sys.executable, "-c", code, str(tmp_path / "tasks")], stdout=subprocess.PIPE,
                stderr=subprocess.DEVNULL, text=True, cwd=ROOT, env={**os.environ, "PYTHONPATH": f"{ROOT}:{os.environ.get('PYTHONPATH', '')}"},
            )
            processes.append(process)
            return process, process.stdout.readline().strip(), process.stdout.readline().strip()

        yield start
        for process in processes:
            process.kill()
            process.wait()

    @pytest.mark.parametrize("how", [signal.SIGINT, signal.SIGKILL])
    def test_after_a_stop(self, serve, other_process, how):
        """After the other process stops, its results remain available.

        Its unfinished task is marked as interrupted.
        """
        process, done, running = other_process()
        process.send_signal(how)
        process.wait()
        url, _ = serve()
        assert _retrieve(url, done).json() == {"answer": 42}
        assert _state(url, running) == "interrupted"
        assert _retrieve(url, running).status_code == 409

    def test_at_the_same_time(self, serve, other_process):
        """A task of a concurrently running process can be inspected but not cancelled.

        The task is marked as interrupted once that process terminates.
        """
        url, _ = serve()
        process, done, running = other_process()
        assert _retrieve(url, done).json() == {"answer": 42}
        assert _state(url, running) == "running"
        response = requests.post(f"{url}/tasks/cancel", params={"pid": running})
        assert (response.status_code, "another Siesta process" in response.text) == (409, True)
        threading.Timer(0.3, process.kill).start()
        assert _retrieve(url, running, wait=True).status_code == 409
        assert _state(url, running) == "interrupted"


def test_task_dir_that_cannot_be_written(tmp_path):
    """A task directory that cannot be created is replaced by a writable fallback directory."""
    (tmp_path / "file").write_text("")
    manager = TaskManager.TaskManager({"task_dir": str(tmp_path / "file" / "tasks")})
    assert manager.dir.is_dir()


def test_command_line(tmp_path, capsys, monkeypatch):
    """Tasks run from the command line are recorded and accessible through the tasks CLI."""
    manager = TaskManager.TaskManager({"task_dir": str(tmp_path)})
    monkeypatch.setattr(TaskManager, "_manager", manager)
    result_file = tmp_path / "mined.csv"
    result_file.write_text("a,b")
    with pytest.raises(ValueError):
        manager.run_inline("CLI broken", lambda: int("x"), {})
    assert manager.run_inline("CLI ok", lambda: FileResponse(result_file), {"args": ["--x"]}).path == result_file

    Tasks().cli_run(["--list"])
    lines = capsys.readouterr().out.splitlines()
    assert ["CLI ok" in lines[0], "completed" in lines[0], "CLI broken" in lines[1], "failed" in lines[1]] == [True] * 4
    Tasks().cli_run(["--retrieve", lines[0].split()[0]])
    assert capsys.readouterr().out.strip() == str(result_file)
    Tasks().cli_run(["--inspect", lines[1].split()[0]])
    assert "invalid literal" in json.loads(capsys.readouterr().out)["error"]


class TestSpark:
    """Cancellation and cache handling of tasks that run Spark jobs. Requires MinIO."""

    @pytest.fixture
    def manager(self, siesta_app, tmp_path, monkeypatch):
        """Install a task manager that stores its records in a temporary directory."""
        manager = TaskManager.TaskManager({"task_dir": str(tmp_path)})
        monkeypatch.setattr(TaskManager, "_manager", manager)
        return manager

    @staticmethod
    def _slow_count(n=1):
        """Run a Spark job that takes at least one minute."""
        from siesta.core.sparkManager import get_spark_session

        def sleep(rows):
            time.sleep(60)
            return rows
        return get_spark_session().sparkContext.parallelize(range(n), n).mapPartitions(sleep).count()

    @staticmethod
    def _count():
        """Run a short Spark job."""
        from siesta.core.sparkManager import get_spark_session
        return get_spark_session().range(10).count()

    def _wait(self, manager, pid, timeout=20):
        """Wait until the task has finished and return its final state."""
        _until(lambda: manager.get(pid)["finished_at"], timeout)
        return manager.get(pid)["state"]

    def test_cancel_stops_only_that_task(self, manager):
        """Cancelling a task stops its Spark job promptly without affecting other tasks."""
        from siesta.core.sparkManager import get_spark_session
        tracker = get_spark_session().sparkContext.statusTracker()

        slow = manager.submit("slow", self._slow_count, {})
        other_gate = threading.Event()
        other = manager.submit("other", lambda: (other_gate.wait(30), self._count())[1], {})
        _until(lambda: tracker.getJobIdsForGroup(slow) and tracker.getActiveJobsIds())

        start = time.time()
        assert manager.cancel(slow)
        assert self._wait(manager, slow) == "cancelled"
        assert time.time() - start < 15
        other_gate.set()
        assert self._wait(manager, other) == "completed"
        assert self._wait(manager, manager.submit("later", self._count, {})) == "completed"

    def test_cancelled_task_cannot_start_another_job(self, manager):
        """A cancelled task cannot start further Spark jobs, even if it catches the cancellation."""
        gate, swallowed = threading.Event(), []

        def work():
            gate.wait(10)
            for _ in range(2):
                try:
                    self._count()
                except Exception as e:
                    swallowed.append(e)
            raise swallowed[-1]

        pid = manager.submit("work", work, {})
        manager.cancel(pid)
        gate.set()
        assert self._wait(manager, pid) == "cancelled"
        assert len(swallowed) in (0, 2)  # Zero if the task was cancelled before it started.

    def test_uncancellable(self, manager):
        """Spark jobs in an uncancellable block complete despite cancellation; later ones do not."""
        gate, counts = threading.Event(), []

        def work():
            started.set()
            gate.wait(10)
            with TaskManager.uncancellable():
                counts.append(self._count())
            self._count()

        started = threading.Event()
        pid = manager.submit("work", work, {})
        started.wait(10)
        manager.cancel(pid)
        gate.set()
        assert self._wait(manager, pid) == "cancelled"
        assert counts == [10]

    def test_cache_is_kept_while_others_run(self, manager):
        """Releasing Spark memory keeps the cache while another task runs and clears it otherwise."""
        from siesta.core.sparkManager import get_spark_session
        gate, cached = threading.Event(), threading.Event()
        spark = get_spark_session()

        def user():
            df = spark.range(7).cache()
            df.count()
            cached.set()
            gate.wait(10)
            return df.storageLevel.useMemory

        pid = manager.submit("user", user, {})
        cached.wait(10)
        other = manager.submit("other", TaskManager.release_spark_memory, {})
        assert self._wait(manager, other) == "completed"
        gate.set()
        assert self._wait(manager, pid) == "completed"
        assert json.load(open(manager.get(pid)["result"]["path"])) is True

        self._wait(manager, manager.submit("alone", TaskManager.release_spark_memory, {}))
        assert spark._jsparkSession.sharedState().cacheManager().isEmpty()
