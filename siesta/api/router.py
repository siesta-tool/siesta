import copy
import functools
import tempfile
from typing import Any, AsyncIterator, Callable, Dict

from fastapi import APIRouter, FastAPI, UploadFile
from fastapi.responses import FileResponse, StreamingResponse
from starlette.concurrency import iterate_in_threadpool
import uvicorn

from siesta.core.app import Siesta
from siesta.core.interfaces import SiestaModule
from siesta.core.taskManager import describe_params, get_task_manager

"""
API Router for Siesta Framework.
"""

PID_HEADER = "X-Siesta-PID"


def create_app(config: Dict[str, Any], routes: Dict[str, SiestaModule.ApiRoutes | None]) -> FastAPI:
    """Build the API from the routes that the modules registered."""
    app = FastAPI(title=config.get("app_name", "Siesta Framework API"))

    for module, registered_routes in routes.items():
        if not registered_routes:
            continue
        module_router = APIRouter(tags=[module])
        for endpoint, route_def in registered_routes.items():
            options = {}
            if len(route_def) == 3:
                method, func, options = route_def
                options = dict(options)
            else:
                method, func = route_def

            route_path = f"/{module}/{endpoint}"

            media_type = options.pop("media_type", None)
            if options.pop("task", True):
                func = _as_task(func, f"{method} {route_path}", media_type)
                options.setdefault("responses", {200: {
                    "description": "Sent at once with the task's pid in the header; the body follows when the task "
                                   "has finished. A failure is reported in the body as `code` and `message`.",
                    "headers": {PID_HEADER: {
                        "description": "Task of this request, see `/tasks`", "schema": {"type": "string"},
                    }},
                }})

            match method:
                case "GET":
                    module_router.get(route_path, **options)(func)
                case "POST":
                    module_router.post(route_path, **options)(func)
                case "PUT":
                    module_router.put(route_path, **options)(func)
                case "DELETE":
                    module_router.delete(route_path, **options)(func)
                case _:
                    raise ValueError(f"Unsupported API method: {method}")

        app.include_router(module_router)

    health_router = APIRouter(tags=["health"])
    @health_router.get("/health")
    def health_check():
        return {"status": "ok", "message": "Siesta API is healthy."}
    app.include_router(health_router)

    return app


def startup(siestaInstance: Siesta) -> None:
    """Startup hook to register routes from discovered modules and serve them."""
    config = siestaInstance.config
    app = create_app(config, siestaInstance.get_registered_routes())
    run_config = config.get("api", {"host": "localhost", "port": 8000})
    uvicorn.run(app, host=run_config["host"], port=run_config["port"])


def _as_task(func: Callable, endpoint: str, media_type: Callable[..., str] | None) -> Callable:
    """
    Wrap an endpoint so that it runs as a task: the response starts at once, with the pid in
    its header, and stays open until the result is there. The task does not depend on it.
    """
    @functools.wraps(func)  # FastAPI reads the parameters and the description from func
    async def endpoint_as_task(**kwargs):
        content_type = media_type(**kwargs) if media_type else "application/json"
        params = describe_params(kwargs)
        kwargs = {name: _take_over_files(value) for name, value in kwargs.items()}

        def run():
            try:
                return _on_own_module(func)(**kwargs)
            finally:
                _close_files(kwargs.values())

        pid = get_task_manager().submit(endpoint, run, params)
        return StreamingResponse(
            _result_body(pid),
            media_type=content_type,
            # The second header asks nginx to pass the first one on without waiting for the body
            headers={PID_HEADER: pid, "X-Accel-Buffering": "no"},
        )

    return endpoint_as_task


async def _result_body(pid: str) -> AsyncIterator[bytes]:
    manager = get_task_manager()
    response = manager.response(await manager.wait(pid))
    if isinstance(response, FileResponse):
        async for chunk in iterate_in_threadpool(_read_chunks(response.path)):
            yield chunk
    else:
        yield response.body


def _read_chunks(path: str, size: int = 1 << 20):
    with open(path, "rb") as f:
        while chunk := f.read(size):
            yield chunk


def _on_own_module(func: Callable) -> Callable:
    """Bind an endpoint to a copy of its module. Modules keep the configuration of the request
    in their attributes, which requests running at the same time would overwrite."""
    module = getattr(func, "__self__", None)
    if not isinstance(module, SiestaModule):
        return func
    return func.__func__.__get__(copy.copy(module))


def _take_over_files(value: Any) -> Any:
    """Uploaded files that stay open when FastAPI closes those of the request."""
    if isinstance(value, list):
        return [_take_over_files(v) for v in value]
    if not hasattr(value, "filename"):
        return value
    file, value.file = value.file, tempfile.SpooledTemporaryFile()
    return UploadFile(file, size=value.size, filename=value.filename, headers=value.headers)


def _close_files(values) -> None:
    for value in values:
        if isinstance(value, list):
            _close_files(value)
        elif isinstance(value, UploadFile):
            value.file.close()
