"""
REST API of the Siesta Framework.

Builds a FastAPI application from the routes registered by the modules. Unless a route opts
out, each endpoint is executed as a task: the response is returned immediately with the task
pid in the ``X-Siesta-PID`` header, and its body is streamed once the task has finished.
"""
import functools
import tempfile
from typing import Any, AsyncIterator, Callable, Dict, Mapping

from fastapi import APIRouter, FastAPI, UploadFile
from fastapi.responses import FileResponse, StreamingResponse
from starlette.concurrency import iterate_in_threadpool
import uvicorn

from siesta.core.app import Siesta
from siesta.core.config import get_system_config
from siesta.core.interfaces import SiestaModule
from siesta.core.taskManager import describe_params, get_task_manager

PID_HEADER = "X-Siesta-PID"


def create_app(config: Mapping[str, Any], routes: Dict[str, SiestaModule.ApiRoutes | None]) -> FastAPI:
    """Build the FastAPI application.

    Args:
        config: The system configuration.
        routes: The routes of each module, keyed by URL prefix.
    """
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
                    "description": "Returned immediately with the task pid in the header; the body is sent once "
                                   "the task has finished. Failures are reported in the body as `code` and `message`.",
                    "headers": {PID_HEADER: {
                        "description": "Pid of the task executing this request (see `/tasks`)", "schema": {"type": "string"},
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
    """Serve the routes of the started modules on the configured host and port."""
    config = get_system_config()
    app = create_app(config, siestaInstance.get_registered_routes())
    uvicorn.run(app, host=config["api"]["host"], port=config["api"]["port"])


def _as_task(func: Callable, endpoint: str, media_type: Callable[..., str] | None) -> Callable:
    """Wrap an endpoint so that it is executed as a task.

    The wrapper responds immediately with the task pid in the response header and keeps the
    response open until the result is available. The task continues if the client disconnects.

    Args:
        func: The endpoint function.
        endpoint: The endpoint name recorded in the task record.
        media_type: A function returning the media type of the response for the given request
            arguments; JSON if omitted.
    """
    # functools.wraps preserves the signature and docstring, from which FastAPI derives the
    # request parameters and the OpenAPI description.
    @functools.wraps(func)
    async def endpoint_as_task(**kwargs):
        content_type = media_type(**kwargs) if media_type else "application/json"
        params = describe_params(kwargs)
        kwargs = {name: _take_over_files(value) for name, value in kwargs.items()}

        def run():
            try:
                return func(**kwargs)
            finally:
                _close_files(kwargs.values())

        pid = get_task_manager().submit(endpoint, run, params)
        return StreamingResponse(
            _result_body(pid),
            media_type=content_type,
            # X-Accel-Buffering disables proxy buffering in nginx, so that the headers (and the
            # pid) reach the client before the body is complete.
            headers={PID_HEADER: pid, "X-Accel-Buffering": "no"},
        )

    return endpoint_as_task


async def _result_body(pid: str) -> AsyncIterator[bytes]:
    """Wait for a task to finish and stream its stored response body."""
    manager = get_task_manager()
    response = manager.response(await manager.wait(pid))
    if isinstance(response, FileResponse):
        async for chunk in iterate_in_threadpool(_read_chunks(response.path)):
            yield chunk
    else:
        yield response.body


def _read_chunks(path: str, size: int = 1 << 20):
    """Read a file in chunks of ``size`` bytes."""
    with open(path, "rb") as f:
        while chunk := f.read(size):
            yield chunk


def _take_over_files(value: Any) -> Any:
    """Detach uploaded files from the request.

    FastAPI closes uploaded files when the request completes, whereas the task may still be
    reading them. The underlying file objects are transferred to new ``UploadFile`` instances,
    which are closed by the task itself.
    """
    if isinstance(value, list):
        return [_take_over_files(v) for v in value]
    if not hasattr(value, "filename"):
        return value
    file, value.file = value.file, tempfile.SpooledTemporaryFile()
    return UploadFile(file, size=value.size, filename=value.filename, headers=value.headers)


def _close_files(values) -> None:
    """Close the uploaded files among the given request arguments."""
    for value in values:
        if isinstance(value, list):
            _close_files(value)
        elif isinstance(value, UploadFile):
            value.file.close()
