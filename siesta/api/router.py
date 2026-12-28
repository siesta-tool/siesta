"""
REST API of the Siesta Framework.

Builds a FastAPI application from the routes registered by the modules. Unless a route opts
out, each endpoint is executed as a task: the response is returned immediately with the task
pid in the ``X-Siesta-PID`` header, and its body is streamed once the task has finished. With
the request header ``Prefer: respond-async``, the response is instead a 202 with the pid, and
the result is fetched from ``/tasks/retrieve``, which answers with the actual status and media
type of the result.

The response bodies are declared in ``siesta.api.contract``, which also holds the version of the
API contract; ``python -m siesta.api.openapi`` writes the resulting OpenAPI document.
"""
import functools
import inspect
import tempfile
from typing import Any, AsyncIterator, Callable, Dict, Mapping, Union

from fastapi import APIRouter, FastAPI, Header, UploadFile
from fastapi.middleware.cors import CORSMiddleware
from fastapi.responses import FileResponse, JSONResponse, StreamingResponse
from starlette.concurrency import iterate_in_threadpool
from starlette.datastructures import MutableHeaders
import uvicorn

from siesta.api.contract import (
    API_VERSION, API_VERSION_HEADER, PID_HEADER, ErrorResponse, HealthResponse, TaskAcceptedResponse,
)
from siesta.core.app import Siesta
from siesta.core.config import get_system_config
from siesta.core.interfaces import SiestaModule
from siesta.core.taskManager import describe_params, get_task_manager

# Schemas of the non-JSON media types an endpoint may declare.
_MEDIA_SCHEMAS = {
    "text/csv": {"type": "string"},
    "text/html": {"type": "string"},
    "application/xml": {"type": "string"},
    "image/png": {"type": "string", "format": "binary"},
    "application/octet-stream": {"type": "string", "format": "binary"},
}

# Response headers that browser clients on other origins may read.
_EXPOSED_HEADERS = [PID_HEADER, API_VERSION_HEADER, "Location", "Preference-Applied", "Content-Disposition"]

# Name of the parameter, added to every task endpoint, that receives the Prefer request header.
_PREFER_PARAM = "siesta_prefer"


def create_app(config: Mapping[str, Any], routes: Dict[str, SiestaModule.ApiRoutes | None]) -> FastAPI:
    """Build the FastAPI application.

    Args:
        config: The system configuration. ``cors_origins`` lists the browser origins allowed to
            call the API.
        routes: The routes of each module, keyed by URL prefix.
    """
    app = FastAPI(title=config.get("app_name", "Siesta Framework API"), version=API_VERSION)
    app.add_middleware(_ApiVersionHeader)
    if config.get("cors_origins"):
        app.add_middleware(CORSMiddleware, allow_origins=list(config["cors_origins"]), allow_methods=["*"],
                           allow_headers=["*"], expose_headers=_EXPOSED_HEADERS)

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
            as_task = options.pop("task", True)
            options.setdefault("operation_id", f"{module}_{endpoint}")
            options.setdefault("responses", _responses(
                as_task, options.pop("response", None), options.pop("media_types", ()), options.pop("errors", {})))
            if as_task:
                func = _as_task(func, f"{method} {route_path}", media_type)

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
    @health_router.get("/health", operation_id="health", responses={200: {"model": HealthResponse}})
    def health_check():
        return {"status": "ok", "message": "Siesta API is healthy.", "api_version": API_VERSION}
    app.include_router(health_router)

    return app


def _responses(as_task: bool, model: Any, media_types: tuple[str, ...], errors: Dict[int, str]) -> Dict[int | str, Any]:
    """Describe the responses of an endpoint for the OpenAPI document.

    Args:
        as_task: Whether the endpoint is executed as a task. Its HTTP status is then always 200,
            and failures are reported in the body as an ``ErrorResponse``.
        model: The model of the JSON body of a successful response, if any.
        media_types: Further media types of a successful response (see ``_MEDIA_SCHEMAS``).
        errors: The HTTP statuses of failures, with their meaning (endpoints not executed as tasks).
    """
    pid_header = {PID_HEADER: {
        "description": "Pid of the task executing this request (see `/tasks`)", "schema": {"type": "string"},
    }}
    accepted = {}
    if as_task:
        ok = {
            "description": "Returned immediately with the task pid in the header; the body is sent once the task "
                           "has finished. A failure is reported in the body as an `ErrorResponse`, whose `code` "
                           "is 400 or higher; the HTTP status stays 200. Send `Prefer: respond-async` to get the "
                           "actual status and media type from `/tasks/retrieve` instead.",
            "headers": pid_header,
            "model": Union[model, ErrorResponse] if model else ErrorResponse,
        }
        accepted = {202: {
            "description": "With `Prefer: respond-async`: the task was accepted. Its result, with the actual status "
                           "and media type, is served by the `Location` (`/tasks/retrieve`; add `wait=true` to wait "
                           "for it).",
            "headers": {**pid_header, "Location": {"description": "URL of the result", "schema": {"type": "string"}}},
            "model": TaskAcceptedResponse,
        }}
    else:
        ok = {"description": "Successful response"}
        if model:
            ok["model"] = model
    if media_types:
        ok["content"] = {media: {"schema": _MEDIA_SCHEMAS[media]} for media in media_types}
    return {200: ok, **accepted,
            **{status: {"model": ErrorResponse, "description": text} for status, text in errors.items()}}


class _ApiVersionHeader:
    """ASGI middleware that adds the ``X-Siesta-API-Version`` header to every response.

    Unlike ``BaseHTTPMiddleware``, it does not wrap the response body, so the headers of task
    responses still reach the client before their body is complete.
    """

    def __init__(self, app):
        self.app = app

    async def __call__(self, scope, receive, send):
        if scope["type"] != "http":
            return await self.app(scope, receive, send)

        async def send_with_version(message):
            if message["type"] == "http.response.start":
                MutableHeaders(scope=message).append(API_VERSION_HEADER, API_VERSION)
            await send(message)

        await self.app(scope, receive, send_with_version)


def startup(siestaInstance: Siesta) -> None:
    """Serve the routes of the started modules on the configured host and port.

    The ``serve`` hook of every module is invoked first.
    """
    config = get_system_config()
    app = create_app(config, siestaInstance.get_registered_routes())
    for module in siestaInstance.module_instances.values():
        module.serve()
    uvicorn.run(app, host=config["api"]["host"], port=config["api"]["port"])


def _as_task(func: Callable, endpoint: str, media_type: Callable[..., str] | None) -> Callable:
    """Wrap an endpoint so that it is executed as a task.

    The wrapper responds immediately with the task pid in the response header and keeps the
    response open until the result is available. The task continues if the client disconnects.
    If the request prefers an asynchronous response (``Prefer: respond-async``), the wrapper
    instead answers 202 at once, with the pid and the location of the result.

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
        respond_async = _prefers_async(kwargs.pop(_PREFER_PARAM, None))
        content_type = media_type(**kwargs) if media_type else "application/json"
        params = describe_params(kwargs)
        kwargs = {name: _take_over_files(value) for name, value in kwargs.items()}

        def run():
            try:
                return func(**kwargs)
            finally:
                _close_files(kwargs.values())

        pid = get_task_manager().submit(endpoint, run, params)
        if respond_async:
            location = f"/tasks/retrieve?pid={pid}"
            return JSONResponse(
                {"code": 202, "message": f"Task {pid} accepted.", "pid": pid},
                status_code=202,
                headers={PID_HEADER: pid, "Location": location, "Preference-Applied": "respond-async"},
            )
        return StreamingResponse(
            _result_body(pid),
            media_type=content_type,
            # X-Accel-Buffering disables proxy buffering in nginx, so that the headers (and the
            # pid) reach the client before the body is complete.
            headers={PID_HEADER: pid, "X-Accel-Buffering": "no"},
        )

    # The Prefer header is added to the parameters of the endpoint, and so to its documentation.
    signature = inspect.signature(func)
    prefer = inspect.Parameter(
        _PREFER_PARAM, inspect.Parameter.KEYWORD_ONLY, annotation=str | None,
        default=Header(None, alias="Prefer",
                       description="`respond-async` to receive 202 at once and fetch the result from `/tasks/retrieve`"),
    )
    endpoint_as_task.__signature__ = signature.replace(parameters=[*signature.parameters.values(), prefer])
    return endpoint_as_task


def _prefers_async(prefer: str | None) -> bool:
    """Return whether a ``Prefer`` header (RFC 7240) contains the ``respond-async`` preference."""
    return any(item.split(";")[0].strip().lower() == "respond-async" for item in (prefer or "").split(","))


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
