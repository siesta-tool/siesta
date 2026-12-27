"""
System module: runtime inspection and modification of the system configuration.

Exposes the operations of ``siesta.core.systemManager.SystemManager`` through the REST API
(``/system/...``) and the command line (``python main.py system ...``). Requests that modify
the configuration require the ``X-Siesta-Admin-Token`` header when ``admin_token`` is set.
"""
import argparse
import hmac
import json
import logging
from typing import Annotated, Any, Dict, Literal

from fastapi import Body, Header, Query
from fastapi.responses import JSONResponse

from siesta.api.contract import (
    ConfigChangeResponse, RestartResponse, SystemConfigResponse, SystemSchemaResponse, SystemStatusResponse,
)
from siesta.core.interfaces import SiestaModule
from siesta.core.systemManager import DEFAULT_DRAIN_TIMEOUT, ConfigError, get_system_manager

logger = logging.getLogger(__name__)

TOKEN_HEADER = "X-Siesta-Admin-Token"

_FORCE = Query(False, description="Cancel running tasks and stop streaming queries instead of waiting for them")
_TIMEOUT = Query(DEFAULT_DRAIN_TIMEOUT, ge=0, description="Maximum number of seconds to wait for running tasks to finish")
_TOKEN = Header(None, alias=TOKEN_HEADER, description="Administration token; required if `admin_token` is configured")

# Failures of the requests that change the configuration.
_CHANGE_ERRORS = {
    401: "The administration token is missing or invalid",
    403: "A locked setting was changed",
    409: "Streams are active, or tasks were still running after `timeout`",
    422: "A value is invalid; `details` lists the invalid settings",
    500: "The components could not be recreated; the previous settings are back in use",
}


class System(SiestaModule):
    """Inspection and runtime modification of the system configuration and system state."""

    name = "system"
    version = "1.0.0"
    route_prefix = "system"
    cli_as_task = False
    needs_spark = False

    def register_routes(self) -> SiestaModule.ApiRoutes | None:
        plain = {"task": False}
        change = {**plain, "errors": _CHANGE_ERRORS}
        return {
            "config": ("GET", self.api_config, {**plain, "response": SystemConfigResponse}),
            "schema": ("GET", self.api_schema, {**plain, "response": SystemSchemaResponse}),
            "status": ("GET", self.api_status, {**plain, "response": SystemStatusResponse}),
            "update": ("PUT", self.api_update, {**change, "response": ConfigChangeResponse}),
            "reset": ("DELETE", self.api_reset, {**change, "response": ConfigChangeResponse}),
            "restart": ("POST", self.api_restart, {**change, "response": RestartResponse}),
        }

    # ------------------------------------------------------------------
    # API endpoints
    # ------------------------------------------------------------------

    def api_config(self) -> Any:
        """Return the effective system configuration. The values of secret settings are masked."""
        return {"code": 200, "config": get_system_manager().config()}

    def api_schema(self) -> Any:
        """Describe every system setting.

        Each entry contains the description, JSON schema, default value, current value, source of
        the value (`default`, `env`, `base` or `override`), the action required for a change to
        take effect (`apply`: `live`, `storage`, `spark` or `process`), and whether the setting is
        secret, locked, or awaiting a restart.
        """
        return {"code": 200, "settings": get_system_manager().schema()}

    def api_status(self) -> Any:
        """Return the state of the Spark session, the storage manager and the task manager, and
        the settings whose changes take effect only after Siesta is restarted."""
        return {"code": 200, **get_system_manager().status()}

    def api_update(
        self,
        changes: Annotated[Dict[str, Any], Body(openapi_examples={
            "tasks": {"summary": "Limit the number of concurrent tasks", "value": {"max_concurrent_tasks": 4}},
            "spark": {"summary": "Increase executor memory (restarts Spark)", "value": {"spark_executor_memory": "16g"}},
            "defaults": {"summary": "Change the default request values of a module",
                         "value": {"module_defaults": {"miner": {"support_threshold": 0.1}}}},
        })],
        force: bool = _FORCE,
        timeout: float = _TIMEOUT,
        token: str | None = _TOKEN,
    ) -> Any:
        """Modify system settings. Changes are persisted in the overrides file.

        Settings with `apply` = `live` take effect immediately. Changes to `storage` or `spark`
        settings trigger a drain: new tasks are held in the queue, running tasks are awaited (or
        cancelled, with `force`), the Spark session and/or the storage manager are recreated, and
        task execution then resumes. If recreation fails, the previous settings are restored and
        the request fails with status 500. Changes to `process` settings take effect after
        Siesta is restarted and are listed in `pending_restart`.

        Masked secrets (`********`) and unchanged values are ignored, so the output of `config`
        may be submitted back with only some values modified.

        Status codes: 401 (missing or invalid token), 403 (locked setting), 409 (streams active,
        or tasks still running after `timeout`), 422 (invalid value), 500 (rebuild failed).
        """
        return _answer(lambda: get_system_manager().update(changes, force=force, timeout=timeout), token)

    def api_reset(
        self,
        keys: list[str] | None = Query(None, description="Settings to reset; all overrides are removed if omitted"),
        force: bool = _FORCE,
        timeout: float = _TIMEOUT,
        token: str | None = _TOKEN,
    ) -> Any:
        """Remove overrides made with `update`, restoring the values of the base configuration.

        The resulting changes are applied in the same way as by `update`.
        """
        return _answer(lambda: get_system_manager().reset(keys, force=force, timeout=timeout), token)

    def api_restart(
        self,
        component: Literal["spark", "storage"] = Query(..., description="`spark` (recreates the Spark session and the storage manager) or `storage`"),
        force: bool = _FORCE,
        timeout: float = _TIMEOUT,
        token: str | None = _TOKEN,
    ) -> Any:
        """Recreate the Spark session or the storage manager with the current settings.

        Running tasks are drained as in `update`.
        """
        return _answer(lambda: get_system_manager().restart(component, force=force, timeout=timeout), token)

    # ------------------------------------------------------------------
    # Command-line interface
    # ------------------------------------------------------------------

    def cli_run(self, args: Any, **kwargs: Any) -> Any:
        """Inspect or modify the system configuration from the command line.

        Changes are written to the overrides file. A running API process does not observe them
        until it is restarted; to modify the configuration of a running process, use the
        ``/system/update`` endpoint instead.
        """
        parser = argparse.ArgumentParser(
            description="Siesta system configuration. Changes are written to the overrides file and take effect "
                        "the next time Siesta starts; use /system/update to modify a running API process.")
        action = parser.add_mutually_exclusive_group(required=True)
        action.add_argument("--show", action="store_true", help="Print the effective configuration")
        action.add_argument("--schema", action="store_true", help="Print every setting with its value, source and apply level")
        action.add_argument("--set", nargs="+", metavar="KEY=VALUE", help="Modify settings; values are parsed as JSON, or else taken as text")
        action.add_argument("--reset", nargs="*", metavar="KEY", help="Remove the overrides of the given settings, or of all settings")
        parsed, _ = parser.parse_known_args(args)

        system = get_system_manager()
        try:
            if parsed.show:
                print(json.dumps(system.config(), indent=2))
            elif parsed.schema:
                for s in system.schema():
                    print(f"{s['key']:<32} {json.dumps(s['value']):<28} {s['source']:<9} {s['apply']:<8}"
                          + (" locked" if s["locked"] else ""))
            elif parsed.set is not None:
                print(json.dumps(system.update(dict(_key_value(item) for item in parsed.set)), indent=2))
            else:
                print(json.dumps(system.reset(parsed.reset or None), indent=2))
        except ConfigError as e:
            print(f"{e.message}" + (f"\n{json.dumps(e.details, indent=2, default=str)}" if e.details else ""))


def _answer(change, token: str | None) -> Any:
    """Authorise and execute a configuration change, and convert its outcome into a response.

    Args:
        change: A callable that performs the change and returns its result.
        token: The administration token supplied by the client.

    Returns:
        The result with status 200, or an error response with the status of the ``ConfigError``
        (401 if the token is missing or invalid).
    """
    configured = get_system_manager().config(masked=False).get("admin_token")
    # Constant-time comparison, to avoid revealing the token through response timing.
    if configured and not (token and hmac.compare_digest(token, configured)):
        return JSONResponse({"code": 401, "message": f"Changing the system configuration requires the {TOKEN_HEADER} header."},
                            status_code=401)
    try:
        return {"code": 200, **change()}
    except ConfigError as e:
        body = {"code": e.status, "message": e.message}
        if e.details is not None:
            body["details"] = e.details
        return JSONResponse(json.loads(json.dumps(body, default=str)), status_code=e.status)


def _key_value(item: str) -> tuple[str, Any]:
    """Parse a ``KEY=VALUE`` argument. The value is decoded as JSON, or kept as text otherwise."""
    key, sep, value = item.partition("=")
    if not sep:
        raise SystemExit(f"Expected KEY=VALUE, got '{item}'")
    try:
        return key, json.loads(value)
    except json.JSONDecodeError:
        return key, value
