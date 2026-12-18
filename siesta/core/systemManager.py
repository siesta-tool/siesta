"""
Runtime management of the system configuration and of the components derived from it.

``SystemManager`` owns the effective configuration and the lifecycle of the file manager, the
task manager, the Spark session and the storage manager. Configuration changes are applied at
runtime to the extent that each setting permits (see the ``apply`` attribute in
``siesta.core.config``).

Changes that require the Spark session or the storage manager to be recreated are applied after
a drain: task execution is paused, newly submitted tasks remain queued, and the running tasks
are allowed to finish. With ``force``, running tasks are cancelled and active streaming queries
are stopped instead of awaited.
"""
import json
import logging
import os
import threading
import uuid
from datetime import datetime, timezone
from pathlib import Path
from typing import Any, Dict, Iterable, Mapping

from pydantic import ValidationError

import siesta.core.sparkManager as SparkManager
import siesta.core.taskManager as TaskManager
from siesta.core.config import (
    ALWAYS_LOCKED, SystemConfig, build_config, env_values, field_info, initialize_config, read_json,
)
from siesta.core.fileManager import FileManager, set_file_manager
from siesta.core.interfaces import StorageManager
from siesta.core.storageFactory import StorageManagerFactory, set_storage_manager

logger = logging.getLogger(__name__)

MASK = "********"
DEFAULT_DRAIN_TIMEOUT = 600.0


class ConfigError(Exception):
    """Raised when a configuration change is rejected or cannot be applied.

    Attributes:
        status: The HTTP status code that describes the failure (e.g. 403, 409, 422, 500).
        message: A human-readable description of the failure.
        details: Optional structured details, such as validation errors or task ids.
    """

    def __init__(self, status: int, message: str, details: Any = None):
        super().__init__(message)
        self.status, self.message, self.details = status, message, details


class SystemManager:
    """Owns the effective system configuration and the components built from it.

    The methods of this class form the programmatic interface used by the ``system`` module
    (REST API and command line) to inspect and modify the configuration at runtime.
    """

    def __init__(self, base: Mapping[str, Any] | None = None):
        """
        Args:
            base: Settings from the base configuration file. The file is never written to.
                Settings it omits are taken from environment variables and model defaults.

        Raises:
            ConfigError: If the base configuration is invalid (status 422).
        """
        self.base = dict(base or {})
        try:
            boot = build_config(self.base, {})
        except ValidationError as e:
            raise ConfigError(422, "Invalid system configuration", e.errors(include_url=False)) from e

        # The overrides file is located using the base configuration only, so that an override
        # cannot change the location from which overrides are read.
        boot_files = FileManager(boot.output_dir, boot.effective_task_dir)
        self.overrides_file = boot_files.overrides_path(boot.overrides_path)
        self.overrides = self._valid_overrides(read_json(self.overrides_file), boot)
        self._config = build_config(self.base, self.overrides)
        self.files = boot_files if (self._config.output_dir, self._config.effective_task_dir) == \
            (boot.output_dir, boot.effective_task_dir) else FileManager(self._config.output_dir, self._config.effective_task_dir)

        # Snapshot used to detect process-level settings that changed since startup.
        self._running_config = self._config
        # Serialises configuration changes.
        self._lock = threading.RLock()
        self.version = 1
        self.started_at: str | None = None
        self.tasks: TaskManager.TaskManager | None = None
        self.storage: StorageManager | None = None
        self.with_spark = True

    def _valid_overrides(self, overrides: Dict[str, Any], boot: SystemConfig) -> Dict[str, Any]:
        """Filter the persisted overrides before they are applied at startup.

        Overrides of locked settings are discarded. If the remaining overrides do not form a
        valid configuration, all of them are ignored, so that a corrupt overrides file cannot
        prevent Siesta from starting.
        """
        locked = (set(boot.locked_keys) | ALWAYS_LOCKED) & overrides.keys()
        if locked:
            logger.warning(f"Ignoring overrides of locked settings: {sorted(locked)}")
        overrides = {k: v for k, v in overrides.items() if k not in locked}
        try:
            build_config(self.base, overrides)
        except ValidationError as e:
            logger.error(f"Ignoring {self.overrides_file}, which is not valid: {e}")
            return {}
        return overrides

    # ------------------------------------------------------------------
    # Startup
    # ------------------------------------------------------------------

    def startup(self, with_spark: bool = True) -> None:
        """Install the configuration and start the managed components.

        Args:
            with_spark: Whether to start the Spark session and the storage manager. Modules that
                do not access storage (e.g. ``tasks``, ``system``) are run without them.
        """
        config = self.config_dict()
        initialize_config(config)
        set_file_manager(self.files)
        self.tasks = TaskManager.startup(config, self.files)
        self.with_spark = with_spark
        if with_spark:
            self._start_spark(config)
            self._start_storage(config)
        self.started_at = _now()

    def _start_spark(self, config: Mapping[str, Any], restart: bool = False) -> None:
        # The Siesta package is shipped to executors as a zip archive. Each process uses its own
        # archive, named after its pid, because Spark serves the file for the lifetime of the
        # session. Archives left behind by processes that no longer exist are removed.
        folder = self.files.scratch_dir / "spark"
        folder.mkdir(parents=True, exist_ok=True)
        if not restart:
            for stale in folder.glob("*.zip"):
                if stale.stem.isdigit() and not _process_alive(int(stale.stem)):
                    stale.unlink(missing_ok=True)
        (SparkManager.restart if restart else SparkManager.startup)(config, folder / f"{os.getpid()}.zip")

    def _start_storage(self, config: Mapping[str, Any]) -> None:
        self.storage = StorageManagerFactory.create_storage_manager(dict(config))
        set_storage_manager(self.storage)

    # ------------------------------------------------------------------
    # Inspection
    # ------------------------------------------------------------------

    def config_dict(self) -> Dict[str, Any]:
        """Return the effective configuration, including secrets."""
        return self._config.model_dump()

    def config(self, masked: bool = True) -> Dict[str, Any]:
        """Return the effective configuration.

        Args:
            masked: Whether to replace the values of secret settings with ``MASK``.
        """
        config = self.config_dict()
        if masked:
            for key, value in config.items():
                if value and field_info(key)["secret"]:
                    config[key] = MASK
        return config

    def source(self, key: str) -> str:
        """Return the configuration layer that provides the value of a setting.

        Returns:
            One of ``override``, ``base``, ``env`` or ``default``.
        """
        if key in self.overrides:
            return "override"
        if key in self.base:
            return "base"
        if key in env_values():
            return "env"
        return "default"

    def locked(self) -> set[str]:
        """Return the settings that cannot be modified at runtime."""
        return set(self._config.locked_keys) | ALWAYS_LOCKED

    def schema(self) -> list[Dict[str, Any]]:
        """Describe every declared setting for display and editing by a client.

        Returns:
            One entry per setting, containing its description, JSON schema, default and current
            value (secrets masked), source layer, ``apply`` level, environment variable, and
            whether it is secret, locked or awaiting a process restart.
        """
        properties = SystemConfig.model_json_schema()["properties"]
        config, locked = self.config(), self.locked()
        settings = []
        for key, field in SystemConfig.model_fields.items():
            info = field_info(key)
            prop = properties.get(key, {})
            settings.append({
                "key": key,
                "description": field.description,
                "schema": {k: v for k, v in prop.items() if k not in ("description", "title", "default", "apply", "env", "secret")},
                "default": MASK if info["secret"] and field.default else _plain(field.default),
                "value": config.get(key),
                "source": self.source(key),
                "apply": info["apply"],
                "env": info["env"],
                "secret": info["secret"],
                "locked": key in locked,
                "pending_restart": key in self.pending_restart(),
            })
        return settings

    def pending_restart(self) -> list[str]:
        """Return the process-level settings whose values differ from those at startup.

        These changes are persisted but take effect only after the process is restarted.
        """
        running, current = self._running_config.model_dump(), self.config_dict()
        return sorted(k for k in current if field_info(k)["apply"] == "process" and running.get(k) != current.get(k))

    def status(self) -> Dict[str, Any]:
        """Report the state of the configuration, Spark, storage, tasks and file locations."""
        tasks = self.tasks
        return {
            "started_at": self.started_at,
            "config_version": self.version,
            "overrides_file": str(self.overrides_file),
            "pending_restart": self.pending_restart(),
            "spark": SparkManager.describe(),
            "storage": {"type": self._config.storage_type,
                        "manager": getattr(self.storage, "name", None) if self.storage else None},
            "tasks": None if tasks is None else {
                "counts": tasks.counts(),
                "running": tasks.running(),
                "max_concurrent": tasks._slots.limit,
                "history": tasks.history,
                "paused": tasks._slots.held,
            },
            "files": {"output_dir": str(self.files.root), "task_dir": str(self.files.task_dir)},
        }

    # ------------------------------------------------------------------
    # Modification
    # ------------------------------------------------------------------

    def update(self, changes: Mapping[str, Any], force: bool = False, persist: bool = True,
               timeout: float | None = DEFAULT_DRAIN_TIMEOUT) -> Dict[str, Any]:
        """Modify settings and apply them.

        Settings submitted with their current value, and secrets submitted as ``MASK``, are
        ignored. A client may therefore submit the complete configuration returned by
        ``config()`` with only some values modified.

        Args:
            changes: The settings to modify.
            force: Whether to cancel running tasks and stop streams instead of waiting for them,
                if the change requires a drain.
            persist: Whether to write the resulting overrides to the overrides file.
            timeout: The maximum number of seconds to wait for running tasks to finish.

        Returns:
            A dictionary with the keys ``changed``, ``restarted``, ``cancelled`` and
            ``pending_restart``.

        Raises:
            ConfigError: 403 if a locked setting is modified, 422 if the result is invalid, 409
                if the drain cannot complete, or 500 if the components could not be rebuilt (in
                which case the previous configuration is restored).
        """
        with self._lock:
            current = self.config_dict()
            changes = {k: v for k, v in changes.items() if v != MASK and (k not in current or current[k] != v)}
            locked = self.locked() & changes.keys()
            if locked:
                raise ConfigError(403, f"These settings cannot be changed while Siesta runs: {sorted(locked)}")
            return self._apply({**self.overrides, **changes}, force, persist, timeout)

    def reset(self, keys: Iterable[str] | None = None, force: bool = False,
              timeout: float | None = DEFAULT_DRAIN_TIMEOUT) -> Dict[str, Any]:
        """Remove overrides and apply the resulting configuration.

        Args:
            keys: The settings whose overrides are removed. Defaults to all overrides.
            force: See ``update``.
            timeout: See ``update``.

        Returns:
            The same structure as ``update``.
        """
        with self._lock:
            keys = set(self.overrides) if keys is None else set(keys)
            return self._apply({k: v for k, v in self.overrides.items() if k not in keys}, force, True, timeout)

    def restart(self, component: str, force: bool = False, timeout: float | None = DEFAULT_DRAIN_TIMEOUT) -> Dict[str, Any]:
        """Recreate a component with the current configuration.

        Args:
            component: ``spark`` to recreate the Spark session and the storage manager, or
                ``storage`` to recreate the storage manager only.
            force: See ``update``.
            timeout: See ``update``.

        Returns:
            A dictionary with the keys ``restarted`` and ``cancelled``.

        Raises:
            ConfigError: 422 for an unknown component, or 409 if the drain cannot complete.
        """
        if component not in ("spark", "storage"):
            raise ConfigError(422, f"Unknown component '{component}': use spark or storage")
        with self._lock:
            with self._drained(force, timeout) as cancelled:
                self._rebuild(["spark", "storage"] if component == "spark" else ["storage"], self.config_dict())
            restarted = (["spark", "storage"] if component == "spark" else ["storage"]) if self.with_spark else []
            return {"restarted": restarted, "cancelled": cancelled}

    def _apply(self, overrides: Dict[str, Any], force: bool, persist: bool, timeout: float | None) -> Dict[str, Any]:
        """Validate a new set of overrides and make it effective.

        The changed settings are grouped by ``apply`` level. A change at the ``spark`` level also
        requires the storage manager to be recreated, because it holds a reference to the
        session. Live settings take effect immediately; process-level settings are persisted
        and reported as pending a restart.
        """
        try:
            new = build_config(self.base, overrides)
        except ValidationError as e:
            raise ConfigError(422, "Invalid settings", e.errors(include_url=False)) from e
        old = self._config
        old_values, new_values = old.model_dump(), new.model_dump()
        changed = sorted(k for k in old_values.keys() | new_values.keys() if old_values.get(k) != new_values.get(k))
        levels = {field_info(k)["apply"] for k in changed}
        rebuild = [c for c in ("spark", "storage") if c in levels or (c == "storage" and "spark" in levels)]

        result = {"changed": changed, "restarted": rebuild if self.with_spark else [], "cancelled": [], "pending_restart": []}
        if rebuild and self.tasks is not None:
            with self._drained(force, timeout) as cancelled:
                result["cancelled"] = cancelled
                self._switch(new)
                try:
                    self._rebuild(rebuild, new_values)
                except Exception as e:
                    logger.exception("Could not apply the new settings; going back to the previous ones.")
                    self._switch(old)
                    self._rebuild(rebuild, old_values)
                    raise ConfigError(500, f"Could not apply the settings, the previous ones are back in use: {e}") from e
        else:
            self._switch(new)

        self.overrides = overrides
        if persist:
            self._write_overrides()
        result["pending_restart"] = self.pending_restart()
        logger.info(f"System configuration changed: {changed or 'nothing'}"
                    + (f"; restarted {rebuild}" if result["restarted"] else ""))
        return result

    def _rebuild(self, components: list[str], config: Mapping[str, Any]) -> None:
        """Recreate the given components. Storage is always recreated after Spark."""
        if not self.with_spark:
            return
        if "spark" in components:
            self._start_spark(config, restart=True)
        self._start_storage(config)

    def _switch(self, config: SystemConfig) -> None:
        """Install a configuration and apply its live settings to the task manager."""
        self._config = config
        self.version += 1
        initialize_config(config.model_dump())
        if self.tasks is not None:
            self.tasks.set_max_concurrent(config.max_concurrent_tasks)
            self.tasks.set_history(config.task_history)

    def _drained(self, force: bool, timeout: float | None):
        return _Drain(self, force, timeout)

    def _write_overrides(self) -> None:
        """Write the overrides file atomically, through a temporary file and a rename."""
        path = Path(self.overrides_file)
        path.parent.mkdir(parents=True, exist_ok=True)
        tmp = path.with_name(f"{path.name}.{uuid.uuid4().hex}.tmp")
        tmp.write_text(json.dumps(self.overrides, indent=2, default=str))
        os.replace(tmp, path)


class _Drain:
    """Context manager that suspends task execution while components are rebuilt.

    On entry, the task manager is paused so that newly submitted tasks remain queued, and the
    running tasks are awaited (or cancelled, with ``force``). Active streaming queries never
    terminate on their own; they cause the drain to be refused unless ``force`` is set, in which
    case they are stopped. On exit, task execution is resumed.

    Entering the context returns the ids of the tasks that were cancelled.

    Raises:
        ConfigError: 409 if streams are active without ``force``, or if running tasks do not
            finish within the timeout.
    """

    def __init__(self, manager: SystemManager, force: bool, timeout: float | None):
        self.manager, self.force, self.timeout = manager, force, timeout

    def __enter__(self) -> list[str]:
        tasks = self.manager.tasks
        session = SparkManager.spark_session
        streams = list(session.streams.active) if session is not None else []
        if streams and not self.force:
            raise ConfigError(409, "Streams are running; stop them first, or use force to stop them.",
                              [q.name for q in streams])
        if tasks is None:
            return []
        tasks.pause()
        cancelled = []
        if self.force:
            cancelled = tasks.running()
            for pid in cancelled:
                tasks.cancel(pid)
            for query in streams:
                query.stop()
        if not tasks.wait_idle(self.timeout):
            tasks.resume()
            raise ConfigError(409, f"Tasks are still running after {self.timeout:g} seconds; "
                                   "try again later, or use force to cancel them.", tasks.running())
        return cancelled

    def __exit__(self, *exc_info) -> None:
        if self.manager.tasks is not None:
            self.manager.tasks.resume()


def _process_alive(pid: int) -> bool:
    """Return whether a process with the given id exists."""
    try:
        os.kill(pid, 0)
    except ProcessLookupError:
        return False
    except PermissionError:
        return True  # The process exists but belongs to another user.
    return True


def _plain(value: Any) -> Any:
    """Convert a pydantic model to a dictionary; return other values unchanged."""
    return value.model_dump() if hasattr(value, "model_dump") else value


def _now() -> str:
    return datetime.now(timezone.utc).isoformat(timespec="seconds")


# ----------------------------------------------------------------------
# Process-wide instance, installed by siesta.core.app at startup.
# ----------------------------------------------------------------------

_system: SystemManager | None = None


def set_system_manager(system: SystemManager) -> None:
    """Install the process-wide system manager."""
    global _system
    _system = system


def get_system_manager() -> SystemManager:
    """Return the process-wide system manager.

    Raises:
        RuntimeError: If Siesta has not been started.
    """
    if _system is None:
        raise RuntimeError("SystemManager not initialized. Call Siesta.startup() first.")
    return _system
