"""
Entry point of the Siesta Framework.

``Siesta`` loads the base configuration, starts the system manager and the discovered modules,
and either runs a single module from the command line or exposes the routes of all modules to
the REST API (see ``siesta.api.router``).
"""
import argparse
import importlib
import logging
import os
import pkgutil
from typing import Any, Dict, List, Type

import siesta.core.taskLogs as taskLogs
import siesta.core.taskManager as TaskManager
import siesta.modules as modules
from siesta.core.config import FORMER_MODULE_NAMES, read_json
from siesta.core.fileManager import FileManager
from siesta.core.interfaces import SiestaModule
from siesta.core.systemManager import SystemManager, set_system_manager

logger = logging.getLogger(__name__)


def _as_result(value: Any) -> Any:
    """Convert the return value of a command-line run into a storable task result.

    Modules that produce a file return its path; such values are converted into a file response
    so that the task record references the file.
    """
    if isinstance(value, (str, os.PathLike)) and os.path.isfile(value):
        return FileManager.file_response(value)
    return value


class Siesta:
    """The Siesta application: configuration, system components and modules.

    Attributes:
        config: The base configuration read from the configuration file. It may be modified
            before ``startup`` is called (e.g. by tests); afterwards, changes must be made
            through ``system``.
        system: The system manager, available after ``startup``.
        module_instances: The started modules, keyed by module name.
    """

    def __init__(self, config_path: str | None = None) -> None:
        self.config: Dict[str, Any] = read_json(config_path, missing_ok=False)
        self.system: SystemManager | None = None
        self.module_instances: Dict[str, SiestaModule] = {}

    @classmethod
    def with_args(cls, args: List[str]):
        """Start Siesta from command-line arguments and run a single module.

        Spark and storage are started only if the module requires them. Unless the module
        disables it, the run is recorded as a task.

        Args:
            args: The command-line arguments: an optional ``--config <path>``, the module name,
                and the arguments of the module.

        Returns:
            The started application, or ``None`` if the module does not exist.
        """
        taskLogs.configure()
        parser = argparse.ArgumentParser(description="Siesta Framework Initialization")
        parser.add_argument('--config', type=str, help='Path to configuration JSON file', required=False)
        parser.add_argument('module', type=str, help='Module to run')
        parsed_args, unknown_args = parser.parse_known_args(args)

        module_classes = {mod.name: mod for mod in discover_modules()}
        if parsed_args.module in FORMER_MODULE_NAMES:
            logger.warning(f"'{parsed_args.module}' is a former module name; use "
                           f"'{FORMER_MODULE_NAMES[parsed_args.module]}'.")
            parsed_args.module = FORMER_MODULE_NAMES[parsed_args.module]
        mod_class = module_classes.get(parsed_args.module)
        if mod_class is None:
            logger.error(f"Module {parsed_args.module} not found. Modules: {', '.join(sorted(module_classes))}")
            return None

        app = cls(config_path=parsed_args.config)
        app.startup(with_spark=mod_class.needs_spark)
        mod = app.module_instances[mod_class.name]
        if mod.cli_as_task:
            TaskManager.get_task_manager().run_inline(
                f"CLI {mod.name}", lambda: _as_result(mod.cli_run(unknown_args)), {"args": unknown_args}
            )
        else:
            mod.cli_run(unknown_args)
        return app

    def startup(self, with_spark: bool = True) -> None:
        """Start the system components and the modules.

        Args:
            with_spark: Whether to start the Spark session and the storage manager.
        """
        logger.info("Starting Framework")
        taskLogs.configure()

        self.system = SystemManager(self.config)
        set_system_manager(self.system)
        self.system.startup(with_spark=with_spark)

        discovered = discover_modules()
        logger.info(f"Discovered Modules: {[mod.__name__ for mod in discovered]}")
        for mod_class in discovered:
            mod_instance = mod_class()
            logger.info(f"Starting Module: {mod_instance.name}")
            mod_instance.startup()
            self.module_instances[mod_instance.name] = mod_instance

        logger.info("Framework Started")

    def get_registered_routes(self) -> Dict[str, SiestaModule.ApiRoutes]:
        """Return the routes registered by the started modules, keyed by module name (their URL prefix).

        Raises:
            RuntimeError: If ``startup`` has not been called.
        """
        if not self.module_instances:
            raise RuntimeError("Modules not discovered. Call startup() first.")
        routes = {}
        for mod in self.module_instances.values():
            registered = mod.register_routes()
            if registered:
                routes[mod.name] = registered
        return routes


def discover_modules() -> List[Type[SiestaModule]]:
    """Discover the ``SiestaModule`` subclasses defined in ``siesta.modules.<name>.main``.

    Classes that are merely imported into a ``main`` module are ignored, so that each module is
    discovered only once.

    Returns:
        The module classes, sorted by module name.
    """
    discovered: set[Type[SiestaModule]] = set()
    for module_info in pkgutil.iter_modules(modules.__path__):
        mod = importlib.import_module(f"siesta.modules.{module_info.name}.main")
        for obj in vars(mod).values():
            if isinstance(obj, type) and issubclass(obj, SiestaModule) and obj is not SiestaModule \
                    and obj.__module__ == mod.__name__:
                discovered.add(obj)
    return sorted(discovered, key=lambda m: m.name)
