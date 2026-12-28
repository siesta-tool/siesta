"""
System configuration of the Siesta Framework.

``SystemConfig`` defines every system setting together with its default value. The effective
configuration is composed of the following layers, in increasing order of precedence:

    model defaults < environment variables < base file (--config) < overrides file

The base file is treated as read-only. Changes made at runtime through
``siesta.core.systemManager`` are persisted to the separate overrides file.

Each field declares, through its ``apply`` attribute, what is required for a change to take
effect:

    live     The change takes effect immediately.
    storage  The storage manager is recreated.
    spark    The Spark session is recreated, followed by the storage manager.
    process  The Siesta process must be restarted.
"""
import json
import logging
import os
from pathlib import Path
from types import MappingProxyType
from typing import Any, Dict, Literal, Mapping, Optional

from pydantic import BaseModel, ConfigDict, Field, field_validator

logger = logging.getLogger(__name__)

Apply = Literal["live", "storage", "spark", "process"]
APPLY_ORDER: tuple[Apply, ...] = ("live", "storage", "spark", "process")


def setting(default: Any, description: str, apply: Apply = "live", env: str | None = None,
            secret: bool = False, **kwargs: Any) -> Any:
    """Declare a ``SystemConfig`` field together with its runtime metadata.

    Args:
        default: The default value.
        description: A description of the setting, exposed through the configuration schema.
        apply: The action required for a change of the setting to take effect.
        env: The environment variable from which the setting may be read.
        secret: Whether the value is masked when the configuration is read.
        **kwargs: Additional arguments passed to ``pydantic.Field`` (e.g. validation bounds).

    Returns:
        A pydantic ``FieldInfo`` carrying the metadata in ``json_schema_extra``.
    """
    extra: Dict[str, Any] = {"apply": apply}
    if env:
        extra["env"] = env
    if secret:
        extra["secret"] = True
    return Field(default, description=description, json_schema_extra=extra, **kwargs)


# Former names of modules, still accepted with a warning on the command line and in module_defaults.
FORMER_MODULE_NAMES = {"indexer": "indexing", "executor": "querying", "miner": "mining", "generator": "generation"}


class ApiConfig(BaseModel):
    """Network address on which the REST API listens."""
    host: str = "0.0.0.0"
    port: int = 8000


class SystemConfig(BaseModel):
    """Settings of the Siesta Framework and their default values.

    Keys that are not declared here are accepted and preserved, so that configuration files
    written for earlier versions remain valid.
    """
    model_config = ConfigDict(extra="allow")

    # Storage
    storage_type: str = setting("s3", "Storage backend type", "storage")
    s3_access_key: str = setting("minioadmin", "S3/MinIO access key", "spark", secret=True)
    s3_secret_key: str = setting("minioadmin", "S3/MinIO secret key", "spark", secret=True)
    s3_endpoint: str = setting("http://localhost:9000", "S3/MinIO endpoint URL", "spark")
    s3_region: str = setting("us-east-1", "S3/MinIO region", "storage")

    # Spark
    spark_master: str = setting(
        "local[*]",
        "Spark master URL. local[*] or local[N] runs Spark within the Siesta process; "
        "spark://host:port connects to a Spark standalone cluster",
        "spark", env="SPARK_MASTER",
    )
    spark_app_name: str = setting("SiestaFramework", "Spark application name", "spark")
    spark_driver_memory: str = setting("8g", "Memory allocated to the Spark driver", "spark", env="SPARK_DRIVER_MEMORY")
    spark_executor_memory: str = setting("8g", "Memory allocated to each Spark executor", "spark", env="SPARK_EXECUTOR_MEMORY")
    spark_executor_cores: Optional[int] = setting(None, "Number of cores per executor (cluster mode only)", "spark", env="SPARK_EXECUTOR_CORES")
    spark_cores_max: Optional[int] = setting(None, "Maximum total number of cores used by the application (cluster mode only)", "spark", env="SPARK_CORES_MAX")
    spark_executor_memory_overhead: Optional[str] = setting(None, "Off-heap memory allocated to each executor", "spark", env="SPARK_EXECUTOR_MEMORY_OVERHEAD")
    spark_shuffle_partitions: Optional[int] = setting(None, "Number of shuffle partitions; also used as the default parallelism", "spark", env="SPARK_SHUFFLE_PARTITIONS")
    spark_driver_host: Optional[str] = setting(None, "Address advertised to executors for connecting to the driver", "spark", env="SPARK_DRIVER_HOST")
    spark_driver_port: Optional[int] = setting(None, "Port of the Spark driver", "spark", env="SPARK_DRIVER_PORT")
    spark_blockmanager_port: Optional[int] = setting(None, "Port of the block manager of the Spark driver", "spark", env="SPARK_BLOCKMANAGER_PORT")

    # Streaming
    kafka_bootstrap_servers: str = setting("localhost:9092", "Kafka bootstrap servers; a change applies to streams started afterwards")
    raw_events_dir: str = setting("raw_events", "Directory, relative to a log, in which the streaming collector stores raw events")
    checkpoint_dir: str = setting("checkpoints", "Directory, relative to a log, in which streaming queries store their checkpoints")

    # Files and tasks
    output_dir: str = setting("output", "Local directory for result files, task records and the overrides file", "process")
    task_dir: Optional[str] = setting(None, "Local directory for task records; defaults to <output_dir>/tasks", "process")
    task_history: int = setting(200, "Number of finished tasks retained, together with their result files", ge=1)
    max_concurrent_tasks: int = setting(16, "Maximum number of API tasks executed concurrently; further tasks are queued", ge=1)
    enable_timing: bool = setting(True, "Whether the execution time of instrumented operations is logged")

    # Pipelines and watchdog
    pipelines_watchdog_enabled: bool = setting(
        True, "Whether the watchdog starts pipelines on their schedule, data and pipeline triggers (API process only)")
    pipeline_max_parallel_nodes: int = setting(
        4, "Upper bound on the nodes of one pipeline run that execute concurrently", ge=1)
    alert_history: int = setting(1000, "Number of pipeline alerts retained", ge=1)
    watchdog_poll_seconds: int = setting(
        30, "Interval at which the watchdog reads the metadata of logs with data triggers, to notice indexing "
            "done by other Siesta processes", ge=1)
    webhook_allowed_hosts: list[str] = setting(
        [], "Hosts that pipeline webhooks may call; empty allows any host")

    # Service
    api: ApiConfig = setting(ApiConfig(), "Host and port of the REST API", "process")
    module_defaults: Dict[str, Dict[str, Any]] = setting(
        {},
        "Default request values per module, keyed by module name, e.g. {\"mining\": {\"support_threshold\": 0.1}}. "
        "Values under \"*\" apply to every module. Fields set explicitly in a request take precedence",
    )
    admin_token: Optional[str] = setting(None, "If set, requests that modify the system configuration must present this token",
                                         env="SIESTA_ADMIN_TOKEN", secret=True)
    overrides_path: Optional[str] = setting(None, "File in which runtime configuration changes are persisted; "
                                                  "defaults to <output_dir>/system/overrides.json",
                                            "process", env="SIESTA_OVERRIDES")
    locked_keys: list[str] = setting([], "Settings that cannot be modified at runtime", "process")
    cors_origins: list[str] = setting(
        [], "Browser origins allowed to call the API from another origin, e.g. the address of siesta-ui; "
            "[\"*\"] allows any. Comma-separated in the environment variable", "process", env="SIESTA_CORS_ORIGINS")

    @field_validator("cors_origins", mode="before")
    @classmethod
    def _split_origins(cls, origins: Any) -> Any:
        """Accept a comma-separated string, as given by the environment variable."""
        if isinstance(origins, str):
            return [origin.strip() for origin in origins.split(",") if origin.strip()]
        return origins

    @field_validator("module_defaults")
    @classmethod
    def _current_module_names(cls, defaults: Dict[str, Dict[str, Any]]) -> Dict[str, Dict[str, Any]]:
        """Move the defaults given under a former module name to its current name."""
        renamed: Dict[str, Dict[str, Any]] = {}
        for name, values in defaults.items():
            if name in FORMER_MODULE_NAMES:
                logger.warning(f"module_defaults: '{name}' is a former module name; use '{FORMER_MODULE_NAMES[name]}'.")
                name = FORMER_MODULE_NAMES[name]
                renamed[name] = {**values, **renamed.get(name, {})}
            else:
                renamed[name] = {**renamed.get(name, {}), **values}
        return renamed

    @field_validator("spark_master")
    @classmethod
    def _known_master(cls, master: str) -> str:
        """Reject master URLs that Siesta does not support, before Spark is started with them."""
        master = master.strip()
        if not (master.startswith("local") or master.startswith("spark://")):
            raise ValueError("use local[*] (or local[N]) to run Spark in-process, "
                             "or spark://host:port for a Spark standalone cluster")
        return master

    @property
    def effective_task_dir(self) -> str:
        """The task record directory, resolved against ``output_dir`` when not set explicitly."""
        return self.task_dir or str(Path(self.output_dir) / "tasks")

    @property
    def effective_overrides_path(self) -> str:
        """The overrides file path, resolved against ``output_dir`` when not set explicitly."""
        return self.overrides_path or str(Path(self.output_dir) / "system" / "overrides.json")


# Settings that are immutable at runtime regardless of ``locked_keys``. Allowing them to change
# would let an override relocate or unlock the overrides file itself.
ALWAYS_LOCKED = frozenset({"locked_keys", "overrides_path"})

DEFAULT_SYSTEM_CONFIG: Mapping[str, Any] = MappingProxyType(SystemConfig().model_dump())


def field_info(key: str) -> Dict[str, Any]:
    """Return the runtime metadata of a setting.

    Args:
        key: The setting name.

    Returns:
        A dictionary with the keys ``apply``, ``env`` and ``secret``. Settings not declared in
        ``SystemConfig`` are reported as applying live, without environment variable or masking.
    """
    field = SystemConfig.model_fields.get(key)
    extra = field.json_schema_extra if field and isinstance(field.json_schema_extra, dict) else {}
    return {"apply": extra.get("apply", "live"), "env": extra.get("env"), "secret": extra.get("secret", False)}


def env_values() -> Dict[str, Any]:
    """Return the settings defined through environment variables.

    Variables that are unset or contain only whitespace are ignored.
    """
    values = {}
    for key in SystemConfig.model_fields:
        name = field_info(key)["env"]
        if name and os.getenv(name, "").strip():
            values[key] = os.environ[name].strip()
    return values


def read_json(path: str | Path | None, missing_ok: bool = True) -> Dict[str, Any]:
    """Read a JSON object from a file.

    Args:
        path: The file path. An empty value yields an empty dictionary.
        missing_ok: If ``False``, a missing file is logged as a warning. In both cases an empty
            dictionary is returned.

    Returns:
        The parsed object.

    Raises:
        json.JSONDecodeError: If the file does not contain valid JSON.
        ValueError: If the top-level JSON value is not an object.
    """
    if not path:
        return {}
    try:
        with open(path) as f:
            data = json.load(f)
    except FileNotFoundError:
        if not missing_ok:
            logger.warning(f"Config file {path} not found. Using default config.")
        return {}
    if not isinstance(data, dict):
        raise ValueError(f"{path} does not contain a JSON object")
    return data


def build_config(base: Dict[str, Any], overrides: Dict[str, Any]) -> SystemConfig:
    """Merge the configuration layers and validate the result.

    Args:
        base: Settings from the base configuration file.
        overrides: Settings from the overrides file.

    Raises:
        pydantic.ValidationError: If the merged configuration is invalid.
    """
    return SystemConfig.model_validate({**env_values(), **base, **overrides})


def load_config(config_path: Optional[str] = None) -> Dict[str, Any]:
    """Load a base configuration file and complete it with environment variables and defaults.

    The overrides file is not applied.
    """
    return build_config(read_json(config_path, missing_ok=False), {}).model_dump()


# ----------------------------------------------------------------------
# Process-wide configuration, kept current by siesta.core.systemManager.
# ----------------------------------------------------------------------

_config: Mapping[str, Any] | None = None


def initialize_config(config: Mapping[str, Any]) -> None:
    """Install the process-wide configuration as an immutable snapshot."""
    global _config
    _config = MappingProxyType(dict(config))


def get_system_config() -> Mapping[str, Any]:
    """Return the current system configuration as a read-only mapping.

    Before Siesta has started, the default configuration is returned.
    """
    return DEFAULT_SYSTEM_CONFIG if _config is None else _config
