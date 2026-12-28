"""
Abstract interfaces of the Siesta Framework.

``SiestaModule`` is the base class of the modules discovered at startup, and ``StorageManager``
is the interface implemented by each storage backend.
"""
import argparse
import json
import logging
from pathlib import Path
from typing import Any, Callable, Dict, ClassVar, Literal, Mapping, Tuple, TypeAlias
from abc import ABC, abstractmethod
from pydantic import BaseModel
from pyspark.sql import DataFrame
from pyspark.sql.functions import lit
from pyspark.sql.types import StructType
from pyspark import RDD

from siesta.model.StorageModel import MetaData

logger = logging.getLogger(__name__)

class SiestaModule(ABC):
    """Base class of the Siesta modules.

    Subclasses placed in ``siesta.modules.<name>.main`` are discovered at startup. ``<name>``, the
    name of the package, is the name of the module: its URLs are ``/<name>/<endpoint>``, its
    command-line name is ``<name>``, and its key in ``module_defaults`` is ``<name>``. Example, in
    ``siesta/modules/preprocessing/main.py``::

        class Preprocessing(SiestaModule):
            def register_routes(self):
                return {
                    "preprocess": ("POST", self.preprocess_endpoint),   # POST /preprocessing/preprocess
                }

    Each API request is executed as a task (see ``siesta.core.taskManager``). A single module
    instance serves concurrent requests, so request-specific state must not be stored in
    instance attributes; it should be passed explicitly or held in a per-run object.

    A route may contain a third element: a dictionary of keyword arguments for the FastAPI route
    decorator, which additionally accepts:

        task        If ``False``, the endpoint is executed as a plain request rather than as a
                    task, and no pid is assigned. Intended for short lookups.
        media_type  A function that receives the endpoint arguments and returns the media type of
                    the response, for endpoints that do not always return JSON. The media type is
                    sent before the endpoint completes.
        response    The model of the JSON body of a successful response, from
                    ``siesta.api.contract``. It is part of the published API contract.
        media_types The media types a successful response may have instead of JSON, e.g.
                    ``("text/csv",)``.
        errors      For endpoints not executed as tasks: the HTTP statuses of failures, with their
                    meaning, e.g. ``{404: "There is no such task"}``.

    The operation id of an endpoint in the OpenAPI document is ``<name>_<endpoint>``.
    Any change to the routes or their responses changes the API contract (see
    ``siesta.api.contract``).
    """

    name: ClassVar[str]                        # The package name (set automatically, see above).
    cli_as_task: ClassVar[bool] = True         # Whether command-line runs are recorded as tasks.
    needs_spark: ClassVar[bool] = True         # Whether command-line runs require Spark and storage.

    ApiMethod: TypeAlias = Literal["GET", "POST", "PUT", "DELETE"]
    ApiRoute: TypeAlias = Tuple[ApiMethod, Callable] | Tuple[ApiMethod, Callable, Dict[str, Any]]
    ApiRoutes: TypeAlias = Dict[str, ApiRoute]

    def __init_subclass__(cls, **kwargs: Any) -> None:
        super().__init_subclass__(**kwargs)
        package = cls.__module__.split(".")
        if package[:2] == ["siesta", "modules"] and len(package) > 2:
            if "name" in cls.__dict__ and cls.__dict__["name"] != package[2]:
                raise TypeError(f"{cls.__name__}: the name of a module is the name of its package, '{package[2]}'.")
            cls.name = package[2]
        elif "name" not in cls.__dict__:
            cls.name = cls.__name__.lower()  # A module defined elsewhere, e.g. in a test.

    def register_routes(self) -> ApiRoutes | None:
        """Return the API routes of the module, keyed by endpoint name, or ``None`` for none."""
        return None

    def startup(self) -> None:
        """Lifecycle hook invoked once when the framework starts."""
        pass

    def serve(self) -> None:
        """Lifecycle hook invoked once before the REST API starts serving requests.

        Unlike ``startup``, it is not invoked for command-line runs. Intended for background
        services of the API process, such as schedulers.
        """
        pass

    def cli_run(self, args: Any, **kwargs: Any) -> Any:
        """Run the module from the command line.

        Args:
            args: The command-line arguments that follow the module name.
        """
        pass

    # ------------------------------------------------------------------
    # Shared services and helpers. Services are resolved on every access, because the system
    # manager may replace them at runtime.
    # ------------------------------------------------------------------

    @property
    def storage(self) -> "StorageManager":
        """The current storage manager."""
        from siesta.core.storageFactory import get_storage_manager
        return get_storage_manager()

    @property
    def files(self) -> Any:
        """The file manager (``siesta.core.fileManager``), used for all local files."""
        from siesta.core.fileManager import get_file_manager
        return get_file_manager()

    @property
    def system_config(self) -> Mapping[str, Any]:
        """The current system configuration (read-only)."""
        from siesta.core.config import get_system_config
        return get_system_config()

    def merge_config(self, model: type[BaseModel], given: BaseModel | Dict[str, Any]) -> Dict[str, Any]:
        """Compose the configuration of a run.

        Values are taken, in increasing order of precedence, from the model defaults, the
        ``module_defaults`` of the system configuration (first ``"*"``, then the module name),
        and the fields set explicitly by the request or configuration file. Entries of
        ``module_defaults`` that are not fields of the model are ignored.

        Args:
            model: The request model.
            given: The request, or a dictionary read from a configuration file.

        Returns:
            The validated configuration as a dictionary.

        Raises:
            pydantic.ValidationError: If the composed configuration is invalid.
        """
        if isinstance(given, BaseModel):
            given = given.model_dump(exclude_unset=True)
        defaults = self.system_config.get("module_defaults") or {}
        configured = {**defaults.get("*", {}), **defaults.get(self.name, {})}
        configured = {k: v for k, v in configured.items() if k in model.model_fields}
        return model.model_validate({**configured, **given}).model_dump()

    def cli_config(self, args: Any, required: bool = True, former_flag: str | None = None) -> Dict[str, Any]:
        """Read the JSON configuration file passed on the command line as ``--<name>_config <path>``.

        Args:
            args: The command-line arguments of the module.
            required: Whether the option must be present.
            former_flag: A former name of the option, still accepted with a warning.

        Returns:
            The parsed configuration, or an empty dictionary if the option is absent and not
            required.

        Raises:
            RuntimeError: If a required option is absent.
            FileNotFoundError: If the file does not exist.
        """
        flag = f"{self.name}_config"
        parser = argparse.ArgumentParser(description=f"Siesta {self.name} module")
        parser.add_argument(f"--{flag}", type=str, help="Path to configuration JSON file", required=False)
        if former_flag:
            parser.add_argument(f"--{former_flag}", type=str, help=argparse.SUPPRESS, required=False)
        parsed = parser.parse_known_args(args)[0]
        path = getattr(parsed, flag)
        if not path and former_flag and getattr(parsed, former_flag):
            logger.warning(f"--{former_flag} is deprecated; use --{flag}.")
            path = getattr(parsed, former_flag)
        if not path:
            if required:
                raise RuntimeError(f"Config not provided. Use --{flag} <path>")
            return {}
        if not Path(path).exists():
            raise FileNotFoundError(f"Config file {path} not found.")
        with open(path) as f:
            config = json.load(f)
        logger.info(f"Configuration loaded from {path}")
        return config

    def require_log(self, config: Dict[str, Any]) -> None:
        """Verify that the configured log exists in storage.

        Raises:
            ValueError: If no log name is configured, or if the log has not been indexed.
        """
        if not config.get("log_name"):
            raise ValueError("Log name not specified in config.")
        if not self.storage.log_exists(config):
            raise ValueError(f"Log '{config['log_name']}' does not exist in storage. Run indexing first.")

    def log_of(self, config: Dict[str, Any]) -> MetaData:
        """Return a ``MetaData`` object identifying the configured log, without reading storage."""
        return MetaData(storage_namespace=config["storage_namespace"], log_name=config["log_name"],
                        storage_type=self.system_config["storage_type"])

    def load_metadata(self, config: Dict[str, Any]) -> MetaData:
        """Return the stored metadata of the configured log."""
        return self.storage.read_metadata_table(self.log_of(config))

    @staticmethod
    def result_name(config: Dict[str, Any], default: str = "result") -> str:
        """Return the base name for the result files of a run.

        The base name of ``output_path`` is used if configured; otherwise the log name.
        """
        return Path(config.get("output_path") or "").name or config.get("log_name") or default

    def export(self, path: Any, config: Dict[str, Any]) -> Any:
        """Copy a result file to the configured ``output_path`` (command-line runs only).

        ``output_path`` is treated as a prefix to which a timestamp and the file extension are
        appended (see ``FileManager.export``).

        Returns:
            The path of the exported copy, or ``path`` unchanged if no export took place.
        """
        if config.get("output_path") and path and Path(path).is_file():
            path = self.files.export(path, config["output_path"])
            logger.info(f"Results written to {path}.")
        return path


def bad_request(message: str) -> Dict[str, Any]:
    """Return the standard response body for an invalid request (status 400)."""
    return {"code": 400, "message": message}



class StorageManager(ABC):
    """Interface implemented by each storage backend.

    A storage manager persists the index tables and mining results of each log, organised by
    namespace and log name. Its methods fall into the following groups:

    - Setup: Spark configuration, table creation and the streaming collector.
    - Administration: listing, inspection and deletion of namespaces, logs and tables.
    - Batches and indexing journal: the queue of uploaded files, and the record of indexing
      steps that allows an interrupted step to be rolled back.
    - Reads and writes of the index tables and of the stored constraints.

    The tables of a log are:

    - Sequence table: one row per event (trace_id, activity, position, start_timestamp,
      attributes).
    - Activity index: the inverted index from activities to the events in which they occur.
    - Pairs index: the inverted index of event type pairs, with the timestamps and positions of
      both events.
    - Last-checked table: per trace and event type pair, the timestamp and position of the last
      indexed completion, used to extend the pairs index incrementally.
    - Count table: per event type pair, duration statistics and the number of completions.
    - Metadata table: the properties of the log, such as its event, trace and pair counts and
      its mining watermark.
    - Trace metadata table: the highest position of each trace.
    - Constraint tables: the stored positional, existential, ordered, unordered and negation
      constraints, one row per constraint and trace, and the set of activity pairs.
    """

    name: ClassVar[str] = "Unnamed Storage Manager"
    type: ClassVar[str] = "generic"
    
    @abstractmethod
    def initialize_spark(self) -> None:
        """Ensure that a Spark session configured for this storage backend is available."""
        pass
    
    @abstractmethod
    def initialize_db(self, preprocess_config: Dict[str, Any] = {}) -> None:
        """Create the namespace and the empty tables of a log, leaving existing tables intact.

        Args:
            preprocess_config: Configuration of the run, identifying the log through
                ``storage_namespace`` and ``log_name``. If ``clear_existing`` is true, all data
                of the log must be deleted first.
        """
        pass
    
    @abstractmethod
    def initialize_streaming_collector(self, preprocess_config: Dict[str, Any] = {}) -> Any:
        """Start a streaming query that collects raw events into storage.

        The collected events must be written to ``get_steaming_collector_path``.

        Args:
            preprocess_config: Configuration of the run, including the streaming source
                settings and the field mappings.

        Returns:
            A handle to the started streaming query.
        """
        pass
    
    @abstractmethod
    def get_steaming_collector_path(self, preprocess_config: Dict[str, Any]) -> str:
        """Return the location to which the streaming collector writes raw events.

        Args:
            preprocess_config: Configuration of the run, identifying the log.

        Returns:
            A URI readable by Spark.
        """
        pass
    
    @abstractmethod
    def get_checkpoint_location(self, metadata: MetaData, checkpoint_table: str = "table") -> str:
        """Return the checkpoint location of a streaming query of the log.

        Args:
            metadata: Identifies the log.
            checkpoint_table: Name of the table written by the streaming query; distinct
                names must yield distinct locations.

        Returns:
            A URI readable by Spark.
        """
        pass
    
    @abstractmethod
    def list_namespaces(self) -> list[str]:
        """Return the names of all storage namespaces (e.g. S3 buckets) in the backend."""
        pass

    @abstractmethod
    def list_logs(self, storage_namespace: str) -> list[str]:
        """Return the names of the logs stored in a storage namespace.

        Args:
            storage_namespace: Name of the namespace.
        """
        pass

    @abstractmethod
    def log_exists(self, task_config: Dict[str, Any]) -> bool:
        """Return whether a log has been indexed or is being streamed.

        A log for which files have only been uploaded does not exist in this sense.

        Args:
            task_config: Configuration containing at least ``log_name`` and
                ``storage_namespace``.

        Returns:
            True if the log exists, False otherwise.
        """
        pass

    @abstractmethod
    def delete_log(self, metadata: MetaData) -> bool:
        """Permanently delete all stored data of a log.

        Args:
            metadata: Identifies the log.

        Returns:
            True if the deletion completed successfully, False otherwise.
        """
        pass

    @abstractmethod
    def delete_namespace(self, storage_namespace: str) -> bool:
        """Permanently delete a storage namespace (e.g. an S3 bucket) together with all its contents.

        Args:
            storage_namespace: Name of the namespace.

        Returns:
            True if the deletion completed successfully, False otherwise.
        """
        pass

    @abstractmethod
    def list_tables(self, metadata: MetaData) -> list[str]:
        """Return the names of the tables of a log that are available for administrative access.

        Args:
            metadata: Identifies the log.

        Returns:
            The table names accepted by ``read_table``.
        """
        pass

    @abstractmethod
    def read_table(self, metadata: MetaData, table_name: str) -> DataFrame:
        """Read a table of a log by name, for administrative access such as ad-hoc SQL.

        Args:
            metadata: Identifies the log.
            table_name: One of the names returned by ``list_tables``.

        Returns:
            The raw contents of the table.
        """
        pass

    @abstractmethod
    def read_metadata_table(self, metadata: MetaData) -> MetaData:
        """Load the stored statistics of a log into ``metadata``.

        Args:
            metadata: Identifies the log; updated in place with the stored counters and
                timestamps, or with defaults if none are stored.

        Returns:
            The updated ``metadata``.
        """
        pass

    @abstractmethod
    def upload_file(self, preprocess_config: Dict[str, Any], local_path: str, destination_path: str) -> str:
        """Upload a local file to the storage area of a log.

        Args:
            preprocess_config: Configuration of the run, identifying the log.
            local_path: Path of the local file.
            destination_path: Name of the file in storage.

        Returns:
            A URI of the uploaded file readable by Spark (e.g. ``s3a://bucket/path``).
        """
        pass

    @abstractmethod
    def upload_file_object(self, preprocess_config: Dict[str, Any], file_obj: Any, destination_path: str) -> str:
        """Upload the contents of a file object to the storage area of a log.

        Args:
            preprocess_config: Configuration of the run, identifying the log.
            file_obj: The file to upload (in the S3 implementation, a FastAPI ``UploadFile``).
            destination_path: Name of the file in storage.

        Returns:
            A URI of the uploaded file readable by Spark (e.g. ``s3a://bucket/path``).
        """
        pass

    @abstractmethod
    def ensure_namespace(self, storage_namespace: str) -> None:
        """Create the storage namespace (e.g. an S3 bucket) if it does not exist."""
        pass

    @abstractmethod
    def add_pending_batch(self, metadata: MetaData, batch: str) -> None:
        """Queue an uploaded file for indexing.

        Args:
            metadata: Identifies the log.
            batch: Name of the file in storage. Pending batches are indexed in alphabetical order.
        """
        pass

    @abstractmethod
    def list_pending_batches(self, metadata: MetaData) -> list[Dict[str, Any]]:
        """Return the uploaded files of a log that have not yet been indexed.

        Args:
            metadata: Identifies the log.

        Returns:
            One dictionary per batch, in indexing order, with the keys ``batch`` (the file
            name), ``path`` (the URI of the file) and ``uploaded_at`` (an ISO 8601 timestamp).
        """
        pass

    @abstractmethod
    def list_batches(self, metadata: MetaData) -> list[Dict[str, Any]]:
        """Return all uploaded files of a log, indexed or not.

        Args:
            metadata: Identifies the log.

        Returns:
            One dictionary per file, in upload order, with the keys ``batch``, ``path`` (a URI
            readable by Spark), ``uploaded_at`` (ISO 8601) and ``size`` (bytes). Empty if the
            namespace does not exist.
        """
        pass

    @abstractmethod
    def download_batch(self, metadata: MetaData, batch: str, local_path: str) -> None:
        """Copy an uploaded file of a log to a local path.

        Raises:
            FileNotFoundError: If the log has no such file.
        """
        pass

    @abstractmethod
    def remove_pending_batch(self, metadata: MetaData, batch: str, delete_file: bool = False) -> None:
        """Remove a batch from the indexing queue.

        Args:
            metadata: Identifies the log.
            batch: Name of the file in storage.
            delete_file: Whether to delete the file as well, for a batch that is discarded
                rather than indexed.
        """
        pass

    @abstractmethod
    def begin_indexing_step(self, metadata: MetaData, step: str, batch_id: Any, tables: list[str]) -> bool:
        """Begin an indexing step, a group of writes that must take effect completely or not at all.

        The current state of ``tables`` must be recorded durably until ``end_indexing_step``.
        If a previous run of the same step was begun but not ended (for example, because the
        process was terminated), its writes must be undone first.

        Args:
            metadata: Identifies the log.
            step: Name of the step. Callers guarantee that a step does not run concurrently
                with itself for the same log.
            batch_id: Identifies the batch, so that a repeated batch can be recognised.
            tables: Names of the tables written by the step, as returned by ``list_tables``.

        Returns:
            False if the last run of the step completed this same batch, which must
            therefore be skipped; True otherwise.
        """
        pass

    @abstractmethod
    def end_indexing_step(self, metadata: MetaData, step: str, batch_id: Any) -> None:
        """Mark an indexing step as completed for ``batch_id``, which makes its writes permanent."""
        pass

    @abstractmethod
    def rollback_indexing_step(self, metadata: MetaData, step: str) -> None:
        """Undo the writes of an indexing step if it was begun but not completed; otherwise do nothing."""
        pass

    @abstractmethod
    def get_indexing_step_state(self, metadata: MetaData, step: str, batch_id: Any = None) -> str | None:
        """Return the state of the last run of an indexing step.

        Args:
            metadata: Identifies the log.
            step: Name of the step.
            batch_id: If given, the state is reported only if the last run concerned this batch.

        Returns:
            ``"unfinished"`` if the last run was begun but not completed, ``"done"`` if it was
            completed or rolled back, and None if the step has never run for the log or, when
            ``batch_id`` is given, if the last run concerned another batch.
        """
        pass

    @abstractmethod
    def write_metadata_table(self, metadata: Any) -> None:
        """Store the statistics of ``metadata`` in the metadata table, replacing the previous ones.

        Args:
            metadata: The metadata of the log.
        """
        pass
    
    
    @abstractmethod
    def read_sequence_table(self, metadata: MetaData, filter_out: Any | None = None) -> DataFrame:
        """Read the sequence table of a log.

        Args:
            metadata: Identifies the log.
            filter_out: If ``"mined"``, only events after ``metadata.last_mined_timestamp`` are
                returned (when that timestamp is set).

        Returns:
            The events (Event schema); empty if the table does not exist.
        """
        pass
    
    @abstractmethod
    def read_activity_index(self, metadata: Any) -> DataFrame:
        """Read the activity index of a log.

        Args:
            metadata: Identifies the log.

        Returns:
            The indexed events; empty if the table does not exist.
        """
        pass
    
    @abstractmethod
    def read_last_checked_table(self, metadata: Any) -> DataFrame:
        """Read the last-checked table of a log.

        For each trace and event type pair, the table records where the last indexed
        occurrence of the pair ended: its timestamp (``last_checked_moment``) and its position
        (``last_checked_position``, null if not recorded).

        Args:
            metadata: Identifies the log.

        Returns:
            The last-checked entries; empty if the table does not exist.
        """
        pass

    @abstractmethod
    def read_pairs_index(self, metadata: Any) -> DataFrame:
        """Read the pairs index of a log.

        Args:
            metadata: Identifies the log.

        Returns:
            The indexed event pairs (EventPair schema); empty if the table does not exist.
        """
    
    @abstractmethod
    def write_last_checked_table(self, last_checked: DataFrame, metadata: Any) -> None:
        """Insert or update last-checked entries, keyed by (trace_id, source, target).

        Entries of traces that are not present in ``last_checked`` must be preserved.

        Args:
            last_checked: The timestamp and position of the last completion of each event
                type pair in each affected trace.
            metadata: Identifies the log.
        """
        pass
    
    @abstractmethod
    def read_count_table(self, metadata: MetaData) -> DataFrame:
        """Read the count table of a log; empty if the table does not exist."""
        pass

    @abstractmethod
    def write_count_table(self, count_df: DataFrame, metadata: Any) -> None:
        """Merge the statistics of newly indexed pairs into the count table.

        Args:
            count_df: Statistics of the newly indexed pairs only, one row per (source, target).
                They must be combined with any stored row of the same pair.
            metadata: Identifies the log.
        """
        pass
    
    @abstractmethod
    def write_sequence_table(self, events_df: DataFrame, metadata: MetaData) -> None:
        """Add events to the sequence table.

        Events that are already stored (same trace, activity and position) must be skipped,
        so that a batch can be written again after a failure.

        Args:
            events_df: The events to add (Event schema).
            metadata: Identifies the log.
        """
        pass
    
    @abstractmethod
    def write_activity_index(self, events_df: DataFrame, metadata: MetaData, batch_id: int | None = None) -> None:
        """Append newly indexed events to the activity index.

        Args:
            events_df: The events to add.
            metadata: Identifies the log.
            batch_id: The streaming micro-batch to which the events belong. If given, a batch
                that has already been written must be skipped.
        """
        pass
    
    @abstractmethod
    def write_pairs_index(self, new_pairs: DataFrame, metadata: Any) -> None:
        """Append newly extracted event pairs to the pairs index.

        Args:
            new_pairs: The new event pairs (EventPair schema).
            metadata: Identifies the log.
        """
        pass
    
    @staticmethod
    def _complete_schema(df: DataFrame, target_schema: StructType) -> DataFrame:
        """Conform a DataFrame to a target schema.

        Missing columns are added as nulls of the corresponding type, columns not in the
        schema are dropped, and the columns are ordered as in the schema.

        Args:
            df: The input DataFrame.
            target_schema: The schema to conform to.

        Returns:
            A DataFrame with exactly the fields of ``target_schema``, in order.
        """
        existing_cols = set(df.columns)
        for field in target_schema.fields:
            if field.name not in existing_cols:
                df = df.withColumn(field.name, lit(None).cast(field.dataType))
        return df.select([field.name for field in target_schema.fields])

    @abstractmethod
    def read_positional_constraints(self, metadata: MetaData) -> DataFrame:
        """Read the stored positional (init and end) constraints of a log.

        Returns:
            The constraints, with columns (template, source, trace_id); empty if none are stored.
        """
        pass

    @abstractmethod
    def write_positional_constraints(self, metadata: MetaData, df: DataFrame) -> None:
        """Replace the stored positional constraints of a log with ``df`` (ConstraintEntry rows)."""
        pass

    @abstractmethod
    def read_trace_metadata_table(self, metadata: Any) -> DataFrame:
        """Read the trace metadata table of a log (trace_id, max_pos); empty if it does not exist."""
    
    @abstractmethod
    def write_trace_metadata_table(self, trace_metadata_df: DataFrame, metadata: Any) -> None:
        """Replace the trace metadata table of a log with ``trace_metadata_df``."""
    
  ######################################################################################
    @abstractmethod
    def write_existential_constraints(self, metadata: MetaData, df: DataFrame) -> None:
        """Replace the stored existential (Exactly) constraints of a log with ``df``."""
        pass

    @abstractmethod
    def write_ordered_constraints(self, metadata: MetaData, df: DataFrame) -> None:
        """Replace the stored ordered constraints of a log with ``df`` (ConstraintEntry rows)."""
        pass

    @abstractmethod
    def read_existential_constraints(self, metadata: MetaData) -> DataFrame:
        """Read the stored existential constraints of a log.

        Args:
            metadata: Identifies the log.

        Returns:
            The constraints, with columns (template, source, occurrences, trace_id); empty if
            none are stored.
        """
        pass

    @abstractmethod
    def read_ordered_constraints(self, metadata: MetaData) -> DataFrame:
        """Read the stored ordered constraints of a log.

        Args:
            metadata: Identifies the log.

        Returns:
            The constraints, with columns (template, source, target, trace_id); empty if none
            are stored.
        """
        pass

    @abstractmethod
    def read_unordered_constraints(self, metadata: MetaData) -> DataFrame:
        """Read the stored unordered constraints of a log.

        Args:
            metadata: Identifies the log.

        Returns:
            The constraints, with columns (template, source, target, trace_id); empty if none
            are stored.
        """
        pass
    
    @abstractmethod
    def write_unordered_constraints(self, metadata: MetaData, df: DataFrame) -> None:
        """Replace the stored unordered constraints of a log with ``df`` (ConstraintEntry rows)."""
        pass

    @abstractmethod
    def read_negation_constraints(self, metadata: MetaData) -> DataFrame:
        """Read the stored negation constraints of a log.

        Args:
            metadata: Identifies the log.

        Returns:
            The constraints, with columns (template, source, target, trace_id); empty if none
            are stored.
        """
        pass

    @abstractmethod
    def write_negation_constraints(self, metadata: MetaData, df: DataFrame) -> None:
        """Replace the stored negation constraints of a log with ``df`` (ConstraintEntry rows)."""
        pass

    @abstractmethod
    def read_all_activity_pairs(self, metadata: MetaData) -> DataFrame:
        """Read the incrementally maintained table of all activity pairs (source < target).

        Args:
            metadata: Identifies the log.

        Returns:
            The pairs, with columns (source, target); empty if none are stored.
        """
        pass

    @abstractmethod
    def write_all_activity_pairs(self, metadata: MetaData, df: DataFrame) -> None:
        """Replace the table of all activity pairs of a log with ``df``."""
        pass