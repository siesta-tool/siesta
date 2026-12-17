import argparse
import time
import uuid
from pathlib import Path
from typing import Annotated, Any, Dict
from fastapi import Body, File, Form, Query, UploadFile
from siesta.core.sparkManager import get_spark_session
from siesta.core.taskManager import check_cancelled, log_lock, release_spark_memory, uncancellable
from siesta.model.StorageModel import MetaData
from pydantic import BaseModel, ConfigDict, Field
from siesta.core.interfaces import SiestaModule, StorageManager
from siesta.core.config import get_system_config
from siesta.core.logger import timed
from siesta.core.storageFactory import get_storage_manager
from siesta.modules.index.parsers import LOG_FORMATS, batch_name, upload_log_file_object
from siesta.modules.index.builders import *
from pyspark.sql import SparkSession
import json
import logging
logger = logging.getLogger(__name__)


class IndexConfig(BaseModel):
    model_config = ConfigDict(extra="allow")
    log_name: str = Field("example_log", description="Name for the log in storage")
    log_path: str = Field("../datasets/test.xes", description="Command line only: path to the local log file (XES, CSV, or JSON). Over the API, upload the file")
    storage_namespace: str = Field("siesta", description="Storage namespace / bucket prefix")
    clear_existing: bool = Field(False, description="Delete everything stored for the log first. Over the API only with enable_streaming; for a file, set it when uploading")
    enable_streaming: bool = Field(False, description="Start a Kafka streaming collector instead of batch processing")
    kafka_topic: str = Field("example_log", description="Kafka topic to consume in streaming mode; created if missing")
    kafka_starting_offsets: str = Field("earliest", description="Where a log's first streaming run starts: 'earliest' (events already in the topic are indexed too) or 'latest'. Later runs resume where the previous one stopped")
    lookback: str = Field("7d", description="Lookback window for incremental indexing, e.g. '7d', '30d'")
    field_mappings: dict = Field(default_factory=lambda: {
        "xes": {
            "activity": "concept:name",
            "trace_id": "concept:name",
            "position": None,
            "start_timestamp": "time:timestamp",
            "attributes": ["*"],
        },
        "csv": {
            "activity": "activity",
            "trace_id": "trace_id",
            "position": "position",
            "start_timestamp": "timestamp",
            "attributes": ["resource", "cost"],
        },
        "json": {
            "activity": "activity",
            "trace_id": "caseID",
            "position": "position",
            "start_timestamp": "Timestamp",
        },
    }, description="Per-format mapping of Event fields to source column names. Each value is "
                    "either a single source column name (str) or a list of column names, in "
                    "which case they are joined with composite_separator into one value - "
                    "useful when a field (most commonly trace_id) is identified by a "
                    "combination of columns rather than a single one.")
    trace_level_fields: list[str] = Field(default_factory=lambda: ["trace_id"], description="Fields extracted at trace level")
    timestamp_fields: list[str] = Field(default_factory=lambda: ["start_timestamp"], description="Fields to parse as Unix epoch seconds")
    composite_separator: str = Field("::", description="Separator used to join source column values when a field_mappings entry is a list of columns")


DEFAULT_INDEX_CONFIG: Dict[str, Any] = IndexConfig().model_dump()


class Indexing(SiestaModule):
        
    name = "indexer"
    version = "2.0.0"
    spark: SparkSession
    storage: StorageManager
    siesta_config: Dict[str, Any]

    index_config: Dict[str, Any]

    metadata: MetaData | None

    def __init__(self):
        super().__init__()
        self.index_config = {}
        self.metadata = None

    def register_routes(self) -> SiestaModule.ApiRoutes|None:
        return {
            "upload": ("POST", self.api_upload),
            "run": ("POST", self.api_run),
            "batches": ("GET", self.api_batches, {"task": False}),
            "delete_batch": ("DELETE", self.api_delete_batch),
        }

    def startup(self):
        logger.info("Startup complete.")

    # ------------------------------------------------------------------
    # API entry points
    # ------------------------------------------------------------------

    def api_upload(
        self,
        log_file: UploadFile = File(..., description="Log file to index (CSV, XES or JSON)"),
        log_name: str = Form("example_log", description="Name for the log in storage"),
        storage_namespace: str = Form("siesta", description="Storage namespace / bucket prefix"),
        clear_existing: bool = Form(False, description="Delete everything stored for this log first"),
    ) -> Any:
        """Store a log file as a batch that waits to be indexed.

        Uploading does not change the log's indexes: call `run` to index all waiting batches.
        Files can be uploaded at any time, also while the log is being indexed.

        **Form fields:**
        - `log_file` *(file)* - CSV, XES or JSON file. JSON is an array of events, or one event per line. **Required.**
        - `log_name` *(str, default: `"example_log"`)* - name for the log in storage.
        - `storage_namespace` *(str, default: `"siesta"`)* - storage namespace / bucket prefix.
        - `clear_existing` *(bool, default: `false`)* - start the log over: first delete everything stored
          for it, i.e. its indexes, mined constraints and all earlier files, also those not indexed yet.
        """
        logger.info(f"{self.name} storing a file for '{log_name}' via API.")
        extension = Path(log_file.filename or "").suffix.lower().lstrip(".")
        if extension not in LOG_FORMATS:
            return {"code": 400, "message": f"Indexing: Unsupported file type '{extension}'. Use one of: {', '.join(LOG_FORMATS)}."}

        self.storage = get_storage_manager()
        self._load_index_config({"log_name": log_name, "storage_namespace": storage_namespace})
        log = self._log()

        self.storage.ensure_namespace(storage_namespace)
        if clear_existing:
            with log_lock(storage_namespace, log_name):
                if self._is_streaming():
                    return {"code": 400, "message": f"Indexing: Log '{log_name}' is being streamed."}
                if not self.storage.delete_log(log):
                    raise RuntimeError(f"Could not delete the existing log '{log_name}'.")

        batch = batch_name(log_file.filename)
        upload_log_file_object(self.index_config, log_file, batch)
        self.storage.add_pending_batch(log, batch)
        return {"code": 200, "message": "Indexing: File stored. Run indexing to add it to the log.", "batch": batch}

    def api_run(self, index_config: Annotated[IndexConfig, Body(openapi_examples={
        "batch": {
            "summary": "Index the uploaded files",
            "value": {
                "log_name": "example_log",
                "storage_namespace": "siesta",
                "lookback": "7d",
                "field_mappings": {
                    "csv": {
                        "trace_id": "trace_id",
                        "activity": "activity",
                        "start_timestamp": "timestamp",
                        "attributes": ["*"],
                    },
                },
            },
        },
        "composite_trace_id": {
            "summary": "Index the uploaded files with a composite trace_id",
            "value": {
                "log_name": "example_log",
                "storage_namespace": "siesta",
                "composite_separator": "::",
                "field_mappings": {
                    "csv": {
                        "trace_id": ["order_id", "region"],
                        "activity": "activity",
                        "start_timestamp": "timestamp",
                    },
                },
            },
        },
        "streaming": {
            "summary": "Kafka streaming",
            "value": {
                "log_name": "example_log",
                "storage_namespace": "siesta",
                "enable_streaming": True,
                "kafka_topic": "example_log",
                "field_mappings": {
                    "json": {
                        "trace_id": "trace_id",
                        "activity": "activity",
                        "start_timestamp": "timestamp",
                    },
                },
            },
        },
    })]) -> Any:
        """Index the uploaded files of a log, or start a Kafka streaming collector.

        Adds every file that was uploaded for the log and is not indexed yet, oldest first, to the
        sequence table, activity index, pairs index, and count table in storage. With
        `enable_streaming`, starts a Kafka-based streaming collector instead.

        Each file is indexed completely or not at all: if one fails, its events are removed again and
        it keeps waiting, together with the files after it. Run indexing again to retry, or remove the
        file with `delete_batch`.

        **Config fields:**
        - `log_name` *(str, default: `"example_log"`)* - name for the log in storage.
        - `storage_namespace` *(str, default: `"siesta"`)* - storage namespace / bucket prefix.
        - `clear_existing` *(bool, default: `false`)* - streaming only: first delete everything stored for the
          log, including its files. To start over with a file, set it when you upload the file.
        - `enable_streaming` *(bool, default: `false`)* - start a Kafka streaming collector instead of batch processing.
        - `kafka_topic` *(str, default: `"example_log"`)* - Kafka topic to consume in streaming mode; created if missing.
        - `kafka_starting_offsets` *(str, default: `"earliest"`)* - where a log's first streaming run starts:
          `"earliest"` also indexes the events already in the topic, `"latest"` only new ones. Later
          runs resume where the previous one stopped.
        - `lookback` *(str, default: `"7d"`)* - lookback window for incremental indexing (e.g. `"7d"`, `"30d"`).
        - `field_mappings` *(object)* - per-format mapping of Event fields to source column names.
          Formats: `xes`, `csv`, `json`. Each value is a source column name (str), or a list of
          column names to combine into one value (e.g. `"trace_id": ["order_id", "region"]`) -
          useful when a field, most commonly `trace_id`, is identified by a combination of
          columns. Use `"*"` in `attributes` list to capture all unmapped fields.
        - `trace_level_fields` *(list, default: `["trace_id"]`)* - fields extracted at trace level.
        - `composite_separator` *(str, default: `"::"`)* - separator used to join source column
          values when a `field_mappings` entry is a list of columns.
        - `timestamp_fields` *(list, default: `["start_timestamp"]`)* - fields to parse as Unix epoch seconds.
        """
        logger.info(f"{self.name} is running via API request.")

        self.siesta_config = get_system_config()
        self.storage = get_storage_manager()
        self._load_index_config(index_config.model_dump())

        # An indexing run that finds another one unfinished treats it as crashed and undoes it
        with log_lock(self.index_config["storage_namespace"], self.index_config["log_name"]):
            if self._is_streaming():
                return {"code": 400, "message": f"Indexing: Log '{self.index_config['log_name']}' is being streamed."}
            if self.index_config["enable_streaming"]:
                return self._start_streaming()
            return self._run_batches()

    def _start_streaming(self) -> Any:
        self.storage.initialize_db(self.index_config)
        try:
            self.storage.initialize_streaming_collector(self.index_config)
        except ConnectionError as e:
            logger.error(f"Indexing: {e}")
            return {"code": 503, "message": f"Indexing: {e}"}
        self.begin_builders(caller="api")
        logger.info("Indexing: Streaming collector initialized.")
        return {"code": 200, "message": "Indexing: Streaming collector initialized."}

    def _run_batches(self) -> Any:
        if self.index_config["clear_existing"]:
            return {"code": 400, "message": "Indexing: clear_existing would also delete the uploaded files. Set it when you upload a file instead."}
        if self._has_interrupted_stream():
            return {"code": 400, "message": f"Indexing: {self._interrupted_stream_message()}"}
        pending = self._pending_batches()
        if not pending:
            return {"code": 400, "message": f"Indexing: No uploaded files are waiting to be indexed for log '{self.index_config['log_name']}'. Upload one first."}

        logger.info(f"Indexing: Running indexing with args: {self.index_config}")
        start_time = time.time()
        self.storage.initialize_db(self.index_config)
        indexed = self.index_batches(pending)
        elapsed = str(time.time() - start_time)
        logger.info("Indexing: Batch processing completed in " + elapsed)
        return {"code": 200, "message": "Indexing: Batch processing completed.", "batches": indexed, "time": elapsed}

    def api_batches(
        self,
        log_name: str = Query(..., description="Name of the log"),
        storage_namespace: str = Query("siesta", description="Storage namespace"),
    ) -> Any:
        """List the uploaded files of a log that are not indexed yet, in the order they will be indexed.

        **Query params:**
        - `log_name` *(str)* - name of the log. **Required.**
        - `storage_namespace` *(str, default: `"siesta"`)* - storage namespace.
        """
        pending = get_storage_manager().list_pending_batches(MetaData(storage_namespace, log_name=log_name))
        return {"code": 200, "log_name": log_name, "storage_namespace": storage_namespace,
                "batches": [{"batch": b["batch"], "uploaded_at": b["uploaded_at"]} for b in pending]}

    def api_delete_batch(
        self,
        batch: str = Query(..., description="Batch to delete, as listed by `batches`"),
        log_name: str = Query(..., description="Name of the log"),
        storage_namespace: str = Query("siesta", description="Storage namespace"),
    ) -> Any:
        """Delete an uploaded file that is not indexed yet, e.g. because it cannot be parsed.

        **Query params:**
        - `batch` *(str)* - batch to delete, as listed by `batches`. **Required.**
        - `log_name` *(str)* - name of the log. **Required.**
        - `storage_namespace` *(str, default: `"siesta"`)* - storage namespace.
        """
        self.storage = get_storage_manager()
        self._load_index_config({"log_name": log_name, "storage_namespace": storage_namespace})
        log = self._log()
        with log_lock(storage_namespace, log_name):
            if batch not in [b["batch"] for b in self._pending_batches()]:
                return {"code": 404, "message": f"Indexing: Batch '{batch}' is not waiting to be indexed."}
            # Siesta may have been stopped while it was indexing this batch
            self.storage.rollback_indexing_step(log, UPLOAD_STEP)
            self.storage.remove_pending_batch(log, batch, delete_file=True)
        return {"code": 200, "message": f"Indexing: Batch '{batch}' deleted."}

    # ------------------------------------------------------------------
    # CLI entry point
    # ------------------------------------------------------------------

    def cli_run(self, args: Any, **kwargs: Any) -> Any:
        """
        Entry point for Indexing via the command line. Indexes the file at `log_path`, or the
        uploaded files if the configuration has no `log_path`.
        """
        logger.info(f"{self.name} is running with args: {args} and kwargs: {kwargs}")

        self.siesta_config = get_system_config()
        self.storage = get_storage_manager()

        parser = argparse.ArgumentParser(description="Siesta Indexing module")
        parser.add_argument('--index_config', type=str, help='Path to configuration JSON file', required=False)
        # Add optional arguments ...

        parsed_args, unknown_args = parser.parse_known_args(args)

        user_index_config = {}
        # Check if a config path is provided
        if parsed_args.index_config:
            config_path = parsed_args.index_config
            # Check if the provided path exists
            if not Path(config_path).exists():
                raise FileNotFoundError(f"Config file {config_path} not found.")

            # Load configuration
            try:
                with open(config_path, 'r') as f:
                    user_index_config = json.load(f)
                    logger.info(f"Configuration loaded from {config_path}")
            except Exception as e:
                raise RuntimeError(f"Error loading config from {config_path}: {e}")
        self._load_index_config(user_index_config)

        if not self.index_config["enable_streaming"] and not user_index_config.get("log_path"):
            result = self._run_batches()
            logger.info(result["message"])
            return result

        self.storage.initialize_db(self.index_config)
        if self.index_config["enable_streaming"]:
            self.storage.initialize_streaming_collector(self.index_config)

        self.begin_builders(caller="cli")

        if self.index_config["enable_streaming"]:
            logger.info("Awaiting streaming termination... Press Ctrl+C to stop.")
            get_spark_session().streams.awaitAnyTermination()

    # ------------------------------------------------------------------
    # Shared helpers
    # ------------------------------------------------------------------

    def _log(self) -> MetaData:
        """The configured log, without the totals that are stored for it."""
        return MetaData(
            storage_namespace=self.index_config["storage_namespace"],
            log_name=self.index_config["log_name"],
            storage_type=self.index_config.get("storage_type", "s3"),
        )

    def _pending_batches(self) -> list[Dict[str, Any]]:
        """Uploaded files that are not indexed yet. Takes one off the queue that was indexed just
        before Siesta was stopped, which only the journal of the last indexing step knows."""
        log = self._log()
        pending = []
        for batch in self.storage.list_pending_batches(log):
            if self.storage.get_indexing_step_state(log, UPLOAD_STEP, batch_id=batch["batch"]) == "done":
                self.storage.remove_pending_batch(log, batch["batch"])
            else:
                pending.append(batch)
        return pending

    def _is_streaming(self) -> bool:
        """Whether the configured log is being streamed. If only some of its queries are
        still running (one failed), they are stopped so that the stream can be restarted."""
        suffix = stream_name("", self.index_config["storage_namespace"], self.index_config["log_name"])
        active = [q for q in get_spark_session().streams.active if q.name and q.name.endswith(suffix)]
        if len(active) == 4:  # collector, sequence table, activity index, pairs tables
            return True
        for query in active:
            query.stop()
        return False

    def _has_interrupted_stream(self) -> bool:
        """Whether streaming stopped halfway through a batch, which only the stream can finish."""
        log = self._log()
        return any(self.storage.get_indexing_step_state(log, step) == "unfinished" for step in STREAM_STEPS)

    def _interrupted_stream_message(self) -> str:
        return (f"The stream of log '{self.index_config['log_name']}' was interrupted. Start it again so that it "
                "finishes its last batch before indexing a file, or upload a file with clear_existing to start over.")

    def _load_index_config(self, config: Dict[str, Any]):
        self.index_config = DEFAULT_INDEX_CONFIG.copy()
        self.index_config.update(config)

    def begin_builders(self, caller: str = "cli"):
        """Index the file at the configured log_path, or start the streams that index the events
        of the streaming collector."""
        self._load_metadata()

        if self.index_config.get("enable_streaming", False):
            self.storage.rollback_indexing_step(self.metadata, UPLOAD_STEP)
            seq_job = timed(build_sequence_table, "Indexing.", index_config=self.index_config, metadata=self.metadata)
            activity_job = timed(build_activity_index, "Indexing.", events_df=seq_job, metadata=self.metadata)
            build_last_checked_index_and_count_streamed(self.index_config, self.metadata, batch_activity_index_df=activity_job)
            return

        if self._has_interrupted_stream():
            raise RuntimeError(self._interrupted_stream_message())

        self._pending_batches()  # before the journal forgets which batch was the last one
        self._index_batch(uuid.uuid4().hex)
        release_spark_memory()

    def index_batches(self, batches: list[Dict[str, Any]]) -> list[str]:
        """Index uploaded files one after the other and return their names."""
        self._load_metadata()
        indexed = []
        for batch in batches:
            check_cancelled()
            self.index_config["log_path"] = batch["path"]
            try:
                self._index_batch(batch["batch"])
            except Exception as e:
                before = f" (indexed before it: {', '.join(indexed)})" if indexed else ""
                raise RuntimeError(f"Batch '{batch['batch']}' was not indexed and keeps waiting{before}: {e}") from e
            self.storage.remove_pending_batch(self.metadata, batch["batch"])
            indexed.append(batch["batch"])
        release_spark_memory()
        return indexed

    def _load_metadata(self):
        self.metadata = self.storage.read_metadata_table(self._log())

    def _index_batch(self, batch_id: str):
        """Add the events of the configured file to the log, completely or not at all."""
        if not self.storage.begin_indexing_step(self.metadata, UPLOAD_STEP, batch_id, UPLOAD_TABLES):
            return  # already indexed
        try:
            self._index_file()
            update_log_totals(self.metadata)
            self.storage.write_metadata_table(self.metadata)
        except Exception:
            logger.error("Indexing failed, removing the events of this file again.")
            try:
                with uncancellable():
                    self.storage.rollback_indexing_step(self.metadata, UPLOAD_STEP)
            except Exception as e:
                logger.error(f"Could not roll back; the next indexing run of this log will do it: {e}")
            raise
        self.storage.end_indexing_step(self.metadata, UPLOAD_STEP, batch_id)

    def _index_file(self):
        """Add the events of the configured file to all index tables."""
        seq_df = timed(build_sequence_table, "Indexing.", index_config=self.index_config, metadata=self.metadata)
        timed(build_activity_index, "Indexing.", events_df=seq_df, metadata=self.metadata)

        # pairs_df is cached inside build_last_checked_table
        pairs_df, _ = timed(build_last_checked_table, "Indexing.", self.index_config, self.metadata, batch_activity_index_df=seq_df)

        timed(build_pairs_index, "Indexing.", self.index_config, self.metadata, pairs_df)

        timed(build_count_table, "Indexing.", self.index_config, self.metadata, pairs_df)

        # Release the memory occupied by the cached tables now they are not needed
        pairs_df.unpersist()
        seq_df.unpersist()
