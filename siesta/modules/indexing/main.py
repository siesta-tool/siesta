"""
Indexing module: ingestion of event logs into the Siesta index tables.

Log files are uploaded as batches and indexed sequentially, or events are consumed continuously
from Kafka. The request model is defined in ``siesta.modules.index.config`` and the indexing
procedure in ``siesta.modules.index.runner``.
"""
import logging
from pathlib import Path
from typing import Annotated, Any, Dict

from fastapi import Body, File, Form, Query, UploadFile
from pydantic import BaseModel, ValidationError

from siesta.api.contract import BatchesResponse, IndexRunResponse, Message, UploadResponse
from siesta.core.interfaces import SiestaModule, bad_request
from siesta.core.sparkManager import get_spark_session
from siesta.core.taskManager import log_lock
from siesta.model.StorageModel import MetaData
from siesta.modules.index.builders import UPLOAD_STEP
from siesta.modules.index.config import DEFAULT_INDEX_CONFIG, IndexConfig  # noqa: F401 (re-exported)
from siesta.modules.index.parsers import LOG_FORMATS, batch_name, upload_log_file_object
from siesta.modules.index.runner import IndexRun

logger = logging.getLogger(__name__)


class Indexing(SiestaModule):
    """Indexing of event logs from uploaded files, local files or Kafka streams."""

    name = "indexer"
    version = "2.0.0"
    route_prefix = "indexing"

    def register_routes(self) -> SiestaModule.ApiRoutes | None:
        return {
            "upload": ("POST", self.api_upload, {"response": UploadResponse}),
            "run": ("POST", self.api_run, {"response": IndexRunResponse}),
            "batches": ("GET", self.api_batches, {"task": False, "response": BatchesResponse}),
            "delete_batch": ("DELETE", self.api_delete_batch, {"response": Message}),
        }

    def startup(self):
        logger.info("Startup complete.")

    def runner(self, config: BaseModel | Dict[str, Any]) -> IndexRun:
        """Create an indexing run from a request or configuration file.

        Args:
            config: The request, or a dictionary of settings; merged with the defaults.

        Raises:
            pydantic.ValidationError: If the configuration is invalid.
        """
        return IndexRun(self.merge_config(IndexConfig, config), self.system_config["storage_type"])

    # ------------------------------------------------------------------
    # API endpoints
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
            return bad_request(f"Indexing: Unsupported file type '{extension}'. Use one of: {', '.join(LOG_FORMATS)}.")

        run = self.runner({"log_name": log_name, "storage_namespace": storage_namespace})
        self.storage.ensure_namespace(storage_namespace)
        if clear_existing:
            with log_lock(storage_namespace, log_name):
                if run.is_streaming():
                    return bad_request(f"Indexing: Log '{log_name}' is being streamed.")
                if not self.storage.delete_log(run.log):
                    raise RuntimeError(f"Could not delete the existing log '{log_name}'.")

        batch = batch_name(log_file.filename)
        upload_log_file_object(run.config, log_file, batch)
        self.storage.add_pending_batch(run.log, batch)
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
        try:
            run = self.runner(index_config)
        except ValidationError as e:
            return bad_request(f"Indexing: Invalid config: {e}")

        # The log lock is required because an indexing run treats any unfinished step it
        # encounters as the remnant of a crash and rolls it back; a concurrent run would
        # otherwise have its work undone.
        with log_lock(run.log.storage_namespace, run.log.log_name):
            if run.is_streaming():
                return bad_request(f"Indexing: Log '{run.log.log_name}' is being streamed.")
            if run.config["enable_streaming"]:
                return run.start_streaming()
            return run.run_batches()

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
        pending = self.storage.list_pending_batches(MetaData(storage_namespace, log_name=log_name))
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
        run = self.runner({"log_name": log_name, "storage_namespace": storage_namespace})
        with log_lock(storage_namespace, log_name):
            if batch not in [b["batch"] for b in run.pending_batches()]:
                return {"code": 404, "message": f"Indexing: Batch '{batch}' is not waiting to be indexed."}
            # Roll back any partial indexing of this batch, in case Siesta stopped while
            # indexing it.
            self.storage.rollback_indexing_step(run.log, UPLOAD_STEP)
            self.storage.remove_pending_batch(run.log, batch, delete_file=True)
        return {"code": 200, "message": f"Indexing: Batch '{batch}' deleted."}

    # ------------------------------------------------------------------
    # Command-line interface
    # ------------------------------------------------------------------

    def cli_run(self, args: Any, **kwargs: Any) -> Any:
        """Index a log from the command line.

        Indexes the file at ``log_path`` or, if no ``log_path`` is configured, the pending
        uploaded files of the log. With ``enable_streaming``, starts the streaming queries and
        blocks until they terminate.
        """
        logger.info(f"{self.name} is running with args: {args} and kwargs: {kwargs}")
        user_config = self.cli_config(args, "index_config", required=False)
        run = self.runner(user_config)

        if not run.config["enable_streaming"] and not user_config.get("log_path"):
            result = run.run_batches()
            logger.info(result["message"])
            return result

        self.storage.initialize_db(run.config)
        if run.config["enable_streaming"]:
            self.storage.initialize_streaming_collector(run.config)
        run.begin_builders()

        if run.config["enable_streaming"]:
            logger.info("Awaiting streaming termination... Press Ctrl+C to stop.")
            get_spark_session().streams.awaitAnyTermination()
