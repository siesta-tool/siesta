"""
Execution of indexing runs.

``IndexRun`` indexes the events of a log in one of three ways: the uploaded files that are
pending for the log, processed sequentially; a local file given by ``log_path`` (command line);
or the streaming queries that index the events received by the Kafka collector.

Each file is indexed atomically: if indexing fails, the events already written for the file
are rolled back.
"""
import logging
import time
import uuid
from typing import Any, Dict

from siesta.core import events
from siesta.core.timing import timed
from siesta.core.sparkManager import get_spark_session
from siesta.core.storageFactory import get_storage_manager
from siesta.core.taskManager import check_cancelled, release_spark_memory, uncancellable
from siesta.model.StorageModel import MetaData
from siesta.modules.indexing.builders import (
    STREAM_STEPS, UPLOAD_STEP, UPLOAD_TABLES, build_activity_index, build_count_table,
    build_last_checked_index_and_count_streamed, build_last_checked_table, build_pairs_index,
    build_sequence_table, stream_name, update_log_totals,
)

logger = logging.getLogger(__name__)


class IndexRun:
    """A single indexing run of a log.

    Args:
        config: The merged index configuration (see ``siesta.modules.indexing.config.IndexConfig``).
        storage_type: The storage backend of the log.
    """

    def __init__(self, config: Dict[str, Any], storage_type: str = "s3"):
        self.config = config
        self.log = MetaData(storage_namespace=config["storage_namespace"], log_name=config["log_name"],
                            storage_type=storage_type)
        self.metadata: MetaData | None = None  # Stored metadata of the log, set by load_metadata().

    @property
    def storage(self):
        """The current storage manager."""
        return get_storage_manager()

    # ------------------------------------------------------------------
    # Entry points
    # ------------------------------------------------------------------

    def start_streaming(self) -> Dict[str, Any]:
        """Start the Kafka streaming collector and the streaming queries that index its events.

        Returns:
            A response body; status 503 if Kafka cannot be reached.
        """
        self.storage.initialize_db(self.config)
        try:
            self.storage.initialize_streaming_collector(self.config)
        except ConnectionError as e:
            logger.error(f"Indexing: {e}")
            return {"code": 503, "message": f"Indexing: {e}"}
        self.begin_builders()
        logger.info("Indexing: Streaming collector initialized.")
        return {"code": 200, "message": "Indexing: Streaming collector initialized."}

    def run_batches(self) -> Dict[str, Any]:
        """Index all pending uploaded files of the log.

        Returns:
            A response body listing the indexed batches; status 400 if the request is invalid,
            no files are pending, or an interrupted stream must be completed first.
        """
        if self.config["clear_existing"]:
            return {"code": 400, "message": "Indexing: clear_existing would also delete the uploaded files. Set it when you upload a file instead."}
        if self.has_interrupted_stream():
            return {"code": 400, "message": f"Indexing: {self.interrupted_stream_message()}"}
        pending = self.pending_batches()
        if not pending:
            return {"code": 400, "message": f"Indexing: No uploaded files are waiting to be indexed for log '{self.log.log_name}'. Upload one first."}

        logger.info(f"Indexing: Running indexing with args: {self.config}")
        start_time = time.time()
        self.storage.initialize_db(self.config)
        indexed = self.index_batches(pending)
        elapsed = str(time.time() - start_time)
        logger.info("Indexing: Batch processing completed in " + elapsed)
        return {"code": 200, "message": "Indexing: Batch processing completed.", "batches": indexed, "time": elapsed}

    def begin_builders(self) -> None:
        """Index the file at the configured ``log_path``, or, with ``enable_streaming``, start
        the streaming queries that index the events of the collector.

        Raises:
            RuntimeError: If an interrupted stream must be completed before a file is indexed.
        """
        self.load_metadata()

        if self.config.get("enable_streaming", False):
            self.storage.rollback_indexing_step(self.metadata, UPLOAD_STEP)
            seq_job = timed(build_sequence_table, "Indexing.", index_config=self.config, metadata=self.metadata)
            activity_job = timed(build_activity_index, "Indexing.", events_df=seq_job, metadata=self.metadata)
            build_last_checked_index_and_count_streamed(self.config, self.metadata, batch_activity_index_df=activity_job)
            return

        if self.has_interrupted_stream():
            raise RuntimeError(self.interrupted_stream_message())

        # Reconcile the pending queue before a new step overwrites the journal entry of the
        # previous upload step.
        self.pending_batches()
        self._index_batch(uuid.uuid4().hex)
        release_spark_memory()

    def index_batches(self, batches: list[Dict[str, Any]]) -> list[str]:
        """Index uploaded files sequentially.

        Each file is removed from the pending queue once indexed. A failed file remains pending.

        Returns:
            The batch ids of the indexed files.

        Raises:
            RuntimeError: If a file cannot be indexed. Files indexed before it remain indexed.
        """
        self.load_metadata()
        indexed = []
        for batch in batches:
            check_cancelled()
            self.config["log_path"] = batch["path"]
            try:
                self._index_batch(batch["batch"])
            except Exception as e:
                before = f" (indexed before it: {', '.join(indexed)})" if indexed else ""
                raise RuntimeError(f"Batch '{batch['batch']}' was not indexed and keeps waiting{before}: {e}") from e
            self.storage.remove_pending_batch(self.metadata, batch["batch"])
            indexed.append(batch["batch"])
        release_spark_memory()
        if indexed:
            events.publish("log.indexed", {"storage_namespace": self.metadata.storage_namespace,
                                           "log_name": self.metadata.log_name,
                                           "event_count": self.metadata.event_count, "batches": indexed})
        return indexed

    # ------------------------------------------------------------------
    # Log state
    # ------------------------------------------------------------------

    def load_metadata(self) -> MetaData:
        """Read the stored metadata of the log."""
        self.metadata = self.storage.read_metadata_table(self.log)
        return self.metadata

    def pending_batches(self) -> list[Dict[str, Any]]:
        """Return the uploaded files that have not been indexed yet.

        If Siesta stopped after a file was indexed but before it was removed from the queue,
        only the journal of the last indexing step records its completion. Such a file is
        removed from the queue here instead of being indexed again.
        """
        pending = []
        for batch in self.storage.list_pending_batches(self.log):
            if self.storage.get_indexing_step_state(self.log, UPLOAD_STEP, batch_id=batch["batch"]) == "done":
                self.storage.remove_pending_batch(self.log, batch["batch"])
            else:
                pending.append(batch)
        return pending

    def is_streaming(self) -> bool:
        """Return whether the log is being streamed.

        If only some of the streaming queries of the log are active (for example, because one
        of them failed), the remaining ones are stopped so that streaming can be restarted.
        """
        suffix = stream_name("", self.log.storage_namespace, self.log.log_name)
        active = [q for q in get_spark_session().streams.active if q.name and q.name.endswith(suffix)]
        if len(active) == 4:  # Collector, sequence table, activity index and pair tables.
            return True
        for query in active:
            query.stop()
        return False

    def has_interrupted_stream(self) -> bool:
        """Return whether a streaming step was interrupted mid-batch.

        Such a batch can be completed only by restarting the stream.
        """
        return any(self.storage.get_indexing_step_state(self.log, step) == "unfinished" for step in STREAM_STEPS)

    def interrupted_stream_message(self) -> str:
        """Return the error message reported when an interrupted stream blocks file indexing."""
        return (f"The stream of log '{self.log.log_name}' was interrupted. Start it again so that it "
                "finishes its last batch before indexing a file, or upload a file with clear_existing to start over.")

    # ------------------------------------------------------------------
    # Indexing of a single file
    # ------------------------------------------------------------------

    def _index_batch(self, batch_id: str) -> None:
        """Index the configured file atomically.

        The step is recorded in the indexing journal. On failure, the events written for the
        file are rolled back; if the rollback itself fails, it is completed by the next indexing
        run of the log.

        Args:
            batch_id: The id of the batch, used to detect files that were already indexed.
        """
        if not self.storage.begin_indexing_step(self.metadata, UPLOAD_STEP, batch_id, UPLOAD_TABLES):
            return  # Already indexed.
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

    def _index_file(self) -> None:
        """Add the events of the configured file to all index tables."""
        seq_df = timed(build_sequence_table, "Indexing.", index_config=self.config, metadata=self.metadata)
        timed(build_activity_index, "Indexing.", events_df=seq_df, metadata=self.metadata)

        # pairs_df is cached by build_last_checked_table.
        pairs_df, _ = timed(build_last_checked_table, "Indexing.", self.config, self.metadata, batch_activity_index_df=seq_df)
        timed(build_pairs_index, "Indexing.", self.config, self.metadata, pairs_df)
        timed(build_count_table, "Indexing.", self.config, self.metadata, pairs_df)

        # Release the cached tables, which are no longer needed.
        pairs_df.unpersist()
        seq_df.unpersist()
