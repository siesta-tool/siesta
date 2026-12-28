"""Builders for the index tables of a log: sequence table, activity index, last-checked table,
pairs index and count table.

Each builder supports a batch mode, which indexes an uploaded log file, and a streaming mode,
which starts a Spark streaming query that indexes events as they arrive.
"""
from typing import Any, Dict, Tuple
import threading
import time

from pyspark.sql import DataFrame, functions as F
from siesta.core import events
from siesta.core.fileManager import get_file_manager
from siesta.core.sparkManager import get_spark_session
from siesta.core.storageFactory import get_storage_manager
from siesta.model.DataModel import Event, EventConfig
from siesta.model.StorageModel import MetaData
from siesta.modules.indexing.parsers import SEQUENCE_STEP, process_events_batch, process_event_log
from pyspark.sql.functions import col, from_json
from pyspark.sql.streaming.query import StreamingQuery
from siesta.modules.indexing.computations import extract_last_checked_and_all_pairs, extract_counts
from pyspark.sql.functions import min
import logging
logger = logging.getLogger(__name__)


# Atomic indexing steps (see StorageManager.begin_indexing_step) and the tables each one writes.
# The metadata table belongs to no step, because update_log_totals derives it from the other tables.
UPLOAD_STEP = "upload"
UPLOAD_TABLES = ["sequence_table", "trace_metadata_table", "activity_index",
                 "last_checked_table", "pairs_index", "count_table"]
PAIRS_STEP = "stream_pairs"
PAIRS_TABLES = ["last_checked_table", "pairs_index", "count_table"]
STREAM_STEPS = (SEQUENCE_STEP, PAIRS_STEP)


def update_log_totals(metadata: MetaData) -> None:
    """Set the totals of the log (events, traces, pairs, time range) from its stored tables.

    The totals are recomputed from the tables rather than accumulated per batch, since
    accumulation would become incorrect whenever a batch is repeated or interrupted.
    The metadata object is updated in place but not written to storage.

    Args:
        metadata: Metadata of the log, updated in place.
    """
    storage = get_storage_manager()
    totals = storage.read_sequence_table(metadata).agg(
        F.count("*").alias("events"),
        F.sum((F.col("position") == 0).cast("int")).alias("traces"),
        F.min("start_timestamp").alias("first"),
        F.max("start_timestamp").alias("last"),
    ).collect()[0]
    metadata.event_count = totals["events"]
    metadata.trace_count = totals["traces"] or 0
    metadata.first_timestamp = totals["first"]
    metadata.last_timestamp = totals["last"]
    metadata.pair_count = storage.read_pairs_index(metadata).count()


def stream_name(step: str, storage_namespace: str, log_name: str) -> str:
    """Return the name of a streaming query of a log.

    Spark requires the names of active streaming queries to be unique; including the
    namespace and log name allows several logs to be streamed concurrently.
    """
    return f"{step}:{storage_namespace}/{log_name}"


def _log_ttq_batch(index_config: Dict, micro_batch_df: DataFrame, batch_id: int, commit_time: float) -> None:
    """Log the time-to-queryable (TTQ) of a micro-batch, for experiments only.

    Emits one record per micro-batch measuring the delay between the moment an event
    was handed to the Kafka producer (its ``_produced_at`` wall-clock marker, carried
    as an attribute) and ``commit_time``, the moment the count table write of the batch
    completed and the batch became visible to detection and statistics queries.

    The function is a no-op unless ``index_config['ttq_logging']`` is truthy, so the
    regular ingestion path is unaffected. The caller must capture ``commit_time``
    immediately after the count table write; the aggregation performed here runs
    afterwards and does not affect the measurement. Failures are logged as warnings
    and never propagate to the ingestion path.

    Args:
        index_config: Index configuration; reads ``ttq_logging``, ``ttq_lambda`` and
            ``ttq_log_path``.
        micro_batch_df: Events of the micro-batch.
        batch_id: Identifier of the streaming batch.
        commit_time: Wall-clock time at which the count table write completed.
    """
    if not index_config.get("ttq_logging", False):
        return
    try:
        from pyspark.sql.functions import (
            count as _count, min as _min, max as _max, avg as _avg,
        )
        produced_at = col("attributes")["_produced_at"].cast("double")
        lam_col = col("attributes")["_lambda"].cast("double")
        stats = micro_batch_df.select(
            _count("*").alias("n"),
            _min(produced_at).alias("min_pa"),
            _max(produced_at).alias("max_pa"),
            _avg(produced_at).alias("avg_pa"),
            _max(lam_col).alias("lam"),
        ).collect()[0]

        n_events = stats["n"] or 0
        avg_pa = stats["avg_pa"]
        min_pa = stats["min_pa"]
        if not n_events or avg_pa is None or min_pa is None:
            # The batch contains no instrumented events (e.g. during warm-up).
            return

        # The arrival rate (lambda) carried in the payload takes precedence over the configuration.
        lam = stats["lam"]
        if lam is None:
            lam = index_config.get("ttq_lambda", -1)

        batch_ttq_avg = commit_time - float(avg_pa)
        batch_ttq_tail = commit_time - float(min_pa)  # The earliest event has the largest delay.

        logger.info(
            f"ttq_batch lambda={lam:g} batch_id={batch_id} n_events={n_events} "
            f"avg_ttq={batch_ttq_avg:.6f} tail_ttq={batch_ttq_tail:.6f} "
            f"commit_time={commit_time:.6f}"
        )

        ttq_log_path = index_config.get("ttq_log_path")
        if ttq_log_path:  # Written to <output_dir>/logs; only the base name of the path is used.
            files = get_file_manager()
            files.append_csv(
                files.log_path(ttq_log_path),
                ["lambda", "batch_id", "n_events", "avg_ttq", "tail_ttq", "commit_time"],
                [f"{lam:g}", batch_id, n_events, f"{batch_ttq_avg:.6f}", f"{batch_ttq_tail:.6f}", f"{commit_time:.6f}"],
            )
    except Exception as e:  # Instrumentation must never interrupt ingestion.
        logger.warning(f"ttq_batch logging failed for batch {batch_id}: {e}")



def build_sequence_table(index_config: Dict, metadata: MetaData) -> DataFrame | StreamingQuery:
    """Build the sequence table of a log in batch or streaming mode.

    In batch mode the configured log file is parsed and stored. In streaming mode a
    streaming query is started that reads JSON events from the streaming collector path
    and stores each micro-batch.

    Args:
        index_config: Index configuration; ``enable_streaming`` selects the mode.
        metadata: Metadata of the log being indexed.
    
    Returns:
        The parsed events in batch mode, or the started StreamingQuery in streaming mode.
    """
    logger.info("Building Sequence Table...")

    if index_config.get("enable_streaming", False):

        schema = EventConfig.from_preprocess_config(index_config, "json").get_source_schema()
    
        storage = get_storage_manager()
        spark = get_spark_session()

        event_stream_agg = (spark.readStream
        .format("json")     
        .schema(schema)
        .option("schemaInference", "true")
        .option("columnNameOfCorruptRecord", "_corrupt_record") 
        .load(storage.get_steaming_collector_path(index_config))) 

        def process_microbatch(batch_df, batch_id):
            process_events_batch(index_config, batch_df, batch_id, metadata)

        write_seq_job = (event_stream_agg.writeStream
            .queryName(stream_name("build_sequence_table", metadata.storage_namespace, metadata.log_name))
            .foreachBatch(process_microbatch)
            .outputMode("append")
            .option("checkpointLocation", storage.get_checkpoint_location(metadata, "sequence_table"))
            .start())
        return write_seq_job
    
    else:
        return process_event_log(index_config, metadata)


def _missing_in_activity_index(events_df: DataFrame, metadata: MetaData) -> DataFrame:
    """Return the events that are stored in the sequence table but absent from the activity index.

    The streaming query of a log also observes the changes that uploads made to its sequence
    table. Events written by an upload are either already in the activity index or, if the
    upload failed, have been removed from the sequence table again; neither must be indexed.
    """
    storage = get_storage_manager()

    def same_event(other: DataFrame):
        return (
            (events_df["trace_id"] == other["trace_id"])
            & (events_df["activity"] == other["activity"])
            & (events_df["position"] == other["position"])
            & events_df["start_timestamp"].eqNullSafe(other["start_timestamp"])
        )

    stored = storage.read_sequence_table(metadata)
    indexed = storage.read_activity_index(metadata)
    return events_df.join(stored, same_event(stored), "left_semi").join(indexed, same_event(indexed), "left_anti")


def build_activity_index(metadata: MetaData, events_df: DataFrame | StreamingQuery) -> DataFrame | StreamingQuery:
    """Build the activity index of a log in batch or streaming mode.

    In streaming mode a streaming query is started that reads the sequence table as a
    Delta stream and appends each micro-batch to the activity index.
    
    Args:
        metadata: Metadata of the log being indexed.
        events_df: Parsed events (batch mode) or the sequence table StreamingQuery
            (streaming mode).

    Returns:
        The input events in batch mode, or the started StreamingQuery in streaming mode.
    """
    logger.info("Building Activity Index Table...")
    
    storage = get_storage_manager()
    
    if isinstance(events_df, StreamingQuery):        

        sequence_table_df = (get_spark_session().readStream
        .format("delta")
        .option("skipChangeCommits", "true")  # Ignore commits that rewrite files, such as the rollback of an upload.
        .load(metadata.sequence_table_path)) 

        def process_microbatch(batch_df, batch_id):
            if storage.get_indexing_step_state(metadata, UPLOAD_STEP) is not None:
                batch_df = _missing_in_activity_index(batch_df, metadata)
            storage.write_activity_index(batch_df, metadata, batch_id=batch_id)


        write_activity_index_job = (sequence_table_df.writeStream
            .queryName(stream_name("build_activity_index", metadata.storage_namespace, metadata.log_name))
            .foreachBatch(process_microbatch)
            .outputMode("append")
            .option("checkpointLocation", storage.get_checkpoint_location(metadata, "activity_index"))
            .start())
        return write_activity_index_job

    else:

        storage.write_activity_index(events_df=events_df, metadata=metadata)

        return events_df


def build_pairs_index(index_config: Dict, metadata: MetaData, batch_pairs_index_df: DataFrame | StreamingQuery):
    """Write the pairs extracted from a batch to the pairs index.

    In streaming mode the pairs index is written by the query started in
    build_last_checked_index_and_count_streamed, so nothing is done here.

    Args:
        index_config: Index configuration.
        metadata: Metadata of the log being indexed.
        batch_pairs_index_df: Pairs of the batch, or a StreamingQuery in streaming mode.

    Returns:
        The input pairs in batch mode, or None in streaming mode.
    """
    logger.info("Building Index Table...")
    storage = get_storage_manager()

    if isinstance(batch_pairs_index_df, StreamingQuery):
        # The streaming query of build_last_checked_index_and_count_streamed writes the pairs index.
        logger.info("Pairs index handled by streaming job, skipping.")
        return None
    else:
        storage.write_pairs_index(new_pairs=batch_pairs_index_df, metadata=metadata)
        return batch_pairs_index_df


def build_count_table(index_config: Dict, metadata: MetaData, batch_pairs_index_df: DataFrame):
    """Compute the counts of the pairs extracted from a batch and write them to the count table.

    In streaming mode the count table is written by the query started in
    build_last_checked_index_and_count_streamed, so nothing is done here.

    Args:
        index_config: Index configuration.
        metadata: Metadata of the log being indexed.
        batch_pairs_index_df: Pairs of the batch, or a StreamingQuery in streaming mode.

    Returns:
        The computed counts in batch mode, or None in streaming mode.
    """
    logger.info("Building Count Table...")
    
    storage = get_storage_manager()

    if isinstance(batch_pairs_index_df, StreamingQuery):
        # The streaming query of build_last_checked_index_and_count_streamed writes the count table.
        logger.info("Count table handled by streaming job, skipping.")
        return None
    else:
        count_table = extract_counts(batch_pairs_index_df)
        
        storage.write_count_table(count_df=count_table, metadata=metadata)
        return count_table



def build_last_checked_table(index_config: Dict, metadata: MetaData, batch_activity_index_df: DataFrame) -> Tuple[DataFrame, DataFrame]:
    """Extract the pairs of a batch and update the last-checked table.

    Only the traces touched by the batch are re-examined, starting from their previous
    last-checked entries and limited by the configured lookback.

    Args:
        index_config: Index configuration; ``lookback`` defaults to "7d".
        metadata: Metadata of the log being indexed.
        batch_activity_index_df: Events of the batch.

    Returns:
        A tuple (pairs_df, last_checked_df). pairs_df is cached for the subsequent
        pairs index and count table writes.
    """
    logger.info("Building Last Checked Table...")

    storage = get_storage_manager()
    lookback = index_config.get("lookback", "7d")

    updated_trace_ids = batch_activity_index_df.select("trace_id").distinct()
    batch_min_ts = batch_activity_index_df.agg(min("start_timestamp")).collect()[0][0]
    batch_min_pos = batch_activity_index_df.agg(min("position")).collect()[0][0]

    previous_last_checked = (
        storage.read_last_checked_table(metadata)
        .join(updated_trace_ids, on="trace_id", how="inner")
    )
    sequence_df = (
        storage.read_sequence_table(metadata)
        .join(updated_trace_ids, on="trace_id", how="inner")
    )

    pairs_df, last_checked_df = extract_last_checked_and_all_pairs(
        updated_sequence_table_DF=sequence_df,
        previous_last_checked=previous_last_checked,
        lookback=lookback,
        batch_min_ts=batch_min_ts,
        batch_min_pos=batch_min_pos
    )

    # Cache pairs_df so that the costly cogroup is not recomputed by the subsequent
    # pairs index and count table writes.
    pairs_df.cache()

    storage.write_last_checked_table(last_checked_df, metadata)
    return pairs_df, last_checked_df


def build_last_checked_index_and_count_streamed(index_config: Dict, metadata: MetaData, batch_activity_index_df: StreamingQuery) -> StreamingQuery:
    """Start the streaming query that maintains the last-checked table, pairs index and count table.

    In streaming mode all three tables are written here, because the pairs of a micro-batch
    exist only within the foreachBatch function. Each micro-batch is processed as one atomic
    indexing step, and the log totals in the metadata table are refreshed with it.

    Args:
        index_config: Index configuration; ``lookback`` defaults to "7d".
        metadata: Metadata of the log being indexed.
        batch_activity_index_df: The activity index StreamingQuery (not read; the query
            reads the sequence table as a Delta stream).

    Returns:
        The started StreamingQuery.
    """
    logger.info("Building Last Checked Table...")

    storage = get_storage_manager()
    lookback = index_config.get("lookback", "7d")

    sequence_stream_df = (
            get_spark_session().readStream
            .format("delta")
            .option("skipChangeCommits", "true")  # Ignore commits that rewrite files, such as the rollback of an upload.
            .load(metadata.sequence_table_path)
        )

    def process_batch(micro_batch_df: DataFrame, batch_id: int):
        if micro_batch_df.isEmpty():
            return
        if not storage.begin_indexing_step(metadata, PAIRS_STEP, batch_id, PAIRS_TABLES):
            return

        batch_min_ts = micro_batch_df.agg(min("start_timestamp")).collect()[0][0]
        batch_min_pos = micro_batch_df.agg(min("position")).collect()[0][0]
        updated_trace_ids = micro_batch_df.select("trace_id").distinct()

        previous_last_checked = (
            storage.read_last_checked_table(metadata)
            .join(updated_trace_ids, on="trace_id", how="inner")
        )
        sequence_df = (
            storage.read_sequence_table(metadata)
            .join(updated_trace_ids, on="trace_id", how="inner")
        )

        pairs_df, last_checked_df = extract_last_checked_and_all_pairs(
            updated_sequence_table_DF=sequence_df,
            previous_last_checked=previous_last_checked,
            lookback=lookback,
            batch_min_ts=batch_min_ts,
            batch_min_pos=batch_min_pos
        )

        # Cache pairs_df so that the cogroup is not recomputed for each write.
        pairs_df.cache()

        # All three tables that depend on the pairs are written here, because pairs_df
        # exists only within this foreachBatch call.
        storage.write_last_checked_table(last_checked_df, metadata)
        # The new trace count is published before the pairs, because concurrent queries
        # divide by it and a stale count would yield a support greater than 1.
        update_log_totals(metadata)
        storage.write_metadata_table(metadata)
        storage.write_pairs_index(new_pairs=pairs_df, metadata=metadata)

        count_df = extract_counts(pairs_df)
        storage.write_count_table(count_df=count_df, metadata=metadata)

        # Queryability boundary: the count table write above is the last of the five
        # index structures to be persisted, and it is the table read by detection and
        # statistics queries. The commit instant is captured before any further work.
        commit_time = time.time()

        pairs_df.unpersist()

        metadata.pair_count = storage.read_pairs_index(metadata).count()
        storage.write_metadata_table(metadata)

        storage.end_indexing_step(metadata, PAIRS_STEP, batch_id)
        events.publish("log.indexed", {"storage_namespace": metadata.storage_namespace,
                                       "log_name": metadata.log_name, "event_count": metadata.event_count,
                                       "batches": [f"stream:{batch_id}"]})

        # Time-to-queryable instrumentation; a no-op unless ttq_logging is set.
        _log_ttq_batch(index_config, micro_batch_df, batch_id, commit_time)


    job = (
        sequence_stream_df.writeStream
        .queryName(stream_name("build_pairs_tables", metadata.storage_namespace, metadata.log_name))
        .foreachBatch(process_batch)
        .option("checkpointLocation", storage.get_checkpoint_location(metadata, "last_checked"))
        .start()
    )
    return job