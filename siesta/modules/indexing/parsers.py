"""Parsers that convert event logs into the Event schema and store them in the sequence table.

Supports XES, CSV and JSON log files as well as streaming batches received from Kafka.
Event positions are assigned per trace and continue from the positions already stored.
"""
from typing import Any, Dict
import pandas as pd
from lxml import etree
from siesta.core.fileManager import get_file_manager
from siesta.core.sparkManager import get_spark_session
from siesta.core.storageFactory import get_storage_manager
from siesta.model.DataModel import Event, EventConfig
from pyspark.sql import SparkSession, DataFrame, functions as F
from pyspark.sql.types import StringType, IntegerType, MapType, StructType, StructField
from pyspark.sql.functions import monotonically_increasing_id
from datetime import datetime, timezone
import os
import re
import time
from pyspark.sql.window import Window
from pyspark.sql.functions import row_number
import logging

logger = logging.getLogger(__name__)

from siesta.model.StorageModel import MetaData

# File formats accepted for a log batch.
LOG_FORMATS = ("csv", "xes", "json")

# Name of the atomic indexing step that stores a streaming batch
# (see StorageManager.begin_indexing_step).
SEQUENCE_STEP = "stream_sequence"

def update_event_positions(eventsDF: DataFrame, metadata: MetaData):
    """Offset batch-local event positions by the positions already stored for each trace.

    Each event's position is shifted by the trace's stored maximum position plus one, and
    the trace metadata table is overwritten with the new maximum position per trace.

    Args:
        eventsDF: Events of the batch, with positions numbered from 0 within each trace.
        metadata: Metadata of the log being indexed.

    Returns:
        The events with positions that continue the stored traces. The DataFrame is
        locally checkpointed so that it no longer depends on the overwritten table.
    """
    storage_manager = get_storage_manager()
    eventsDF = eventsDF.sort("start_timestamp")
    # Cache the current trace metadata so that it is not re-read after it has been overwritten.
    trace_metadata_table = storage_manager.read_trace_metadata_table(metadata).cache()
    try:
        trace_metadata_table.count()  # Materialise the cache before the table is overwritten.
        updated_events_df = eventsDF\
            .join(trace_metadata_table, on="trace_id", how="left")\
            .withColumn("position", F.col("position") + F.coalesce(F.col("max_pos"), F.lit(-1)) + 1)\
            .drop("max_pos")\
            .localCheckpoint()  # Materialise to remove the lineage dependency on the trace metadata table.
        updates_to_apply = updated_events_df.groupBy("trace_id").agg(F.max("position").alias("max_pos"))

        updated_metadata_table = trace_metadata_table\
            .join(updates_to_apply, on="trace_id", how="outer")\
            .select("trace_id",F.coalesce(updates_to_apply["max_pos"], trace_metadata_table["max_pos"])\
            .alias("max_pos"))

        storage_manager.write_trace_metadata_table(updated_metadata_table, metadata)
    finally:
        # Release the cache on failure as well, so that a retry reads the table afresh.
        trace_metadata_table.unpersist()

    return updated_events_df
    
def process_events_batch(preprocess_config: Dict, batch_df, batch_id=None, metadata: MetaData = None) -> DataFrame | None:
    """Parse a streaming batch of events and append it to the sequence table.

    Spark re-delivers a batch whose completion it could not confirm under the same
    batch_id; a batch that was already stored completely is therefore skipped.

    Args:
        preprocess_config: Preprocess configuration of the log.
        batch_df: DataFrame containing the batch of raw events.
        batch_id: Identifier of the streaming batch.
        metadata: Metadata of the log being indexed.

    Raises:
        Exception: Any error raised while processing the batch is re-raised, so that the
            streaming query fails instead of committing the batch.
    """
    if batch_df.isEmpty():
        return
    try:
        storage = get_storage_manager()
        # Only the trace metadata table is rolled back on retry; the sequence table is not,
        # because other streams read from it. A repeated batch receives the same positions
        # again, so write_sequence_table skips the events that are already stored.
        if not storage.begin_indexing_step(metadata, SEQUENCE_STEP, batch_id, ["trace_metadata_table"]):
            return
        event_config = EventConfig.from_preprocess_config(preprocess_config, "json")
        events_df = _parse_rows(event_config, batch_df)

        events_df = update_event_positions(events_df, metadata)

        storage.write_sequence_table(events_df, metadata)
        storage.end_indexing_step(metadata, SEQUENCE_STEP, batch_id)
        events_df.unpersist()  # Release checkpointed data
    except Exception as e:
        batch_info = f"batch {batch_id}" if batch_id is not None else "batch"
        logger.error(f"Error processing {batch_info}: {e}")
        # Fail the streaming query, since returning would commit the batch and lose its events.
        raise



def _cast_value_by_schema(field_name: str, value, config: EventConfig):
    """Cast a value to the type of the corresponding field in the Event schema.
    
    Args:
        field_name: Name of the Event field.
        value: Raw value to cast.
        config: Event configuration, used to identify timestamp fields.
    
    Returns:
        The value cast to the field type, or None if the conversion fails. Fields that are
        not part of the Event schema are returned as strings.
    """
    if value is None:
        return None
    
    schema = Event.get_schema()
    field_type = None
    
    for field in schema.fields:
        if field.name == field_name:
            field_type = field.dataType
            break
    
    if field_type is None:
        return str(value)
    
    if isinstance(field_type, IntegerType):
        if config.is_timestamp_field(field_name):
            try:
                if isinstance(value, datetime):
                    if value.tzinfo is None:
                        value = value.replace(tzinfo=timezone.utc)
                    return int(value.timestamp())
                elif isinstance(value, str):
                    dt = datetime.fromisoformat(value.replace('Z', '+00:00'))
                    if dt.tzinfo is None:
                        dt = dt.replace(tzinfo=timezone.utc)
                    return int(dt.timestamp())
            except (ValueError, TypeError):
                return None
        try:
            return int(value)
        except (ValueError, TypeError):
            return None
    elif isinstance(field_type, StringType):
        return str(value)
    elif isinstance(field_type, MapType):
        # Attribute maps must contain string keys and string values.
        if isinstance(value, dict):
            return {str(k): str(v) for k, v in value.items()}
        return {}
    
    return value


def process_event_log(preprocess_config: dict, metadata: MetaData) -> DataFrame:
    """Parse the log file named in the configuration and append its events to the sequence table.

    A local file is first uploaded to storage; any other path is assumed to be a storage
    URI (e.g. s3a://...). The format is determined by the file extension.

    Args:
        preprocess_config: Preprocess configuration; must contain "log_path".
        metadata: Metadata of the log being indexed.

    Returns:
        The parsed events with their final positions.

    Raises:
        ValueError: If no log path is configured or the format is not supported.
        RuntimeError: If the Spark session or the storage manager is not initialised.
    """
    log_path = preprocess_config.get("log_path")
    if not log_path:
        raise ValueError("Log path not specified in configuration")
    filename = batch_name(log_path)
    spark = get_spark_session()
    if spark is None:
        raise RuntimeError("Spark session is not initialized.")
    
    storage = get_storage_manager()
    if not storage:
        raise RuntimeError("Storage manager is not initialized.")
    
    # A path that exists locally is uploaded to storage first.
    if os.path.exists(log_path):
        logger.info(f"Uploading {log_path} to storage...")
        log_path = storage.upload_file(preprocess_config, log_path, filename)
        logger.info(f"File uploaded to: {log_path}")
    
    # Otherwise the path is assumed to refer to storage already (e.g. s3a://...).

    _, ext = os.path.splitext(filename)
    log_format = ext.lower().lstrip('.')
    
    if log_format == 'xes':
        events_df = parse_xml(log_path, spark, preprocess_config)
    elif log_format == 'csv':
        events_df = parse_csv(log_path, spark, preprocess_config)
    elif log_format == 'json':
        events_df = parse_json(log_path, spark, preprocess_config)
    else:
        raise ValueError(f"Unsupported log format: {log_format}")
    
    events_df = update_event_positions(events_df, metadata)

    storage.write_sequence_table(events_df, metadata)
    return events_df


def parse_xml(storage_path: str, spark: SparkSession, preprocess_config: dict) -> DataFrame:
    """Parse an XES log file with lxml's iterparse in a single streaming pass.

    XML files are not splittable, so Spark's XML reader would process the file in a single
    partition while adding schema-inference overhead and costly nested-array operations.
    lxml (a C library) streams through the same file 10-50x faster and produces a flat
    list of events, which is converted to a Spark DataFrame via Arrow.

    Args:
        storage_path: Path to the XES file (local path or s3a:// URI).
        spark: Active Spark session.
        preprocess_config: Preprocess configuration dictionary.

    Returns:
        DataFrame matching Event.get_schema().
    """
    
    eventConfig = EventConfig.from_preprocess_config(preprocess_config, "xes")

    # --- Local file resolution (lxml requires a local file or a file-like object) ---
    local_path = _resolve_to_local_path(storage_path, spark)

    # --- Field-to-XES-key lookups ---
    trace_fields = eventConfig.get_trace_fields()   # e.g. {'trace_id': 'concept:name'} or {'trace_id': ['concept:name', 'org:resource']}
    event_fields = eventConfig.get_event_fields()    # e.g. {'activity': 'concept:name', 'start_timestamp': 'time:timestamp', 'position': None}
    timestamp_fields = eventConfig.timestamp_fields  # e.g. {'start_timestamp'}
    schema_type_map = {f.name: f.dataType for f in Event.get_schema().fields}

    def _is_single_valued(field_name: str) -> bool:
        """Return whether the field accepts only its first source component."""
        # Concatenating several XES attribute values is meaningless for timestamp and
        # integer fields, so only the first component is used for them.
        if eventConfig.is_timestamp_field(field_name):
            return True
        return isinstance(schema_type_map.get(field_name), IntegerType)

    # Ordered source keys per field; a key's list index is its component index in a composite mapping.
    trace_components = {f: keys for f, v in trace_fields.items() if (keys := EventConfig.as_source_keys(v))}
    event_components = {f: keys for f, v in event_fields.items() if (keys := EventConfig.as_source_keys(v))}

    # Inverse mapping: XES key -> [(field_name, component_index), ...].
    trace_key_map: dict[str, list[tuple[str, int]]] = {}
    for field_name, keys in trace_components.items():
        for idx, k in enumerate(keys):
            trace_key_map.setdefault(k, []).append((field_name, idx))

    event_key_map: dict[str, list[tuple[str, int]]] = {}
    for field_name, keys in event_components.items():
        for idx, k in enumerate(keys):
            event_key_map.setdefault(k, []).append((field_name, idx))

    def _join_components(field_name: str, keys: list[str], parts: dict[int, Any]) -> Any:
        """Combine the raw component values of one field into its final value.

        Missing components are skipped rather than treated as an error; a field with no
        component present yields None, in the same way as an unmapped XES key.
        """
        if not parts:
            return None
        if _is_single_valued(field_name):
            if len(keys) > 1 and len(parts) > 1:
                logger.warning(
                    f"Field '{field_name}' only supports a single source column in XES; "
                    f"using '{keys[0]}', ignoring {keys[1:]}."
                )
            v = parts.get(0)
            if v and field_name in timestamp_fields:
                v = v[:19]  # Truncate to an ISO 8601 timestamp with second precision.
            return v
        present_vals = [parts[i] for i in sorted(parts)]
        return present_vals[0] if len(present_vals) == 1 else eventConfig.composite_separator.join(present_vals)

    # Source keys that are mapped to Event fields are excluded from the attributes.
    mapped_source_keys = frozenset(eventConfig.all_source_keys())
    collect_attrs = bool(eventConfig.attributes_mapping)
    attrs_wildcard = collect_attrs and "*" in eventConfig.attributes_mapping
    attrs_keep_keys = (
        frozenset(eventConfig.attributes_mapping) - mapped_source_keys
        if collect_attrs and not attrs_wildcard
        else frozenset()
    )

    # --- XES attribute tags ---
    XES_ATTR_TAGS = frozenset(('string', 'date', 'int', 'float', 'boolean'))

    # --- Parse state ---
    logger.info(f"Parsing XES file with lxml iterparse: {storage_path}")

    activities = []
    trace_ids = []
    positions = []
    timestamps = []
    attr_dicts = []

    cur_trace_vals: dict = {}  # Trace-level field values of the current trace.
    cur_position = 0


    def iter_no_ns(path):
        """Yield iterparse events with the XML namespace removed from each element tag."""
        for event, elem in etree.iterparse(path, events=('start', 'end')):
            # Strip the "{namespace}" prefix so that tags can be compared by local name.
            if '}' in elem.tag:
                elem.tag = elem.tag.split('}', 1)[1] 
            yield event, elem

    # --- Streaming parse ---
    context = iter_no_ns(local_path)

    for action, elem in context:
        
        if action == 'start' and elem.tag == 'trace':
            cur_trace_vals = {}
            cur_position = 0
            continue

        if action == 'end' and elem.tag == 'event':
            evt_partial: dict[str, dict[int, Any]] = {}
            attrs: dict = {}

            for child in elem:
                if child.tag in XES_ATTR_TAGS:
                    k = child.get('key')
                    v = child.get('value')

                    if k in event_key_map:
                        for field_name, idx in event_key_map[k]:
                            evt_partial.setdefault(field_name, {})[idx] = v
                    elif collect_attrs:
                        if attrs_wildcard and k not in mapped_source_keys:
                            attrs[k] = str(v) if v is not None else None
                        elif k in attrs_keep_keys:
                            attrs[k] = str(v) if v is not None else None

            evt_vals = {
                field_name: _join_components(field_name, keys, evt_partial.get(field_name, {}))
                for field_name, keys in event_components.items()
            }

            activities.append(evt_vals.get('activity'))
            trace_ids.append(None)  # Backfilled when the trace element ends.
            positions.append(cur_position)
            timestamps.append(evt_vals.get('start_timestamp'))
            attr_dicts.append(attrs)
            cur_position += 1
            elem.clear()

        elif action == 'end' and elem.tag == 'trace':
            # Trace-level fields are read from the direct children of the trace element.
            trace_partial: dict[str, dict[int, Any]] = {}
            found_keys = 0
            for child in elem:
                if child.tag in XES_ATTR_TAGS:
                    k = child.get('key')
                    if k in trace_key_map:
                        found_keys += 1
                        for field_name, idx in trace_key_map[k]:
                            trace_partial.setdefault(field_name, {})[idx] = child.get('value')
                if found_keys == len(trace_key_map):
                    break  # All distinct trace-level source keys have been found.

            for field_name, keys in trace_components.items():
                value = _join_components(field_name, keys, trace_partial.get(field_name, {}))
                if value is not None:
                    cur_trace_vals[field_name] = value

            # Trace-level values are known only once the trace element ends, so the trace
            # identifier is backfilled into the events of this trace collected so far.
            trace_id = cur_trace_vals.get('trace_id')
            start = len(trace_ids) - cur_position
            for i in range(start, len(trace_ids)):
                trace_ids[i] = trace_id

            elem.clear()

    logger.info(f"Parsed {len(activities)} events from XES file.")

    # --- Conversion to a Spark DataFrame via pandas and Arrow ---
    pdf = pd.DataFrame({
        'activity': activities,
        'trace_id': trace_ids,
        'position': positions,
        'start_timestamp': timestamps,
        'attributes': attr_dicts,
    })

    # Release the intermediate lists before the Spark conversion.
    del activities, trace_ids, positions, timestamps, attr_dicts

    # Reassign positions by timestamp order within each trace; events without a timestamp come last.
    pdf = pdf.sort_values(['trace_id', 'start_timestamp'], na_position='last')
    pdf['position'] = pdf.groupby('trace_id').cumcount()

    # Timestamp fields are declared as strings in the intermediate schema so that Spark can
    # parse them afterwards; the conversion itself uses Arrow serialisation.
    event_schema = Event.get_schema()
    intermediate_schema = StructType([
        StructField(f.name, StringType() if f.name in timestamp_fields else f.dataType, f.nullable)
        for f in event_schema.fields
    ])
    events_df = spark.createDataFrame(pdf, schema=intermediate_schema)
    # Convert timestamp strings to Unix seconds.
    for ts_field in timestamp_fields:
        events_df = events_df.withColumn(
            ts_field,
            F.unix_timestamp(F.col(ts_field), "yyyy-MM-dd'T'HH:mm:ss").cast("int")
        )
    # Enforce the column types of the Event schema.
    events_df = events_df.select(*[
        F.col(f.name).cast(f.dataType).alias(f.name) for f in event_schema.fields
    ])

    logger.info("Spark DataFrame created from parsed XES data.")
    return events_df


def _resolve_to_local_path(storage_path: str, spark: SparkSession) -> str:
    """Return a local path for the file, downloading a remote file (e.g. s3a://) if necessary."""
    if os.path.exists(storage_path):
        return storage_path

    # Remote paths are downloaded through the Hadoop FileSystem API.
    logger.info(f"Downloading remote file to local temp: {storage_path}")

    jvm = spark.sparkContext._jvm
    hadoop_conf = spark.sparkContext._jsc.hadoopConfiguration()
    path = jvm.org.apache.hadoop.fs.Path(storage_path)
    fs = path.getFileSystem(hadoop_conf)

    local_path = str(get_file_manager().temp_path(".xes"))  # Deleted when the task terminates.

    fs.copyToLocalFile(False, path, jvm.org.apache.hadoop.fs.Path(local_path))
    logger.info(f"Downloaded to {local_path}")
    return local_path


def parse_csv(storage_path: str, spark: SparkSession, system_config: dict) -> DataFrame:
    """Parse a CSV log file with the Spark CSV reader into the Event schema.

    The file must have a header row; column types are inferred.
    
    Args:
        storage_path: Path to the log file in storage.
        spark: Active Spark session.
        system_config: Preprocess configuration dictionary.
    
    Returns:
        DataFrame matching the Event schema.
    """
    config = EventConfig.from_preprocess_config(system_config, "csv")
    
    df = spark.read.format("csv") \
        .option("header", "true") \
        .option("inferSchema", "true") \
        .load(storage_path)
    
    return _parse_rows(config, df)

def parse_json(storage_path: str, spark: SparkSession, system_config: dict) -> DataFrame:
    """Parse a JSON log file with the Spark JSON reader into the Event schema.

    The file contains either a single array of events or one event per line (JSON Lines).
    
    Args:
        storage_path: Path to the log file in storage.
        spark: Active Spark session.
        system_config: Preprocess configuration dictionary.
    
    Returns:
        DataFrame matching the Event schema.
    """
    config = EventConfig.from_preprocess_config(system_config, "json")
    
    # Multiline mode is enabled only for arrays: in multiline mode Spark reads only the first
    # event of a JSON Lines file, and otherwise it reads an array only if it is on a single line.
    is_array = _first_character(storage_path, spark) == "["
    df = spark.read.format("json") \
        .option("multiline", is_array) \
        .option("mode", "FAILFAST") \
        .load(storage_path)
    
    return _parse_rows(config, df)

def _first_character(storage_path: str, spark: SparkSession) -> str:
    """Return the first character of a file other than whitespace or a byte order mark, or ""."""
    jvm = spark.sparkContext._jvm
    path = jvm.org.apache.hadoop.fs.Path(storage_path)
    stream = path.getFileSystem(spark.sparkContext._jsc.hadoopConfiguration()).open(path)
    try:
        while (byte := stream.read()) != -1:
            if byte not in b" \t\r\n\xef\xbb\xbf":
                return chr(byte)
        return ""
    finally:
        stream.close()


def _present_source_keys(config: EventConfig, field_name: str, df: DataFrame) -> list[str]:
    """Return the source keys of a field that exist as DataFrame columns, in declared order.

    Missing components of a composite mapping are dropped with a warning instead of
    failing the parse, consistent with the handling of a missing single column.
    """
    keys = config.get_source_keys(field_name)
    available = [k for k in keys if k in df.columns]
    missing = [k for k in keys if k not in df.columns]
    if missing:
        logger.warning(
            f"Field '{field_name}': source column(s) {missing} not found in the log; "
            f"{'using ' + str(available) if available else 'field will be left unmapped'}."
        )
    return available


def _composite_column(config: EventConfig, keys: list[str]):
    """Combine one or more source columns into a single Column.

    A single key is returned unchanged; several keys are cast to strings and joined with
    the configured composite separator into one StringType column. Returns None if no
    key is given.
    """
    if not keys:
        return None
    if len(keys) == 1:
        return F.col(keys[0])
    return F.concat_ws(config.composite_separator, *[F.col(k).cast("string") for k in keys])


def _parse_rows(config: EventConfig, df: DataFrame) -> DataFrame:
    """Map raw DataFrame rows onto the Event schema.

    Only DataFrame operations are used, avoiding RDD operations for performance. Positions
    are numbered from 0 within each trace, ordered by timestamp, then by the position
    column, then by the original row order.
    """
    # Event fields and trace fields are disjoint by construction (they are partitioned by
    # trace_level_fields), so a dictionary merge suffices. Unlike a set of (key, value)
    # tuples, it also accepts list values, which composite mappings use.
    fields = {**config.get_event_fields(), **config.get_trace_fields()}
    source_keys = config.all_source_keys()

    # The trace_id column, possibly composed of several source columns, partitions the window.
    trace_id_keys = _present_source_keys(config, 'trace_id', df)
    trace_id_col = _composite_column(config, trace_id_keys)

    # Ordering uses a single column: a concatenation would order lexicographically, which is
    # meaningless for a timestamp or a position, so only the first component is used.
    position_keys = _present_source_keys(config, 'position', df)
    timestamp_field = next(iter(config.timestamp_fields), None)
    timestamp_keys = _present_source_keys(config, timestamp_field, df) if timestamp_field else []

    # The original row order serves as a stable tie-breaker.
    df = df.withColumn("_row_idx", monotonically_increasing_id())

    if timestamp_keys:
        order_col = F.col(timestamp_keys[0]).cast("timestamp")
    elif position_keys:
        order_col = F.col(position_keys[0])
    else:
        order_col = F.col("_row_idx")

    if trace_id_col is not None:
        df = df.withColumn("position", row_number().over(
            Window.partitionBy(trace_id_col).orderBy(order_col, F.col("_row_idx"))
        ) - 1)
    else:
        df = df.withColumn("position", row_number().over(
            Window.orderBy(order_col, F.col("_row_idx"))
        ) - 1)

    df = df.drop("_row_idx")

    schema = Event.get_schema()
    schema_type_map = {f.name: f.dataType for f in schema.fields}
    result_df = df

    # Map source columns to Event fields, casting to the field types.
    for field_name in fields:
        keys = _present_source_keys(config, field_name, df)
        if keys:
            target_type = schema_type_map.get(field_name)
            if config.is_timestamp_field(field_name):
                # Timestamps are stored as Unix seconds.
                if len(keys) > 1:
                    logger.warning(
                        f"Field '{field_name}' is a timestamp; only its first source column "
                        f"'{keys[0]}' is used (columns {keys[1:]} ignored)."
                    )
                result_df = result_df.withColumn(
                    field_name,
                    F.unix_timestamp(F.col(keys[0]).cast("timestamp")).cast("int")
                )
            elif target_type and isinstance(target_type, IntegerType):
                if len(keys) > 1:
                    logger.warning(
                        f"Field '{field_name}' is numeric; only its first source column "
                        f"'{keys[0]}' is used (columns {keys[1:]} ignored)."
                    )
                result_df = result_df.withColumn(field_name, F.col(keys[0]).cast("int"))
            else:
                result_df = result_df.withColumn(
                    field_name, _composite_column(config, keys).cast("string")
                )
        elif config.is_computed_field(field_name):
            if field_name != 'position':  # The position has already been assigned.
                result_df = result_df.withColumn(field_name, F.lit(None))

    # The attributes map is built from columns that are not mapped to Event fields.
    _EMPTY_MAP = F.create_map().cast(MapType(StringType(), StringType()))
    original_cols = set(df.columns) - {'position'}
    unmapped_cols = sorted(original_cols - source_keys)

    if config.attributes_mapping and unmapped_cols:
        if "*" in config.attributes_mapping:
            attr_cols = unmapped_cols
        else:
            attr_cols = [c for c in unmapped_cols if c in config.attributes_mapping]

        if attr_cols:
            kv_pairs = []
            for c in attr_cols:
                kv_pairs.extend([F.lit(c), F.col(c).cast("string")])
            result_df = result_df.withColumn("attributes", F.create_map(*kv_pairs))
        else:
            result_df = result_df.withColumn("attributes", _EMPTY_MAP)
    else:
        result_df = result_df.withColumn("attributes", _EMPTY_MAP)

    # Project onto the Event schema; fields absent from the source become typed nulls.
    final_projection_df = result_df.select(*[
        F.col(f.name).cast(f.dataType).alias(f.name) if f.name in result_df.columns
        else F.lit(None).cast(f.dataType).alias(f.name)
        for f in schema.fields
    ])

    return final_projection_df


def batch_name(filename: str) -> str:
    """Return a unique storage name for a log file; names sort in order of creation."""
    # Characters such as [ or * are replaced, since Spark interprets them as glob patterns.
    return f"{time.time_ns()}_" + re.sub(r"[^\w.-]", "_", os.path.basename(filename))


def upload_log_file_object(preprocess_config: dict, file: Any, destination_path: str) -> str:
    """Upload an in-memory log file to storage.

    Args:
        preprocess_config: Preprocess configuration of the log.
        file: The uploaded file object (e.g. a FastAPI UploadFile).
        destination_path: Name of the file in storage.

    Returns:
        The S3 URI of the stored file.

    Raises:
        RuntimeError: If the storage manager is not initialised.
    """
    storage = get_storage_manager()
    if not storage:
        raise RuntimeError("Storage manager is not initialized.")
    logger.info(f"Uploading file object to storage as {destination_path}...")
    s3_path = storage.upload_file_object(preprocess_config, file, destination_path)
    logger.info(f"File uploaded to: {s3_path}")
    return s3_path

