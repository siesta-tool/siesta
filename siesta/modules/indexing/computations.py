"""Extraction of event type pairs and their statistics for the pairs index and count table.

Pairs are extracted per trace under the skip-till-next-match policy, using the last-checked
table to emit only the occurrences that have not been indexed yet.
"""
from collections import defaultdict
import re
from pyspark import RDD
from pyspark.sql import DataFrame
from typing import Iterable, List, Literal, Optional, Tuple
from pyspark.sql.functions import col, sum as spark_sum, count, min as spark_min, max as spark_max, pow as spark_pow
from pyspark.sql.types import StructType, StructField, StringType, IntegerType
from siesta.model.DataModel import Last_Checked_table_schema, EventPair
import logging
from siesta.core.sparkManager import get_spark_session
logger = logging.getLogger(__name__)

# pair_schema = StructType([
#     StructField("eventA", StringType(), True),
#     StructField("eventB", StringType(), True),
#     StructField("trace_id", StringType(), True),
#     StructField("timestampA", IntegerType(), True),
#     StructField("timestampB", IntegerType(), True),
#     StructField("posA", IntegerType(), True),
#     StructField("posB", IntegerType(), True)
# ])

activity_index_schema = StructType([
    StructField("activity", StringType(), True),
    StructField("trace_id", StringType(), True),
    StructField("position", IntegerType(), True),
    StructField("start_timestamp", IntegerType(), True),
    StructField("attributes", StringType(), True)
])

_TIME_PATTERN = re.compile(r"(\d+(?:\.\d+)?)(d|h|m|s)")
LookbackType = Literal["time", "index"]
pair_index_schema = EventPair.get_schema()
# Columns: source, target, trace_id, source_timestamp, target_timestamp, source_position, target_position,
# source_attributes, target_attributes.


type Trace_ID = str
type Event_Type = str
type Timestamp = int
type Position = int
type Attributes = str

type Event = Tuple[Event_Type, Timestamp, Position, Attributes]
type Trace = Tuple[Trace_ID, Tuple[Event]]


def extract_last_checked_and_all_pairs(updated_sequence_table_DF: DataFrame, previous_last_checked: DataFrame | None, lookback: str, batch_min_ts: int, batch_min_pos: int) -> Tuple[DataFrame, DataFrame]:
    """Extract the event type pairs from the complete traces of the updated traces.

    If pairs have been indexed before, only the new occurrences are emitted, based on the
    entries of the last-checked table. No pair is formed from two events whose distance
    exceeds the lookback.

    The pairs follow the skip-till-next-match policy without overlap in time: for two
    occurrences of the same event type pair in a trace, the second must start after the
    first has ended.

    Example:
        The trace t1 = (a,b,c,a,b) contains two occurrences of the pair (a,b), whereas the
        trace t2 = (a,a,c,b,b) contains only one.

    Args:
        updated_sequence_table_DF: All events of the traces touched by the batch, with the
            columns activity, trace_id, position, start_timestamp and attributes.
        previous_last_checked: The last-checked entries of these traces, or None (or an
            empty DataFrame) if no events of the log have been indexed before.
        lookback: Maximum distance between the two events of a pair, either as a duration
            (e.g. "7d", "25d16m0.5s") or as a number of positions (e.g. "255i").
        batch_min_ts: Minimum start timestamp of the batch, used to prune last-checked entries.
        batch_min_pos: Minimum position of the batch, used to prune last-checked entries.

    Returns:
        A tuple (pairs_df, last_checked_df): the new event type pairs (EventPair schema) and
        the last-checked entries to store for the updated traces.
    """
    

    real_lookback = _parse_lookback(lookback)
    
    trace_rdd: RDD[Tuple[Trace_ID, Event]] = updated_sequence_table_DF.rdd.map(lambda row: (
        row.trace_id,
        (row.activity, row.start_timestamp, row.position, row.attributes)
    ))
    
    last_checkedRDD = previous_last_checked.rdd if previous_last_checked else None
    
    
    if not last_checkedRDD or last_checkedRDD.count() == 0:
        logger.info("No previously indexed pairs found. Extracting all pairs from scratch.")
        full = trace_rdd.groupByKey().map(lambda x: _calculate_pairs_stnm(x, None, real_lookback))
    else:
        last_checkedRDD_grouped = last_checkedRDD.map(lambda row: (
            row.trace_id,
            (row.source, row.target, row.last_checked_moment, row.last_checked_position)
        )).groupByKey()
        
        full = trace_rdd.groupByKey().leftOuterJoin(last_checkedRDD_grouped).map(
            lambda x: _calculate_pairs_stnm((x[0], x[1][0]), x[1][1], real_lookback)
        )
    
    pairs = full.flatMap(lambda x: x[0])
    last_checked = full.flatMap(lambda x: x[1])
    spark = get_spark_session()
    pairs_df = spark.createDataFrame(pairs, schema=pair_index_schema)
    last_checked_df = spark.createDataFrame(last_checked, schema=Last_Checked_table_schema)
    merged_last_checked_df = update_last_checked(previous_last_checked, last_checked_df, batch_min_ts, batch_min_pos, real_lookback)
    
    logger.info(f"Extracted {pairs_df.count()} event pairs")
    logger.info(f"Extracted {last_checked_df.count()} last checked entries")

    return pairs_df, merged_last_checked_df

def _calculate_pairs_stnm(activity_index: Tuple[Trace_ID, Iterable[Event]], last: Optional[Iterable[Tuple[str, str, int, Optional[int]]]], lookback: Tuple[int, LookbackType]) -> Tuple[List[Tuple], List[Tuple]]:
    """Extract the new event type pairs of a single trace.

    Args:
        activity_index: A tuple (trace_id, events) holding all events of the trace as
            (activity, timestamp, position, attributes).
        last: For each event type pair, a tuple (source, target, timestamp, position) giving
            the point at which its last indexed occurrence ended; None if there is none.
        lookback: The parsed lookback as (value, "time" | "index").
    
    Returns:
        A tuple (pairs, last_checked): the new pair tuples, and one last-checked tuple
        (trace_id, source, target, timestamp, position) for each event type pair that has
        new occurrences.
    """
    trace_id: Trace_ID = activity_index[0]
    events: Iterable[Event] = activity_index[1]
    
    # Group the events of the trace by activity.
    activity_index_map = defaultdict(list)
    for event_name, timestamp, position, attributes in events:
        activity_index_map[event_name].append((timestamp, position, attributes))
    
    for key in activity_index_map:
        activity_index_map[key].sort(key=lambda x: x[1])  # Sort by position.

    last_map = {}
    if last:
        for eventA, eventB, timestamp, position in last:
            last_map[(eventA, eventB)] = (timestamp, position)
    
    all_events = list(activity_index_map.keys())
    
    combinations = _findCombinations(all_events)
    
    results = []
    new_last_checked = []
    
    for key1, key2 in combinations:
        ts1 = activity_index_map.get(key1, [])
        ts2 = activity_index_map.get(key2, [])
        
        if not ts1 or not ts2:
            continue
        
        last_checked = last_map.get((key1, key2), None)
        
        nres = createTuples(key1, key2, ts1, ts2, lookback, last_checked, trace_id)
        
        # The last new occurrence becomes the last-checked entry of the pair.
        if nres:
            new_last_checked.append(nres[-1])
            results.extend(nres)
    
    # Convert to the column order of the last-checked table.
    last_checked_list = [
        (x[2], x[0], x[1], x[4], x[6])  # trace_id, source, target, target timestamp, target position.
        for x in new_last_checked
    ]
    
    return results, last_checked_list

    
def createTuples(
    key1: str, 
    key2: str, 
    e_source: List[Tuple[int, int, str]], 
    e_target: List[Tuple[int, int, str]],
    lookback: Tuple[int, LookbackType], 
    last_checked: Optional[Tuple[int, Optional[int]]],
    trace_id: str
) -> List[Tuple[str, str, str, str, str, int, int]]:
    """Create the occurrences of one event type pair in a trace under skip-till-next-match.

    All events of the trace are considered, including those of earlier batches, because the
    events that form a pair depend on the occurrences preceding it. Only occurrences that end
    after last_checked are returned, since the others are already indexed. The resulting
    pairs are therefore independent of how the events were divided into batches.

    Args:
        key1: Source activity.
        key2: Target activity.
        e_source: Events of the source activity as (timestamp, position, attributes),
            sorted by position.
        e_target: Events of the target activity, in the same form and order.
        lookback: The parsed lookback as (value, "time" | "index").
        last_checked: The (timestamp, position) at which the last indexed occurrence ended,
            or None. The position takes precedence, because events within the same second
            share a timestamp; the timestamp is used only if the position is None.
        trace_id: Identifier of the trace.

    Returns:
        A list of tuples (source, target, trace_id, source_timestamp, target_timestamp,
        source_position, target_position, source_attributes, target_attributes).
    """
    pairs = []
    lookback_number = lookback[0]
    prev = None
    i = 0

    def is_new(ts: int, pos: int) -> bool:
        """Return whether an occurrence ending at (ts, pos) has not been indexed yet."""
        if last_checked is None:
            return True
        last_ts, last_pos = last_checked
        return pos > last_pos if last_pos is not None else ts > last_ts
    
    for ea_ts, ea_pos, ea_attr in e_source:
        if prev is None or ea_ts >= prev:
            stop = False
            while i < len(e_target) and not stop:
                eb_ts, eb_pos, eb_attr = e_target[i]
                
                if ea_pos >= eb_pos:
                    # The target event does not follow the source event; skip it.
                    i += 1
                else:
                    # The target event follows the source event.
                    if lookback[1] == "index":
                        if eb_pos - ea_pos <= lookback_number:
                            # The pair lies within the lookback.
                            if is_new(eb_ts, eb_pos):
                                pairs.append((key1, key2, trace_id, ea_ts, eb_ts, ea_pos, eb_pos, ea_attr, eb_attr))
                            prev = eb_ts
                            i += 1
                    else:
                        if eb_ts - ea_ts <= lookback_number:
                            # The pair lies within the lookback.
                            if is_new(eb_ts, eb_pos):
                                pairs.append((key1, key2, trace_id, ea_ts, eb_ts, ea_pos, eb_pos, ea_attr, eb_attr))
                            prev = eb_ts
                            i += 1
                    stop = True
    
    return pairs


def _findCombinations(event_types: List[str]) -> List[Tuple[str, str]]:
    """Return all ordered event type pairs, including self-pairs, over the given event types.

    Args:
        event_types: The distinct event types of a trace.

    Returns:
        A list of every (source, target) combination of the event types.
    """
    return [(t1, t2) for t1 in event_types for t2 in event_types]


def extract_counts(pairs_index: DataFrame) -> DataFrame:
    """Compute the duration statistics of each event type pair.

    For every (source, target) pair the following are computed:
      - total_duration: sum of the durations (in seconds) of all occurrences.
      - total_completions: number of occurrences.
      - min_duration: minimum duration (in seconds).
      - max_duration: maximum duration (in seconds).
      - sum_squared_duration: sum of the squared durations, used to derive the variance.

    Args:
        pairs_index: Pairs in the EventPair schema (source, target, trace_id,
            source_timestamp, target_timestamp, ...).

    Returns:
        A DataFrame with the columns source, target, total_duration, total_completions,
        min_duration, max_duration and sum_squared_duration.
    """

    # Timestamps are Unix seconds, so their difference is already expressed in seconds.
    count_table = (pairs_index
        .withColumn("duration", col("target_timestamp").cast("long") - col("source_timestamp").cast("long"))
        .groupBy("source", "target")
        .agg(
            spark_sum("duration").alias("total_duration").cast("float"),
            count("duration").alias("total_completions").cast("integer"),
            spark_min("duration").alias("min_duration").cast("float"),
            spark_max("duration").alias("max_duration").cast("float"),
            spark_sum(spark_pow(col("duration"), 2)).alias("sum_squared_duration"),
        ))

    return count_table

def _parse_lookback(lookback: str) -> Tuple[int, LookbackType]:
    """Parse a lookback specification.

    A time lookback combines the units d, h, m and s (e.g. "25d16m0.5s"); an index lookback
    is a number of positions followed by "i" (e.g. "255i").

    Args:
        lookback: The lookback specification.

    Returns:
        A tuple (value, kind), where kind is "time" with the value in whole seconds, or
        "index" with the value in positions.

    Raises:
        ValueError: If the specification cannot be parsed.
    """
    if "i" in lookback:
        return (int(lookback.split("i")[0]), 'index')
    else:
        time_matches = list(_TIME_PATTERN.finditer(lookback))
        if not time_matches:
            raise ValueError(f"Invalid lookback format: {lookback}")
        total_ms = 0.0
        for match in time_matches:
            value = float(match.group(1))
            unit = match.group(2)

            if unit == "d":
                total_ms += value * 24 * 60 * 60 
            elif unit == "h":
                total_ms += value * 60 * 60 
            elif unit == "m":
                total_ms += value * 60 
            elif unit == "s":
                total_ms += value 
            else:
                raise ValueError(f"Unsupported unit: {unit}")

        return int(total_ms), "time"

def update_last_checked(previous_last_checked: DataFrame|None, current_last_checked: DataFrame, batch_min_ts: int, batch_min_pos: int, real_lookback: Tuple[int, LookbackType]) -> DataFrame:
    """Merge the previous and current last-checked entries and prune those outside the lookback.

    For every trace that has current entries, the current entries replace the previous ones;
    the previous entries of other traces are kept.

    Args:
        previous_last_checked: Previous last-checked entries, or None.
        current_last_checked: Last-checked entries computed for the current batch.
        batch_min_ts: Minimum start timestamp of the batch.
        batch_min_pos: Minimum position of the batch.
        real_lookback: The parsed lookback as (value, "time" | "index").

    Returns:
        The merged and pruned last-checked entries.
    """
    if previous_last_checked is not None:
        updated_trace_ids = current_last_checked.select("trace_id").distinct()
        unchanged = previous_last_checked.join(
            updated_trace_ids, on="trace_id", how="left_anti"
        )
        merged_last_checked_df = unchanged.unionByName(current_last_checked)
    else:
        merged_last_checked_df = current_last_checked

    # Prune the entries that lie further than the lookback before the start of the current batch.
    # Every later event of a trace lies at or after the start of the batch, so such an entry can
    # no longer form a pair within the lookback. Timestamps and time lookbacks are both in
    # seconds; for an index lookback, the position of the entry is compared instead.
    if real_lookback[1] == "time":
        return merged_last_checked_df.filter((batch_min_ts - col("last_checked_moment")) <= real_lookback[0])
    else:
        return merged_last_checked_df.filter(
            col("last_checked_position").isNull()
            | ((batch_min_pos - col("last_checked_position")) <= real_lookback[0]))
