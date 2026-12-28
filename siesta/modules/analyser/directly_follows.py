"""Compute the directly-follows relation of a log, with support and duration statistics."""
from pyspark.sql import DataFrame, functions as F
from pyspark.sql.window import Window
from typing import Optional
import logging

logger = logging.getLogger(__name__)


def compute_directly_follows(
    events_df: DataFrame,
    trace_count: int,
    end_time: Optional[str] = None,
    support_threshold: Optional[float] = None,
    filter_out: bool = False,
    include_traces: bool = False,
) -> DataFrame:
    """Compute the directly-follows activity pairs of a sequence table.

    Args:
        events_df: Event DataFrame with columns activity, trace_id, position,
            start_timestamp and attributes (MapType).
        trace_count: Total number of distinct traces in the log, used to express the
            support as a fraction in [0, 1].
        end_time: Optional key of the attributes map that holds the end timestamp of the
            event as a datetime string (for example ``"2026-01-30 14:27:37"``). If given,
            the duration is ``attributes[end_time] - start_timestamp``, that is, the
            duration of the source activity in seconds. If ``None``, the duration is the
            start timestamp of the next event minus ``start_timestamp``, that is, the
            transition time in seconds.
        support_threshold: Optional support fraction in [0, 1] used to filter the pairs.
        filter_out: If ``True``, pairs with support above the threshold are removed, so
            that rare pairs are kept. If ``False`` (the default), pairs with support below
            the threshold are removed, so that frequent pairs are kept.
        include_traces: Whether to add a ``trace_ids`` column listing the traces that
            contain each pair.

    Returns:
        DataFrame with columns source, target, support (a fraction in [0, 1]),
        avg_duration_sec, min_duration_sec, max_duration_sec and, optionally, trace_ids.
    """
    w = Window.partitionBy("trace_id").orderBy("position")

    pairs_df = (
        events_df
        .withColumn("target", F.lead("activity").over(w))
        .withColumn("next_start_timestamp", F.lead("start_timestamp").over(w))
        .filter(F.col("target").isNotNull())
        .withColumnRenamed("activity", "source")
    )

    if end_time is not None:
        # The end_time attribute is stored as a datetime string (for example
        # '2026-01-30 14:27:37'), so it is cast to a timestamp and then to epoch seconds
        # before the subtraction.
        pairs_df = pairs_df.withColumn(
            "duration_sec",
            F.col("attributes").getItem(end_time).cast("timestamp").cast("double") - F.col("start_timestamp").cast("double")
        )
    else:
        pairs_df = pairs_df.withColumn(
            "duration_sec",
            F.col("next_start_timestamp").cast("double") - F.col("start_timestamp").cast("double")
        )

    agg_exprs = [
        (F.countDistinct("trace_id") / trace_count).alias("support"),
        F.avg("duration_sec").alias("avg_duration_sec"),
        F.min("duration_sec").alias("min_duration_sec"),
        F.max("duration_sec").alias("max_duration_sec"),
    ]

    if include_traces:
        agg_exprs.append(F.collect_set("trace_id").alias("trace_ids"))

    result_df = pairs_df.groupBy("source", "target").agg(*agg_exprs)

    if support_threshold is not None:
        if filter_out:
            result_df = result_df.filter(F.col("support") <= support_threshold)
        else:
            result_df = result_df.filter(F.col("support") >= support_threshold)

    return result_df
