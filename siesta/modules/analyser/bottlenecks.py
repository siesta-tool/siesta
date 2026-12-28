"""Detect bottlenecks: directly-follows activity pairs that are common and unusually slow.

Each pair is scored by a robust z-score, an impact score and a cutoff of the mean plus a
multiple of the standard deviation of the average durations of the common pairs.
"""
from pyspark.sql import DataFrame, functions as F
from pyspark.sql.window import Window
from typing import Optional, Union
import logging

from siesta.modules.analyser.durations import _resolve_group_cols, _apply_group_value_filter
from siesta.modules.analyser.duration_format import add_human_duration_columns

logger = logging.getLogger(__name__)


def _compute_pair_stats(events_df: DataFrame, group_cols: list[str], total_groups: int,
                         end_time: Optional[str]) -> DataFrame:
    """Compute the duration statistics of each directly-follows (source, target) pair.

    Unlike ``directly_follows.compute_directly_follows``, which always partitions by
    trace_id, adjacency is determined within the given group columns. The result
    additionally contains the median duration and ``occurrence_count``, which the impact
    score requires.

    Args:
        events_df: Event DataFrame containing the group columns.
        group_cols: Columns that define the sequences within which events are adjacent.
        total_groups: Number of groups, used as the denominator of the support.
        end_time: Attribute key that holds the end timestamp of the event, or ``None`` to
            use the transition time to the next event.

    Returns:
        DataFrame with columns source, target, avg_duration_sec, median_duration_sec,
        min_duration_sec, max_duration_sec, occurrence_count and support.
    """
    w = Window.partitionBy(*group_cols).orderBy("position")
    pairs = (
        events_df
        .withColumn("target", F.lead("activity").over(w))
        .withColumn("next_start_timestamp", F.lead("start_timestamp").over(w))
        .filter(F.col("target").isNotNull())
        .withColumnRenamed("activity", "source")
    )

    if end_time is not None:
        pairs = pairs.withColumn(
            "duration_sec",
            F.col("attributes").getItem(end_time).cast("timestamp").cast("double") - F.col("start_timestamp").cast("double")
        )
    else:
        pairs = pairs.withColumn(
            "duration_sec",
            F.col("next_start_timestamp").cast("double") - F.col("start_timestamp").cast("double")
        )

    return pairs.groupBy("source", "target").agg(
        F.avg("duration_sec").alias("avg_duration_sec"),
        F.percentile_approx("duration_sec", 0.5).alias("median_duration_sec"),
        F.min("duration_sec").alias("min_duration_sec"),
        F.max("duration_sec").alias("max_duration_sec"),
        F.count(F.lit(1)).alias("occurrence_count"),
        (F.countDistinct(*group_cols) / F.lit(total_groups)).alias("support"),
    )


def compute_bottlenecks(
    events_df: DataFrame,
    trace_count: int,
    end_time: Optional[str] = None,
    grouping_key: Optional[Union[str, list]] = None,
    grouping_value: Optional[Union[str, list]] = None,
    zscore_threshold: float = 3.5,
    top_k: Optional[int] = None,
    support_threshold: float = 0.0,
    sigma_multiplier: float = 3.0,
    order_by: str = "impact_score",
) -> DataFrame:
    """Identify the activity pairs that are common and unusually slow.

    A bottleneck is a directly-follows activity pair (a region of the process) that is
    common among the traces and takes unusually long compared with the other common
    pairs. The definition has two clauses, each controlled by its own parameter:

    1. Common among the traces: controlled by ``support_threshold``. The default of 0.0
       has no effect, because every pair with at least one occurrence has positive
       support.
    2. Unusually slow compared with the other common pairs: a pair is marked
       ``is_bottleneck`` if its ``avg_duration_sec`` exceeds
       ``mean + sigma_multiplier * stddev``, computed over the pairs that satisfy
       clause 1. The baseline is therefore the set of common pairs, not the full
       population, which may be distorted by rare pairs.

    Args:
        events_df: Sequence table DataFrame with columns activity, trace_id, position,
            start_timestamp and attributes.
        trace_count: Total number of distinct traces, used as the number of groups when
            neither ``grouping_key`` nor ``grouping_value`` is given.
        end_time: Optional key of the attributes map that holds the end timestamp of the
            event. If given, the duration is ``attributes[end_time] - start_timestamp``.
            If ``None``, the duration is the start of the next event minus the start of
            this event.
        grouping_key: Attribute key or keys to group by instead of trace_id; ``None``
            selects trace_id.
        grouping_value: Optional value or values that restrict the analysis to the
            matching groups.
        zscore_threshold: Robust (MAD-based) z-score above which the ``avg_duration_sec``
            of a pair is marked ``flagged`` as anomalous relative to all pairs, not only
            the common pairs selected by ``support_threshold``. The formula is the same as
            in the numeric scoring of ``attribute_deviations.py``. This criterion is
            independent of ``support_threshold``, ``sigma_multiplier`` and
            ``is_bottleneck``, and is retained for backward compatibility.
        top_k: Number of pairs to keep, ranked by ``order_by``; ``None`` keeps all pairs.
        support_threshold: Minimum fraction of the groups in which a pair must occur to be
            considered common; the other pairs are removed (clause 1). The default of 0.0
            keeps every pair.
        sigma_multiplier: Number of standard deviations above the mean
            ``avg_duration_sec`` of the common pairs that a pair must exceed to be marked
            ``is_bottleneck`` (clause 2). Defaults to 3.0.
        order_by: Column by which the pairs are ranked and truncated: ``"impact_score"``
            (the default), ``"avg_duration_sec"`` or ``"median_duration_sec"``. The impact
            score is ``avg_duration_sec * occurrence_count``, a frequency-weighted measure
            that ranks a frequent, slow pair above a rare, slower pair. Any other value
            selects ``"impact_score"``.

    Returns:
        DataFrame with columns source, target, avg_duration_sec, median_duration_sec,
        min_duration_sec, max_duration_sec, occurrence_count, support, zscore,
        impact_score, flagged, bottleneck_cutoff_sec and is_bottleneck. Each ``*_sec``
        column is followed by a human-readable ``*_human`` column (for example
        ``"2.5h"``); see ``duration_format.add_human_duration_columns``. The rows exclude
        the pairs below ``support_threshold`` and are sorted by ``order_by`` in
        descending order. ``grouping_key`` determines only which events are adjacent
        (the events are partitioned and ordered within each group instead of each
        trace) and the population against which the support is measured; it does not
        produce a per-group breakdown.
    """
    events_df, group_cols = _resolve_group_cols(events_df, grouping_key)

    if grouping_value is not None:
        events_df = _apply_group_value_filter(events_df, group_cols[0], grouping_value)

    if grouping_key is None and grouping_value is None:
        total_groups = trace_count
    else:
        total_groups = events_df.select(*group_cols).distinct().count()

    stats = _compute_pair_stats(events_df, group_cols, total_groups, end_time)
    stats.cache()

    # Robust (MAD-based) z-score of avg_duration_sec across all pairs, as in the original
    # implementation and independent of support_threshold.
    med_row = stats.agg(F.percentile_approx("avg_duration_sec", 0.5).alias("_med")).collect()[0]
    med = med_row["_med"]
    mad_row = (
        stats
        .withColumn("_ad", F.abs(F.col("avg_duration_sec") - F.lit(med)))
        .agg(F.percentile_approx("_ad", 0.5).alias("_mad"))
        .collect()[0]
    )
    mad = mad_row["_mad"]

    if mad is None or mad == 0:
        zscore_expr = F.lit(0.0)
    else:
        zscore_expr = F.abs(F.lit(0.6745) * (F.col("avg_duration_sec") - F.lit(med)) / F.lit(mad))

    scored = (
        stats
        .withColumn("zscore", zscore_expr)
        .withColumn("impact_score", F.col("avg_duration_sec") * F.col("occurrence_count"))
        .withColumn("flagged", F.col("zscore") >= F.lit(zscore_threshold))
    )
    stats.unpersist()

    # Clause 1: keep only the common pairs.
    common = scored.filter(F.col("support") >= F.lit(support_threshold))
    common.cache()

    # Clause 2: cutoff of mean + sigma_multiplier * stddev over the common pairs.
    agg_row = common.agg(
        F.avg("avg_duration_sec").alias("_mean"),
        F.stddev("avg_duration_sec").alias("_std"),
    ).collect()[0]
    mean_dur = float(agg_row["_mean"] or 0.0)
    std_dur = float(agg_row["_std"] or 0.0)
    cutoff = mean_dur + sigma_multiplier * std_dur

    result_df = (
        common
        .withColumn("bottleneck_cutoff_sec", F.lit(cutoff))
        .withColumn("is_bottleneck", F.col("avg_duration_sec") > F.lit(cutoff))
    )
    common.unpersist()

    # Add the human-readable columns (avg_duration_human, ..., bottleneck_cutoff_human)
    # beside every *_sec column before ordering.
    result_df = add_human_duration_columns(result_df)

    order_col = order_by if order_by in ("impact_score", "avg_duration_sec", "median_duration_sec") else "impact_score"
    result_df = result_df.orderBy(F.col(order_col).desc())

    if top_k is not None:
        result_df = result_df.limit(top_k)

    return result_df
