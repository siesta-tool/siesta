"""Compute duration statistics per activity and the total duration per group.

A group is a trace by default, or the set of events that share the values of one or more
attributes. The grouping helpers in this module are also used by other analyser steps.
"""
from pyspark.sql import DataFrame, functions as F
from pyspark.sql.window import Window
from typing import Optional, Union
import logging

from siesta.modules.analyser.duration_format import add_human_duration_columns

logger = logging.getLogger(__name__)


# ---------------------------------------------------------------------------
# Internal Helpers
# ---------------------------------------------------------------------------

def _resolve_group_cols(
    events_df: DataFrame,
    grouping_key: Optional[Union[str, list]],
) -> tuple[DataFrame, list[str]]:
    """Resolve the grouping keys to column names, adding attribute columns where needed.

    A key that is an existing column of ``events_df`` (for example trace_id, activity,
    position or start_timestamp) is used directly. Any other key is extracted from the
    ``attributes`` map into a column named ``_grp_<key>``.

    Args:
        events_df: Event DataFrame.
        grouping_key: A key, a list of keys, or ``None`` to group by trace_id.

    Returns:
        A tuple of the DataFrame, extended with any extracted attribute columns, and the
        list of group column names.
    """
    if grouping_key is None:
        return events_df, ["trace_id"]

    keys = [grouping_key] if isinstance(grouping_key, str) else list(grouping_key)
    existing_cols = set(events_df.columns)
    group_cols = []
    for key in keys:
        if key in existing_cols:
            group_cols.append(key)           # Top-level column, used directly.
        else:
            col_name = f"_grp_{key}"
            events_df = events_df.withColumn(col_name, F.col("attributes").getItem(key))
            group_cols.append(col_name)
    return events_df, group_cols


def _apply_group_value_filter(
    events_df: DataFrame,
    group_col: str,
    grouping_value: Union[str, list],
) -> DataFrame:
    """Keep only the events whose ``group_col`` value equals one of ``grouping_value``."""
    allowed = [grouping_value] if isinstance(grouping_value, str) else list(grouping_value)
    return events_df.filter(F.col(group_col).isin(allowed))


def _rename_grp_cols(df: DataFrame, group_cols: list[str]) -> DataFrame:
    """Remove the internal ``_grp_`` prefix from the group column names."""
    for gc in group_cols:
        if gc.startswith("_grp_"):
            df = df.withColumnRenamed(gc, gc[5:])
    return df


# ---------------------------------------------------------------------------
# Public Entry Points
# ---------------------------------------------------------------------------

def compute_activity_durations(
    events_df: DataFrame,
    end_time: Optional[str] = None,
    grouping_key: Optional[Union[str, list]] = None,
    grouping_value: Optional[Union[str, list]] = None,
    per_group: bool = False,
) -> DataFrame:
    """Compute duration statistics per activity, optionally broken down by group.

    Args:
        events_df: Sequence table DataFrame with columns activity, trace_id, position,
            start_timestamp and attributes.
        end_time: Attribute key that holds the end timestamp of the event as a datetime
            string. If given, the duration is ``attributes[end_time] - start_timestamp``,
            that is, the duration of the activity. If ``None``, the duration is the start
            timestamp of the next event in the same trace minus ``start_timestamp``, that
            is, the transition time; the last event of each trace is then excluded.
        grouping_key: Attribute key or keys that define a group; ``None`` selects trace_id.
        grouping_value: If given, only the events of the groups whose primary group value
            is among these values are included.
        per_group: Whether to compute the statistics per (group, activity) pair instead of
            per activity over the whole log.

    Returns:
        DataFrame with columns ``[<group columns>,] activity, avg_duration_sec,
        min_duration_sec, max_duration_sec, occurrence_count``. The group columns are
        present only if ``per_group`` is ``True``. Each ``*_duration_sec`` column is
        followed by a human-readable ``*_duration_human`` column (for example ``"2.5h"``);
        see ``duration_format.add_human_duration_columns``.
    """
    # The group columns are resolved in all cases, since both the per-group breakdown and
    # the group-value filter require them.
    events_df, group_cols = _resolve_group_cols(events_df, grouping_key)

    if grouping_value is not None:
        events_df = _apply_group_value_filter(events_df, group_cols[0], grouping_value)

    if end_time is not None:
        # The end_time attribute is stored as a datetime string, so it is cast to a timestamp
        # and then to epoch seconds.
        events_df = events_df.withColumn(
            "duration_sec",
            F.col("attributes").getItem(end_time).cast("timestamp").cast("double") - F.col("start_timestamp").cast("double"),
        )
    else:
        # Transition time: the start of the next event minus the start of this event, within
        # each trace.
        w = Window.partitionBy("trace_id").orderBy("position")
        events_df = (
            events_df
            .withColumn("_next_start_ts", F.lead("start_timestamp").over(w))
            .filter(F.col("_next_start_ts").isNotNull())
            .withColumn(
                "duration_sec",
                F.col("_next_start_ts").cast("double") - F.col("start_timestamp").cast("double"),
            )
        )

    agg_key = (group_cols if per_group else []) + ["activity"]

    result_df = (
        events_df
        .groupBy(*agg_key)
        .agg(
            F.avg("duration_sec").alias("avg_duration_sec"),
            F.min("duration_sec").alias("min_duration_sec"),
            F.max("duration_sec").alias("max_duration_sec"),
            F.count("*").alias("occurrence_count"),
        )
        .orderBy(*agg_key)
    )

    if per_group:
        result_df = _rename_grp_cols(result_df, group_cols)

    return add_human_duration_columns(result_df)


def compute_group_durations(
    events_df: DataFrame,
    end_time: Optional[str] = None,
    grouping_key: Optional[Union[str, list]] = None,
    grouping_value: Optional[Union[str, list]] = None,
) -> DataFrame:
    """Compute the duration of each group instance, for example of each trace.

    Args:
        events_df: Sequence table DataFrame.
        end_time: Attribute key that holds the end timestamp of the event as a datetime
            string. If given, the group duration is the sum of the event durations
            ``attributes[end_time] - start_timestamp`` over all events of the group. If
            ``None``, the group duration is the start timestamp of the last event minus the
            start timestamp of the first event.
        grouping_key: Attribute key or keys that define a group; ``None`` selects trace_id.
        grouping_value: Optional value or values that restrict the output to specific
            groups.

    Returns:
        DataFrame with columns ``<group columns>, duration_sec, duration_human``, with one
        row per group, ordered by the primary group column. ``duration_human`` is the
        human-readable form of ``duration_sec`` (for example ``"2.5h"``); see
        ``duration_format.add_human_duration_columns``.
    """
    events_df, group_cols = _resolve_group_cols(events_df, grouping_key)

    if grouping_value is not None:
        events_df = _apply_group_value_filter(events_df, group_cols[0], grouping_value)

    if end_time is not None:
        # The end_time attribute is stored as a datetime string, so it is cast to a timestamp
        # and then to epoch seconds.
        events_df = events_df.withColumn(
            "_event_dur",
            F.col("attributes").getItem(end_time).cast("timestamp").cast("double") - F.col("start_timestamp").cast("double"),
        )
        result_df = events_df.groupBy(*group_cols).agg(
            F.sum("_event_dur").alias("duration_sec"),
        )
    else:
        # The span is the start timestamp of the last event minus that of the first event.
        result_df = events_df.groupBy(*group_cols).agg(
            (
                F.max(F.col("start_timestamp").cast("double")) -
                F.min(F.col("start_timestamp").cast("double"))
            ).alias("duration_sec"),
        )

    result_df = _rename_grp_cols(result_df, group_cols)
    result_df = add_human_duration_columns(result_df)
    clean_primary = group_cols[0][5:] if group_cols[0].startswith("_grp_") else group_cols[0]
    return result_df.orderBy(clean_primary)
