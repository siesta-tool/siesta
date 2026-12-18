"""Label traces as target or non-target traces for the comparative analyses.

A trace is a target trace if at least one of its events has a value of the separating key
that belongs to the target group.
"""
from pyspark.sql import DataFrame, functions as F
from typing import Optional, Union
import logging

from siesta.modules.analyser.durations import _resolve_group_cols

logger = logging.getLogger(__name__)


def resolve_trace_labels(
    events_df: DataFrame,
    separating_key: Optional[Union[str, list]],
    separating_groups: list,
) -> DataFrame:
    """Label each trace with 1 if any of its events belongs to the target group, else 0.

    Args:
        events_df: Event DataFrame with a ``trace_id`` column.
        separating_key: Top-level Event column (for example ``"activity"``) or key of the
            ``attributes`` map (for example ``"decision"``) whose values are compared with
            the target group. It is resolved in the same way as the grouping key in
            ``durations.py``. ``None`` selects ``"activity"``, which preserves the earlier
            behaviour of the comparator module, which always used the activity column.
        separating_groups: List of value groups; the first group is the target set. If the
            list is empty, every trace is labelled 0.

    Returns:
        DataFrame with columns (trace_id, label), where label is 0 or 1.
    """
    key = separating_key if separating_key is not None else "activity"
    events_df, cols = _resolve_group_cols(events_df, key)
    label_col = cols[0]

    target_values = separating_groups[0] if separating_groups else []

    return (
        events_df
        .withColumn("label", F.when(F.col(label_col).isin(target_values), 1).otherwise(0))
        .groupBy("trace_id")
        .agg(F.max("label").alias("label"))
    )
